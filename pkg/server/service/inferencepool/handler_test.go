package inferencepool

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	corev3 "github.com/envoyproxy/go-control-plane/envoy/config/core/v3"
	extprocv3 "github.com/envoyproxy/go-control-plane/envoy/service/ext_proc/v3"
	typev3 "github.com/envoyproxy/go-control-plane/envoy/type/v3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/traefik/traefik/v3/pkg/config/dynamic"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/structpb"
)

// fakePicker follows the endpoint picker protocol in FULL_DUPLEX_STREAMED mode, like the reference picker.
type fakePicker struct {
	extprocv3.UnimplementedExternalProcessorServer

	endpoint    string
	viaMetadata bool
	immediate   *extprocv3.ImmediateResponse
	served      chan string
	// failAtChunk makes the picker fail on that response body chunk (1-based).
	failAtChunk int
	// suffix is appended to the response body, changing its length.
	suffix string
}

func (f *fakePicker) Process(srv extprocv3.ExternalProcessor_ProcessServer) error {
	var body []byte
	var chunks int

	for {
		req, err := srv.Recv()
		if err == io.EOF || status.Code(err) == codes.Canceled {
			return nil
		}
		if err != nil {
			return err
		}

		switch v := req.GetRequest().(type) {
		case *extprocv3.ProcessingRequest_RequestHeaders:
			if f.immediate != nil {
				return srv.Send(&extprocv3.ProcessingResponse{
					Response: &extprocv3.ProcessingResponse_ImmediateResponse{ImmediateResponse: f.immediate},
				})
			}
			if v.RequestHeaders.GetEndOfStream() {
				if err := srv.Send(f.headersResponse()); err != nil {
					return err
				}
			}

		case *extprocv3.ProcessingRequest_RequestBody:
			body = append(body, v.RequestBody.GetBody()...)
			if !v.RequestBody.GetEndOfStream() {
				continue
			}
			if err := srv.Send(f.headersResponse()); err != nil {
				return err
			}
			rewritten := bytes.ReplaceAll(body, []byte("model-a"), []byte("model-b"))
			if err := srv.Send(streamedBody(rewritten, true, false)); err != nil {
				return err
			}

		case *extprocv3.ProcessingRequest_ResponseHeaders:
			f.served <- req.GetMetadataContext().GetFilterMetadata()[lbMetadataNamespace].GetFields()[destinationEndpointServedKey].GetStringValue()

			// Like the reference pickers, echo every response header, with the default append action.
			setHeaders := []*corev3.HeaderValueOption{
				{Header: &corev3.HeaderValue{Key: "x-picker", RawValue: []byte("seen")}},
			}
			for _, header := range v.ResponseHeaders.GetHeaders().GetHeaders() {
				setHeaders = append(setHeaders, &corev3.HeaderValueOption{Header: header})
			}

			err := srv.Send(&extprocv3.ProcessingResponse{
				Response: &extprocv3.ProcessingResponse_ResponseHeaders{
					ResponseHeaders: &extprocv3.HeadersResponse{Response: &extprocv3.CommonResponse{
						HeaderMutation: &extprocv3.HeaderMutation{SetHeaders: setHeaders},
					}},
				},
			})
			if err != nil {
				return err
			}

		case *extprocv3.ProcessingRequest_ResponseBody:
			chunks++
			if chunks == f.failAtChunk {
				return status.Error(codes.Unavailable, "picker restarted")
			}

			// Upper-casing proves that the response body goes through the picker.
			chunk := bytes.ToUpper(v.ResponseBody.GetBody())
			if v.ResponseBody.GetEndOfStream() {
				chunk = append(chunk, f.suffix...)
			}
			if err := srv.Send(streamedBody(chunk, v.ResponseBody.GetEndOfStream(), true)); err != nil {
				return err
			}
		}
	}
}

func (f *fakePicker) headersResponse() *extprocv3.ProcessingResponse {
	resp := &extprocv3.ProcessingResponse{
		Response: &extprocv3.ProcessingResponse_RequestHeaders{
			RequestHeaders: &extprocv3.HeadersResponse{Response: &extprocv3.CommonResponse{}},
		},
	}

	if f.viaMetadata {
		resp.DynamicMetadata = &structpb.Struct{Fields: map[string]*structpb.Value{
			lbMetadataNamespace: structpb.NewStructValue(&structpb.Struct{Fields: map[string]*structpb.Value{
				destinationEndpointKey: structpb.NewStringValue(f.endpoint),
			}}),
		}}
		return resp
	}

	resp.GetRequestHeaders().Response.HeaderMutation = &extprocv3.HeaderMutation{SetHeaders: []*corev3.HeaderValueOption{
		{Header: &corev3.HeaderValue{Key: destinationEndpointKey, RawValue: []byte(f.endpoint)}},
	}}
	return resp
}

func streamedBody(chunk []byte, endOfStream, response bool) *extprocv3.ProcessingResponse {
	body := &extprocv3.BodyResponse{Response: &extprocv3.CommonResponse{
		BodyMutation: &extprocv3.BodyMutation{Mutation: &extprocv3.BodyMutation_StreamedResponse{
			StreamedResponse: &extprocv3.StreamedBodyResponse{Body: chunk, EndOfStream: endOfStream},
		}},
	}}

	if response {
		return &extprocv3.ProcessingResponse{Response: &extprocv3.ProcessingResponse_ResponseBody{ResponseBody: body}}
	}
	return &extprocv3.ProcessingResponse{Response: &extprocv3.ProcessingResponse_RequestBody{RequestBody: body}}
}

func startPicker(t *testing.T, picker *fakePicker) string {
	t.Helper()

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)

	server := grpc.NewServer(grpc.Creds(credentials.NewTLS(&tls.Config{Certificates: []tls.Certificate{selfSignedCert(t)}})))
	extprocv3.RegisterExternalProcessorServer(server, picker)

	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)

	return listener.Addr().String()
}

func selfSignedCert(t *testing.T) tls.Certificate {
	t.Helper()

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)

	template := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "picker"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
	}

	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	require.NoError(t, err)

	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}
}

// poolServers returns two model servers that answer with their name and the request body, in two flushed writes.
func poolServers() map[string]http.Handler {
	server := func(name string) http.Handler {
		return http.HandlerFunc(func(rw http.ResponseWriter, req *http.Request) {
			body, _ := io.ReadAll(req.Body)
			rw.Header().Set("Content-Type", "text/plain")
			_, _ = rw.Write([]byte(name + ":"))
			rw.(http.Flusher).Flush()
			_, _ = rw.Write(body)
		})
	}

	return map[string]http.Handler{
		"10.0.0.1:8000": server("server-1"),
		"10.0.0.2:8000": server("server-2"),
	}
}

var fallback = http.HandlerFunc(func(rw http.ResponseWriter, _ *http.Request) {
	_, _ = rw.Write([]byte("fallback"))
})

func TestHandler(t *testing.T) {
	testCases := []struct {
		desc           string
		picker         *fakePicker
		unreachable    bool
		failureMode    string
		expectedStatus int
		expectedBody   string
		expectedServed string
	}{
		{
			desc:           "picked endpoint in header, request and response bodies go through the picker",
			picker:         &fakePicker{endpoint: "10.0.0.2:8000"},
			expectedStatus: http.StatusOK,
			expectedBody:   `SERVER-2:{"MODEL":"MODEL-B"}`,
			expectedServed: "10.0.0.2:8000",
		},
		{
			desc:           "picked endpoint in dynamic metadata",
			picker:         &fakePicker{endpoint: "10.0.0.1:8000", viaMetadata: true},
			expectedStatus: http.StatusOK,
			expectedBody:   `SERVER-1:{"MODEL":"MODEL-B"}`,
			expectedServed: "10.0.0.1:8000",
		},
		{
			desc:           "first endpoint of the pool in a list",
			picker:         &fakePicker{endpoint: "10.9.9.9:8000, 10.0.0.1:8000"},
			expectedStatus: http.StatusOK,
			expectedBody:   `SERVER-1:{"MODEL":"MODEL-B"}`,
			expectedServed: "10.0.0.1:8000",
		},
		{
			desc:           "picked endpoint outside the pool",
			picker:         &fakePicker{endpoint: "10.9.9.9:8000"},
			expectedStatus: http.StatusServiceUnavailable,
		},
		{
			desc: "immediate response from the picker",
			picker: &fakePicker{immediate: &extprocv3.ImmediateResponse{
				Status: &typev3.HttpStatus{Code: typev3.StatusCode_TooManyRequests},
				Body:   []byte("shed"),
			}},
			expectedStatus: http.StatusTooManyRequests,
			expectedBody:   "shed",
		},
		{
			desc:           "unreachable picker in FailClose mode",
			unreachable:    true,
			expectedStatus: http.StatusServiceUnavailable,
		},
		{
			desc:           "unreachable picker in FailOpen mode",
			unreachable:    true,
			failureMode:    dynamic.EndpointPickerFailOpen,
			expectedStatus: http.StatusOK,
			expectedBody:   "fallback",
		},
	}

	for _, test := range testCases {
		t.Run(test.desc, func(t *testing.T) {
			t.Parallel()

			address := "127.0.0.1:1"
			if !test.unreachable {
				test.picker.served = make(chan string, 1)
				address = startPicker(t, test.picker)
			}

			handler, err := New(t.Context(), dynamic.EndpointPicker{Address: address, FailureMode: test.failureMode}, poolServers(), fallback)
			require.NoError(t, err)

			req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"model-a"}`))
			rec := httptest.NewRecorder()

			handler.ServeHTTP(rec, req)

			assert.Equal(t, test.expectedStatus, rec.Code)
			if test.expectedBody != "" {
				assert.Equal(t, test.expectedBody, rec.Body.String())
			}

			if test.expectedServed != "" {
				assert.Equal(t, "seen", rec.Header().Get("x-picker"))
				assert.Equal(t, []string{"text/plain"}, rec.Header().Values("Content-Type"))
				assert.Equal(t, test.expectedServed, <-test.picker.served)
			}
		})
	}
}

func TestHandler_pickerFailsDuringResponseBody(t *testing.T) {
	picker := &fakePicker{endpoint: "10.0.0.1:8000", served: make(chan string, 1), failAtChunk: 2}

	servers := map[string]http.Handler{"10.0.0.1:8000": http.HandlerFunc(func(rw http.ResponseWriter, _ *http.Request) {
		for _, chunk := range []string{"aaa", "bbb", "ccc"} {
			_, _ = rw.Write([]byte(chunk))
			rw.(http.Flusher).Flush()
			time.Sleep(20 * time.Millisecond)
		}
	})}

	handler, err := New(t.Context(), dynamic.EndpointPicker{Address: startPicker(t, picker)}, servers, fallback)
	require.NoError(t, err)

	req := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(`{}`))

	// A body missing the chunks the picker lost must not reach the client as a complete response.
	assert.PanicsWithValue(t, http.ErrAbortHandler, func() {
		handler.ServeHTTP(httptest.NewRecorder(), req)
	})
}

func TestHandler_pickerChangesResponseBodyLength(t *testing.T) {
	picker := &fakePicker{endpoint: "10.0.0.1:8000", served: make(chan string, 1), suffix: "-rewritten"}

	servers := map[string]http.Handler{"10.0.0.1:8000": http.HandlerFunc(func(rw http.ResponseWriter, _ *http.Request) {
		rw.Header().Set("Content-Length", strconv.Itoa(len("body")))
		_, _ = rw.Write([]byte("body"))
	})}

	handler, err := New(t.Context(), dynamic.EndpointPicker{Address: startPicker(t, picker)}, servers, fallback)
	require.NoError(t, err)

	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)

	resp, err := http.Post(server.URL, "application/json", strings.NewReader(`{}`))
	require.NoError(t, err)
	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	assert.Equal(t, "BODY-rewritten", string(body))
}

// slowWriter counts the writes that happen after the handler returned.
type slowWriter struct {
	*httptest.ResponseRecorder

	returned atomic.Bool
	late     atomic.Int32
}

func (w *slowWriter) Write(p []byte) (int, error) {
	time.Sleep(50 * time.Millisecond)
	if w.returned.Load() {
		w.late.Add(1)
	}
	return len(p), nil
}

func TestHandler_noWriteAfterAbortedUpstream(t *testing.T) {
	picker := &fakePicker{endpoint: "10.0.0.1:8000", served: make(chan string, 1)}

	servers := map[string]http.Handler{"10.0.0.1:8000": http.HandlerFunc(func(rw http.ResponseWriter, _ *http.Request) {
		_, _ = rw.Write([]byte("partial"))
		time.Sleep(10 * time.Millisecond)
		// What the reverse proxy does when the upstream breaks during the body.
		panic(http.ErrAbortHandler)
	})}

	handler, err := New(t.Context(), dynamic.EndpointPicker{Address: startPicker(t, picker)}, servers, fallback)
	require.NoError(t, err)

	rw := &slowWriter{ResponseRecorder: httptest.NewRecorder()}
	assert.Panics(t, func() {
		defer rw.returned.Store(true)
		handler.ServeHTTP(rw, httptest.NewRequest(http.MethodPost, "/", strings.NewReader(`{}`)))
	})

	time.Sleep(200 * time.Millisecond)
	assert.Zero(t, rw.late.Load())
}
