package inferencepool

import (
	"bufio"
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/containous/alice"
	corev3 "github.com/envoyproxy/go-control-plane/envoy/config/core/v3"
	extprocv3 "github.com/envoyproxy/go-control-plane/envoy/service/ext_proc/v3"
	typev3 "github.com/envoyproxy/go-control-plane/envoy/type/v3"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	ptypes "github.com/traefik/paerser/types"
	"github.com/traefik/traefik/v3/pkg/config/dynamic"
	"github.com/traefik/traefik/v3/pkg/config/static"
	"github.com/traefik/traefik/v3/pkg/middlewares/accesslog"
	"github.com/traefik/traefik/v3/pkg/middlewares/capture"
	"github.com/traefik/traefik/v3/pkg/middlewares/compress"
	"github.com/traefik/traefik/v3/pkg/middlewares/observability"
	"github.com/traefik/traefik/v3/pkg/middlewares/retry"
	otypes "github.com/traefik/traefik/v3/pkg/observability/types"
	"github.com/traefik/traefik/v3/pkg/proxy/fast"
	"github.com/traefik/traefik/v3/pkg/server/service/loadbalancer/failover"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// fakePicker follows the endpoint picker protocol in FULL_DUPLEX_STREAMED mode, like the reference picker.
type fakePicker struct {
	extprocv3.UnimplementedExternalProcessorServer

	endpoint    string
	viaMetadata bool
	immediate   *extprocv3.ImmediateResponse
	served      chan string
	// silent makes the picker read the requests without ever answering.
	silent bool
	// failAtChunk makes the picker fail on that response body chunk (1-based).
	failAtChunk int
	// suffix is appended to the response body, changing its length.
	suffix string
	// unmodified tells which response body chunks (1-based) the picker answers without a mutation.
	unmodified func(chunk int) bool
}

func (f *fakePicker) Process(srv extprocv3.ExternalProcessor_ProcessServer) error {
	var body []byte
	var chunks int

	for {
		req, err := srv.Recv()
		if errors.Is(err, io.EOF) || status.Code(err) == codes.Canceled {
			return nil
		}
		if err != nil {
			return err
		}

		if f.silent {
			continue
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

			if f.unmodified != nil && f.unmodified(chunks) {
				err := srv.Send(&extprocv3.ProcessingResponse{Response: &extprocv3.ProcessingResponse_ResponseBody{ResponseBody: &extprocv3.BodyResponse{}}})
				if err != nil {
					return err
				}
				continue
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

func startPicker(t *testing.T, picker extprocv3.ExternalProcessorServer) string {
	t.Helper()

	return startPickerWithCert(t, picker, selfSignedCert(t))
}

func startPickerWithCert(t *testing.T, picker extprocv3.ExternalProcessorServer, cert tls.Certificate) string {
	t.Helper()

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)

	server := grpc.NewServer(grpc.Creds(credentials.NewTLS(&tls.Config{Certificates: []tls.Certificate{cert}})))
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
		DNSNames:     []string{"picker.example.com"},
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
			_ = http.NewResponseController(rw).Flush()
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
		timeout        time.Duration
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
		{
			desc:           "silent picker in FailClose mode",
			picker:         &fakePicker{silent: true},
			timeout:        100 * time.Millisecond,
			expectedStatus: http.StatusServiceUnavailable,
		},
		{
			desc:           "silent picker in FailOpen mode",
			picker:         &fakePicker{silent: true},
			failureMode:    dynamic.EndpointPickerFailOpen,
			timeout:        100 * time.Millisecond,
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

			handler, err := New(t.Context(), dynamic.EndpointPicker{Address: address, FailureMode: test.failureMode, Timeout: ptypes.Duration(test.timeout)}, UnverifiedTLSConfig, poolServers(), fallback)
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

func TestHandler_pickerFailsAfterHeaderMutation(t *testing.T) {
	address := startPicker(t, &pickerFunc{process: func(srv extprocv3.ExternalProcessor_ProcessServer) error {
		if _, err := srv.Recv(); err != nil {
			return err
		}

		// The request body is never answered.
		resp := (&fakePicker{endpoint: "10.0.0.1:8000"}).headersResponse()
		resp.GetRequestHeaders().GetResponse().GetHeaderMutation().RemoveHeaders = []string{"x-removed"}
		if err := srv.Send(resp); err != nil {
			return err
		}
		return status.Error(codes.Unavailable, "picker restarted")
	}})

	var received http.Header
	fallback := http.HandlerFunc(func(_ http.ResponseWriter, req *http.Request) {
		received = req.Header.Clone()
	})

	handler, err := New(t.Context(), dynamic.EndpointPicker{Address: address, FailureMode: dynamic.EndpointPickerFailOpen}, UnverifiedTLSConfig, poolServers(), fallback)
	require.NoError(t, err)

	req := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(`{}`))
	req.Header.Set("X-Removed", "value")
	handler.ServeHTTP(httptest.NewRecorder(), req)

	assert.Equal(t, http.Header{"X-Removed": {"value"}}, received)
}

// The access logs keep the header map that the request had before the pool.
func TestHandler_mutatesRequestHeadersInPlace(t *testing.T) {
	picker := &fakePicker{endpoint: "10.0.0.1:8000", served: make(chan string, 1)}
	handler, err := New(t.Context(), dynamic.EndpointPicker{Address: startPicker(t, picker)}, UnverifiedTLSConfig, poolServers(), fallback)
	require.NoError(t, err)

	req := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(`{}`))
	header := req.Header
	handler.ServeHTTP(httptest.NewRecorder(), req)

	assert.Equal(t, "10.0.0.1:8000", header.Get(destinationEndpointHeader))
}

func TestHandler_pickerCertificate(t *testing.T) {
	cert := selfSignedCert(t)
	leaf, err := x509.ParseCertificate(cert.Certificate[0])
	require.NoError(t, err)

	trusted := x509.NewCertPool()
	trusted.AddCert(leaf)

	picker := &fakePicker{endpoint: "10.0.0.1:8000", served: make(chan string, 1)}
	// The same address for every case, so that they also prove that a connection is not reused with another TLS configuration.
	address := startPickerWithCert(t, picker, cert)

	testCases := []struct {
		desc           string
		tlsConfig      *tls.Config
		expectedStatus int
	}{
		{
			desc:           "unverified",
			tlsConfig:      UnverifiedTLSConfig,
			expectedStatus: http.StatusOK,
		},
		{
			desc:           "trusted certificate",
			tlsConfig:      &tls.Config{RootCAs: trusted, ServerName: "picker.example.com"},
			expectedStatus: http.StatusOK,
		},
		{
			desc:           "another server name",
			tlsConfig:      &tls.Config{RootCAs: trusted, ServerName: "other.example.com"},
			expectedStatus: http.StatusServiceUnavailable,
		},
		{
			desc:           "unknown certificate authority",
			tlsConfig:      &tls.Config{RootCAs: x509.NewCertPool(), ServerName: "picker.example.com"},
			expectedStatus: http.StatusServiceUnavailable,
		},
		{
			desc:           "system certificate authorities",
			expectedStatus: http.StatusServiceUnavailable,
		},
	}

	for _, test := range testCases {
		t.Run(test.desc, func(t *testing.T) {
			handler, err := New(t.Context(), dynamic.EndpointPicker{Address: address}, test.tlsConfig, poolServers(), fallback)
			require.NoError(t, err)

			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"model-a"}`)))

			assert.Equal(t, test.expectedStatus, rec.Code)
			if test.expectedStatus == http.StatusOK {
				<-picker.served
			}
		})
	}
}

func TestHandler_responseLongerThanPickerTimeout(t *testing.T) {
	const timeout = 500 * time.Millisecond

	picker := &fakePicker{endpoint: "10.0.0.1:8000", served: make(chan string, 1)}

	servers := map[string]http.Handler{"10.0.0.1:8000": http.HandlerFunc(func(rw http.ResponseWriter, _ *http.Request) {
		_, _ = rw.Write([]byte("start-"))
		_ = http.NewResponseController(rw).Flush()
		time.Sleep(timeout + 200*time.Millisecond)
		_, _ = rw.Write([]byte("end"))
	})}

	handler, err := New(t.Context(), dynamic.EndpointPicker{Address: startPicker(t, picker), Timeout: ptypes.Duration(timeout)}, UnverifiedTLSConfig, servers, fallback)
	require.NoError(t, err)

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/", strings.NewReader(`{}`)))

	assert.Equal(t, "START-END", rec.Body.String())
}

func TestHandler_pickerFailsDuringResponseBody(t *testing.T) {
	testCases := []struct {
		desc        string
		failAtChunk int
	}{
		{desc: "on a body chunk", failAtChunk: 2},
		{desc: "on the end of the body", failAtChunk: 4},
	}

	for _, test := range testCases {
		t.Run(test.desc, func(t *testing.T) {
			t.Parallel()

			picker := &fakePicker{endpoint: "10.0.0.1:8000", served: make(chan string, 1), failAtChunk: test.failAtChunk}

			servers := map[string]http.Handler{"10.0.0.1:8000": http.HandlerFunc(func(rw http.ResponseWriter, _ *http.Request) {
				for _, chunk := range []string{"aaa", "bbb", "ccc"} {
					_, _ = rw.Write([]byte(chunk))
					_ = http.NewResponseController(rw).Flush()
					time.Sleep(20 * time.Millisecond)
				}
			})}

			handler, err := New(t.Context(), dynamic.EndpointPicker{Address: startPicker(t, picker)}, UnverifiedTLSConfig, servers, fallback)
			require.NoError(t, err)

			var logs bytes.Buffer
			req := httptest.NewRequestWithContext(zerolog.New(&logs).WithContext(t.Context()), http.MethodPost, "/", strings.NewReader(`{}`))

			// A body missing the chunks the picker lost must not reach the client as a complete response.
			assert.PanicsWithValue(t, http.ErrAbortHandler, func() {
				handler.ServeHTTP(httptest.NewRecorder(), req)
			})

			assert.Equal(t, 1, strings.Count(logs.String(), `"level":"warn"`))
			assert.NotContains(t, logs.String(), `"level":"error"`)
			assert.Contains(t, logs.String(), "picker restarted")
		})
	}
}

type fakeTransportManager struct{}

func (fakeTransportManager) Get(string) (*dynamic.ServersTransport, error) {
	return &dynamic.ServersTransport{}, nil
}

func (fakeTransportManager) GetTLSConfig(string) (*tls.Config, error) {
	return nil, nil
}

// newProxies returns the standard proxy and FastProxy, targeting the given model server.
func newProxies(t *testing.T, target *url.URL) map[string]http.Handler {
	t.Helper()

	fastProxy, err := fast.NewProxyBuilder(fakeTransportManager{}, static.FastProxyConfig{}).Build("", target, true, false)
	require.NoError(t, err)

	return map[string]http.Handler{
		"standard proxy": httputil.NewSingleHostReverseProxy(target),
		"fast proxy":     fastProxy,
	}
}

func TestHandler_abortedResponseBody(t *testing.T) {
	const chunks = 20

	server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, _ *http.Request) {
		for range chunks {
			_, _ = rw.Write([]byte("chunk"))
			_ = http.NewResponseController(rw).Flush()
			time.Sleep(10 * time.Millisecond)
		}
	}))
	t.Cleanup(server.Close)

	target, err := url.Parse(server.URL)
	require.NoError(t, err)

	testCases := []struct {
		desc             string
		onBody           func(srv extprocv3.ExternalProcessor_ProcessServer) error
		clientDisconnect bool
	}{
		{
			desc: "picker failure",
			onBody: func(extprocv3.ExternalProcessor_ProcessServer) error {
				return status.Error(codes.Unavailable, "picker restarted")
			},
		},
		{
			desc: "picker ending the body before the model server",
			onBody: func(srv extprocv3.ExternalProcessor_ProcessServer) error {
				return srv.Send(streamedBody([]byte("CHUNK"), true, true))
			},
		},
		{
			desc: "client disconnection",
			onBody: func(srv extprocv3.ExternalProcessor_ProcessServer) error {
				return srv.Send(streamedBody([]byte("CHUNK"), false, true))
			},
			clientDisconnect: true,
		},
	}

	for _, test := range testCases {
		for name, proxy := range newProxies(t, target) {
			t.Run(test.desc+" with the "+name, func(t *testing.T) {
				t.Parallel()

				address := startPicker(t, &pickerFunc{process: func(srv extprocv3.ExternalProcessor_ProcessServer) error {
					for {
						req, err := srv.Recv()
						if err != nil {
							return err
						}

						switch req.GetRequest().(type) {
						case *extprocv3.ProcessingRequest_RequestHeaders:
							err = srv.Send((&fakePicker{endpoint: target.Host}).headersResponse())
						case *extprocv3.ProcessingRequest_ResponseHeaders:
							err = srv.Send(&extprocv3.ProcessingResponse{Response: &extprocv3.ProcessingResponse_ResponseHeaders{ResponseHeaders: &extprocv3.HeadersResponse{}}})
						case *extprocv3.ProcessingRequest_ResponseBody:
							err = test.onBody(srv)
							if !test.clientDisconnect {
								return err
							}
						}
						if err != nil {
							return err
						}
					}
				}})

				handler, err := New(t.Context(), dynamic.EndpointPicker{Address: address}, UnverifiedTLSConfig, map[string]http.Handler{target.Host: proxy}, fallback)
				require.NoError(t, err)

				aborted := make(chan any, 1)
				front := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, req *http.Request) {
					defer func() {
						recovered := recover()
						aborted <- recovered
						if recovered != nil {
							panic(recovered)
						}
					}()
					handler.ServeHTTP(rw, req)
				}))
				t.Cleanup(front.Close)

				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()

				req, err := http.NewRequestWithContext(ctx, http.MethodGet, front.URL, http.NoBody)
				require.NoError(t, err)

				resp, err := http.DefaultClient.Do(req)
				require.NoError(t, err)
				defer resp.Body.Close()

				if test.clientDisconnect {
					_, err = io.ReadFull(resp.Body, make([]byte, len("CHUNK")))
					require.NoError(t, err)
					cancel()
				}

				_, err = io.ReadAll(resp.Body)
				require.Error(t, err)
				assert.Equal(t, http.ErrAbortHandler, <-aborted)
			})
		}
	}
}

// The compress middleware changes the response headers when the picker's body is written,
// while the access logs read them once the proxy returns.
func TestHandler_accessLogsAndCompress(t *testing.T) {
	const bodySize = 3000

	server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, _ *http.Request) {
		rw.Header().Set("Content-Type", "application/json")
		_, _ = rw.Write([]byte(strings.Repeat("a", bodySize)))
	}))
	t.Cleanup(server.Close)

	target, err := url.Parse(server.URL)
	require.NoError(t, err)

	for name, proxy := range newProxies(t, target) {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			const requests = 200

			picker := &fakePicker{endpoint: target.Host, served: make(chan string, requests)}
			servers := map[string]http.Handler{target.Host: accesslog.NewFieldHandler(proxy, accesslog.ServiceName, "pool", accesslog.AddServiceFields)}

			handler, err := New(t.Context(), dynamic.EndpointPicker{Address: startPicker(t, picker)}, UnverifiedTLSConfig, servers, fallback)
			require.NoError(t, err)

			compressed, err := compress.New(t.Context(), handler, dynamic.Compress{Encodings: []string{"gzip"}}, "compress")
			require.NoError(t, err)

			logFile := filepath.Join(t.TempDir(), "access.log")
			accessLogs, err := accesslog.NewHandler(t.Context(), &otypes.AccessLog{FilePath: logFile, Format: accesslog.JSONFormat})
			require.NoError(t, err)

			chain, err := alice.New(capture.Wrap, accessLogs.AliceConstructor()).Then(compressed)
			require.NoError(t, err)

			front := httptest.NewServer(observability.WithObservabilityHandler(chain, observability.Observability{AccessLogsEnabled: true}))
			t.Cleanup(front.Close)

			var wg sync.WaitGroup
			for range 10 {
				wg.Go(func() {
					for range requests / 10 {
						resp, err := http.Get(front.URL)
						if !assert.NoError(t, err) {
							return
						}

						body, err := io.ReadAll(resp.Body)
						_ = resp.Body.Close()
						assert.NoError(t, err)
						assert.True(t, resp.Uncompressed)
						assert.Len(t, body, bodySize)
					}
				})
			}
			wg.Wait()

			front.Close()
			require.NoError(t, accessLogs.Close())

			logs, err := os.ReadFile(logFile)
			require.NoError(t, err)
			assert.Equal(t, requests, strings.Count(string(logs), `"OriginStatus":200`))
			assert.Equal(t, requests, strings.Count(string(logs), `"OriginContentSize":`+strconv.Itoa(bodySize)+`,`))
		})
	}
}

func TestHandler_trailers(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, _ *http.Request) {
		rw.Header().Set("Trailer", "X-Announced, X-Unset")
		_, _ = rw.Write([]byte("body"))
		_ = http.NewResponseController(rw).Flush()
		rw.Header().Set("X-Announced", "one")
		rw.Header().Set(http.TrailerPrefix+"X-Unannounced", "two")
	}))
	t.Cleanup(server.Close)

	target, err := url.Parse(server.URL)
	require.NoError(t, err)

	for name, proxy := range newProxies(t, target) {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			picker := &fakePicker{endpoint: target.Host, served: make(chan string, 1)}

			handler, err := New(t.Context(), dynamic.EndpointPicker{Address: startPicker(t, picker)}, UnverifiedTLSConfig, map[string]http.Handler{target.Host: proxy}, fallback)
			require.NoError(t, err)

			front := httptest.NewServer(handler)
			t.Cleanup(front.Close)

			resp, err := http.Get(front.URL)
			require.NoError(t, err)
			defer resp.Body.Close()

			body, err := io.ReadAll(resp.Body)
			require.NoError(t, err)
			assert.Equal(t, "BODY", string(body))
			assert.Equal(t, http.Header{"X-Announced": {"one"}, "X-Unset": nil, "X-Unannounced": {"two"}}, resp.Trailer)
		})
	}
}

func TestHandler_headersBeforeBody(t *testing.T) {
	picker := &fakePicker{endpoint: "10.0.0.1:8000", served: make(chan string, 1)}
	headersReceived := make(chan struct{})

	servers := map[string]http.Handler{"10.0.0.1:8000": http.HandlerFunc(func(rw http.ResponseWriter, req *http.Request) {
		rw.WriteHeader(http.StatusOK)

		select {
		case <-headersReceived:
		case <-req.Context().Done():
		}
		_, _ = rw.Write([]byte("body"))
	})}

	handler, err := New(t.Context(), dynamic.EndpointPicker{Address: startPicker(t, picker)}, UnverifiedTLSConfig, servers, fallback)
	require.NoError(t, err)

	front := httptest.NewServer(handler)
	t.Cleanup(front.Close)

	client := http.Client{Timeout: 5 * time.Second}
	resp, err := client.Get(front.URL)
	require.NoError(t, err)
	defer resp.Body.Close()

	close(headersReceived)

	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	assert.Equal(t, "BODY", string(body))
}

// The headers are flushed before the body, which must not send a response that a middleware in front of the pool replaces.
func TestHandler_responseReplacedInFrontOfPool(t *testing.T) {
	testCases := []struct {
		desc string
		wrap func(t *testing.T, pool http.Handler) http.Handler
	}{
		{
			desc: "retry on the status code",
			wrap: func(t *testing.T, pool http.Handler) http.Handler {
				t.Helper()

				handler, err := retry.New(t.Context(), pool, dynamic.Retry{Attempts: 2, Status: []string{"503"}}, noopListener{}, "retry")
				require.NoError(t, err)
				return handler
			},
		},
		{
			desc: "failover on the status code",
			wrap: func(t *testing.T, pool http.Handler) http.Handler {
				t.Helper()

				handler, err := failover.New(t.Context(), &dynamic.Failover{Errors: &dynamic.FailoverError{Status: []string{"503"}}})
				require.NoError(t, err)
				handler.SetHandler(pool)
				handler.SetHandlerStatus(t.Context(), true)
				handler.SetFallbackHandler(pool)
				handler.SetFallbackHandlerStatus(t.Context(), true)
				return handler
			},
		},
	}

	for _, test := range testCases {
		t.Run(test.desc, func(t *testing.T) {
			t.Parallel()

			var calls atomic.Int32
			servers := map[string]http.Handler{"10.0.0.1:8000": http.HandlerFunc(func(rw http.ResponseWriter, _ *http.Request) {
				if calls.Add(1) == 1 {
					rw.WriteHeader(http.StatusServiceUnavailable)
					_, _ = rw.Write([]byte("overloaded"))
					return
				}
				_, _ = rw.Write([]byte("answer"))
			})}

			picker := &fakePicker{endpoint: "10.0.0.1:8000", served: make(chan string, 2)}
			handler, err := New(t.Context(), dynamic.EndpointPicker{Address: startPicker(t, picker)}, UnverifiedTLSConfig, servers, fallback)
			require.NoError(t, err)

			front := httptest.NewServer(test.wrap(t, handler))
			t.Cleanup(front.Close)

			resp, err := http.Get(front.URL)
			require.NoError(t, err)
			defer resp.Body.Close()

			body, err := io.ReadAll(resp.Body)
			require.NoError(t, err)
			assert.Equal(t, http.StatusOK, resp.StatusCode)
			assert.Equal(t, "ANSWER", string(body))
			assert.Equal(t, int32(2), calls.Load())
		})
	}
}

func TestHandler_pickerChangesResponseBodyLength(t *testing.T) {
	picker := &fakePicker{endpoint: "10.0.0.1:8000", served: make(chan string, 1), suffix: "-rewritten"}

	servers := map[string]http.Handler{"10.0.0.1:8000": http.HandlerFunc(func(rw http.ResponseWriter, _ *http.Request) {
		rw.Header().Set("Content-Length", strconv.Itoa(len("body")))
		_, _ = rw.Write([]byte("body"))
	})}

	handler, err := New(t.Context(), dynamic.EndpointPicker{Address: startPicker(t, picker)}, UnverifiedTLSConfig, servers, fallback)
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

	handler, err := New(t.Context(), dynamic.EndpointPicker{Address: startPicker(t, picker)}, UnverifiedTLSConfig, servers, fallback)
	require.NoError(t, err)

	rw := &slowWriter{ResponseRecorder: httptest.NewRecorder()}
	assert.Panics(t, func() {
		defer rw.returned.Store(true)
		handler.ServeHTTP(rw, httptest.NewRequest(http.MethodPost, "/", strings.NewReader(`{}`)))
	})

	time.Sleep(200 * time.Millisecond)
	assert.Zero(t, rw.late.Load())
}

// pickerFunc is an endpoint picker with a behavior specific to a test.
type pickerFunc struct {
	extprocv3.UnimplementedExternalProcessorServer

	process func(srv extprocv3.ExternalProcessor_ProcessServer) error
}

func (p *pickerFunc) Process(srv extprocv3.ExternalProcessor_ProcessServer) error {
	return p.process(srv)
}

func immediateResponse(code typev3.StatusCode, body string) *extprocv3.ProcessingResponse {
	return &extprocv3.ProcessingResponse{Response: &extprocv3.ProcessingResponse_ImmediateResponse{
		ImmediateResponse: &extprocv3.ImmediateResponse{Status: &typev3.HttpStatus{Code: code}, Body: []byte(body)},
	}}
}

func TestHandler_streamsBehindMiddlewares(t *testing.T) {
	picker := &fakePicker{endpoint: "10.0.0.1:8000", served: make(chan string, 1)}
	firstReceived := make(chan struct{})

	servers := map[string]http.Handler{"10.0.0.1:8000": http.HandlerFunc(func(rw http.ResponseWriter, req *http.Request) {
		_, _ = rw.Write([]byte("first\n"))
		_ = http.NewResponseController(rw).Flush()

		select {
		case <-firstReceived:
		case <-req.Context().Done():
		}
		_, _ = rw.Write([]byte("last\n"))
	})}

	handler, err := New(t.Context(), dynamic.EndpointPicker{Address: startPicker(t, picker)}, UnverifiedTLSConfig, servers, fallback)
	require.NoError(t, err)

	// The writer of the capture middleware, used by the access logs and the metrics, does not implement http.Flusher.
	captured, err := capture.Wrap(handler)
	require.NoError(t, err)

	server := httptest.NewServer(captured)
	t.Cleanup(server.Close)

	client := http.Client{Timeout: 5 * time.Second}
	resp, err := client.Post(server.URL, "application/json", strings.NewReader(`{}`))
	require.NoError(t, err)
	defer resp.Body.Close()

	reader := bufio.NewReader(resp.Body)
	line, err := reader.ReadString('\n')
	require.NoError(t, err)
	assert.Equal(t, "FIRST\n", line)

	close(firstReceived)

	rest, err := io.ReadAll(reader)
	require.NoError(t, err)
	assert.Equal(t, "LAST\n", string(rest))
}

type noopListener struct{}

func (noopListener) Retried(*http.Request, int) {}

func TestHandler_retryKeepsBody(t *testing.T) {
	bodies := make(chan string, 1)
	live := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, req *http.Request) {
		body, _ := io.ReadAll(req.Body)
		bodies <- string(body)
	}))
	t.Cleanup(live.Close)

	dead := httptest.NewServer(http.NotFoundHandler())
	dead.Close()

	servers := map[string]http.Handler{}
	var endpoints []string
	for _, rawURL := range []string{dead.URL, live.URL} {
		target, err := url.Parse(rawURL)
		require.NoError(t, err)

		endpoints = append(endpoints, target.Host)
		servers[target.Host] = retry.WrapHandler(httputil.NewSingleHostReverseProxy(target))
	}

	var attempts atomic.Int32
	address := startPicker(t, &pickerFunc{process: func(srv extprocv3.ExternalProcessor_ProcessServer) error {
		endpoint := endpoints[attempts.Add(1)-1]
		return (&fakePicker{endpoint: endpoint, served: make(chan string, 1)}).Process(srv)
	}})

	handler, err := New(t.Context(), dynamic.EndpointPicker{Address: address}, UnverifiedTLSConfig, servers, fallback)
	require.NoError(t, err)

	retryHandler, err := retry.New(t.Context(), handler, dynamic.Retry{Attempts: 2}, noopListener{}, "retry")
	require.NoError(t, err)

	rec := httptest.NewRecorder()
	retryHandler.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/", strings.NewReader(`{"model":"model-a"}`)))

	assert.Equal(t, http.StatusOK, rec.Code)
	assert.JSONEq(t, `{"model":"model-b"}`, <-bodies)
}

func TestHandler_nextPickedEndpoint(t *testing.T) {
	var liveCalls atomic.Int32
	live := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, req *http.Request) {
		liveCalls.Add(1)
		body, _ := io.ReadAll(req.Body)
		_, _ = rw.Write(body)
	}))
	t.Cleanup(live.Close)

	failing := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, _ *http.Request) {
		rw.WriteHeader(http.StatusInternalServerError)
	}))
	t.Cleanup(failing.Close)

	dead := httptest.NewServer(http.NotFoundHandler())
	dead.Close()

	host := func(server *httptest.Server) string { return strings.TrimPrefix(server.URL, "http://") }

	servers := map[string]http.Handler{}
	for _, server := range []*httptest.Server{live, failing, dead} {
		target, err := url.Parse(server.URL)
		require.NoError(t, err)
		servers[target.Host] = retry.WrapHandler(httputil.NewSingleHostReverseProxy(target))
	}

	testCases := []struct {
		desc              string
		picked            []string
		expectedStatus    int
		expectedBody      string
		expectedServed    string
		expectedLiveCalls int32
	}{
		{
			desc:              "unreachable endpoint",
			picked:            []string{host(dead), host(live)},
			expectedStatus:    http.StatusOK,
			expectedBody:      `{"MODEL":"MODEL-B"}`,
			expectedServed:    host(live),
			expectedLiveCalls: 1,
		},
		{
			desc:           "an endpoint that received the request is not replaced",
			picked:         []string{host(failing), host(live)},
			expectedStatus: http.StatusInternalServerError,
			expectedServed: host(failing),
		},
		{
			desc:           "every endpoint is unreachable",
			picked:         []string{host(dead), host(dead)},
			expectedStatus: http.StatusBadGateway,
			expectedServed: host(dead),
		},
	}

	for _, test := range testCases {
		t.Run(test.desc, func(t *testing.T) {
			liveCalls.Store(0)
			picker := &fakePicker{endpoint: strings.Join(test.picked, ","), served: make(chan string, 2)}

			handler, err := New(t.Context(), dynamic.EndpointPicker{Address: startPicker(t, picker)}, UnverifiedTLSConfig, servers, fallback)
			require.NoError(t, err)

			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/", strings.NewReader(`{"model":"model-a"}`)))

			assert.Equal(t, test.expectedStatus, rec.Code)
			assert.Equal(t, test.expectedBody, rec.Body.String())
			assert.Equal(t, test.expectedServed, <-picker.served)
			assert.Empty(t, picker.served)
			assert.Equal(t, test.expectedLiveCalls, liveCalls.Load())
		})
	}
}

func TestHandler_pickerAnswersBeforeEndOfBody(t *testing.T) {
	testCases := []struct {
		desc           string
		process        func(srv extprocv3.ExternalProcessor_ProcessServer) error
		expectedStatus int
	}{
		{
			desc: "rejection on the request headers",
			process: func(srv extprocv3.ExternalProcessor_ProcessServer) error {
				if _, err := srv.Recv(); err != nil {
					return err
				}
				return srv.Send(immediateResponse(typev3.StatusCode_TooManyRequests, "shed"))
			},
			expectedStatus: http.StatusTooManyRequests,
		},
		{
			desc: "request body echoed as it arrives",
			process: func(srv extprocv3.ExternalProcessor_ProcessServer) error {
				for {
					req, err := srv.Recv()
					if err != nil {
						return err
					}

					switch v := req.GetRequest().(type) {
					case *extprocv3.ProcessingRequest_RequestHeaders:
						err = srv.Send((&fakePicker{endpoint: "10.0.0.1:8000"}).headersResponse())
					case *extprocv3.ProcessingRequest_RequestBody:
						err = srv.Send(streamedBody(v.RequestBody.GetBody(), v.RequestBody.GetEndOfStream(), false))
					case *extprocv3.ProcessingRequest_ResponseHeaders:
						return status.Error(codes.Unavailable, "end of the test")
					}
					if err != nil {
						return err
					}
				}
			},
			expectedStatus: http.StatusOK,
		},
	}

	for _, test := range testCases {
		t.Run(test.desc, func(t *testing.T) {
			t.Parallel()

			body := strings.Repeat("a", 4<<20)
			var received int
			servers := map[string]http.Handler{"10.0.0.1:8000": http.HandlerFunc(func(_ http.ResponseWriter, req *http.Request) {
				content, _ := io.ReadAll(req.Body)
				received = len(content)
			})}

			handler, err := New(t.Context(), dynamic.EndpointPicker{Address: startPicker(t, &pickerFunc{process: test.process})}, UnverifiedTLSConfig, servers, fallback)
			require.NoError(t, err)

			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()

			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, httptest.NewRequestWithContext(ctx, http.MethodPost, "/", strings.NewReader(body)))

			assert.Equal(t, test.expectedStatus, rec.Code)
			if test.expectedStatus == http.StatusOK {
				assert.Equal(t, len(body), received)
			}
		})
	}
}

func TestHandler_requestBodySize(t *testing.T) {
	testCases := []struct {
		desc string
		size int
	}{
		{desc: "several chunks", size: 3*maxChunkSize + 1},
		{desc: "large body", size: 20 << 20},
	}

	for _, test := range testCases {
		t.Run(test.desc, func(t *testing.T) {
			t.Parallel()

			var received int
			servers := map[string]http.Handler{"10.0.0.1:8000": http.HandlerFunc(func(_ http.ResponseWriter, req *http.Request) {
				content, _ := io.ReadAll(req.Body)
				received = len(content)
			})}

			// The picker leaves the body as is: this server limits the size of its own messages, not of the body.
			address := startPicker(t, &pickerFunc{process: func(srv extprocv3.ExternalProcessor_ProcessServer) error {
				for {
					req, err := srv.Recv()
					if err != nil {
						return err
					}
					if req.GetRequestBody().GetEndOfStream() {
						break
					}
				}

				if err := srv.Send((&fakePicker{endpoint: "10.0.0.1:8000"}).headersResponse()); err != nil {
					return err
				}
				return srv.Send(&extprocv3.ProcessingResponse{Response: &extprocv3.ProcessingResponse_RequestBody{RequestBody: &extprocv3.BodyResponse{}}})
			}})

			handler, err := New(t.Context(), dynamic.EndpointPicker{Address: address}, UnverifiedTLSConfig, servers, fallback)
			require.NoError(t, err)

			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/", strings.NewReader(strings.Repeat("a", test.size))))

			assert.Equal(t, http.StatusOK, rec.Code)
			assert.Equal(t, test.size, received)
		})
	}
}

func TestHandler_clientCannotChooseEndpoint(t *testing.T) {
	picker := &fakePicker{endpoint: "10.0.0.1:8000", viaMetadata: true, served: make(chan string, 1)}

	handler, err := New(t.Context(), dynamic.EndpointPicker{Address: startPicker(t, picker)}, UnverifiedTLSConfig, poolServers(), fallback)
	require.NoError(t, err)

	req := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(`{}`))
	req.Header.Set(destinationEndpointHeader, "10.0.0.2:8000")
	handler.ServeHTTP(httptest.NewRecorder(), req)

	assert.Equal(t, "10.0.0.1:8000", <-picker.served)
}

// Without the pool, the client sees that the body is shorter than the announced length, which the pool removes.
func TestHandler_modelServerFailsDuringResponseBody(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, req *http.Request) {
		rw.Header().Set("Content-Length", "12")
		if req.URL.Path == "/not-modified" {
			rw.WriteHeader(http.StatusNotModified)
			return
		}
		if req.Method == http.MethodHead {
			return
		}
		_, _ = rw.Write([]byte("model "))
		_ = http.NewResponseController(rw).Flush()
		panic(http.ErrAbortHandler)
	}))
	t.Cleanup(server.Close)

	target, err := url.Parse(server.URL)
	require.NoError(t, err)

	testCases := []struct {
		desc         string
		method       string
		path         string
		requireError require.ErrorAssertionFunc
	}{
		{desc: "truncated body", method: http.MethodGet, path: "/", requireError: require.Error},
		{desc: "HEAD request", method: http.MethodHead, path: "/", requireError: require.NoError},
		{desc: "304 response", method: http.MethodGet, path: "/not-modified", requireError: require.NoError},
	}

	for _, test := range testCases {
		for name, proxy := range newProxies(t, target) {
			t.Run(test.desc+" with the "+name, func(t *testing.T) {
				t.Parallel()

				picker := &fakePicker{endpoint: target.Host, served: make(chan string, 1)}
				handler, err := New(t.Context(), dynamic.EndpointPicker{Address: startPicker(t, picker)}, UnverifiedTLSConfig, map[string]http.Handler{target.Host: proxy}, fallback)
				require.NoError(t, err)

				front := httptest.NewServer(handler)
				t.Cleanup(front.Close)

				req, err := http.NewRequestWithContext(t.Context(), test.method, front.URL+test.path, http.NoBody)
				require.NoError(t, err)

				resp, err := http.DefaultClient.Do(req)
				require.NoError(t, err)
				defer resp.Body.Close()

				_, err = io.ReadAll(resp.Body)
				test.requireError(t, err)
			})
		}
	}
}

func TestWriteImmediateResponse_statusCode(t *testing.T) {
	testCases := []struct {
		desc     string
		code     typev3.StatusCode
		expected int
	}{
		{desc: "no code", expected: http.StatusOK},
		{desc: "valid code", code: typev3.StatusCode_TooManyRequests, expected: http.StatusTooManyRequests},
		{desc: "informational code", code: typev3.StatusCode_Continue, expected: http.StatusInternalServerError},
		{desc: "invalid code", code: 42, expected: http.StatusInternalServerError},
		{desc: "code above the range", code: 1000, expected: http.StatusInternalServerError},
	}

	for _, test := range testCases {
		t.Run(test.desc, func(t *testing.T) {
			t.Parallel()

			rec := httptest.NewRecorder()
			writeImmediateResponse(rec, immediateResponse(test.code, "rejected").GetImmediateResponse())

			assert.Equal(t, test.expected, rec.Code)
			assert.Equal(t, "rejected", rec.Body.String())
		})
	}
}

func TestHandler_pickerOnResponseHeaders(t *testing.T) {
	testCases := []struct {
		desc            string
		onHeaders       func(srv extprocv3.ExternalProcessor_ProcessServer) error
		expectedStatus  int
		expectedHeaders http.Header
		expectedBody    string
		expectedLog     string
	}{
		{
			desc: "immediate response replaces the response of the model server",
			onHeaders: func(srv extprocv3.ExternalProcessor_ProcessServer) error {
				return srv.Send(immediateResponse(typev3.StatusCode_ServiceUnavailable, "rejected"))
			},
			expectedStatus:  http.StatusServiceUnavailable,
			expectedHeaders: http.Header{"X-Model-Server": {"server-1"}},
			expectedBody:    "rejected",
		},
		{
			desc: "failure lets the response of the model server through",
			onHeaders: func(extprocv3.ExternalProcessor_ProcessServer) error {
				return status.Error(codes.Unavailable, "picker restarted")
			},
			expectedStatus: http.StatusCreated,
			expectedHeaders: http.Header{
				"Content-Length": {"12"},
				"Content-Type":   {"application/json"},
				"X-Model-Server": {"server-1"},
			},
			expectedBody: "model answer",
			expectedLog:  "Endpoint picker failed during the response, bypassing it",
		},
	}

	for _, test := range testCases {
		t.Run(test.desc, func(t *testing.T) {
			t.Parallel()

			address := startPicker(t, &pickerFunc{process: func(srv extprocv3.ExternalProcessor_ProcessServer) error {
				for {
					req, err := srv.Recv()
					if err != nil {
						return err
					}

					switch req.GetRequest().(type) {
					case *extprocv3.ProcessingRequest_RequestHeaders:
						if err := srv.Send((&fakePicker{endpoint: "10.0.0.1:8000"}).headersResponse()); err != nil {
							return err
						}
					case *extprocv3.ProcessingRequest_ResponseHeaders:
						return test.onHeaders(srv)
					}
				}
			}})

			servers := map[string]http.Handler{"10.0.0.1:8000": http.HandlerFunc(func(rw http.ResponseWriter, _ *http.Request) {
				rw.Header().Set("Content-Length", "12")
				rw.Header().Set("Content-Type", "application/json")
				rw.Header().Set("X-Model-Server", "server-1")
				rw.WriteHeader(http.StatusCreated)
				_, _ = rw.Write([]byte("model "))
				_ = http.NewResponseController(rw).Flush()
				_, _ = rw.Write([]byte("answer"))
			})}

			handler, err := New(t.Context(), dynamic.EndpointPicker{Address: address}, UnverifiedTLSConfig, servers, fallback)
			require.NoError(t, err)

			var logs bytes.Buffer
			logger := zerolog.New(&logs)

			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, httptest.NewRequestWithContext(logger.WithContext(t.Context()), http.MethodGet, "/", http.NoBody))

			assert.Equal(t, test.expectedStatus, rec.Code)
			assert.Equal(t, test.expectedHeaders, rec.Header())
			assert.Equal(t, test.expectedBody, rec.Body.String())
			assert.Contains(t, logs.String(), test.expectedLog)
		})
	}
}

func TestHandler_hijackedConnection(t *testing.T) {
	picker := &fakePicker{endpoint: "10.0.0.1:8000", served: make(chan string, 1)}

	servers := map[string]http.Handler{"10.0.0.1:8000": http.HandlerFunc(func(rw http.ResponseWriter, _ *http.Request) {
		conn, brw, err := http.NewResponseController(rw).Hijack()
		if err != nil {
			return
		}
		defer conn.Close()

		_, _ = brw.WriteString("HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: test\r\n\r\n")
		_ = brw.Flush()
	})}

	handler, err := New(t.Context(), dynamic.EndpointPicker{Address: startPicker(t, picker)}, UnverifiedTLSConfig, servers, fallback)
	require.NoError(t, err)

	done := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, req *http.Request) {
		defer close(done)
		handler.ServeHTTP(rw, req)
	}))
	t.Cleanup(server.Close)

	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, server.URL, http.NoBody)
	require.NoError(t, err)
	req.Header.Set("Connection", "Upgrade")
	req.Header.Set("Upgrade", "test")

	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	assert.Equal(t, http.StatusSwitchingProtocols, resp.StatusCode)

	<-done
	assert.Empty(t, picker.served)
}

func TestApplyHeaderMutation(t *testing.T) {
	option := func(key, value string) *corev3.HeaderValueOption {
		return &corev3.HeaderValueOption{Header: &corev3.HeaderValue{Key: key, RawValue: []byte(value)}}
	}
	withAction := func(option *corev3.HeaderValueOption, action corev3.HeaderValueOption_HeaderAppendAction) *corev3.HeaderValueOption {
		option.AppendAction = action
		return option
	}

	testCases := []struct {
		desc     string
		mutation *extprocv3.HeaderMutation
		expected http.Header
	}{
		{
			desc:     "no mutation",
			expected: http.Header{"X-Present": {"old"}},
		},
		{
			desc:     "overwrite by default",
			mutation: &extprocv3.HeaderMutation{SetHeaders: []*corev3.HeaderValueOption{option("x-present", "new")}},
			expected: http.Header{"X-Present": {"new"}},
		},
		{
			desc: "deprecated append field",
			mutation: &extprocv3.HeaderMutation{SetHeaders: []*corev3.HeaderValueOption{
				{Header: &corev3.HeaderValue{Key: "x-present", Value: "new"}, Append: wrapperspb.Bool(true)},
			}},
			expected: http.Header{"X-Present": {"old", "new"}},
		},
		{
			desc: "add if absent",
			mutation: &extprocv3.HeaderMutation{SetHeaders: []*corev3.HeaderValueOption{
				withAction(option("x-present", "new"), corev3.HeaderValueOption_ADD_IF_ABSENT),
				withAction(option("x-absent", "new"), corev3.HeaderValueOption_ADD_IF_ABSENT),
			}},
			expected: http.Header{"X-Present": {"old"}, "X-Absent": {"new"}},
		},
		{
			desc: "overwrite if exists",
			mutation: &extprocv3.HeaderMutation{SetHeaders: []*corev3.HeaderValueOption{
				withAction(option("x-present", "new"), corev3.HeaderValueOption_OVERWRITE_IF_EXISTS),
				withAction(option("x-absent", "new"), corev3.HeaderValueOption_OVERWRITE_IF_EXISTS),
			}},
			expected: http.Header{"X-Present": {"new"}},
		},
		{
			desc: "remove, and ignore the pseudo-headers",
			mutation: &extprocv3.HeaderMutation{
				RemoveHeaders: []string{"x-present", ":path"},
				SetHeaders:    []*corev3.HeaderValueOption{option(":status", "200")},
			},
			expected: http.Header{},
		},
	}

	for _, test := range testCases {
		t.Run(test.desc, func(t *testing.T) {
			t.Parallel()

			header := http.Header{"X-Present": {"old"}}
			applyHeaderMutation(header, test.mutation)

			assert.Equal(t, test.expected, header)
		})
	}
}
