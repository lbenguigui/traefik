package inferencepool

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	extprocv3 "github.com/envoyproxy/go-control-plane/envoy/service/ext_proc/v3"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/traefik/traefik/v3/pkg/config/dynamic"
	"github.com/traefik/traefik/v3/pkg/middlewares/retry"
	"github.com/traefik/traefik/v3/pkg/proxy/httputil"
)

func TestHandler_requestEndsBeforeEndpointIsReached(t *testing.T) {
	testCases := []struct {
		desc           string
		newContext     func(ctx context.Context) (context.Context, context.CancelFunc)
		expectedStatus int
	}{
		{
			desc: "deadline",
			newContext: func(ctx context.Context) (context.Context, context.CancelFunc) {
				return context.WithTimeout(ctx, 200*time.Millisecond)
			},
			expectedStatus: http.StatusGatewayTimeout,
		},
		{
			desc: "client gone",
			newContext: func(ctx context.Context) (context.Context, context.CancelFunc) {
				ctx, cancel := context.WithCancel(ctx)
				time.AfterFunc(200*time.Millisecond, cancel)
				return ctx, cancel
			},
			expectedStatus: httputil.StatusClientClosedRequest,
		},
	}

	for _, test := range testCases {
		t.Run(test.desc, func(t *testing.T) {
			t.Parallel()

			// What the proxy does when the request ends while it dials.
			unreachable := retry.WrapHandler(http.HandlerFunc(func(rw http.ResponseWriter, req *http.Request) {
				<-req.Context().Done()
				httputil.ErrorHandler(rw, req, req.Context().Err())
			}))
			servers := map[string]http.Handler{"10.0.0.1:8000": unreachable, "10.0.0.2:8000": unreachable}

			picker := &fakePicker{endpoint: "10.0.0.1:8000,10.0.0.2:8000", served: make(chan string, 1)}
			handler, err := New(t.Context(), dynamic.EndpointPicker{Address: startPicker(t, picker)}, UnverifiedTLSConfig, servers, fallback)
			require.NoError(t, err)

			ctx, cancel := test.newContext(t.Context())
			defer cancel()

			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, httptest.NewRequestWithContext(ctx, http.MethodPost, "/", strings.NewReader(`{}`)))

			assert.Equal(t, test.expectedStatus, rec.Code)
		})
	}
}

func TestHandler_clientGoneDuringResponse(t *testing.T) {
	testCases := []struct {
		desc        string
		serve       func(rw http.ResponseWriter, clientLeaves func())
		expectedLog string
	}{
		{
			desc: "before the headers",
			serve: func(rw http.ResponseWriter, clientLeaves func()) {
				clientLeaves()
				rw.WriteHeader(http.StatusOK)
			},
			expectedLog: "Endpoint picker failed during the response, bypassing it",
		},
		{
			desc: "during the body",
			serve: func(rw http.ResponseWriter, clientLeaves func()) {
				_, err := rw.Write([]byte("chunk"))
				clientLeaves()
				for err == nil {
					_, err = rw.Write([]byte("chunk"))
				}
			},
			expectedLog: "Endpoint picker failed during the response body, aborting the response",
		},
		{
			desc: "at the end of the body",
			serve: func(rw http.ResponseWriter, clientLeaves func()) {
				_, _ = rw.Write([]byte("chunk"))
				clientLeaves()
			},
			expectedLog: "Endpoint picker stopped before the end of the response body, aborting the response",
		},
	}

	for _, test := range testCases {
		t.Run(test.desc, func(t *testing.T) {
			t.Parallel()

			// This picker never echoes the response body, which would otherwise race with the client.
			address := startPicker(t, &pickerFunc{process: func(srv extprocv3.ExternalProcessor_ProcessServer) error {
				for {
					req, err := srv.Recv()
					if err != nil {
						return err
					}

					switch req.GetRequest().(type) {
					case *extprocv3.ProcessingRequest_RequestHeaders:
						err = srv.Send((&fakePicker{endpoint: "10.0.0.1:8000"}).headersResponse())
					case *extprocv3.ProcessingRequest_ResponseHeaders:
						err = srv.Send(&extprocv3.ProcessingResponse{Response: &extprocv3.ProcessingResponse_ResponseHeaders{ResponseHeaders: &extprocv3.HeadersResponse{}}})
					}
					if err != nil {
						return err
					}
				}
			}})

			var logs bytes.Buffer
			ctx, cancel := context.WithCancel(zerolog.New(&logs).WithContext(t.Context()))
			defer cancel()

			servers := map[string]http.Handler{"10.0.0.1:8000": http.HandlerFunc(func(rw http.ResponseWriter, _ *http.Request) {
				test.serve(rw, cancel)
			})}

			handler, err := New(t.Context(), dynamic.EndpointPicker{Address: address}, UnverifiedTLSConfig, servers, fallback)
			require.NoError(t, err)

			func() {
				defer func() { _ = recover() }()
				handler.ServeHTTP(httptest.NewRecorder(), httptest.NewRequestWithContext(ctx, http.MethodGet, "/", http.NoBody))
			}()

			assert.Contains(t, logs.String(), test.expectedLog)
			assert.NotContains(t, logs.String(), `"level":"warn"`)
		})
	}
}

// failingWriter is the writer of a client that can no longer be written to, while its request is not canceled.
type failingWriter struct {
	*httptest.ResponseRecorder
}

func (failingWriter) Write([]byte) (int, error) {
	return 0, errors.New("write failed")
}

func TestHandler_clientWriteFails(t *testing.T) {
	testCases := []struct {
		desc   string
		chunks int
	}{
		{desc: "response sent before the failure", chunks: 1},
		// More than what gRPC buffers when neither side reads.
		{desc: "large response", chunks: 20 << 20 / maxChunkSize},
	}

	for _, test := range testCases {
		t.Run(test.desc, func(t *testing.T) {
			t.Parallel()

			servers := map[string]http.Handler{"10.0.0.1:8000": http.HandlerFunc(func(rw http.ResponseWriter, _ *http.Request) {
				for range test.chunks {
					if _, err := rw.Write(make([]byte, maxChunkSize)); err != nil {
						return
					}
				}
			})}

			picker := &fakePicker{endpoint: "10.0.0.1:8000", served: make(chan string, 1)}
			handler, err := New(t.Context(), dynamic.EndpointPicker{Address: startPicker(t, picker)}, UnverifiedTLSConfig, servers, fallback)
			require.NoError(t, err)

			var logs bytes.Buffer
			ctx := zerolog.New(&logs).WithContext(t.Context())

			recovered := make(chan any, 1)
			go func() {
				defer func() { recovered <- recover() }()
				handler.ServeHTTP(failingWriter{httptest.NewRecorder()}, httptest.NewRequestWithContext(ctx, http.MethodGet, "/", http.NoBody))
			}()

			select {
			case value := <-recovered:
				assert.Equal(t, http.ErrAbortHandler, value)
				assert.NotContains(t, logs.String(), `"level":"warn"`)
			case <-time.After(10 * time.Second):
				t.Fatal("the handler is blocked")
			}
		})
	}
}

func TestHandler_pickerDropsResponseChunk(t *testing.T) {
	testCases := []struct {
		desc         string
		unmodified   func(chunk int) bool
		expectedBody string
	}{
		{desc: "every chunk", unmodified: func(int) bool { return true }},
		{desc: "chunk after a mutated one", unmodified: func(chunk int) bool { return chunk == 2 }, expectedBody: "AAA"},
		{desc: "end of the body", unmodified: func(chunk int) bool { return chunk == 4 }, expectedBody: "AAABBBCCC"},
	}

	for _, test := range testCases {
		t.Run(test.desc, func(t *testing.T) {
			t.Parallel()

			address := startPicker(t, &fakePicker{endpoint: "10.0.0.1:8000", served: make(chan string, 1), unmodified: test.unmodified})

			servers := map[string]http.Handler{"10.0.0.1:8000": http.HandlerFunc(func(rw http.ResponseWriter, _ *http.Request) {
				for _, chunk := range []string{"aaa", "bbb", "ccc"} {
					_, _ = rw.Write([]byte(chunk))
				}
			})}

			handler, err := New(t.Context(), dynamic.EndpointPicker{Address: address}, UnverifiedTLSConfig, servers, fallback)
			require.NoError(t, err)

			var logs bytes.Buffer
			ctx := zerolog.New(zerolog.SyncWriter(&logs)).WithContext(t.Context())
			rec := httptest.NewRecorder()

			// A body without the dropped chunk must not reach the client as a complete response.
			assert.PanicsWithValue(t, http.ErrAbortHandler, func() {
				handler.ServeHTTP(rec, httptest.NewRequestWithContext(ctx, http.MethodPost, "/", strings.NewReader(`{}`)))
			})

			assert.Equal(t, test.expectedBody, rec.Body.String())
			assert.Equal(t, 1, strings.Count(logs.String(), `"level":"warn"`))
			assert.Contains(t, logs.String(), "did not send back a chunk of the response body")
		})
	}
}
