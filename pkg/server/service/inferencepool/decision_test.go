package inferencepool

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/traefik/traefik/v3/pkg/config/dynamic"
	"github.com/traefik/traefik/v3/pkg/proxy/httputil"
)

func TestHandler_logsDecision(t *testing.T) {
	const message = "picked by the endpoint picker"

	testCases := []struct {
		desc         string
		address      string
		endpoint     string
		expectedLogs []string
		logged       bool
	}{
		{
			desc:         "picked server",
			endpoint:     "10.9.9.9:8000,10.0.0.2:8000,10.0.0.1:8000",
			expectedLogs: []string{`{"level":"info","endpoints":["10.9.9.9:8000","10.0.0.2:8000","10.0.0.1:8000"],"server":"10.0.0.2:8000","message":"Forwarding`},
			logged:       true,
		},
		{
			desc:         "server chosen without the picker in FailOpen mode",
			address:      "127.0.0.1:1",
			expectedLogs: []string{`"level":"warn"`, "falling back to the pool load-balancer"},
		},
	}

	for _, test := range testCases {
		t.Run(test.desc, func(t *testing.T) {
			t.Parallel()

			address := test.address
			if address == "" {
				address = startPicker(t, &fakePicker{endpoint: test.endpoint, served: make(chan string, 1)})
			}

			handler, err := New(t.Context(), dynamic.EndpointPicker{Address: address, FailureMode: dynamic.EndpointPickerFailOpen}, UnverifiedTLSConfig, poolServers(), fallback)
			require.NoError(t, err)

			var logs bytes.Buffer
			ctx := zerolog.New(&logs).WithContext(t.Context())
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, httptest.NewRequestWithContext(ctx, http.MethodPost, "/", strings.NewReader(`{}`)))

			assert.Equal(t, http.StatusOK, rec.Code)
			for _, expected := range test.expectedLogs {
				assert.Contains(t, logs.String(), expected)
			}
			assert.Equal(t, test.logged, strings.Contains(logs.String(), message))
		})
	}
}

func TestHandler_requestEndsDuringPick(t *testing.T) {
	testCases := []struct {
		desc           string
		failureMode    string
		timedOut       bool
		expectedStatus int
	}{
		{desc: "client gone in FailClose mode", expectedStatus: httputil.StatusClientClosedRequest},
		{desc: "client gone in FailOpen mode", failureMode: dynamic.EndpointPickerFailOpen, expectedStatus: httputil.StatusClientClosedRequest},
		{desc: "request deadline in FailClose mode", timedOut: true, expectedStatus: http.StatusGatewayTimeout},
		{desc: "request deadline in FailOpen mode", failureMode: dynamic.EndpointPickerFailOpen, timedOut: true, expectedStatus: http.StatusGatewayTimeout},
	}

	for _, test := range testCases {
		t.Run(test.desc, func(t *testing.T) {
			t.Parallel()

			address := startPicker(t, &fakePicker{silent: true, served: make(chan string, 1)})
			handler, err := New(t.Context(), dynamic.EndpointPicker{Address: address, FailureMode: test.failureMode}, UnverifiedTLSConfig, poolServers(), fallback)
			require.NoError(t, err)

			ctx, cancel := context.WithCancel(t.Context())
			if test.timedOut {
				ctx, cancel = context.WithTimeout(t.Context(), 100*time.Millisecond)
			} else {
				time.AfterFunc(100*time.Millisecond, cancel)
			}
			defer cancel()

			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, httptest.NewRequestWithContext(ctx, http.MethodPost, "/", strings.NewReader(`{}`)))

			assert.Equal(t, test.expectedStatus, rec.Code)
		})
	}
}
