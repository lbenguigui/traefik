// Package inferencepool routes requests to the model server that an endpoint picker chooses,
// following the Gateway API Inference Extension endpoint picker protocol.
package inferencepool

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	corev3 "github.com/envoyproxy/go-control-plane/envoy/config/core/v3"
	extprocfilterv3 "github.com/envoyproxy/go-control-plane/envoy/extensions/filters/http/ext_proc/v3"
	extprocv3 "github.com/envoyproxy/go-control-plane/envoy/service/ext_proc/v3"
	"github.com/rs/zerolog/log"
	"github.com/traefik/traefik/v3/pkg/config/dynamic"
	"github.com/traefik/traefik/v3/pkg/middlewares/capture"
	"github.com/traefik/traefik/v3/pkg/middlewares/retry"
	"github.com/traefik/traefik/v3/pkg/proxy/httputil"
	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/credentials"
)

const (
	// destinationEndpointHeader and destinationEndpointKey carry the picked endpoints,
	// in the request headers and in the envoy.lb dynamic metadata.
	destinationEndpointHeader = "X-Gateway-Destination-Endpoint"
	destinationEndpointKey    = "x-gateway-destination-endpoint"
	// destinationEndpointServedKey reports to the picker the endpoint that served the request.
	destinationEndpointServedKey = "x-gateway-destination-endpoint-served"
	lbMetadataNamespace          = "envoy.lb"

	// maxChunkSize keeps each ext_proc message under the default gRPC message size limit.
	maxChunkSize = 64 << 10

	// maxReconnectDelay bounds the wait between two connection attempts to a picker.
	// While it lasts the requests fail, even if the picker is back, and the gRPC default is 2 minutes.
	maxReconnectDelay = 2 * time.Second
	// connectTimeout must be set along with the reconnection delays, otherwise they also bound each attempt.
	connectTimeout = 5 * time.Second
)

var errPickerTimeout = errors.New("the endpoint picker did not answer within its timeout")

var (
	connsMu sync.Mutex
	// conns is shared across configuration reloads, which rebuild the handlers but not the pickers.
	conns = map[connKey]*grpc.ClientConn{}
)

// UnverifiedTLSConfig accepts any picker certificate, as endpoint pickers serve a self-signed certificate by default.
var UnverifiedTLSConfig = &tls.Config{InsecureSkipVerify: true} //nolint:gosec // The picker certificate is self-signed.

// connKey identifies the connection to a picker.
type connKey struct {
	address string
	// tlsConfig is compared by address: the transport manager keeps the same one until its settings change.
	tlsConfig *tls.Config
}

// Handler sends each request to the endpoint picker of an inference pool, then forwards it to the picked server.
type Handler struct {
	client   extprocv3.ExternalProcessorClient
	failOpen bool
	timeout  time.Duration
	servers  map[string]http.Handler
	fallback http.Handler
}

// New creates a Handler for the given picker and pool servers, keyed by host:port.
// A nil tlsConfig verifies the picker certificate with the system certificate authorities.
// The fallback handler serves the requests when the picker fails in FailOpen mode.
func New(ctx context.Context, picker dynamic.EndpointPicker, tlsConfig *tls.Config, servers map[string]http.Handler, fallback http.Handler) (*Handler, error) {
	if picker.Address == "" {
		return nil, errors.New("endpoint picker address is required")
	}

	switch picker.FailureMode {
	case "", dynamic.EndpointPickerFailClose, dynamic.EndpointPickerFailOpen:
	default:
		return nil, fmt.Errorf("unsupported endpoint picker failure mode %q", picker.FailureMode)
	}

	conn, err := getConn(connKey{address: picker.Address, tlsConfig: tlsConfig})
	if err != nil {
		return nil, fmt.Errorf("creating endpoint picker client: %w", err)
	}

	log.Ctx(ctx).Debug().Str("address", picker.Address).Int("servers", len(servers)).Msg("Creating inference pool")

	return &Handler{
		client:   extprocv3.NewExternalProcessorClient(conn),
		failOpen: picker.FailureMode == dynamic.EndpointPickerFailOpen,
		timeout:  time.Duration(picker.Timeout),
		servers:  servers,
		fallback: fallback,
	}, nil
}

func getConn(key connKey) (*grpc.ClientConn, error) {
	connsMu.Lock()
	defer connsMu.Unlock()

	if conn, ok := conns[key]; ok {
		return conn, nil
	}

	backoffConfig := backoff.DefaultConfig
	backoffConfig.BaseDelay = 100 * time.Millisecond
	backoffConfig.MaxDelay = maxReconnectDelay

	conn, err := grpc.NewClient(key.address,
		grpc.WithTransportCredentials(credentials.NewTLS(key.tlsConfig)),
		grpc.WithConnectParams(grpc.ConnectParams{Backoff: backoffConfig, MinConnectTimeout: connectTimeout}),
	)
	if err != nil {
		return nil, err
	}

	conns[key] = conn
	return conn, nil
}

func (h *Handler) ServeHTTP(rw http.ResponseWriter, req *http.Request) {
	logger := log.Ctx(req.Context())

	body, err := io.ReadAll(req.Body)
	if err != nil {
		http.Error(rw, "reading request body", http.StatusBadRequest)
		return
	}

	// The body is now consumed, and a retry must be able to send it again.
	retry.ReplayBody(req.Context(), body)

	// Only the picker chooses the endpoint.
	req.Header.Del(destinationEndpointHeader)

	ctx, cancel := context.WithCancel(req.Context())
	defer cancel()

	stream, decision, err := h.pick(ctx, cancel, req, body)
	if err != nil {
		h.pickerFailed(rw, req, body, err)
		return
	}

	if decision.immediate != nil {
		writeImmediateResponse(rw, decision.immediate)
		return
	}

	endpoints := h.poolEndpoints(decision.endpoints)
	if len(endpoints) == 0 {
		logger.Error().Strs("endpoints", decision.endpoints).Msg("The endpoint picker picked no server of the inference pool")
		http.Error(rw, http.StatusText(http.StatusServiceUnavailable), http.StatusServiceUnavailable)
		return
	}

	logger.Info().Strs("endpoints", decision.endpoints).Str("server", endpoints[0]).Msg("Forwarding the request to the server picked by the endpoint picker")

	// The access logs hold the header map of the request, so it is changed in place.
	clear(req.Header)
	maps.Copy(req.Header, decision.header)

	prw := newResponseWriter(ctx, cancel, rw, req.Method, stream)
	// On a panic (an aborted upstream), stop writing to rw before the server reclaims it.
	defer func() {
		cancel()
		prw.wait()
	}()

	h.serve(prw, req, endpoints, decision.body)
	prw.finish()
}

// serve forwards the request to the first endpoint, then to the next ones in order while they cannot be reached.
func (h *Handler) serve(prw *responseWriter, req *http.Request, endpoints []string, body []byte) {
	// The access logs read the size of the server response before the picker has echoed it,
	// so it is captured here and not where the response is written to the client. Wrap never fails.
	next, _ := capture.Wrap(http.HandlerFunc(func(rw http.ResponseWriter, req *http.Request) {
		prw.served, endpoints = endpoints[0], endpoints[1:]

		setBody(req, body)
		h.servers[prw.served].ServeHTTP(rw, req)
	}))

	if len(endpoints) == 1 {
		next.ServeHTTP(prw, req)
		return
	}

	// Without status codes, the retry only happens when nothing was sent to the endpoint.
	handler, err := retry.New(req.Context(), next, dynamic.Retry{Attempts: len(endpoints)}, retry.Listeners{}, "inference-pool")
	if err != nil {
		log.Ctx(req.Context()).Error().Err(err).Msg("Unable to try the other picked endpoints")
		next.ServeHTTP(prw, req)
		return
	}

	handler.ServeHTTP(prw, req)

	// The retry drops the answer of an endpoint that was not reached, and makes no other attempt once the request is over.
	if err := req.Context().Err(); err != nil && !prw.wroteHeader && !prw.hijacked {
		httputil.ErrorHandler(prw, req, err)
	}
}

// pick opens the stream to the picker and runs the request phase, within the picker timeout.
func (h *Handler) pick(ctx context.Context, cancel context.CancelFunc, req *http.Request, body []byte) (extprocv3.ExternalProcessor_ProcessClient, *decision, error) {
	var timer *time.Timer
	if h.timeout > 0 {
		// The stream lives until the end of the response, so a context deadline would also bound the response.
		timer = time.AfterFunc(h.timeout, cancel)
	}

	var d *decision
	stream, err := h.client.Process(ctx)
	if err == nil {
		d, err = runRequestPhase(stream, req, body)
	}

	// Once the timer has fired the stream is canceled, even if the picker answered in the meantime.
	if timer != nil && !timer.Stop() {
		return nil, nil, errPickerTimeout
	}

	return stream, d, err
}

// poolEndpoints returns the picked endpoints that belong to the pool, in order.
func (h *Handler) poolEndpoints(picked []string) []string {
	var endpoints []string
	for _, endpoint := range picked {
		if _, ok := h.servers[endpoint]; ok {
			endpoints = append(endpoints, endpoint)
		}
	}

	return endpoints
}

func (h *Handler) pickerFailed(rw http.ResponseWriter, req *http.Request, body []byte, err error) {
	logger := log.Ctx(req.Context())

	// Like the proxy, do not take a client that gave up or a request that timed out for a failure.
	ctxErr := req.Context().Err()
	// gRPC can report that the deadline is exceeded slightly before the context does.
	if deadline, ok := req.Context().Deadline(); ok && ctxErr == nil && !time.Now().Before(deadline) {
		ctxErr = context.DeadlineExceeded
	}
	if ctxErr != nil {
		httputil.ErrorHandler(rw, req, ctxErr)
		return
	}

	if !h.failOpen {
		logger.Error().Err(err).Msg("Endpoint picker failed")
		http.Error(rw, http.StatusText(http.StatusServiceUnavailable), http.StatusServiceUnavailable)
		return
	}

	logger.Warn().Err(err).Msg("Endpoint picker failed, falling back to the pool load-balancer")
	setBody(req, body)
	h.fallback.ServeHTTP(rw, req)
}

// decision is the outcome of the request phase of the endpoint picker protocol.
type decision struct {
	endpoints []string
	header    http.Header
	body      []byte
	immediate *extprocv3.ImmediateResponse
}

// runRequestPhase sends the request headers and body to the picker,
// and returns the picked endpoints with the headers and body to send to them.
// It leaves the request unchanged, because the fallback serves it as it came when the picker fails.
func runRequestPhase(stream extprocv3.ExternalProcessor_ProcessClient, req *http.Request, body []byte) (*decision, error) {
	err := stream.Send(&extprocv3.ProcessingRequest{
		Request: &extprocv3.ProcessingRequest_RequestHeaders{
			RequestHeaders: &extprocv3.HttpHeaders{
				Headers:     requestHeaderMap(req),
				EndOfStream: len(body) == 0,
			},
		},
		ProtocolConfig: &extprocv3.ProtocolConfiguration{
			RequestBodyMode:  extprocfilterv3.ProcessingMode_FULL_DUPLEX_STREAMED,
			ResponseBodyMode: extprocfilterv3.ProcessingMode_FULL_DUPLEX_STREAMED,
		},
	})
	if err != nil {
		return nil, fmt.Errorf("sending request headers: %w", err)
	}

	// The picker can answer before it has received the whole body, and stop reading until its answer is received.
	bodySent := make(chan struct{})
	go func() {
		defer close(bodySent)

		if len(body) > 0 {
			// When the stream breaks, Recv returns the outcome.
			_ = sendBody(stream, body, true, requestBodyMessage)
		}
	}()

	d := &decision{header: req.Header.Clone(), body: body}
	headersDone, bodyDone := false, len(body) == 0
	var mutatedBody []byte
	bodyMutated := false

	for !headersDone || !bodyDone {
		resp, err := stream.Recv()
		if err != nil {
			return nil, fmt.Errorf("receiving picker response: %w", err)
		}

		switch r := resp.GetResponse().(type) {
		case *extprocv3.ProcessingResponse_ImmediateResponse:
			d.immediate = r.ImmediateResponse
			return d, nil

		case *extprocv3.ProcessingResponse_RequestHeaders:
			applyHeaderMutation(d.header, r.RequestHeaders.GetResponse().GetHeaderMutation())
			d.endpoints = pickedEndpoints(d.header, resp)
			headersDone = true

		case *extprocv3.ProcessingResponse_RequestBody:
			common := r.RequestBody.GetResponse()
			applyHeaderMutation(d.header, common.GetHeaderMutation())

			switch m := common.GetBodyMutation().GetMutation().(type) {
			case *extprocv3.BodyMutation_StreamedResponse:
				mutatedBody = append(mutatedBody, m.StreamedResponse.GetBody()...)
				bodyMutated = true
				bodyDone = m.StreamedResponse.GetEndOfStream()
			case *extprocv3.BodyMutation_Body:
				mutatedBody, bodyMutated, bodyDone = m.Body, true, true
			case *extprocv3.BodyMutation_ClearBody:
				mutatedBody, bodyMutated, bodyDone = nil, true, true
			default:
				bodyDone = true
			}

		default:
			return nil, fmt.Errorf("unexpected picker response %T during the request phase", r)
		}
	}

	// The response phase also sends messages, and a stream does not support concurrent calls to Send.
	<-bodySent

	if bodyMutated {
		d.body = mutatedBody
	}

	if len(d.endpoints) == 0 {
		return nil, errors.New("the picker returned no destination endpoint")
	}

	return d, nil
}

// pickedEndpoints reads the endpoints from the destination header, or else from the envoy.lb dynamic metadata.
func pickedEndpoints(header http.Header, resp *extprocv3.ProcessingResponse) []string {
	value := header.Get(destinationEndpointHeader)
	if value == "" {
		value = resp.GetDynamicMetadata().GetFields()[lbMetadataNamespace].GetStructValue().GetFields()[destinationEndpointKey].GetStringValue()
	}

	var endpoints []string
	for endpoint := range strings.SplitSeq(value, ",") {
		if endpoint = strings.TrimSpace(endpoint); endpoint != "" {
			endpoints = append(endpoints, endpoint)
		}
	}

	return endpoints
}

func requestHeaderMap(req *http.Request) *corev3.HeaderMap {
	scheme := "http"
	if req.TLS != nil {
		scheme = "https"
	}

	headers := []*corev3.HeaderValue{
		{Key: ":method", RawValue: []byte(req.Method)},
		{Key: ":path", RawValue: []byte(req.URL.RequestURI())},
		{Key: ":authority", RawValue: []byte(req.Host)},
		{Key: ":scheme", RawValue: []byte(scheme)},
	}

	return &corev3.HeaderMap{Headers: appendHeaders(headers, req.Header)}
}

func appendHeaders(headers []*corev3.HeaderValue, header http.Header) []*corev3.HeaderValue {
	for name, values := range header {
		for _, value := range values {
			headers = append(headers, &corev3.HeaderValue{Key: strings.ToLower(name), RawValue: []byte(value)})
		}
	}

	return headers
}

// applyHeaderMutation applies a picker header mutation, ignoring the pseudo-headers.
func applyHeaderMutation(header http.Header, mutation *extprocv3.HeaderMutation) {
	for _, name := range mutation.GetRemoveHeaders() {
		if !strings.HasPrefix(name, ":") {
			header.Del(name)
		}
	}

	for _, option := range mutation.GetSetHeaders() {
		name := option.GetHeader().GetKey()
		if name == "" || strings.HasPrefix(name, ":") {
			continue
		}

		value := string(option.GetHeader().GetRawValue())
		if value == "" {
			value = option.GetHeader().GetValue()
		}

		// Like Envoy for ext_proc mutations, a header is overwritten unless the picker asks otherwise:
		// pickers echo the response headers without an append action, which would otherwise duplicate them.
		switch {
		case option.GetAppend().GetValue(): // Pickers still use the deprecated append field.
			header.Add(name, value)
		case option.GetAppendAction() == corev3.HeaderValueOption_ADD_IF_ABSENT:
			if header.Get(name) == "" {
				header.Set(name, value)
			}
		case option.GetAppendAction() == corev3.HeaderValueOption_OVERWRITE_IF_EXISTS:
			if header.Get(name) != "" {
				header.Set(name, value)
			}
		default:
			header.Set(name, value)
		}
	}
}

// bodyMessage builds the ext_proc message carrying one body chunk.
type bodyMessage func(chunk []byte, endOfStream bool) *extprocv3.ProcessingRequest

func requestBodyMessage(chunk []byte, endOfStream bool) *extprocv3.ProcessingRequest {
	return &extprocv3.ProcessingRequest{
		Request: &extprocv3.ProcessingRequest_RequestBody{
			RequestBody: &extprocv3.HttpBody{Body: chunk, EndOfStream: endOfStream},
		},
	}
}

func responseBodyMessage(chunk []byte, endOfStream bool) *extprocv3.ProcessingRequest {
	return &extprocv3.ProcessingRequest{
		Request: &extprocv3.ProcessingRequest_ResponseBody{
			ResponseBody: &extprocv3.HttpBody{Body: chunk, EndOfStream: endOfStream},
		},
	}
}

// sendBody sends the body in chunks, marking the last one with endOfStream.
func sendBody(stream extprocv3.ExternalProcessor_ProcessClient, body []byte, endOfStream bool, message bodyMessage) error {
	for {
		chunk := body
		if len(chunk) > maxChunkSize {
			chunk = body[:maxChunkSize]
		}
		body = body[len(chunk):]

		if err := stream.Send(message(chunk, endOfStream && len(body) == 0)); err != nil {
			return err
		}

		if len(body) == 0 {
			return nil
		}
	}
}

func setBody(req *http.Request, body []byte) {
	req.Body = io.NopCloser(bytes.NewReader(body))
	req.GetBody = func() (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(body)), nil
	}
	req.ContentLength = int64(len(body))
	if req.Header.Get("Content-Length") != "" {
		req.Header.Set("Content-Length", strconv.Itoa(len(body)))
	}
}

func writeImmediateResponse(rw http.ResponseWriter, resp *extprocv3.ImmediateResponse) {
	applyHeaderMutation(rw.Header(), resp.GetHeaders())

	code := int(resp.GetStatus().GetCode())
	switch {
	case code == 0:
		code = http.StatusOK
	case code < 200 || code > 599:
		// WriteHeader panics on an invalid code, and does not end the response on an informational one.
		code = http.StatusInternalServerError
	}

	rw.WriteHeader(code)
	_, _ = rw.Write(resp.GetBody())
}
