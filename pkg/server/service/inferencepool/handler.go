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
	"net/http"
	"strconv"
	"strings"
	"sync"

	corev3 "github.com/envoyproxy/go-control-plane/envoy/config/core/v3"
	extprocfilterv3 "github.com/envoyproxy/go-control-plane/envoy/extensions/filters/http/ext_proc/v3"
	extprocv3 "github.com/envoyproxy/go-control-plane/envoy/service/ext_proc/v3"
	"github.com/rs/zerolog/log"
	"github.com/traefik/traefik/v3/pkg/config/dynamic"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
)

const (
	// destinationEndpointKey carries the picked endpoints, in a header and in the envoy.lb dynamic metadata.
	destinationEndpointKey = "x-gateway-destination-endpoint"
	// destinationEndpointServedKey reports to the picker the endpoint that served the request.
	destinationEndpointServedKey = "x-gateway-destination-endpoint-served"
	lbMetadataNamespace          = "envoy.lb"

	// maxRequestBodySize matches the limit of the reference endpoint pickers.
	maxRequestBodySize = 10 << 20
	// maxChunkSize keeps each ext_proc message under the default gRPC message size limit.
	maxChunkSize = 64 << 10
)

var (
	connsMu sync.Mutex
	// conns is shared across configuration reloads, which rebuild the handlers but not the pickers.
	conns = map[string]*grpc.ClientConn{}
)

// Handler sends each request to the endpoint picker of an inference pool, then forwards it to the picked server.
type Handler struct {
	client   extprocv3.ExternalProcessorClient
	failOpen bool
	servers  map[string]http.Handler
	fallback http.Handler
}

// New creates a Handler for the given picker and pool servers, keyed by host:port.
// The fallback handler serves the requests when the picker fails in FailOpen mode.
func New(ctx context.Context, picker dynamic.EndpointPicker, servers map[string]http.Handler, fallback http.Handler) (*Handler, error) {
	if picker.Address == "" {
		return nil, errors.New("endpoint picker address is required")
	}

	switch picker.FailureMode {
	case "", dynamic.EndpointPickerFailClose, dynamic.EndpointPickerFailOpen:
	default:
		return nil, fmt.Errorf("unsupported endpoint picker failure mode %q", picker.FailureMode)
	}

	conn, err := getConn(picker.Address)
	if err != nil {
		return nil, fmt.Errorf("creating endpoint picker client: %w", err)
	}

	log.Ctx(ctx).Debug().Str("address", picker.Address).Int("servers", len(servers)).Msg("Creating inference pool")

	return &Handler{
		client:   extprocv3.NewExternalProcessorClient(conn),
		failOpen: picker.FailureMode == dynamic.EndpointPickerFailOpen,
		servers:  servers,
		fallback: fallback,
	}, nil
}

func getConn(address string) (*grpc.ClientConn, error) {
	connsMu.Lock()
	defer connsMu.Unlock()

	if conn, ok := conns[address]; ok {
		return conn, nil
	}

	// Endpoint pickers serve TLS with a self-signed certificate by default.
	creds := credentials.NewTLS(&tls.Config{InsecureSkipVerify: true}) //nolint:gosec // The picker certificate is self-signed.
	conn, err := grpc.NewClient(address, grpc.WithTransportCredentials(creds))
	if err != nil {
		return nil, err
	}

	conns[address] = conn
	return conn, nil
}

func (h *Handler) ServeHTTP(rw http.ResponseWriter, req *http.Request) {
	logger := log.Ctx(req.Context())

	body, err := io.ReadAll(io.LimitReader(req.Body, maxRequestBodySize+1))
	if err != nil {
		http.Error(rw, "reading request body", http.StatusBadRequest)
		return
	}
	if len(body) > maxRequestBodySize {
		http.Error(rw, http.StatusText(http.StatusRequestEntityTooLarge), http.StatusRequestEntityTooLarge)
		return
	}

	ctx, cancel := context.WithCancel(req.Context())
	defer cancel()

	stream, err := h.client.Process(ctx)
	if err != nil {
		h.pickerFailed(rw, req, body, err)
		return
	}

	decision, err := pick(stream, req, body)
	if err != nil {
		h.pickerFailed(rw, req, body, err)
		return
	}

	if decision.immediate != nil {
		writeImmediateResponse(rw, decision.immediate)
		return
	}

	endpoint, server := h.resolve(decision.endpoints)
	if server == nil {
		logger.Error().Strs("endpoints", decision.endpoints).Msg("The endpoint picker picked no server of the inference pool")
		http.Error(rw, http.StatusText(http.StatusServiceUnavailable), http.StatusServiceUnavailable)
		return
	}

	setBody(req, decision.body)

	prw := newResponseWriter(rw, stream, endpoint)
	// On a panic (an aborted upstream), stop writing to rw before the server reclaims it.
	defer func() {
		cancel()
		prw.wait()
	}()

	server.ServeHTTP(prw, req)
	prw.finish()
}

// resolve returns the first picked endpoint that belongs to the pool.
func (h *Handler) resolve(endpoints []string) (string, http.Handler) {
	for _, endpoint := range endpoints {
		if server, ok := h.servers[endpoint]; ok {
			return endpoint, server
		}
	}

	return "", nil
}

func (h *Handler) pickerFailed(rw http.ResponseWriter, req *http.Request, body []byte, err error) {
	logger := log.Ctx(req.Context())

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
	body      []byte
	immediate *extprocv3.ImmediateResponse
}

// pick runs the request phase: it sends the request headers and body to the picker,
// applies its mutations to the request, and returns the picked endpoints.
func pick(stream extprocv3.ExternalProcessor_ProcessClient, req *http.Request, body []byte) (*decision, error) {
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

	if len(body) > 0 {
		if err := sendBody(stream, body, true, requestBodyMessage); err != nil {
			return nil, fmt.Errorf("sending request body: %w", err)
		}
	}

	d := &decision{body: body}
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
			applyHeaderMutation(req.Header, r.RequestHeaders.GetResponse().GetHeaderMutation())
			d.endpoints = pickedEndpoints(req.Header, resp)
			headersDone = true

		case *extprocv3.ProcessingResponse_RequestBody:
			common := r.RequestBody.GetResponse()
			applyHeaderMutation(req.Header, common.GetHeaderMutation())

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
	value := header.Get(destinationEndpointKey)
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
		case option.GetAppend().GetValue(): //nolint:staticcheck // Pickers still use the deprecated append field.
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
	if code == 0 {
		code = http.StatusOK
	}

	rw.WriteHeader(code)
	_, _ = rw.Write(resp.GetBody())
}
