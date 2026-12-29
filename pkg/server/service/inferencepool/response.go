package inferencepool

import (
	"bufio"
	"cmp"
	"context"
	"fmt"
	"net"
	"net/http"
	"strconv"
	"strings"

	corev3 "github.com/envoyproxy/go-control-plane/envoy/config/core/v3"
	extprocv3 "github.com/envoyproxy/go-control-plane/envoy/service/ext_proc/v3"
	"github.com/rs/zerolog"
	"github.com/rs/zerolog/log"
	"google.golang.org/protobuf/types/known/structpb"
)

// mode says where the response goes.
type mode int

const (
	// modePicker streams the response through the picker, which echoes it, possibly mutated.
	modePicker mode = iota
	// modePassthrough writes the response directly, after the picker stream failed.
	modePassthrough
	// modeDiscard drops the response, after the picker replaced it with an immediate response.
	modeDiscard
	// modeAbort refuses the rest of the response, after the picker failed during the body.
	modeAbort
)

// responseWriter runs the response phase of the protocol: it reports the served endpoint
// with the response headers, then streams the response body through the picker.
type responseWriter struct {
	// ctx is the parent of the stream context, which gRPC also cancels when the picker fails.
	// It is only done when the request is over, or after a call to cancel.
	ctx context.Context
	// cancel ends the stream.
	cancel context.CancelFunc
	rw     http.ResponseWriter
	stream extprocv3.ExternalProcessor_ProcessClient
	// method is the method of the request.
	method string
	// served is the endpoint that the response comes from.
	served string

	mode        mode
	wroteHeader bool
	hijacked    bool
	// missing is what remains to receive of the body length that the model server announced.
	missing int64
	// recvDone is closed when the goroutine writing the picker's body responses exits.
	recvDone chan struct{}
	// complete is set by that goroutine once the picker echoed the end of the body.
	complete bool
	// recvErr is set by that goroutine when the picker stream ended before that.
	recvErr error
	// header replaces the headers of rw once that goroutine, which can change them by writing to rw, is started.
	header http.Header
}

func newResponseWriter(ctx context.Context, cancel context.CancelFunc, rw http.ResponseWriter, method string, stream extprocv3.ExternalProcessor_ProcessClient) *responseWriter {
	return &responseWriter{ctx: ctx, cancel: cancel, rw: rw, method: method, stream: stream}
}

func (w *responseWriter) Header() http.Header {
	if w.header != nil {
		return w.header
	}

	return w.rw.Header()
}

// Unwrap lets http.ResponseController reach the underlying writer.
func (w *responseWriter) Unwrap() http.ResponseWriter {
	return w.rw
}

func (w *responseWriter) WriteHeader(code int) {
	if w.wroteHeader {
		return
	}

	if code >= 100 && code < 200 && code != http.StatusSwitchingProtocols {
		w.rw.WriteHeader(code)
		return
	}

	w.wroteHeader = true

	if err := w.processHeaders(code); err != nil {
		log.Ctx(w.ctx).WithLevel(w.failureLevel()).Err(err).Msg("Endpoint picker failed during the response, bypassing it")
		w.mode = modePassthrough
		w.rw.WriteHeader(code)
	}
}

func (w *responseWriter) Write(p []byte) (int, error) {
	if !w.wroteHeader {
		w.WriteHeader(http.StatusOK)
	}

	switch w.mode {
	case modeDiscard:
		return len(p), nil
	case modePassthrough:
		return w.rw.Write(p)
	case modeAbort:
		return 0, http.ErrAbortHandler
	}

	if err := sendBody(w.stream, append([]byte(nil), p...), false, responseBodyMessage); err != nil {
		// Chunks the picker has not echoed are lost: abort rather than send a corrupted body.
		// The panic is left to finish, because FastProxy writes from a goroutine where it would stop the process.
		// Send only reports that the stream ended, and Recv tells why.
		<-w.recvDone
		log.Ctx(w.ctx).WithLevel(w.failureLevel()).Err(cmp.Or(w.recvErr, err)).Msg("Endpoint picker failed during the response body, aborting the response")
		w.mode = modeAbort
		return 0, err
	}
	w.missing -= int64(len(p))

	return len(p), nil
}

// FlushError is a no-op while the picker echoes the body: the goroutine writing its responses flushes them.
func (w *responseWriter) FlushError() error {
	if w.mode == modePassthrough {
		return http.NewResponseController(w.rw).Flush()
	}

	return nil
}

// Hijack takes over the connection, which ends the exchange with the picker.
func (w *responseWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	conn, brw, err := http.NewResponseController(w.rw).Hijack()
	if err == nil {
		w.hijacked = true
	}

	return conn, brw, err
}

// finish ends the response body stream and waits for the picker to echo it.
func (w *responseWriter) finish() {
	if w.hijacked {
		return
	}

	if !w.wroteHeader {
		w.WriteHeader(http.StatusOK)
	}

	if w.mode == modeAbort {
		panic(http.ErrAbortHandler)
	}

	if w.mode != modePicker {
		return
	}

	// The client no longer has the length to see it, and FastProxy does not report it.
	if w.missing > 0 {
		log.Ctx(w.stream.Context()).Warn().Int64("missingBytes", w.missing).Msg("The model server closed the connection during the response body, aborting the response")
		panic(http.ErrAbortHandler)
	}

	err := sendBody(w.stream, nil, true, responseBodyMessage)
	_ = w.stream.CloseSend()

	<-w.recvDone
	if !w.complete {
		log.Ctx(w.ctx).WithLevel(w.failureLevel()).Err(cmp.Or(w.recvErr, err)).Msg("Endpoint picker stopped before the end of the response body, aborting the response")
		panic(http.ErrAbortHandler)
	}
	if err != nil {
		log.Ctx(w.ctx).WithLevel(w.failureLevel()).Err(err).Msg("Endpoint picker failed at the end of the response body")
	}

	w.copyTrailers()
}

// failureLevel returns the level to log a picker failure at,
// which is debug when the stream was canceled, because the picker is then not at fault.
func (w *responseWriter) failureLevel() zerolog.Level {
	if w.ctx.Err() != nil {
		return zerolog.DebugLevel
	}

	return zerolog.WarnLevel
}

// copyTrailers gives the trailers, which are set after the body, to the underlying writer.
func (w *responseWriter) copyTrailers() {
	for name, values := range w.header {
		if strings.HasPrefix(name, http.TrailerPrefix) {
			w.rw.Header()[name] = values
		}
	}

	for _, names := range w.header.Values("Trailer") {
		for name := range strings.SplitSeq(names, ",") {
			name = http.CanonicalHeaderKey(strings.TrimSpace(name))
			if values, ok := w.header[name]; ok {
				w.rw.Header()[name] = values
			}
		}
	}
}

// wait returns once the goroutine writing the picker's body responses exits.
func (w *responseWriter) wait() {
	if w.recvDone != nil {
		<-w.recvDone
	}
}

func (w *responseWriter) processHeaders(code int) error {
	served, err := structpb.NewStruct(map[string]any{destinationEndpointServedKey: w.served})
	if err != nil {
		return err
	}

	headers := []*corev3.HeaderValue{{Key: ":status", RawValue: []byte(strconv.Itoa(code))}}

	// The responses to HEAD requests and the 304 responses announce the length of a body that they do not have.
	if w.method != http.MethodHead && code != http.StatusNotModified {
		w.missing, _ = strconv.ParseInt(w.rw.Header().Get("Content-Length"), 10, 64)
	}

	err = w.stream.Send(&extprocv3.ProcessingRequest{
		Request: &extprocv3.ProcessingRequest_ResponseHeaders{
			ResponseHeaders: &extprocv3.HttpHeaders{
				Headers: &corev3.HeaderMap{Headers: appendHeaders(headers, w.rw.Header())},
			},
		},
		MetadataContext: &corev3.Metadata{
			FilterMetadata: map[string]*structpb.Struct{lbMetadataNamespace: served},
		},
	})
	if err != nil {
		return fmt.Errorf("sending response headers: %w", err)
	}

	resp, err := w.stream.Recv()
	if err != nil {
		return fmt.Errorf("receiving response headers mutation: %w", err)
	}

	switch r := resp.GetResponse().(type) {
	case *extprocv3.ProcessingResponse_ResponseHeaders:
		applyHeaderMutation(w.rw.Header(), r.ResponseHeaders.GetResponse().GetHeaderMutation())
		// The picker may change the body length.
		w.rw.Header().Del("Content-Length")
		w.rw.WriteHeader(code)
		// The first body chunk can come much later than the headers.
		_ = http.NewResponseController(w.rw).Flush()
		w.header = w.rw.Header().Clone()
		w.recvDone = make(chan struct{})
		go w.writeBodyResponses()
		return nil

	case *extprocv3.ProcessingResponse_ImmediateResponse:
		// These headers describe the body of the model server, which is dropped.
		for _, name := range []string{"Content-Length", "Content-Encoding", "Content-Type", "Etag", "Trailer"} {
			w.rw.Header().Del(name)
		}
		writeImmediateResponse(w.rw, r.ImmediateResponse)
		w.mode = modeDiscard
		return nil

	default:
		return fmt.Errorf("unexpected picker response %T before the response headers", r)
	}
}

// writeBodyResponses writes the body chunks that the picker echoes, until the end of the stream.
func (w *responseWriter) writeBodyResponses() {
	defer close(w.recvDone)

	rc := http.NewResponseController(w.rw)

	for {
		resp, err := w.stream.Recv()
		if err != nil {
			w.recvErr = err
			return
		}

		body, ok := resp.GetResponse().(*extprocv3.ProcessingResponse_ResponseBody)
		if !ok {
			continue
		}

		var chunk []byte
		var endOfStream bool
		switch m := body.ResponseBody.GetResponse().GetBodyMutation().GetMutation().(type) {
		case *extprocv3.BodyMutation_StreamedResponse:
			chunk, endOfStream = m.StreamedResponse.GetBody(), m.StreamedResponse.GetEndOfStream()
		case *extprocv3.BodyMutation_Body:
			chunk, endOfStream = m.Body, true
		case *extprocv3.BodyMutation_ClearBody:
			endOfStream = true
		default:
			// The protocol requires the picker to send every chunk back, and the client must not receive a body without this one.
			log.Ctx(w.ctx).Warn().Msg("Endpoint picker did not send back a chunk of the response body, aborting the response")
			w.cancel()
			return
		}

		if len(chunk) > 0 {
			if _, err := w.rw.Write(chunk); err != nil {
				// Without a reader, the picker stops reading too, which would block Write.
				w.cancel()
				return
			}
			_ = rc.Flush()
		}

		if endOfStream {
			w.complete = true
			return
		}
	}
}
