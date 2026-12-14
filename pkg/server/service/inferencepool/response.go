package inferencepool

import (
	"fmt"
	"net/http"
	"strconv"

	corev3 "github.com/envoyproxy/go-control-plane/envoy/config/core/v3"
	extprocv3 "github.com/envoyproxy/go-control-plane/envoy/service/ext_proc/v3"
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
)

// responseWriter runs the response phase of the protocol: it reports the served endpoint
// with the response headers, then streams the response body through the picker.
type responseWriter struct {
	rw     http.ResponseWriter
	stream extprocv3.ExternalProcessor_ProcessClient
	served string

	mode        mode
	wroteHeader bool
	// recvDone is closed when the goroutine writing the picker's body responses exits.
	recvDone chan struct{}
	// complete is set by that goroutine once the picker echoed the end of the body.
	complete bool
}

func newResponseWriter(rw http.ResponseWriter, stream extprocv3.ExternalProcessor_ProcessClient, served string) *responseWriter {
	return &responseWriter{rw: rw, stream: stream, served: served}
}

func (w *responseWriter) Header() http.Header {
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
		log.Warn().Err(err).Msg("Endpoint picker failed during the response, bypassing it")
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
	}

	if err := sendBody(w.stream, append([]byte(nil), p...), false, responseBodyMessage); err != nil {
		// Chunks the picker has not echoed are lost: abort rather than send a corrupted body.
		log.Warn().Err(err).Msg("Endpoint picker failed during the response body, aborting the response")
		panic(http.ErrAbortHandler)
	}

	return len(p), nil
}

// Flush is a no-op while the picker echoes the body: the goroutine writing its responses flushes them.
func (w *responseWriter) Flush() {
	if w.mode == modePassthrough {
		if f, ok := w.rw.(http.Flusher); ok {
			f.Flush()
		}
	}
}

// finish ends the response body stream and waits for the picker to echo it.
func (w *responseWriter) finish() {
	if !w.wroteHeader {
		w.WriteHeader(http.StatusOK)
	}

	if w.mode != modePicker {
		return
	}

	if err := sendBody(w.stream, nil, true, responseBodyMessage); err != nil {
		log.Warn().Err(err).Msg("Endpoint picker failed at the end of the response body")
	}
	_ = w.stream.CloseSend()

	<-w.recvDone
	if !w.complete {
		panic(http.ErrAbortHandler)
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

	for {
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
			w.recvDone = make(chan struct{})
			go w.writeBodyResponses()
			return nil

		case *extprocv3.ProcessingResponse_ImmediateResponse:
			writeImmediateResponse(w.rw, r.ImmediateResponse)
			w.mode = modeDiscard
			return nil

		default:
			return fmt.Errorf("unexpected picker response %T before the response headers", r)
		}
	}
}

// writeBodyResponses writes the body chunks that the picker echoes, until the end of the stream.
func (w *responseWriter) writeBodyResponses() {
	defer close(w.recvDone)

	flusher, _ := w.rw.(http.Flusher)

	for {
		resp, err := w.stream.Recv()
		if err != nil {
			log.Debug().Err(err).Msg("Endpoint picker stream closed during the response body")
			return
		}

		body, ok := resp.GetResponse().(*extprocv3.ProcessingResponse_ResponseBody)
		if !ok {
			continue
		}

		var chunk []byte
		endOfStream := false
		switch m := body.ResponseBody.GetResponse().GetBodyMutation().GetMutation().(type) {
		case *extprocv3.BodyMutation_StreamedResponse:
			chunk, endOfStream = m.StreamedResponse.GetBody(), m.StreamedResponse.GetEndOfStream()
		case *extprocv3.BodyMutation_Body:
			chunk, endOfStream = m.Body, true
		case *extprocv3.BodyMutation_ClearBody:
			endOfStream = true
		}

		if len(chunk) > 0 {
			if _, err := w.rw.Write(chunk); err != nil {
				return
			}
			if flusher != nil {
				flusher.Flush()
			}
		}

		if endOfStream {
			w.complete = true
			return
		}
	}
}
