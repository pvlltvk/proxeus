package logging

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"mime"
	"net/http"
	"net/url"
	"runtime/debug"
	"strings"
	"time"
	"unicode"

	"github.com/pkg/errors"
	"github.com/sirupsen/logrus"
)

var MaxFormPrefix = 256

func SetMaxFormPrefix(i int) {
	MaxFormPrefix = i
}

func FormPrefix(form url.Values) string {
	var buf strings.Builder

	// appendBuf will append s to buf until it is "filled" (based on MaxFormPrefix)
	appendBuf := func(s string) bool {
		if buf.Len()+len(s) >= MaxFormPrefix {
			remaining := MaxFormPrefix - buf.Len()
			if remaining > 0 {
				buf.WriteString(s[:remaining])
			}
			return false
		}

		buf.WriteString(s)
		return true
	}
	for k, values := range form {
		keyEscaped := url.QueryEscape(k)
		for _, v := range values {
			if buf.Len() >= MaxFormPrefix {
				return buf.String()
			}
			if buf.Len() > 0 {
				buf.WriteByte('&')
			}
			if !appendBuf(keyEscaped) {
				return buf.String()
			}
			buf.WriteByte('=')
			if buf.Len()+len(v) >= MaxFormPrefix {
				remaining := MaxFormPrefix - buf.Len()
				if remaining > 0 {
					if !appendBuf(url.QueryEscape(v[:remaining])) {
						return buf.String()
					}
				}
			} else {
				if !appendBuf(url.QueryEscape(v)) {
					return buf.String()
				}
			}
		}
	}
	return buf.String()
}

const ApacheFormatPattern = "%s - %s [%s] \"%s %d %d\" %f %s\n"

type ApacheLogRecord struct {
	http.ResponseWriter `json:"-"`

	IP            string    `json:"remoteAddr,omitempty"`
	User          string    `json:"user,omitempty"`
	Time          time.Time `json:"time,omitempty"`
	Method        string    `json:"method,omitempty"`
	URI           string    `json:"path,omitempty"`
	Protocol      string    `json:"protocol,omitempty"`
	Status        int       `json:"status,omitempty"`
	ResponseBytes int64     `json:"responseBytes,omitempty"`
	ElapsedTime   float64   `json:"duration,omitempty"`
	FormPrefix    string    `json:"query,omitempty"`
}

func (r *ApacheLogRecord) Log(out io.Writer) {
	timeFormatted := r.Time.Format("02/Jan/2006 15:04:05")
	requestLine := fmt.Sprintf("%s %s %s", r.Method, r.URI, r.Protocol)
	user := r.User
	if user == "" {
		user = "-"
	}
	fmt.Fprintf(out, ApacheFormatPattern, r.IP, user, timeFormatted, requestLine, r.Status, r.ResponseBytes,
		r.ElapsedTime, r.FormPrefix)
}

// SetUser records the authenticated user of a request on its access log line.
// It is a no-op when access logging is disabled, in which case w is whatever
// net/http handed us rather than the log record.
//
// The name comes from a token or a header, so whitespace and control
// characters are replaced: the text format is positional, and a user called
// "a b" or one carrying a newline could otherwise forge log fields or lines.
func SetUser(w http.ResponseWriter, user string) {
	record, ok := w.(*ApacheLogRecord)
	if !ok {
		return
	}

	record.User = strings.Map(func(r rune) rune {
		if unicode.IsSpace(r) || unicode.IsControl(r) {
			return '_'
		}
		return r
	}, user)
}

func (r *ApacheLogRecord) LogJSON(out io.Writer) {
	data, err := json.Marshal(r)
	if err == nil {
		_, _ = out.Write(append(data, byte(10)))
	}
}

func (r *ApacheLogRecord) Write(p []byte) (int, error) {
	written, err := r.ResponseWriter.Write(p)
	r.ResponseBytes += int64(written)
	return written, err
}

func (r *ApacheLogRecord) WriteHeader(status int) {
	r.Status = status
	r.ResponseWriter.WriteHeader(status)
}

// Flush implements http.Flusher so streaming responses survive the access-log
// wrapper. Embedding the http.ResponseWriter *interface* only promotes
// Header/Write/WriteHeader, so without this a streaming handler that
// type-asserts for http.Flusher — such as Prometheus'
// /api/v1/notifications/live SSE endpoint — sees no Flusher and fails.
func (r *ApacheLogRecord) Flush() {
	if f, ok := r.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

// Unwrap exposes the wrapped writer to http.ResponseController, which is how
// net/http (and httputil.ReverseProxy, when streaming a text/event-stream
// response) reaches capabilities this wrapper doesn't reimplement.
func (r *ApacheLogRecord) Unwrap() http.ResponseWriter {
	return r.ResponseWriter
}

type LogRecordHandler func(*ApacheLogRecord)

func LogToWriter(out io.Writer) LogRecordHandler {
	return func(l *ApacheLogRecord) {
		l.Log(out)
	}
}

func LogJSONToWriter(out io.Writer) LogRecordHandler {
	return func(l *ApacheLogRecord) {
		l.LogJSON(out)
	}
}

type ApacheLoggingHandler struct {
	handler     http.Handler
	logHandlers []LogRecordHandler
}

func NewApacheLoggingHandler(handler http.Handler, logHandlers ...LogRecordHandler) http.Handler {
	return &ApacheLoggingHandler{
		handler:     handler,
		logHandlers: logHandlers,
	}
}

func (h *ApacheLoggingHandler) runHandler(rw http.ResponseWriter, r *http.Request) (err error) {
	defer func() {
		if rec := recover(); rec != nil {
			// http.ErrAbortHandler is how a handler says "the client went
			// away, stop quietly" -- net/http and the handlers it serves raise
			// it when a client disconnects mid-response, which is the normal
			// way a long-lived SSE stream ends. Turning that into a 500 plus a
			// stack trace spams the log and tries to rewrite already-sent
			// headers, so let net/http handle it as it would without this
			// wrapper.
			if e, ok := rec.(error); ok && errors.Is(e, http.ErrAbortHandler) {
				panic(rec)
			}
			// The stack goes to the log, never to the client: it carries
			// absolute build paths and the internal package layout, and
			// anything able to trigger a panic could otherwise read it back
			// out of the 500 body.
			logrus.Errorf("panic serving %s %s: %v\n%s", r.Method, r.URL.Path, rec, debug.Stack())
			err = errors.New("internal server error")
		}
	}()
	h.handler.ServeHTTP(rw, r)
	return
}

// maxFormBody is how much of a form-urlencoded body is read to log its
// params. The access log wraps the whole router, so this runs before
// authentication: anyone can make us hold this much per connection, and
// ParseForm copies it. Larger bodies are passed on unread and not logged.
const maxFormBody = 64 << 10

// parseForm is r.ParseForm with the body left readable for the handler
// downstream. ParseForm drains the body of a form-urlencoded POST/PUT/PATCH and
// does not put it back, so any handler that reads the body itself rather than
// the cached form would see an empty one. Grafana's Prometheus datasource posts
// its queries that way.
func parseForm(r *http.Request) {
	if !hasFormBody(r) {
		_ = r.ParseForm()
		return
	}

	body, err := io.ReadAll(io.LimitReader(r.Body, maxFormBody+1))
	if err != nil || len(body) > maxFormBody {
		// Nothing to log the params from, but the body must still reach the
		// handler whole.
		r.Body = io.NopCloser(io.MultiReader(bytes.NewReader(body), r.Body))
		return
	}
	r.Body = io.NopCloser(bytes.NewReader(body))
	_ = r.ParseForm()
	r.Body = io.NopCloser(bytes.NewReader(body))
}

// hasFormBody reports whether ParseForm would read r's body.
func hasFormBody(r *http.Request) bool {
	switch r.Method {
	case http.MethodPost, http.MethodPut, http.MethodPatch:
	default:
		return false
	}
	if r.Body == nil || r.Body == http.NoBody {
		return false
	}
	ct, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	return err == nil && ct == "application/x-www-form-urlencoded"
}

func (h *ApacheLoggingHandler) ServeHTTP(rw http.ResponseWriter, r *http.Request) {
	clientIP := r.RemoteAddr
	if colon := strings.LastIndex(clientIP, ":"); colon != -1 {
		clientIP = clientIP[:colon]
	}

	parseForm(r)

	record := &ApacheLogRecord{
		ResponseWriter: rw,
		IP:             clientIP,
		Method:         r.Method,
		URI:            r.URL.Path,
		Protocol:       r.Proto,
		Status:         http.StatusOK,
		FormPrefix:     FormPrefix(r.Form),
	}

	startTime := time.Now()
	if err := h.runHandler(record, r); err != nil {
		// If we have an error we want to clear any Content-Encoding that may have been set
		// as we are just going to write direct
		rw.Header().Del("Content-Encoding")
		http.Error(record, err.Error(), http.StatusInternalServerError)
	}
	finishTime := time.Now()

	record.Time = finishTime.UTC()
	record.ElapsedTime = finishTime.Sub(startTime).Seconds()

	for _, logHandler := range h.logHandlers {
		logHandler(record)
	}
}
