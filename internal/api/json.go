package api

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"unicode/utf8"

	"github.com/olhy-services/olhy-tiny-tunnel/internal/broker"
	"github.com/olhy-services/olhy-tiny-tunnel/internal/logstore"
)

// ErrorResponse is the body returned for every API error.
type ErrorResponse struct {
	Error APIError `json:"error"`
}

// APIError is a machine readable error.
type APIError struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	if v == nil {
		return
	}
	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	_ = enc.Encode(v)
}

func writeError(w http.ResponseWriter, status int, code, message string) {
	writeJSON(w, status, ErrorResponse{Error: APIError{Code: code, Message: message}})
}

// decodeJSON reads a JSON body with a size limit and rejects unknown fields so
// typos fail loudly instead of being silently ignored.
func (s *Server) decodeJSON(w http.ResponseWriter, r *http.Request, dst any) bool {
	r.Body = http.MaxBytesReader(w, r.Body, s.cfg.MaxBodyBytes)
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		var maxErr *http.MaxBytesError
		switch {
		case errors.As(err, &maxErr):
			writeError(w, http.StatusRequestEntityTooLarge, "body_too_large", fmt.Sprintf("request body exceeds %d bytes", s.cfg.MaxBodyBytes))
		case errors.Is(err, io.EOF):
			writeError(w, http.StatusBadRequest, "invalid_json", "request body is empty")
		default:
			writeError(w, http.StatusBadRequest, "invalid_json", err.Error())
		}
		return false
	}
	if dec.More() {
		writeError(w, http.StatusBadRequest, "invalid_json", "request body must contain a single JSON object")
		return false
	}
	return true
}

// binaryString encodes bytes for JSON: plain UTF-8 when possible, base64
// otherwise. The caller always receives both fields and uses the one it needs.
func binaryString(b []byte) (text string, encoded string) {
	if utf8.Valid(b) {
		return string(b), ""
	}
	return "", base64.StdEncoding.EncodeToString(b)
}

// decodeBytes resolves a text/base64 pair coming from the API.
func decodeBytes(text, encoded, field string) ([]byte, error) {
	if text != "" && encoded != "" {
		return nil, fmt.Errorf("%s and %s_base64 are mutually exclusive", field, field)
	}
	if encoded != "" {
		raw, err := base64.StdEncoding.DecodeString(encoded)
		if err != nil {
			return nil, fmt.Errorf("%s_base64 is not valid base64: %w", field, err)
		}
		return raw, nil
	}
	if text == "" {
		return nil, nil
	}
	return []byte(text), nil
}

// headerList converts logstore headers to their JSON shape.
type apiHeader struct {
	Key   string `json:"key"`
	Value string `json:"value"`
}

// headersToAPI exposes the application headers. The reserved msg id header is
// reported as msg_id instead, so a client never sees it as a header it could
// echo back on publish.
func headersToAPI(hs []logstore.Header) []apiHeader {
	out := make([]apiHeader, 0, len(hs))
	for _, h := range hs {
		if h.Key == broker.MsgIDHeader {
			continue
		}
		out = append(out, apiHeader{Key: h.Key, Value: h.Value})
	}
	return out
}

func apiHeadersToStore(hs []apiHeader) ([]logstore.Header, error) {
	if len(hs) == 0 {
		return nil, nil
	}
	out := make([]logstore.Header, 0, len(hs))
	for _, h := range hs {
		if strings.TrimSpace(h.Key) == "" {
			return nil, fmt.Errorf("header key cannot be empty")
		}
		if len(h.Key) > 256 || len(h.Value) > 4096 {
			return nil, fmt.Errorf("header %q is too large", h.Key)
		}
		if h.Key == broker.MsgIDHeader {
			return nil, fmt.Errorf("header %s is reserved; send msg_id instead", broker.MsgIDHeader)
		}
		out = append(out, logstore.Header{Key: h.Key, Value: h.Value})
	}
	return out, nil
}
