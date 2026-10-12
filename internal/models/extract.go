// Package models is the model mode of multi-model servers such as Ollama
// (docs/design.md section 4, models block): it reads the model a request is
// for, makes each model its own scheduling unit, unloads one model with the
// templated models.unload action, and reconciles loaded models (and their
// VRAM) from models.loaded.probe, i.e. /api/ps.
package models

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"

	"github.com/itchyny/gojq"
)

// MaxBodyBytes is the largest request body read to find the model. A larger
// body is passed through untouched and the request goes to the service unit.
const MaxBodyBytes = 16 << 20

// Extractor finds the model in a request body with models.key
// ("json:<jq path>", e.g. "json:.model").
type Extractor struct {
	code  *gojq.Code
	limit int64
}

// NewExtractor compiles key.
func NewExtractor(key string) (*Extractor, error) {
	path, ok := strings.CutPrefix(key, "json:")
	if !ok {
		return nil, fmt.Errorf("models.key %q: want json:<path>", key)
	}
	q, err := gojq.Parse(path)
	if err != nil {
		return nil, fmt.Errorf("models.key %q: %w", key, err)
	}
	code, err := gojq.Compile(q)
	if err != nil {
		return nil, fmt.Errorf("models.key %q: %w", key, err)
	}
	return &Extractor{code: code, limit: MaxBodyBytes}, nil
}

// Model returns the model named in r's body, or "" if the body is empty, not
// JSON, too large or names no model. r.Body is always restored so the
// upstream receives it unchanged.
func (e *Extractor) Model(r *http.Request) string {
	if r.Body == nil || r.Body == http.NoBody {
		return ""
	}
	buf, err := io.ReadAll(io.LimitReader(r.Body, e.limit+1))
	if int64(len(buf)) > e.limit || err != nil {
		// Too large, or a read error: hand the upstream what was read
		// followed by the rest, and let it deal with the body.
		r.Body = readCloser{io.MultiReader(bytes.NewReader(buf), r.Body), r.Body}
		return ""
	}
	r.Body.Close()
	r.Body = io.NopCloser(bytes.NewReader(buf))
	r.GetBody = func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(buf)), nil }
	return e.FromJSON(buf)
}

// FromJSON evaluates the key on a JSON document; "" unless it yields a
// non-empty string.
func (e *Extractor) FromJSON(b []byte) string {
	var v any
	if err := json.Unmarshal(b, &v); err != nil {
		return ""
	}
	out, ok := e.code.Run(v).Next()
	if !ok {
		return ""
	}
	s, _ := out.(string)
	return strings.TrimSpace(s)
}

type readCloser struct {
	io.Reader
	io.Closer
}
