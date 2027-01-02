// Package profiles picks a job's reservation from its request body, for a
// service that runs workloads of very different sizes in one process
// (docs/design.md section 4, profiles block). ComfyUI is the case: a
// Qwen-Image job needs about 10 GB, a Wan video job the whole GPU, and only
// the workflow in POST /prompt says which one is coming. TRELLIS is another:
// the resolution field of its multipart upload decides.
package profiles

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"mime"
	"mime/multipart"
	"net/http"
	"net/url"
	"strings"

	"github.com/itchyny/gojq"

	"gpusched/internal/config"
)

// MaxBodyBytes is the largest body read. A larger one is passed through
// untouched and the job gets the service's own peak.
const MaxBodyBytes = 16 << 20

// Matcher evaluates profiles.key on a request body and finds the rule whose
// values cover everything the body names.
type Matcher struct {
	code  *gojq.Code // json: key
	field string     // form: key
	rules []rule
	jobs  []config.Matcher
	idle  int
	limit int64
}

type rule struct {
	name   string
	peak   int
	within map[string]bool
}

// New compiles p. When p has only idle_mib + jobs (no rules), Key may be empty
// and every job request gets the service's own peak (gpusched-7x0).
func New(p *config.Profiles) (*Matcher, error) {
	m := &Matcher{jobs: p.Jobs, idle: p.IdleMiB, limit: MaxBodyBytes}
	if p.Key != "" || len(p.Rules) > 0 {
		if m.field = p.FormField(); m.field == "" {
			code, err := p.JSONExpr()
			if err != nil {
				return nil, fmt.Errorf("profiles.key: %w", err)
			}
			m.code = code
		}
	}
	for _, r := range p.Rules {
		w := map[string]bool{}
		for _, f := range r.Within {
			w[f] = true
		}
		m.rules = append(m.rules, rule{name: r.Name, peak: r.VRAMMiB, within: w})
	}
	return m, nil
}

// Peak is a request's peak and why: the rule's peak and name for a matching
// job, idle_mib and "idle" for a request that is not a job (profiles.jobs),
// or 0 and "" for the service's own peak. light means the request is light or
// upgraded (it is then not read). r.Body is always left readable from the
// start, so the upstream receives it unchanged.
func (m *Matcher) Peak(r *http.Request, light bool) (peak int, name string) {
	if m.idle > 0 && (light || !m.isJob(r)) {
		return m.idle, "idle"
	}
	if light {
		return 0, ""
	}
	return m.Match(r)
}

func (m *Matcher) isJob(r *http.Request) bool {
	for _, j := range m.jobs {
		if j.Match(r.Method, r.URL.Path) {
			return true
		}
	}
	return false
}

// Match returns the peak and rule name for r's body, or 0 and "" for the
// service's own peak. r.Body is always left readable from the start, so the
// upstream receives it unchanged.
func (m *Matcher) Match(r *http.Request) (peak int, name string) {
	if len(m.rules) == 0 || r.Body == nil || r.Body == http.NoBody {
		return 0, ""
	}
	buf, err := io.ReadAll(io.LimitReader(r.Body, m.limit+1))
	if int64(len(buf)) > m.limit || err != nil {
		r.Body = readCloser{io.MultiReader(bytes.NewReader(buf), r.Body), r.Body}
		return 0, ""
	}
	r.Body.Close()
	r.Body = io.NopCloser(bytes.NewReader(buf))
	r.GetBody = func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(buf)), nil }
	if m.field != "" {
		return m.fromForm(r.Header.Get("Content-Type"), buf)
	}
	return m.FromJSON(buf)
}

// fromForm is Match on a multipart/form-data or URL-encoded body.
func (m *Matcher) fromForm(contentType string, b []byte) (peak int, name string) {
	vals, ok := formValues(contentType, b, m.field)
	if !ok {
		return 0, ""
	}
	return m.rule(vals)
}

// formValues collects every value of field. A part may come anywhere in the
// body, so all of it is read. ok is false for a body that is not a complete
// form, and for a file under that name.
func formValues(contentType string, b []byte, field string) (vals []string, ok bool) {
	mt, params, err := mime.ParseMediaType(contentType)
	if err != nil {
		return nil, false
	}
	switch mt {
	case "application/x-www-form-urlencoded":
		q, err := url.ParseQuery(string(b))
		if err != nil {
			return nil, false
		}
		vals = q[field]
	case "multipart/form-data":
		mr := multipart.NewReader(bytes.NewReader(b), params["boundary"])
		for {
			p, err := mr.NextRawPart()
			if err == io.EOF {
				break
			}
			if err != nil {
				return nil, false
			}
			if p.FormName() != field {
				continue
			}
			v, err := io.ReadAll(p)
			if err != nil || p.FileName() != "" {
				return nil, false
			}
			vals = append(vals, string(v))
		}
	default:
		return nil, false
	}
	for i, v := range vals {
		vals[i] = strings.TrimSpace(v)
	}
	return vals, true
}

// FromJSON is Match on a JSON document.
func (m *Matcher) FromJSON(b []byte) (peak int, name string) {
	var v any
	if err := json.Unmarshal(b, &v); err != nil {
		return 0, ""
	}
	vals, ok := m.values(v)
	if !ok {
		return 0, ""
	}
	return m.rule(vals)
}

// rule is the first rule that lists every one of vals, or 0 and "".
func (m *Matcher) rule(vals []string) (peak int, name string) {
	if len(vals) == 0 {
		return 0, ""
	}
	for _, r := range m.rules {
		all := true
		for _, f := range vals {
			if !r.within[f] {
				all = false
				break
			}
		}
		if all {
			return r.peak, r.name
		}
	}
	return 0, ""
}

// values collects every string the key yields, flattening arrays. Anything
// else it yields (a number, an object, an error) makes the body unmatched.
func (m *Matcher) values(v any) ([]string, bool) {
	var out []string
	var add func(x any) bool
	add = func(x any) bool {
		switch t := x.(type) {
		case string:
			if t = strings.TrimSpace(t); t != "" {
				out = append(out, t)
			}
			return true
		case []any:
			for _, e := range t {
				if !add(e) {
					return false
				}
			}
			return true
		case nil:
			return true
		default:
			return false
		}
	}
	it := m.code.Run(v)
	for {
		x, ok := it.Next()
		if !ok {
			return out, true
		}
		if _, isErr := x.(error); isErr {
			return nil, false
		}
		if !add(x) {
			return nil, false
		}
	}
}

type readCloser struct {
	io.Reader
	io.Closer
}
