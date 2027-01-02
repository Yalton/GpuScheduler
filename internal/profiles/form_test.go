package profiles

import (
	"bytes"
	"fmt"
	"io"
	"mime/multipart"
	"net/http/httptest"
	"strings"
	"testing"

	"gpusched/internal/config"
)

type part struct{ name, file, value string }

// form builds a multipart body of parts, in order.
func form(t *testing.T, parts ...part) (contentType, body string) {
	t.Helper()
	var b bytes.Buffer
	w := multipart.NewWriter(&b)
	for _, p := range parts {
		pw, err := w.CreateFormField(p.name)
		if p.file != "" {
			pw, err = w.CreateFormFile(p.name, p.file)
		}
		if err != nil {
			t.Fatal(err)
		}
		io.WriteString(pw, p.value)
	}
	w.Close()
	return w.FormDataContentType(), b.String()
}

func matcher(t *testing.T, key string, rules ...config.Profile) *Matcher {
	t.Helper()
	m, err := New(&config.Profiles{Key: key, Rules: rules})
	if err != nil {
		t.Fatal(err)
	}
	return m
}

func TestFormKey(t *testing.T) {
	m := matcher(t, "form:resolution",
		config.Profile{Name: "small", VRAMMiB: 8000, Within: []string{"512"}},
		config.Profile{Name: "large", VRAMMiB: 16000, Within: []string{"1024"}})
	image := part{"image", "a.png", "\x89PNG\r\n--not-the-boundary\r\n"}
	res := func(v string) part { return part{"resolution", "", v} }
	type tc struct {
		name, contentType, body string
		peak                    int
	}
	multi := func(name string, peak int, parts ...part) tc {
		ct, b := form(t, parts...)
		return tc{name, ct, b, peak}
	}
	ct, whole := form(t, res("512"), image)
	const urlencoded = "application/x-www-form-urlencoded"
	for _, c := range []tc{
		multi("field first", 8000, res("512"), image),
		multi("field after the file", 16000, image, res("1024")),
		multi("spaces", 8000, res(" 512 "), image),
		multi("repeated, same", 8000, res("512"), res("512")),
		multi("repeated, different", 0, res("512"), res("1024")),
		multi("no field", 0, image),
		multi("empty field", 0, res(""), image),
		multi("unknown value", 0, res("1536"), image),
		multi("file under the field's name", 0, part{"resolution", "r.txt", "512"}, image),
		{"cut off after the field", ct, whole[:len(whole)-20], 0},
		{"wrong boundary", "multipart/form-data; boundary=x", whole, 0},
		{"no boundary", "multipart/form-data", whole, 0},
		{"no content type", "", whole, 0},
		{"json", "application/json", `{"resolution":"512"}`, 0},
		{"urlencoded", urlencoded, "a=b&resolution=1024", 16000},
		{"urlencoded, bad escape", urlencoded, "resolution=512&a=%zz", 0},
		{"empty", ct, "", 0},
	} {
		r := httptest.NewRequest("POST", "/job", strings.NewReader(c.body))
		r.Header.Set("Content-Type", c.contentType)
		if peak, _ := m.Match(r); peak != c.peak {
			t.Errorf("%s: peak %d, want %d", c.name, peak, c.peak)
		}
		if b, _ := io.ReadAll(r.Body); string(b) != c.body {
			t.Errorf("%s: body changed", c.name)
		}
	}
}

func TestFormTooLargeBodyPassesThrough(t *testing.T) {
	m := matcher(t, "form:resolution", config.Profile{Name: "small", VRAMMiB: 8000, Within: []string{"512"}})
	ct, body := form(t, part{"resolution", "", "512"}, part{"image", "a.png", strings.Repeat("x", 500)})
	m.limit = 300 // the field lies within it, the whole body does not
	r := httptest.NewRequest("POST", "/job", strings.NewReader(body))
	r.Header.Set("Content-Type", ct)
	if peak, _ := m.Match(r); peak != 0 {
		t.Errorf("peak %d, want 0", peak)
	}
	if b, _ := io.ReadAll(r.Body); string(b) != body {
		t.Error("body changed")
	}
}

// A speech server that picks its backend by the model field: only the model
// names listed get the small reservation (gpusched-rrp).
func TestFormKeyModelName(t *testing.T) {
	m := matcher(t, "form:model", config.Profile{Name: "whisper", VRAMMiB: 6000, Within: []string{"whisper-1"}})
	audio := part{"file", "a.wav", "RIFF"}
	for model, want := range map[string]int{"whisper-1": 6000, "parakeet-tdt": 0, "": 0} {
		parts := []part{audio}
		if model != "" {
			parts = append(parts, part{"model", "", model})
		}
		ct, body := form(t, parts...)
		r := httptest.NewRequest("POST", "/v1/audio/transcriptions", strings.NewReader(body))
		r.Header.Set("Content-Type", ct)
		if peak, _ := m.Match(r); peak != want {
			t.Errorf("model %q: peak %d, want %d", model, peak, want)
		}
	}
}

func TestBadKeyForms(t *testing.T) {
	for _, key := range []string{"", "form:", "resolution", "header:X"} {
		_, err := New(&config.Profiles{Key: key, Rules: []config.Profile{{Name: "a", VRAMMiB: 1, Within: []string{"x"}}}})
		if err == nil || !strings.Contains(fmt.Sprint(err), "form:<field>") {
			t.Errorf("key %q: error %v", key, err)
		}
	}
}
