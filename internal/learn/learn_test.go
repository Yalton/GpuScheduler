package learn

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

type clock struct{ t time.Time }

func (c *clock) now() time.Time { return c.t }

type rec struct{ calls [][2]any }

func (r *rec) on(u string, m int) { r.calls = append(r.calls, [2]any{u, m}) }

func newL(t *testing.T, path string, r *rec, c *clock) *Learner {
	t.Helper()
	return New(Options{StatePath: path, OnPeak: r.on, Now: c.now, Logf: t.Logf})
}

func job(l *Learner, unit string, mib int) {
	l.JobStarted(unit)
	l.Observe(time.Time{}, map[string]int{unit: mib / 2})
	l.Observe(time.Time{}, map[string]int{unit: mib})
	l.JobEnded(unit)
}

func TestWindow20(t *testing.T) {
	c := &clock{time.Unix(1000, 0)}
	r := &rec{}
	l := newL(t, "", r, c)
	job(l, "a", 9000)
	for i := 0; i < 19; i++ {
		job(l, "a", 1000)
	}
	if got := l.Peak("a"); got != 9000 {
		t.Fatalf("after 20 jobs peak=%d", got)
	}
	job(l, "a", 1000) // big job is now 21 jobs ago
	if got := l.Peak("a"); got != 1000 {
		t.Fatalf("after 21 jobs peak=%d", got)
	}
	last := r.calls[len(r.calls)-1]
	if last != [2]any{"a", 1000} {
		t.Fatalf("last callback %v", last)
	}
}

func TestOnPeakOnlyOnChange(t *testing.T) {
	c := &clock{time.Unix(1000, 0)}
	r := &rec{}
	l := newL(t, "", r, c)
	job(l, "a", 500)
	job(l, "a", 400)
	job(l, "a", 500)
	if len(r.calls) != 1 {
		t.Fatalf("calls=%v", r.calls)
	}
	job(l, "a", 800)
	if len(r.calls) != 2 || r.calls[1][1] != 800 {
		t.Fatalf("calls=%v", r.calls)
	}
}

func TestNoSamplesContributesNothing(t *testing.T) {
	c := &clock{time.Unix(1000, 0)}
	r := &rec{}
	l := newL(t, "", r, c)
	l.JobStarted("a")
	l.JobEnded("a")
	l.Observe(time.Time{}, map[string]int{"a": 700}) // no active job
	if l.Peak("a") != 0 || len(r.calls) != 0 {
		t.Fatalf("peak=%d calls=%v", l.Peak("a"), r.calls)
	}
	if l.LastUsed("a").IsZero() {
		t.Fatal("last used should still be set")
	}
}

func TestRestartPersistence(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state.json")
	c := &clock{time.Unix(1000, 0)}
	l := newL(t, path, &rec{}, c)
	job(l, "a", 3000)
	job(l, "b/m", 5000)
	c.t = c.t.Add(time.Minute)
	job(l, "a", 2000)
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	r := &rec{}
	l2 := newL(t, path, r, c)
	if l2.Peak("a") != 3000 || l2.Peak("b/m") != 5000 {
		t.Fatalf("peaks %d %d", l2.Peak("a"), l2.Peak("b/m"))
	}
	got := map[string]int{}
	for _, cl := range r.calls {
		got[cl[0].(string)] = cl[1].(int)
	}
	if len(r.calls) != 2 || got["a"] != 3000 || got["b/m"] != 5000 {
		t.Fatalf("calls %v", r.calls)
	}
	if !l2.LastUsed("a").Equal(c.t) {
		t.Fatalf("lastused %v want %v", l2.LastUsed("a"), c.t)
	}
	// window survives restart
	for i := 0; i < 18; i++ {
		job(l2, "a", 100)
	}
	if l2.Peak("a") != 3000 {
		t.Fatalf("peak %d", l2.Peak("a"))
	}
	job(l2, "a", 100)
	if l2.Peak("a") != 2000 {
		t.Fatalf("peak %d", l2.Peak("a"))
	}
}

func TestCorruptAndMissingIgnored(t *testing.T) {
	dir := t.TempDir()
	r := &rec{}
	c := &clock{time.Unix(1000, 0)}
	newL(t, filepath.Join(dir, "none.json"), r, c)
	bad := filepath.Join(dir, "bad.json")
	os.WriteFile(bad, []byte("{not json"), 0o644)
	l := newL(t, bad, r, c)
	if len(r.calls) != 0 || l.Peak("a") != 0 {
		t.Fatal("unexpected state")
	}
	job(l, "a", 100)
	if err := l.Flush(); err != nil {
		t.Fatal(err)
	}
	if newL(t, bad, &rec{}, c).Peak("a") != 100 {
		t.Fatal("rewrite failed")
	}
}

func TestThrottleAndFlush(t *testing.T) {
	path := filepath.Join(t.TempDir(), "s.json")
	c := &clock{time.Unix(1000, 0)}
	l := newL(t, path, &rec{}, c)
	job(l, "a", 100)
	if _, err := os.Stat(path); err == nil {
		t.Fatal("written too early")
	}
	c.t = c.t.Add(31 * time.Second)
	job(l, "a", 100)
	if _, err := os.Stat(path); err != nil {
		t.Fatal("expected write after 30s")
	}
}

func TestAtomicWriteFailure(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "s.json")
	c := &clock{time.Unix(1000, 0)}
	l := newL(t, path, &rec{}, c)
	job(l, "a", 100)
	if err := l.Flush(); err != nil {
		t.Fatal(err)
	}
	before, _ := os.ReadFile(path)
	job(l, "a", 900)
	// Real failure: target is a directory, so rename fails after temp write.
	bad := filepath.Join(dir, "sub")
	os.Mkdir(bad, 0o755)
	os.WriteFile(filepath.Join(bad, "keep"), nil, 0o644)
	if err := writeFileAtomic(bad, []byte("x")); err == nil {
		t.Fatal("expected error")
	}
	ents, _ := os.ReadDir(dir)
	for _, e := range ents {
		if e.Name() != "s.json" && e.Name() != "sub" {
			t.Fatalf("leftover %s", e.Name())
		}
	}
	// Injected failure: old file intact, error returned, retried later.
	l.writeFile = func(string, []byte) error { return errors.New("boom") }
	if err := l.Flush(); err == nil {
		t.Fatal("expected error")
	}
	after, _ := os.ReadFile(path)
	if string(before) != string(after) {
		t.Fatal("state file changed on failure")
	}
	l.writeFile = writeFileAtomic
	if err := l.Flush(); err != nil {
		t.Fatal(err)
	}
	if newL(t, path, &rec{}, c).Peak("a") != 900 {
		t.Fatal("retry not persisted")
	}
}
