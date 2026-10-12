package config

import (
	"path/filepath"
	"testing"
)

// TestExamplesLoad loads every shipped example and deployment config.
func TestExamplesLoad(t *testing.T) {
	var files []string
	for _, pat := range []string{"../../examples/*.yaml", "../../deploy/*/gpusched.yaml"} {
		m, err := filepath.Glob(pat)
		if err != nil {
			t.Fatal(err)
		}
		files = append(files, m...)
	}
	if len(files) == 0 {
		t.Fatal("no example configs found")
	}
	for _, f := range files {
		t.Run(f, func(t *testing.T) {
			if _, err := Load(f); err != nil {
				t.Fatal(err)
			}
		})
	}
}
