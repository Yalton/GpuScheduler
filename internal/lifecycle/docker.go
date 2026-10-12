package lifecycle

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
)

// dockerDriver talks to the Docker Engine API over its unix socket.
type dockerDriver struct {
	name   string
	client *http.Client
}

func newDocker(name, socket string) *dockerDriver {
	return &dockerDriver{name: name, client: &http.Client{Transport: &http.Transport{
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			var d net.Dialer
			return d.DialContext(ctx, "unix", socket)
		},
	}}}
}

func (d *dockerDriver) call(ctx context.Context, method, verb string) (*http.Response, error) {
	u := "http://docker/containers/" + url.PathEscape(d.name) + "/" + verb
	req, err := http.NewRequestWithContext(ctx, method, u, nil)
	if err != nil {
		return nil, err
	}
	return d.client.Do(req)
}

// post expects 204 (done) or 304 (already in that state).
func (d *dockerDriver) post(ctx context.Context, verb string) error {
	resp, err := d.call(ctx, http.MethodPost, verb)
	if err != nil {
		return fmt.Errorf("docker %s %s: %w", verb, d.name, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNoContent || resp.StatusCode == http.StatusNotModified {
		return nil
	}
	b, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
	return fmt.Errorf("docker %s %s: status %d: %s", verb, d.name, resp.StatusCode, b)
}

func (d *dockerDriver) Start(ctx context.Context) error { return d.post(ctx, "start") }
func (d *dockerDriver) Stop(ctx context.Context) error  { return d.post(ctx, "stop") }

// IsRunning reports State.Running; a missing container is not running.
func (d *dockerDriver) IsRunning(ctx context.Context) (bool, error) {
	resp, err := d.call(ctx, http.MethodGet, "json")
	if err != nil {
		return false, fmt.Errorf("docker inspect %s: %w", d.name, err)
	}
	defer resp.Body.Close()
	switch resp.StatusCode {
	case http.StatusOK:
	case http.StatusNotFound:
		return false, nil
	default:
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
		return false, fmt.Errorf("docker inspect %s: status %d: %s", d.name, resp.StatusCode, b)
	}
	var v struct{ State struct{ Running bool } }
	if err := json.NewDecoder(resp.Body).Decode(&v); err != nil {
		return false, fmt.Errorf("docker inspect %s: %w", d.name, err)
	}
	return v.State.Running, nil
}
