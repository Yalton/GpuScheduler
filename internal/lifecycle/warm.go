package lifecycle

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"

	"gpusched/internal/config"
)

// Execer is a Driver that can run a command inside its running service.
type Execer interface {
	// Exec runs argv and returns nil if it exits 0.
	Exec(ctx context.Context, argv []string) error
}

// Warm runs svc's keep_loaded.warm action, which makes a service that loads
// its model on the first request load it now. Without one it does nothing.
// It is bounded by ctx only: loading a model may take minutes.
func Warm(ctx context.Context, svc *config.Service, drv Driver) error {
	if svc.KeepLoaded == nil || svc.KeepLoaded.Warm == nil {
		return nil
	}
	w := svc.KeepLoaded.Warm
	if w.HTTP != nil {
		return (&Unloader{Client: &http.Client{}}).doHTTP(ctx, svc, w.HTTP, UnloadData{})
	}
	x, ok := drv.(Execer)
	if !ok {
		return fmt.Errorf("service %s: driver %s cannot run a command", svc.Name, svc.Lifecycle.Driver)
	}
	return x.Exec(ctx, w.Exec)
}

func (d *composeDriver) Exec(ctx context.Context, argv []string) error {
	args := append([]string{"compose", "-f", d.file, "exec", "-T", d.service}, argv...)
	out, err := d.run.Run(ctx, "docker", args...)
	if err != nil {
		return cmdErr("docker compose exec "+d.service, tail(out), err)
	}
	return nil
}

// execOutput is how much of a failed command's output an error quotes.
const execOutput = 512

func tail(b []byte) []byte { return b[max(0, len(b)-execOutput):] }

// tailWriter keeps the last execOutput bytes written to it.
type tailWriter struct{ b []byte }

func (t *tailWriter) Write(p []byte) (int, error) {
	t.b = append([]byte(nil), tail(append(t.b, p...))...)
	return len(p), nil
}

// Exec runs argv in the container: create the exec, start it, read its output
// until it ends, then ask for the exit code. Cancelling ctx stops waiting but
// not the command; it ends with the container.
func (d *dockerDriver) Exec(ctx context.Context, argv []string) error {
	fail := func(err error) error { return fmt.Errorf("docker exec %s: %w", d.name, err) }
	var created struct{ ID string }
	// Tty: plain output instead of Docker's multiplexed stream.
	if err := d.json(ctx, http.MethodPost, "/containers/"+url.PathEscape(d.name)+"/exec",
		map[string]any{"AttachStdout": true, "AttachStderr": true, "Tty": true, "Cmd": argv}, &created); err != nil {
		return fail(err)
	}
	if created.ID == "" {
		return fail(errors.New("no exec id"))
	}
	resp, err := d.send(ctx, http.MethodPost, "/exec/"+url.PathEscape(created.ID)+"/start", map[string]any{"Tty": true})
	if err != nil {
		return fail(err)
	}
	defer resp.Body.Close()
	var out tailWriter
	if _, err := io.Copy(&out, resp.Body); err != nil {
		return fail(err)
	}
	var state struct {
		Running  bool
		ExitCode int
	}
	if err := d.json(ctx, http.MethodGet, "/exec/"+url.PathEscape(created.ID)+"/json", nil, &state); err != nil {
		return fail(err)
	}
	if state.Running {
		return fail(errors.New("output ended but the command still runs"))
	}
	if state.ExitCode != 0 {
		return fail(fmt.Errorf("exit code %d: %s", state.ExitCode, bytes.TrimSpace(out.b)))
	}
	return nil
}

// send makes one Engine API call with a JSON body; any 2xx is success.
func (d *dockerDriver) send(ctx context.Context, method, path string, body any) (*http.Response, error) {
	var r io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return nil, err
		}
		r = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, "http://docker"+path, r)
	if err != nil {
		return nil, err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := d.client.Do(req)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
		resp.Body.Close()
		return nil, fmt.Errorf("status %d: %s", resp.StatusCode, bytes.TrimSpace(b))
	}
	return resp, nil
}

func (d *dockerDriver) json(ctx context.Context, method, path string, body, into any) error {
	resp, err := d.send(ctx, method, path, body)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	return json.NewDecoder(resp.Body).Decode(into)
}
