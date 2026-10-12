package attrib

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"strings"
	"time"
)

// Container is one running Docker container.
type Container struct {
	ID     string            `json:"Id"`
	Names  []string          `json:"Names"` // with a leading "/", as the API gives them
	Labels map[string]string `json:"Labels"`
}

// Name is the container's first name without the leading "/".
func (c Container) Name() string {
	if len(c.Names) == 0 {
		return ""
	}
	return strings.TrimPrefix(c.Names[0], "/")
}

// ContainerLister lists running containers. DockerAPI implements it.
type ContainerLister interface {
	ListContainers(ctx context.Context) ([]Container, error)
}

// DefaultDockerSocket is used when DOCKER_HOST is not a unix:// URL.
const DefaultDockerSocket = "/var/run/docker.sock"

// DockerAPI talks to the Docker Engine API over its unix socket.
type DockerAPI struct {
	Socket string
	client *http.Client
}

// NewDockerAPI returns a client for the socket at path. An empty path means
// DOCKER_HOST if it is a unix:// URL, else DefaultDockerSocket.
func NewDockerAPI(path string) *DockerAPI {
	if path == "" {
		path = DefaultDockerSocket
		if h, ok := strings.CutPrefix(os.Getenv("DOCKER_HOST"), "unix://"); ok && h != "" {
			path = h
		}
	}
	var d net.Dialer
	return &DockerAPI{
		Socket: path,
		client: &http.Client{
			Timeout: 5 * time.Second,
			Transport: &http.Transport{
				DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
					return d.DialContext(ctx, "unix", path)
				},
			},
		},
	}
}

// ListContainers calls GET /containers/json (running containers only).
func (d *DockerAPI) ListContainers(ctx context.Context) ([]Container, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://docker/containers/json", nil)
	if err != nil {
		return nil, err
	}
	resp, err := d.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("docker %s: %w", d.Socket, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return nil, fmt.Errorf("docker %s: GET /containers/json: %s: %s", d.Socket, resp.Status, strings.TrimSpace(string(b)))
	}
	var cs []Container
	if err := json.NewDecoder(resp.Body).Decode(&cs); err != nil {
		return nil, fmt.Errorf("docker %s: decoding /containers/json: %w", d.Socket, err)
	}
	return cs, nil
}
