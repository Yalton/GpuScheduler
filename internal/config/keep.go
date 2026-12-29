package config

import (
	"errors"
	"fmt"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

// DefaultKeepSettle is keep_loaded.settle when it is left out.
const DefaultKeepSettle = 30 * time.Second

// KeepLoaded keeps a service loaded while nothing else needs its VRAM: it is
// loaded at start, evicted after every other idle service, and loaded again,
// without a request, once there is room and nothing is waiting (design
// section 5). Written as true, or as a mapping to set the fields.
type KeepLoaded struct {
	// Settle is how long there must have been room, with nothing queued,
	// before the service is loaded again.
	Settle *Duration `yaml:"settle"`
	// VRAMMiB is what loading reserves: the most the service holds while it
	// loads and warms, not the smaller amount it holds idle afterwards. 0:
	// the service's peak.
	VRAMMiB int `yaml:"vram_mib"`
	// Warm makes a service that loads its model on the first request load it
	// now. nil: starting the service is enough.
	Warm *Warm `yaml:"warm"`

	off bool // keep_loaded: false
}

// Warm is one way to load the model: an HTTP call to the upstream, or a
// command run inside the service's container.
type Warm struct {
	HTTP *HTTPAction `yaml:"http"`
	Exec []string    `yaml:"exec"`
}

func (k *KeepLoaded) UnmarshalYAML(n *yaml.Node) error {
	if n.Kind == yaml.ScalarNode {
		var on bool
		if err := n.Decode(&on); err != nil {
			return fmt.Errorf("line %d: keep_loaded: want true, false or a mapping", n.Line)
		}
		k.off = !on
		return nil
	}
	type plain KeepLoaded // no UnmarshalYAML
	return decodeStrict(n, (*plain)(k))
}

// applyKeepDefaults resolves keep_loaded: false to nil and fills in the rest.
// A kept service has no idle stop unless it asks for one, which validate
// refuses.
func (s *Service) applyKeepDefaults() {
	if s.KeepLoaded == nil {
		return
	}
	if s.KeepLoaded.off {
		s.KeepLoaded = nil
		return
	}
	orDefault(&s.KeepLoaded.Settle, DefaultKeepSettle)
	orDefault(&s.IdleStopAfter, 0)
}

func (s *Service) validateKeep() error {
	k := s.KeepLoaded
	if k == nil {
		return nil
	}
	var errs []error
	if s.Models != nil {
		errs = append(errs, errors.New("not supported together with models"))
	}
	if s.IdleStopAfter.Duration > 0 {
		errs = append(errs, errors.New("cannot be combined with idle_stop_after: the service would be loaded again after every idle stop"))
	}
	if k.Settle.Duration < 0 {
		errs = append(errs, errors.New("settle: must not be negative"))
	}
	if k.VRAMMiB < 0 {
		errs = append(errs, errors.New("vram_mib: must not be negative"))
	}
	if w := k.Warm; w != nil {
		if err := w.validate(s.Lifecycle.Driver); err != nil {
			errs = append(errs, fmt.Errorf("warm: %w", err))
		}
	}
	return errors.Join(errs...)
}

func (w *Warm) validate(driver string) error {
	switch {
	case (w.HTTP == nil) == (len(w.Exec) == 0):
		return errors.New("set either http or exec")
	case w.HTTP != nil:
		return Action{HTTP: w.HTTP}.validate(driver)
	case driver != "docker" && driver != "compose":
		return fmt.Errorf("exec: needs driver docker or compose, not %q", driver)
	case strings.TrimSpace(w.Exec[0]) == "":
		return errors.New("exec: the command is empty")
	}
	return nil
}
