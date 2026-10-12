// Package lifecycle starts and stops GPU services. The drivers (docker,
// compose, systemd, command, none) come in a later bead; this file only
// defines the interface the scheduler depends on.
package lifecycle

import "context"

// Driver controls one service.
type Driver interface {
	Start(ctx context.Context) error
	Stop(ctx context.Context) error
	IsRunning(ctx context.Context) (bool, error)
}
