package api

import (
	"fmt"
	"syscall"
	"time"
)

type Child struct {
	Name        string            `json:"name" validate:"required"`
	Annotations map[string]string `json:"annotations,omitempty"`
	Init        []Exec            `json:"init"`
	Main        Exec              `json:"main" validate:"required"`
	HealthCheck *HealthCheck      `json:"healthCheck,omitempty"`
	// OneShot indicates that the child is expected to run and exit relatively
	// quickly. OneShot children will not be reported healthy until they _exit_.
	//
	// For children that should not be restarted, but otherwise have normal health
	// checks, use the NoRestart field.
	OneShot bool `json:"oneShot,omitempty"`
	// NoRestart indicates that the child should not be automatically restarted if
	// it exits. This is can be helpful for launch configurations where the stack
	// should be started and then waited upon, or where special interventions are
	// required to restart the child.
	NoRestart bool `json:"noRestart,omitempty"`
	// RestartLimit is the maximum number of consecutive failed automatic
	// restart attempts allowed before the child enters a terminal error state
	// (state "error" with RestartExhausted set) and is no longer restarted
	// automatically. An explicit Start resets the failure streak and the counter.
	//
	// A value of zero selects [DefaultRestartLimit]. A negative value disables
	// the limit and restarts indefinitely (the legacy behavior).
	RestartLimit int `json:"restartLimit,omitempty"`
	// RestartDelayMs is the delay between a failed exit and the next automatic
	// restart, in milliseconds. Zero selects the daemon default (one second).
	// Tests and fast acceptance scenarios use small values.
	RestartDelayMs int `json:"restartDelayMs,omitempty"`
}

// DefaultRestartLimit is the restart cap used when a Child does not specify
// one (RestartLimit == 0).
const DefaultRestartLimit = 5

const (
	// AnnotationGroup is a key to use in [Child.Annotations] to mark children in
	// logical groups. For example, infrastructure that shouldn't be stopped by
	// default can be put in a separate group.
	AnnotationGroup = "group"
)

type Exec struct {
	Cmd     string            `json:"cmd" validate:"required"`
	Args    []string          `json:"args"`
	Cwd     string            `json:"cwd,omitzero"`
	Env     map[string]string `json:"env"`
	Logfile string            `json:"logfile,omitzero"`
}

type ExecState string

const (
	ExecNotStarted ExecState = "not-started"
	ExecRunning    ExecState = "running"
	ExecStopping   ExecState = "stopping"
	ExecEnded      ExecState = "ended"
)

type ExecStatus struct {
	State      ExecState  `json:"state"`
	StartErr   string     `json:"startErr"`
	Pid        int        `json:"pid,omitzero"`
	Group      string     `json:"group,omitzero"`
	ExitCode   int        `json:"exitCode"`
	ExitSignal int        `json:"exitSignal,omitzero"`
	Usage      *ExecUsage `json:"usage,omitempty"`
}

type ExecUsage struct {
	UserSecs        float64 `json:"userSecs"`
	SystemSecs      float64 `json:"systemSecs"`
	MemoryBytes     uint64  `json:"memoryBytes"`
	MemoryPeakBytes uint64  `json:"memoryPeak"`
}

func (s ExecStatus) DescribeExit() string {
	if s.ExitCode == 0 {
		return "success"
	} else if s.ExitSignal != 0 {
		sig := syscall.Signal(s.ExitSignal)
		// normally exit code is -1 if it died with a signal, but be safe against
		// other platforms or behavior changes
		if s.ExitCode == -1 {
			return fmt.Sprintf("signal %d=%s", sig, sig)
		}
		return fmt.Sprintf("code %d (signal %d=%s)", s.ExitCode, sig, sig)
	} else {
		return fmt.Sprintf("code %d", s.ExitCode)
	}
}

type HealthStatus struct {
	Healthy       bool       `json:"healthy"`
	LastHealthy   *time.Time `json:"lastHealthy,omitempty"`
	LastUnhealthy *time.Time `json:"lastUnhealthy,omitempty"`
}

type ChildStatus struct {
	State  ChildState   `json:"state"`
	Init   []ExecStatus `json:"init"`
	Main   ExecStatus   `json:"main"`
	Health HealthStatus `json:"health"`
	// RestartCount is the number of consecutive failed restart attempts in the
	// current failure streak. It is reset by an explicit Start and after the
	// process has run stably for the configured stability window.
	RestartCount int `json:"restartCount,omitempty"`
	// RestartLimit is the cap applied to RestartCount for this child
	// (-1 means unlimited).
	RestartLimit int `json:"restartLimit,omitempty"`
	// Restarting is true while an automatic restart is scheduled but has not
	// happened yet (the restart wait window). A Stop arriving in this window
	// cancels the pending restart.
	Restarting bool `json:"restarting,omitempty"`
	// RestartExhausted is true once RestartCount reached RestartLimit: the child
	// is in the terminal error state and will not be restarted until an explicit
	// Start.
	RestartExhausted bool `json:"restartExhausted,omitempty"`
	// Reason carries a human-readable explanation of the current terminal or
	// unusual state, e.g. why restarting stopped.
	Reason string `json:"reason,omitempty"`
}

type ChildState string

const (
	ChildStopped     ChildState = "stopped"
	ChildInitRunning ChildState = "init-running"
	ChildInitError   ChildState = "init-error"
	ChildRunning     ChildState = "running"
	ChildStopping    ChildState = "stopping"
	ChildDone        ChildState = "done"
	ChildError       ChildState = "error"
)

type ChildWithStatus struct {
	Child
	Status ChildStatus `json:"status"`
}

type ChildSummary struct {
	Name        string            `json:"name"`
	Annotations map[string]string `json:"annotations,omitempty"`
	State       ChildState        `json:"state"`
	Pid         int               `json:"pid,omitzero"`
	Healthy     *bool             `json:"healthy,omitzero"`
}

type HealthCheck struct {
	Http           *HttpHealthCheck `json:"http,omitempty" validate:"required"`
	TimeoutSeconds int              `json:"timeout" validate:"required,gt=0"`
}

// FUTURE: add more health check types, validate via `required_without_all=<others>,excluded_with=<others>`

type HttpHealthCheck struct {
	Scheme   string `json:"scheme,omitzero" validate:"oneof=http https"`
	Insecure bool   `json:"insecure,omitzero"`
	Port     int    `json:"port" validate:"required,gt=0,lte=65535"`
	Path     string `json:"path" validate:"required"`
}
