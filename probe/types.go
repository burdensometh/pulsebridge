package probe

import "time"

type Kind string

const (
	Startup   Kind = "startup"
	Readiness Kind = "readiness"
	Liveness  Kind = "liveness"
)

type Policy struct {
	Period           time.Duration `json:"period"`
	Timeout          time.Duration `json:"timeout"`
	SuccessThreshold int           `json:"success_threshold"`
	FailureThreshold int           `json:"failure_threshold"`
	InitialDelay     time.Duration `json:"initial_delay"`
}

func DefaultPolicies() map[Kind]Policy {
	return map[Kind]Policy{
		Startup:   {Period: time.Second, Timeout: 500 * time.Millisecond, SuccessThreshold: 2, FailureThreshold: 6},
		Readiness: {Period: time.Second, Timeout: 500 * time.Millisecond, SuccessThreshold: 2, FailureThreshold: 2},
		Liveness:  {Period: 2 * time.Second, Timeout: time.Second, SuccessThreshold: 1, FailureThreshold: 3, InitialDelay: time.Second},
	}
}

type Observation struct {
	Instance   string        `json:"instance"`
	Generation uint64        `json:"generation"`
	Session    uint64        `json:"session"`
	Kind       Kind          `json:"kind"`
	Sequence   uint64        `json:"sequence"`
	StartedAt  time.Time     `json:"started_at"`
	FinishedAt time.Time     `json:"finished_at"`
	Success    bool          `json:"success"`
	StatusCode int           `json:"status_code,omitempty"`
	Latency    time.Duration `json:"latency"`
	Detail     string        `json:"detail,omitempty"`
}

type Condition struct {
	Known              bool      `json:"known"`
	Healthy            bool      `json:"healthy"`
	ConsecutiveSuccess int       `json:"consecutive_success"`
	ConsecutiveFailure int       `json:"consecutive_failure"`
	LastSequence       uint64    `json:"last_sequence"`
	LastTransition     time.Time `json:"last_transition"`
	LastObservation    time.Time `json:"last_observation"`
	LastDetail         string    `json:"last_detail,omitempty"`
}

type InstanceState struct {
	Instance         string             `json:"instance"`
	Generation       uint64             `json:"generation"`
	Session          uint64             `json:"session"`
	StartedAt        time.Time          `json:"started_at"`
	SessionStartedAt time.Time          `json:"session_started_at"`
	Conditions       map[Kind]Condition `json:"conditions"`
}
