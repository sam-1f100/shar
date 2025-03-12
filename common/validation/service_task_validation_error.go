package validation

import "errors"

var (
	// ErrTaskSpecVersion is thrown when the task version.
	ErrTaskSpecVersion         = errors.New("invalid task spec version")
	// ErrServiceTaskNoMetadata is thrown when there is no metadata section present in the spec.
	ErrServiceTaskNoMetadata   = errors.New("no metadata section")
	// ErrServiceTaskDuration is thrown when the estimated duration is bad.
	ErrServiceTaskDuration     = errors.New("invalid max estimated duration")
	// ErrNoDefaultRetry is thrown when no default retry was provided.
	ErrNoDefaultRetry          = errors.New("no default retry section")
	// ErrServiceTaskNoParameters is thrown when there is no parameters section in the spec.
	ErrServiceTaskNoParameters = errors.New("no parameters section")
	// ErrServiceMockValue is thrown when the task is a mock, but there is no default value.
	ErrServiceMockValue        = errors.New("no mock value provided")
	// ErrServiceTaskNatsName is thrown when a name is not compatible with NATS.
	ErrServiceTaskNatsName     = errors.New("names must be compatible with NATS and contain no spaces or periods")
	// ErrInvalidRetry is thrown
	ErrInvalidRetry            = errors.New("no mock value provided")
)
