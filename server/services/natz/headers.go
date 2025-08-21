package natz

import (
	"strconv"

	"gitlab.com/shar-workflow/shar/internal"
)

// Header defines the key and value of a nats message header
type Header struct {
	Key   string
	Value string
}

// WithEmbargo allows the specification of an embargo time on a workflow state message
func WithEmbargo(embargo int) Header { //nolint
	return Header{
		Key:   internal.EmbargoNatsHeader,
		Value: strconv.Itoa(embargo),
	}
}
