package data

// Result represents a result of a function call or error.  For use with channel responses.
type Result[T any] struct {
	Err   error
	Value T
}
