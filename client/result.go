package client

// Result is a generic result type that carries an error and a value of type T.
type Result[T any] struct {
	Value T
	Err   error
}
