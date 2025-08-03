package client

type Result[T any] struct {
	Value T
	Err   error
}
