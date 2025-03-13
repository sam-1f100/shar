package internal

const (
	// EmbargoNatsHeader is the header used to control message embargo.
	EmbargoNatsHeader = "embargo"
	// ErrorPrefix ERR(Start of Heading) Denotes an API error.
	ErrorPrefix       = "ERR\x01"
	// ErrorSeparator (Start of Text) Denotes the start of the API error message.
	ErrorSeparator    = "\x02"
)
