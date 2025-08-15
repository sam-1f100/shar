package internal

const (
	// EmbargoNatsHeader is the header used to control message embargo.
	EmbargoNatsHeader = "embargo"
	// ErrorPrefix ERR(Start of Heading) Denotes an API error.
	ErrorPrefix = "ERR\x01"
	// ErrorSeparator (Start of Text) Denotes the start of the API error message.
	ErrorSeparator = "\x02"
	// GlobalNamespace is the global namespace for cross-tenant tasks.
	GlobalNamespace = "GLOBAL_NS"
)

type sharContextKey string

// ProxiedForNamespace - the context key used to hold the caller's namespace.
var ProxiedForNamespace = sharContextKey("PROXY_FOR")
