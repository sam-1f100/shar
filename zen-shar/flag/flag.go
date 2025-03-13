package flag

const (
	// Server is the name of the server flag.
	Server           = "server"
	// LogLevel is the name of the log level flag.
	LogLevel         = "loglevel"
	// ServerShort is the short name of the server flag.
	ServerShort      = "s"
	// LogLevelShort is the short name of the log level flag.
	LogLevelShort    = "l"
	// Concurrency is the name of the concurrency flag.
	Concurrency      = "parallel"
	// ConcurrencyShort is the short name of the concurrency flag.
	ConcurrencyShort = "p"
)

// Set is a container for all the flag messages used by zen-shar
type Set struct {
	Server         string   // Server - the NATS server URL setting
	LogLevel       string   // LogLevel - the Log level setting
	CorrelationKey string   // CorrelationKey - the correlation key setting.
	DebugTrace     bool     // DebugTrace - the debug trace enabled setting.
	Vars           []string // Vars - the workflow variables setting.
	Concurrency    int      // Concurrency - the number of concurrent threads processing each message type.
}

// Value contains the runtime values for flags
var Value Set
