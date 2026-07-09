package pusher

import (
	"log"
	"os"
)

// Logger is a minimal logging interface so pusher-go doesn't force a
// logging library on you. Implement it yourself or use NewStdLogger.
type Logger interface {
	Debugf(format string, args ...interface{})
	Infof(format string, args ...interface{})
	Errorf(format string, args ...interface{})
}

type nopLogger struct{}

func (nopLogger) Debugf(string, ...interface{}) {}
func (nopLogger) Infof(string, ...interface{})  {}
func (nopLogger) Errorf(string, ...interface{}) {}

// StdLogger logs to a standard library *log.Logger. Debug lines are
// suppressed unless Verbose is true.
type StdLogger struct {
	L       *log.Logger
	Verbose bool
}

// NewStdLogger returns a Logger that writes to stderr.
func NewStdLogger(verbose bool) *StdLogger {
	return &StdLogger{L: log.New(os.Stderr, "[pusher] ", log.LstdFlags), Verbose: verbose}
}

func (s *StdLogger) Debugf(format string, args ...interface{}) {
	if s.Verbose {
		s.L.Printf("DEBUG "+format, args...)
	}
}
func (s *StdLogger) Infof(format string, args ...interface{})  { s.L.Printf("INFO  "+format, args...) }
func (s *StdLogger) Errorf(format string, args ...interface{}) { s.L.Printf("ERROR "+format, args...) }
