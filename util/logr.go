package util

import (
	"fmt"
	"path/filepath"
	"runtime"

	"github.com/go-logr/logr"
	"github.com/sirupsen/logrus"
)

// NewLogrusLogger returns a logr.Logger that writes through the given logrus
// logger. It is used as the klog backend so that client-go output (leader
// election, informers, API warnings) follows the logrus formatter and level.
func NewLogrusLogger(logger *logrus.Logger) logr.Logger {
	return logr.New(&logrusSink{entry: logrus.NewEntry(logger)})
}

type logrusSink struct {
	entry     *logrus.Entry
	name      string
	callDepth int
}

var _ logr.CallDepthLogSink = &logrusSink{}

func (s *logrusSink) Init(info logr.RuntimeInfo) {
	s.callDepth += info.CallDepth
}

// Enabled maps logr verbosity 0 to logrus info and higher verbosity to debug.
func (s *logrusSink) Enabled(level int) bool {
	if level > 0 {
		return s.entry.Logger.IsLevelEnabled(logrus.DebugLevel)
	}
	return s.entry.Logger.IsLevelEnabled(logrus.InfoLevel)
}

func (s *logrusSink) Info(level int, msg string, keysAndValues ...any) {
	entry := s.withValues(keysAndValues).WithField("caller", s.caller())
	if level > 0 {
		entry.Debug(msg)
		return
	}
	entry.Info(msg)
}

func (s *logrusSink) Error(err error, msg string, keysAndValues ...any) {
	entry := s.withValues(keysAndValues).WithField("caller", s.caller())
	if err != nil {
		entry = entry.WithError(err)
	}
	entry.Error(msg)
}

func (s *logrusSink) WithValues(keysAndValues ...any) logr.LogSink {
	return &logrusSink{entry: s.withValues(keysAndValues), name: s.name, callDepth: s.callDepth}
}

func (s *logrusSink) WithName(name string) logr.LogSink {
	if s.name != "" {
		name = s.name + "/" + name
	}
	return &logrusSink{entry: s.entry.WithField("logger", name), name: name, callDepth: s.callDepth}
}

func (s *logrusSink) WithCallDepth(depth int) logr.LogSink {
	return &logrusSink{entry: s.entry, name: s.name, callDepth: s.callDepth + depth}
}

func (s *logrusSink) withValues(keysAndValues []any) *logrus.Entry {
	if len(keysAndValues) == 0 {
		return s.entry
	}
	fields := logrus.Fields{}
	for i := 0; i < len(keysAndValues); i += 2 {
		key := fmt.Sprint(keysAndValues[i])
		if i+1 < len(keysAndValues) {
			fields[key] = keysAndValues[i+1]
		} else {
			fields[key] = "(MISSING)"
		}
	}
	return s.entry.WithFields(fields)
}

// caller returns the file:line of the original logging call. logrus reports
// this file as the caller, so the klog/logr call site is kept in a field.
func (s *logrusSink) caller() string {
	// Skip caller() and the sink method (Info or Error).
	_, file, line, ok := runtime.Caller(s.callDepth + 2)
	if !ok {
		return ""
	}
	return fmt.Sprintf("%s:%d", filepath.Base(file), line)
}
