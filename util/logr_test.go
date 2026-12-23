package util

import (
	"bytes"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"k8s.io/klog/v2"
)

func newTestLogrusLogger(level logrus.Level) (*logrus.Logger, *bytes.Buffer) {
	buf := &bytes.Buffer{}
	logger := logrus.New()
	logger.SetOutput(buf)
	logger.SetFormatter(&logrus.JSONFormatter{})
	logger.SetLevel(level)
	return logger, buf
}

func decodeLogLines(t *testing.T, buf *bytes.Buffer) []map[string]any {
	var entries []map[string]any
	for _, line := range strings.Split(strings.TrimSpace(buf.String()), "\n") {
		if line == "" {
			continue
		}
		entry := map[string]any{}
		require.NoError(t, json.Unmarshal([]byte(line), &entry), "line is not JSON: %s", line)
		entries = append(entries, entry)
	}
	return entries
}

func TestLogrusLogger(t *testing.T) {
	tests := []struct {
		name     string
		level    logrus.Level
		log      func(l *logrus.Logger)
		expected []map[string]any
	}{
		{
			name:  "info with key/value pairs",
			level: logrus.InfoLevel,
			log: func(l *logrus.Logger) {
				NewLogrusLogger(l).Info("Caches are synced", "controller", "longhorn datastore")
			},
			expected: []map[string]any{
				{"level": "info", "msg": "Caches are synced", "controller": "longhorn datastore"},
			},
		},
		{
			name:  "verbose info is dropped at info level",
			level: logrus.InfoLevel,
			log: func(l *logrus.Logger) {
				NewLogrusLogger(l).V(1).Info("verbose")
			},
			expected: nil,
		},
		{
			name:  "verbose info is logged at debug level",
			level: logrus.DebugLevel,
			log: func(l *logrus.Logger) {
				NewLogrusLogger(l).V(2).Info("verbose")
			},
			expected: []map[string]any{
				{"level": "debug", "msg": "verbose"},
			},
		},
		{
			name:  "error with error value",
			level: logrus.InfoLevel,
			log: func(l *logrus.Logger) {
				NewLogrusLogger(l).Error(errors.New("boom"), "Failed to sync", "key", "value")
			},
			expected: []map[string]any{
				{"level": "error", "msg": "Failed to sync", "error": "boom", "key": "value"},
			},
		},
		{
			name:  "name and values are kept",
			level: logrus.InfoLevel,
			log: func(l *logrus.Logger) {
				NewLogrusLogger(l).WithName("a").WithName("b").WithValues("k", "v").Info("msg")
			},
			expected: []map[string]any{
				{"level": "info", "msg": "msg", "logger": "a/b", "k": "v"},
			},
		},
		{
			name:  "odd number of key/value pairs",
			level: logrus.InfoLevel,
			log: func(l *logrus.Logger) {
				NewLogrusLogger(l).Info("msg", "dangling")
			},
			expected: []map[string]any{
				{"level": "info", "msg": "msg", "dangling": "(MISSING)"},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			logger, buf := newTestLogrusLogger(tt.level)
			tt.log(logger)

			entries := decodeLogLines(t, buf)
			require.Len(t, entries, len(tt.expected))
			for i, expected := range tt.expected {
				for key, value := range expected {
					assert.Equal(t, value, entries[i][key], "field %q", key)
				}
				assert.Contains(t, entries[i]["caller"], "logr_test.go:")
			}
		})
	}
}

func TestLogrusLoggerAsKlogBackend(t *testing.T) {
	logger, buf := newTestLogrusLogger(logrus.InfoLevel)
	klog.SetLogger(NewLogrusLogger(logger))
	defer klog.ClearLogger()

	klog.InfoS("Attempting to acquire leader lease...", "lock", "longhorn-system/longhorn-manager-webhook-lock")
	klog.Warning("Neither --kubeconfig nor --master was specified.")
	klog.ErrorS(errors.New("boom"), "Failed to list")

	entries := decodeLogLines(t, buf)
	require.Len(t, entries, 3)

	assert.Equal(t, "info", entries[0]["level"])
	assert.Equal(t, "Attempting to acquire leader lease...", entries[0]["msg"])
	assert.Equal(t, "longhorn-system/longhorn-manager-webhook-lock", entries[0]["lock"])

	// klog passes warnings to logr as info; logr has no warning level.
	assert.Equal(t, "info", entries[1]["level"])
	assert.Equal(t, "Neither --kubeconfig nor --master was specified.", entries[1]["msg"])

	assert.Equal(t, "error", entries[2]["level"])
	assert.Equal(t, "Failed to list", entries[2]["msg"])
	assert.Equal(t, "boom", entries[2]["error"])

	for _, entry := range entries {
		assert.Contains(t, entry["caller"], "logr_test.go:")
	}
}
