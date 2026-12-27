package util

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestFilteredLoggingHandler(t *testing.T) {
	tests := []struct {
		name     string
		level    logrus.Level
		method   string
		expected map[string]any
	}{
		{
			name:   "POST is logged at info level",
			level:  logrus.InfoLevel,
			method: http.MethodPost,
			expected: map[string]any{
				"level":  "info",
				"msg":    "HTTP request",
				"method": "POST",
				"path":   "/v1/volumes/vol-1?action=detach",
				"status": float64(http.StatusOK),
				"size":   float64(len("ok")),
				"remote": "192.0.2.1:1234",
			},
		},
		{
			name:     "GET is not logged at info level",
			level:    logrus.InfoLevel,
			method:   http.MethodGet,
			expected: nil,
		},
		{
			name:   "GET is logged at debug level",
			level:  logrus.DebugLevel,
			method: http.MethodGet,
			expected: map[string]any{
				"level":  "debug",
				"method": "GET",
				"path":   "/v1/volumes/vol-1?action=detach",
			},
		},
	}

	std := logrus.StandardLogger()
	oldOut, oldFormatter, oldLevel := std.Out, std.Formatter, std.GetLevel()
	defer func() {
		std.SetOutput(oldOut)
		std.SetFormatter(oldFormatter)
		std.SetLevel(oldLevel)
	}()

	router := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("ok"))
	})

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			buf := &bytes.Buffer{}
			std.SetOutput(buf)
			std.SetFormatter(&logrus.JSONFormatter{})
			std.SetLevel(tt.level)

			req := httptest.NewRequest(tt.method, "/v1/volumes/vol-1?action=detach", nil)
			req.RemoteAddr = "192.0.2.1:1234"
			rec := httptest.NewRecorder()
			FilteredLoggingHandler(router).ServeHTTP(rec, req)

			assert.Equal(t, http.StatusOK, rec.Code)
			entries := decodeLogLines(t, buf)
			if tt.expected == nil {
				assert.Empty(t, entries)
				return
			}
			require.Len(t, entries, 1)
			for key, value := range tt.expected {
				assert.Equal(t, value, entries[0][key], "field %q", key)
			}
		})
	}
}
