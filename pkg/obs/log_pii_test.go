package obs

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"testing"

	"go.opentelemetry.io/otel/trace/noop"

	"github.com/MoloF/pocketbook/pkg/pii"
)

// T-0015 AC-05: the logger of every service writes an attribute named as
// personal data masked: at the top level, in a group of the call and under
// WithGroup, in any case of its name, and a personal value under any name.
func TestLoggerMasksPersonalData(t *testing.T) {
	const marker = "marker-ac05"
	tests := []struct {
		name string
		log  func(*slog.Logger)
	}{
		{"email", func(l *slog.Logger) { l.Info("x", "email", marker+"@example.test") }},
		{"a dotted name", func(l *slog.Logger) { l.Info("x", "user.email", marker+"@example.test") }},
		{"another case", func(l *slog.Logger) { l.Info("x", "Full_Name", marker) }},
		{"a group of the call", func(l *slog.Logger) { l.Info("x", slog.Group("user", "email", marker)) }},
		{"WithGroup", func(l *slog.Logger) { l.WithGroup("player").Info("x", "document_number", marker) }},
		{"With", func(l *slog.Logger) { l.With("email", marker).Info("x") }},
		{"a personal value under another name", func(l *slog.Logger) { l.Info("x", "note", pii.String(marker)) }},
		{"a group named as personal data", func(l *slog.Logger) { l.Info("x", slog.Group("email", "addr", marker)) }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var lines bytes.Buffer
			logger := New(&lines, noop.NewTracerProvider()).Logger
			tt.log(logger)
			logger.InfoContext(context.Background(), "after")
			if strings.Contains(lines.String(), marker) {
				t.Fatalf("the log holds the value: %s", lines.String())
			}
			if !strings.Contains(lines.String(), pii.Mask) {
				t.Fatalf("the log has no mask: %s", lines.String())
			}
		})
	}
}

// T-0015, round 2: the logger of the last line a command writes when it
// fails, before or without its telemetry, masks as the one of the service.
func TestStartupLoggerMasksPersonalData(t *testing.T) {
	var lines bytes.Buffer
	NewLogger(&lines).Error("player-service failed", "email", "marker-startup@example.test", "error", "boom")
	if strings.Contains(lines.String(), "marker-startup") || !strings.Contains(lines.String(), pii.Mask) {
		t.Fatalf("the startup logger wrote %s", lines.String())
	}
}
