// SPDX-License-Identifier: Apache-2.0

package daemon

import (
	"os"

	"github.com/go-logr/logr"
	"github.com/go-logr/zapr"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"

	"github.com/takenking9879/zenthros-oss/operator/internal/jsonlog"
)

// Log is the agent's log: JSON lines on stderr (jsonlog), the cluster
// agent's and the machine agent's alike.
type Log struct {
	logr.Logger
	raw *zap.Logger
}

// NewLog is the agent's log on stderr.
func NewLog() Log { return newLog(zapcore.AddSync(os.Stderr)) }

func newLog(sink zapcore.WriteSyncer, opts ...zap.Option) Log {
	raw := jsonlog.New(sink, zap.InfoLevel, opts...)
	return Log{Logger: zapr.NewLogger(raw), raw: raw}
}

// Fatal is the agent stopping for a reason of its own: its last line, at
// level fatal, then exit 1. A host that stops the container leaves no such
// line (test/cluster hostFault tells the two apart by it).
func (l Log) Fatal(err error, msg string) {
	l.raw.Named("agent-main").Fatal(msg, zap.Error(err))
}
