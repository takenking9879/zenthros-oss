// SPDX-License-Identifier: Apache-2.0

// Package jsonlog is the log of the programs a machine or a cluster runs of
// Zenthros (the two agents and zenadm): JSON lines, as controller-runtime's
// production logger writes them (the cluster agent hands controller-runtime
// this one), so what reads one reads them all alike, without linking
// controller-runtime.
package jsonlog

import (
	"time"

	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

// New is that log, from level up, on sink: RFC 3339 times, a stack trace
// from error up, and at most 100 lines a second of one message after the
// first 100.
func New(sink zapcore.WriteSyncer, level zapcore.Level, opts ...zap.Option) *zap.Logger {
	encoding := zap.NewProductionEncoderConfig()
	encoding.EncodeTime = zapcore.RFC3339TimeEncoder
	return zap.New(zapcore.NewCore(zapcore.NewJSONEncoder(encoding), sink, zap.NewAtomicLevelAt(level)),
		append([]zap.Option{
			zap.WrapCore(func(core zapcore.Core) zapcore.Core {
				return zapcore.NewSamplerWithOptions(core, time.Second, 100, 100)
			}),
			zap.AddStacktrace(zap.ErrorLevel),
			zap.ErrorOutput(sink),
		}, opts...)...)
}
