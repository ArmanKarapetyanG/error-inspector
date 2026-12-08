package kafka

import (
	"github.com/twmb/franz-go/pkg/kgo"
	"go.uber.org/zap/zapcore"

	"github.com/ArmanKarapetyanG/error-inspector/internal/platform/logx"
)

type clientLogger struct {
	logger *logx.Logger
}

func (l clientLogger) Level() kgo.LogLevel {
	switch l.logger.Level() {
	case zapcore.DebugLevel:
		return kgo.LogLevelDebug
	case zapcore.InfoLevel:
		return kgo.LogLevelInfo
	case zapcore.WarnLevel:
		return kgo.LogLevelWarn
	case zapcore.ErrorLevel:
		return kgo.LogLevelError
	case zapcore.DPanicLevel, zapcore.PanicLevel, zapcore.FatalLevel, zapcore.InvalidLevel:
		return kgo.LogLevelNone
	default:
		return kgo.LogLevelNone
	}
}

// Log converts franz-go log records into structured fields.
func (l clientLogger) Log(level kgo.LogLevel, message string, keyvals ...any) {
	const keyValuePairSize = 2

	logLevel := zapcore.InfoLevel
	switch level {
	case kgo.LogLevelError:
		logLevel = zapcore.ErrorLevel
	case kgo.LogLevelWarn:
		logLevel = zapcore.WarnLevel
	case kgo.LogLevelDebug:
		logLevel = zapcore.DebugLevel
	case kgo.LogLevelNone, kgo.LogLevelInfo:
		logLevel = zapcore.InfoLevel
	}
	fields := make([]logx.Field, 0, len(keyvals)/keyValuePairSize)
	for i := 0; i+1 < len(keyvals); i += keyValuePairSize {
		name, _ := keyvals[i].(string)
		if err, ok := keyvals[i+1].(error); ok && name == "err" {
			fields = append(fields, logx.Error(err))
			continue
		}
		fields = append(fields, logx.Any(name, keyvals[i+1]))
	}
	l.logger.Log(logLevel, message, fields...)
}
