package loom

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
)

// An error of the service goes back to the caller, and up through Loom, as it is, wrapped with %w. Its methods are code of the service that
// can panic. If one does on that way, the panic goes on to whoever catches it: the work of a timer or a batch does (caught).
//
// Where Loom records a failure it asks the error through asked, so that the record is made whatever the error does.

// askedError is an error for the record of a failure, which is only asked in a guard, and for its text once at most: a caller can get the error too,
// and what that says can hang on how often it was asked. A method that panics has said no.
type askedError struct {
	error
	text func() string
}

func asked(err error) error {
	if err == nil {
		return nil
	}
	return &askedError{err, sync.OnceValue(func() string {
		text, panicked := guarded(func() (string, error) { return err.Error(), nil })
		if panicked != nil {
			return panickedError
		}
		return text
	})}
}

func (e *askedError) Error() string { return e.text() }

func (e *askedError) Is(target error) bool {
	yes, _ := guarded(func() (bool, error) { return errors.Is(e.error, target), nil })
	return yes
}

func (e *askedError) As(target any) bool {
	yes, _ := guarded(func() (bool, error) { return errors.As(e.error, target), nil })
	return yes
}

// LogValue has the log get the error itself: see serviceLog.
func (e *askedError) LogValue() slog.Value { return slog.AnyValue(e.error) }

// errorf is fmt.Errorf where nothing catches a panic, on the way to a record. fmt catches one of a method too, but not that of an error that panics
// with itself. Then what stands for the error is wrapped.
func errorf(format string, args ...any) error {
	out, panicked := guarded(func() (error, error) { return fmt.Errorf(format, args...), nil })
	if panicked == nil {
		return out
	}
	for i, arg := range args {
		if err, ok := arg.(error); ok {
			args[i] = asked(err)
		}
	}
	return fmt.Errorf(format, args...)
}

// wrapped is what errorf makes of an error, as the part of a type of Loom's own. So that type is the wrapper, and not one more around it.
type wrapped struct {
	text  string
	cause error
}

func wrapf(format string, args ...any) wrapped {
	err := errorf(format, args...)
	return wrapped{err.Error(), errors.Unwrap(err)}
}

func (e *wrapped) Error() string { return e.text }
func (e *wrapped) Unwrap() error { return e.cause }

// serviceLog is the service's log handler. It gets an error of the service as it is, and may ask it anything. If that panics, it gets the text alone,
// since Loom often logs a failure before it has recorded it.
type serviceLog struct{ slog.Handler }

func (h serviceLog) Handle(ctx context.Context, r slog.Record) error {
	var said error // which can be the service's too, and is not asked
	if _, panicked := guarded(func() (any, error) { said = h.Handler.Handle(ctx, r.Clone()); return nil, nil }); panicked == nil {
		return said
	}
	texts := slog.NewRecord(r.Time, r.Level, r.Message, r.PC)
	r.Attrs(func(a slog.Attr) bool {
		if err, ok := a.Value.Resolve().Any().(error); ok {
			a.Value = slog.StringValue(asked(err).Error())
		}
		texts.AddAttrs(a)
		return true
	})
	return h.Handler.Handle(ctx, texts)
}

func (h serviceLog) WithAttrs(attrs []slog.Attr) slog.Handler {
	return serviceLog{h.Handler.WithAttrs(attrs)}
}
func (h serviceLog) WithGroup(name string) slog.Handler { return serviceLog{h.Handler.WithGroup(name)} }
