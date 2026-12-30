package loom

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"

	"github.com/jackc/pgx/v5/pgconn"
)

// ownErrors are the errors of Loom that it asks another error for (errors.Is) on the way from the work of a timer, a batch or a dead letter to
// the record of how that ended.
var ownErrors = []error{errKeyReplaced, errPanicked, errProcessGone, errRedriveLost, ErrDeliveryLost, ErrDeadLetterRedriving, ErrDeadLetterDismissed,
	ErrNoDeadLetter, ErrLiveCallRefused, ErrClosed, context.Canceled, context.DeadlineExceeded}

// askedError stands for an error of the service, or one that holds it. It has what that answered when it came in: its text, and which of Loom's own
// errors it is. For any other error it asks it again, where a panic is caught.
type askedError struct {
	text  string
	is    []error
	cause error // nil if it panicked when it came in
}

func (e *askedError) Error() string   { return e.text }
func (e *askedError) Unwrap() []error { return e.is }

func (e *askedError) Is(target error) bool {
	return e.again(func() bool { return errors.Is(e.cause, target) })
}

func (e *askedError) As(target any) bool {
	return e.again(func() bool { return errors.As(e.cause, target) })
}

func (e *askedError) again(question func() bool) bool {
	yes, panicked := guarded(func() (bool, error) { return question(), nil })
	return yes && panicked == nil
}

// asked is err, which code of the service has answered, as Loom goes on with it. Loom, and what it calls, ask an error many things before they
// have recorded it, and Error, Is, As and Unwrap are methods of the service that can panic, at any call. That would end the process with nothing
// recorded, and the next one would come to the same work. So whoever has an error from this calls none of them but in a guard, and needs none
// of its own.
//
// Ask an error before you say more about it: fmt.Errorf calls its Error too, and an error that panics with itself gets through the guard of fmt.
//
// An error without code of the service is given back as it is. From any other comes an askedError. If a method panics already here, it has what could be
// found before that, and does not lead to err.
func asked(err error) error {
	if err == nil || plain(err) {
		return err
	}
	answers := true
	ask := func(question func()) {
		if _, panicked := guarded(func() (any, error) { question(); return nil, nil }); panicked != nil {
			answers = false
		}
	}
	out := &askedError{text: panickedError}
	ask(func() { out.text = err.Error() })
	ask(func() { askTexts(err) })
	for _, own := range ownErrors {
		ask(func() {
			if errors.Is(err, own) {
				out.is = append(out.is, own)
			}
		})
	}
	// Of each class a copy, without the error that it can hold.
	apart := func(doubt *EffectInDoubtError) *EffectInDoubtError {
		return &EffectInDoubtError{Scope: doubt.Scope, Key: doubt.Key}
	}
	ask(func() {
		if pending := (*effectSubmissionPending)(nil); errors.As(err, &pending) {
			out.is = append(out.is, &effectSubmissionPending{doubt: apart(pending.doubt), until: pending.until})
		}
	})
	ask(func() {
		if doubt := (*EffectInDoubtError)(nil); errors.As(err, &doubt) {
			out.is = append(out.is, apart(doubt))
		}
	})
	ask(func() {
		if failure := (*WorkflowFailure)(nil); errors.As(err, &failure) {
			alone := *failure
			alone.Cause = nil
			out.is = append(out.is, &alone)
		}
	})
	ask(func() {
		if IsPersistent(err) {
			out.is = append(out.is, Persistent(errors.New(out.text)))
		}
	})
	ask(func() {
		if notYet := (*notYetError)(nil); errors.As(err, &notYet) {
			out.is = append(out.is, notYet)
		}
	})
	ask(func() {
		if conflict := (*ConflictError)(nil); errors.As(err, &conflict) {
			out.is = append(out.is, conflict)
		}
	})
	ask(func() {
		if stuck := (*LogLockError)(nil); errors.As(err, &stuck) {
			out.is = append(out.is, stuck)
		}
	})
	ask(func() {
		if lost := (*lostDelivery)(nil); errors.As(err, &lost) {
			out.is = append(out.is, lost)
		}
	})
	var hidden *hiddenError
	ask(func() { errors.As(err, &hidden) })
	if answers {
		out.cause = err
	}
	if hidden != nil {
		return &hiddenError{out, hidden.hide}
	}
	return out
}

// asking is p with reactions that answer an error that is asked already. Whoever runs a reaction asks its error many things before it is recorded:
// the log runner, the bus, a retry, a redrive, a replay, a plan. So each takes the process from here, by reactors or process.
func (p *ReactorDef) asking() *ReactorDef {
	type reaction = func(context.Context, *Event) ([]Command, error)
	asks := func(react *reaction) reaction { // which is read when it runs, as without this
		if *react == nil {
			return nil
		}
		return func(ctx context.Context, evt *Event) ([]Command, error) {
			cmds, err := (*react)(ctx, evt)
			return cmds, asked(err)
		}
	}
	def := *p // the registry is the caller's
	def.React, def.Carried = asks(&p.React), slices.Clone(p.Carried)
	for i := range def.Carried {
		def.Carried[i].React = asks(&p.Carried[i].React)
	}
	return &def
}

// reactors are the processes of the registry, to run their reactions.
func (c *Client) reactors() []*ReactorDef {
	out := make([]*ReactorDef, len(c.reg.Processes))
	for i, p := range c.reg.Processes {
		out[i] = p.asking()
	}
	return out
}

// plainErrors are the types of errors that run no code of the service, but for what they wrap.
var plainErrors = func() map[reflect.Type]bool {
	types := map[reflect.Type]bool{}
	x := errors.New("x")
	for _, err := range []error{x, fmt.Errorf("%w", x), fmt.Errorf("%w%w", x, x), errors.Join(x), context.DeadlineExceeded, &pgconn.PgError{},
		&askedError{}, &hiddenError{}, &persistentError{}, &notYetError{}, &lostDelivery{}, &undecodedError{}, &unopenedError{}, &unwrapError{}, &UpcastError{},
		&WorkflowFailure{}, &ConflictError{}, &LogLockError{}, &UnknownEventError{}, &ContractError{}, &FloorError{}, &StalePlanError{},
		&LiveCallRefusedError{}} {
		types[reflect.TypeOf(err)] = true
	}
	return types
}()

// plain reports whether err, and all that it wraps, is of plainErrors.
func plain(err error) bool {
	if of := reflect.ValueOf(err); !plainErrors[of.Type()] || of.Kind() == reflect.Pointer && of.IsNil() {
		return false
	}
	switch wraps := err.(type) {
	case interface{ Unwrap() error }:
		next := wraps.Unwrap()
		return next == nil || plain(next)
	case interface{ Unwrap() []error }:
		for _, each := range wraps.Unwrap() {
			if _, answered := err.(*askedError); !answered && !plain(each) {
				return false
			}
		}
	}
	return true
}

// askTexts asks err, and all that it wraps, for their text: fmt.Errorf catches the panic of what it wraps, and leads to it.
func askTexts(err error) {
	if err == nil {
		return
	}
	_ = err.Error()
	switch wraps := err.(type) {
	case interface{ Unwrap() error }:
		askTexts(wraps.Unwrap())
	case interface{ Unwrap() []error }:
		for _, each := range wraps.Unwrap() {
			askTexts(each)
		}
	}
}
