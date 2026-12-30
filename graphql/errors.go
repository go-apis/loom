package graphql

import (
	"encoding/json"
	"errors"
	"maps"
	"net/http"

	"github.com/graphql-go/graphql/gqlerrors"
)

// The gateway's own `extensions.code` values, beside FieldHidden.
const (
	// AccessExpired refuses a grant past its Access.ExpiresAt, and ends the
	// subscriptions opened under it.
	AccessExpired = "ACCESS_EXPIRED"
	// NotAcceptable refuses an operation the request's Accept header leaves
	// no transport for.
	NotAcceptable = "NOT_ACCEPTABLE"
	// SubscriptionUnsupported refuses a subscription that cannot be streamed.
	SubscriptionUnsupported = "SUBSCRIPTION_UNSUPPORTED"
	// RateLimited is a ThrottledError's code; `retryAfter` beside it is in
	// seconds.
	RateLimited = "RATE_LIMITED"
	// SettingConflict refuses a setSetting or resetSetting whose
	// expectedRevision is not the setting's (loom.ErrSettingConflict).
	SettingConflict = "SETTING_CONFLICT"
	// NotFound is a declared read's @missing(error): there is no such row.
	NotFound = "NOT_FOUND"
	// CursorExpired refuses a cursor older than a read's @retain window.
	// `restart` beside it is the cursor to go on from, the oldest row still
	// kept, and `retainedFrom` the time that window opened.
	CursorExpired = "CURSOR_EXPIRED"
	// LimitExceeded refuses a page larger than a read's @max, which `max`
	// beside it says.
	LimitExceeded = "LIMIT_EXCEEDED"
)

// codedError is an error a client can tell from others by its code.
type codedError struct{ code, msg string }

func (e *codedError) Error() string              { return e.msg }
func (e *codedError) Extensions() map[string]any { return map[string]any{"code": e.code} }

// detailedError is a codedError with more for the client to act on.
type detailedError struct {
	codedError
	more map[string]any
}

func (e *detailedError) Extensions() map[string]any {
	out := e.codedError.Extensions()
	maps.Copy(out, e.more)
	return out
}

// deniedError is a refusal of the caller, by the Policy or a field's rules.
// It reads as the error it wraps.
type deniedError struct{ err error }

func (e *deniedError) Error() string { return e.err.Error() }
func (e *deniedError) Unwrap() error { return e.err }

func denied(err error) error {
	if err == nil {
		return nil
	}
	return &deniedError{err}
}

// errorExtensions is what err, or an error it wraps, puts on the GraphQL
// error (gqlerrors.ExtendedError). graphql-go looks at the outermost error
// alone, and loses what a wrapped one says.
func errorExtensions(err error) map[string]any {
	for err != nil {
		var extended gqlerrors.ExtendedError
		if errors.As(err, &extended) {
			return extended.Extensions()
		}
		var formatted gqlerrors.FormattedError
		var located *gqlerrors.Error
		switch {
		case errors.As(err, &formatted):
			if formatted.Extensions != nil {
				return formatted.Extensions
			}
			err = formatted.OriginalError()
		case errors.As(err, &located):
			err = located.OriginalError
		default:
			return nil
		}
	}
	return nil
}

// publicErrors is the one formatter of the errors a caller is sent, as JSON
// or over a stream: message, locations and path as graphql-go gave them,
// with the extensions of the error behind each.
func publicErrors(errs []gqlerrors.FormattedError) []gqlerrors.FormattedError {
	for i := range errs {
		if errs[i].Extensions == nil {
			errs[i].Extensions = errorExtensions(errs[i].OriginalError())
		}
	}
	return errs
}

func publicError(err error) []gqlerrors.FormattedError {
	return publicErrors(gqlerrors.FormatErrors(err))
}

// writeError answers a request refused before execution.
func writeError(w http.ResponseWriter, status int, msg string, extensions map[string]any) {
	e := map[string]any{"message": msg}
	if len(extensions) > 0 {
		e["extensions"] = extensions
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]any{"errors": []any{e}})
}
