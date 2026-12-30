package loom

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"reflect"
	"runtime/debug"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/google/uuid"

	"github.com/go-apis/loom/internal/panics"
)

// What operators see of the reactions that wait in loom_timers (retry.go).
// The event itself stays in the store: its payload is cut out by the statement
// that reads the row, so nothing here can return it.

const (
	defaultRetryLimit = 100
	maxRetryLimit     = 1000
	// maxRetryReason bounds the bytes of one reason, and with maxRetryLimit
	// those of a page.
	maxRetryReason = 4 << 10
)

// RetryFilter selects waiting reactions. Empty fields match all. One aggregate
// instance is Namespace, Aggregate and ID together.
type RetryFilter struct {
	Namespace string
	Process   string
	Aggregate string    // the type of the aggregate whose event it is
	ID        uuid.UUID // that aggregate's ID
	Limit     int       // 100 if zero, at most 1000
	After     string    // RetryPage.Next of the page before
}

// RetryPage is a page of waiting reactions. Next is empty on the last one.
type RetryPage struct {
	Items []Retry `json:"items"`
	Next  string  `json:"next,omitempty"`
}

// Retry is one reaction that waits to run again: after loom.NotYet, after an
// error under @retry, or until an effect's submission lease ends.
type Retry struct {
	Process string `json:"process"`
	// Event is the type of the event reacted to, and Position its place in the
	// log of Service, which is another service's for one from the bus.
	Event     string    `json:"event"`
	Service   string    `json:"service"`
	Position  int64     `json:"position"`
	Aggregate string    `json:"aggregate"`
	Namespace string    `json:"namespace"`
	ID        uuid.UUID `json:"id"`

	// Attempts is how many of @retry's attempts were made, and MaxAttempts how
	// many it allows: when the last fails, the event is parked. MaxAttempts is
	// 0 for a process without @retry, which waits only for an effect's lease.
	Attempts    int `json:"attempts"`
	MaxAttempts int `json:"max_attempts"`
	// TotalAttempts also counts those before the first wait, as a dead letter
	// does. 0 if the release that recorded it did not count them.
	TotalAttempts int `json:"total_attempts"`

	// Reason is what the last attempt answered: loom.NotYet's reason if NotYet,
	// else its error. It is the application's own text, cut at 4 KiB. The values of the
	// event's @pii fields that Loom recognises in it are replaced. It can still hold one
	// in another form, so do not write personal data into a reason or an error.
	Reason string `json:"reason"`
	NotYet bool   `json:"not_yet"`
	// LeaseWait says that it waits for another submission of an effect to end,
	// which spends no attempt.
	LeaseWait bool `json:"lease_wait,omitempty"`

	// Running says that it is being run now, and NextAt when it runs next. A
	// running one has no next time yet.
	Running bool       `json:"running"`
	NextAt  *time.Time `json:"next_at,omitempty"`
	Since   time.Time  `json:"since"` // when it began to wait
}

type retryRequestError string

func (e retryRequestError) Error() string { return string(e) }

// Retries lists the reactions that wait to run again, and why. One that
// succeeds, is parked or is canceled is no longer listed. The order is fixed,
// by process and event and not by time, so that reading page after page
// neither repeats nor misses one that is tried again meanwhile.
//
// Like DeadLetters it is for operators and authorizes nobody.
//
// On PostgreSQL a reaction that runs for longer than its lease of 5 minutes, or
// whose process has died, shows as running until the lease ends and as due
// after that. On SQLite Loom can tell, and shows what is so.
func (c *Client) Retries(ctx context.Context, f RetryFilter) (RetryPage, error) {
	page := RetryPage{Items: []Retry{}}
	if f.Limit < 0 || f.Limit > maxRetryLimit {
		return page, retryRequestError("loom: the limit must be from 1 to " + strconv.Itoa(maxRetryLimit))
	}
	if f.Limit == 0 {
		f.Limit = defaultRetryLimit
	}
	if f.After != "" && !strings.HasPrefix(f.After, retryTimerType+":") {
		return page, retryRequestError("loom: not a cursor of this list")
	}

	sealed := `COALESCE(command->'event'->>'data' LIKE '%"` + piiPrefix + `%', false)`
	record, mark, holder := `CASE WHEN jsonb_typeof(command->'event') = 'object' THEN command #- '{event,data}' ELSE command END`, timerClaimMark, `''`
	if c.pool == nil {
		record, mark, holder = `CASE WHEN json_valid(command) THEN json_remove(command, '$.event.data') ELSE command END`, `fire_at`, `COALESCE(`+timerSQLite.by+`, '')`
		sealed = `CASE WHEN json_valid(command) THEN ` + sealed + ` ELSE CAST(command AS TEXT) LIKE '%"` + piiPrefix + `%' END`
	}
	asks := *c.timerSQL()
	if c.pool == nil { // which gives up at 1,000 levels: so Go reads what the filter asks for, as it reads the page
		event := c.member(`command`, `event`)
		asks.process, asks.eventOf, asks.target = c.member(`command`, `process`), c.member(event, `aggregate_type`), c.member(event, `aggregate_id`)
	}
	args := []any{c.reg.Service, retryTimerType, f.After}
	where := ""
	match := func(expr, value string) {
		if value != "" {
			args = append(args, value)
			where += fmt.Sprintf(" AND %s = $%d", expr, len(args))
		}
	}
	match(`namespace`, f.Namespace)
	match(asks.process, f.Process)
	match(asks.eventOf, f.Aggregate)
	if f.ID != uuid.Nil {
		match(asks.target, f.ID.String())
	}
	args = append(args, f.Limit+1)
	rows, err := c.db.Query(ctx, `
		SELECT key, namespace, fire_at, created_at, `+record+`,
		       `+sealed+`,
		       COALESCE(`+asks.until+` = `+mark+`, false), fire_at > now(), `+holder+`
		FROM loom_timers
		WHERE service = $1 AND command_type = $2 AND key > $3`+where+`
		ORDER BY key LIMIT $`+strconv.Itoa(len(args)), args...)
	if err != nil {
		return page, err
	}
	type claimed struct {
		item   int
		holder string
	}
	var claims []claimed
	defer rows.Close()
	last := ""
	for rows.Next() {
		var key, namespace, holder string
		var at, since time.Time
		var raw []byte
		var sealed, marked, leased bool
		if err := rows.Scan(&key, &namespace, &at, &since, &raw, &sealed, &marked, &leased, &holder); err != nil {
			return page, err
		}
		if len(page.Items) == f.Limit {
			page.Next = last
			break
		}
		last = key
		r := c.waitingRetry(raw, sealed)
		r.Namespace, r.Since = namespace, since.UTC()
		r.Running, r.NextAt = marked && leased, ptr(at.UTC())
		if marked && holder != "" {
			claims = append(claims, claimed{len(page.Items), holder})
		}
		page.Items = append(page.Items, r)
	}
	if err := rows.Err(); err != nil {
		return page, err
	}
	rows.Close() // timerHoldDir may need the connection
	for _, claim := range claims {
		r := &page.Items[claim.item]
		fires, dueAt, known := c.timerFires(ctx, claim.holder)
		if !known {
			continue // the lease decides
		}
		if r.Running = fires; !fires && !dueAt.IsZero() {
			r.NextAt = &dueAt
		}
	}
	for i := range page.Items {
		if page.Items[i].Running {
			page.Items[i].NextAt = nil
		}
	}
	return page, nil
}

// waitingRetry reads a retry record without its event's payload. sealed says
// that the payload has @pii fields.
func (c *Client) waitingRetry(raw []byte, sealed bool) Retry {
	rec, evt, err := decodeRetry(raw)
	if err != nil && rec.Event == nil {
		// fireRetry will park it, and say why
		return Retry{Reason: "unreadable retry record"}
	} // likewise if only the event cannot be read
	r := Retry{
		Process: rec.Process, Event: evt.Type, Service: evt.Service, Position: evt.GlobalSeq,
		Aggregate: evt.AggregateType, ID: evt.AggregateID,
		Attempts: rec.Attempts, MaxAttempts: rec.MaxAttempts, LeaseWait: rec.LeaseWait,
	}
	if rec.TotalAttempts != nil {
		r.TotalAttempts = *rec.TotalAttempts
	}
	if p := c.process(rec.Process); p != nil { // as fireRetry will decide
		r.MaxAttempts = p.Retry.allowed()
	}
	const notYet = "not yet: " // notYetError
	if rec.NotYet != nil {
		r.NotYet = *rec.NotYet
	} else {
		r.NotYet = strings.HasPrefix(rec.LastError, notYet)
	}
	r.Reason = rec.LastError
	if r.NotYet {
		r.Reason = strings.TrimPrefix(r.Reason, notYet)
	}
	if rec.NotYet == nil {
		// v0.223.0 stores an event unsealed if its key could not be had, so that nothing is sealed says nothing.
		if def := c.reg.eventDef(evt.Type); sealed || def == nil || len(def.PII) > 0 {
			r.Reason = "withheld until the next attempt: an older release recorded it, and the event can have @pii fields"
		}
	}
	if len(r.Reason) > maxRetryReason {
		end := maxRetryReason
		for end > 0 && !utf8.RuneStart(r.Reason[end]) {
			end--
		}
		r.Reason = r.Reason[:end] + "…"
	}
	return r
}

const (
	protectedValue = "[protected]"
	withheldError  = "withheld: the @pii fields could not be read to keep them out of it"
	panickedError  = "withheld: the error panicked when it was asked what it is"
)

// hiddenError is an error of work on @pii values, with what replaces those that it recognises in its text. It says
// everything to whoever gets it. What Loom stores of it is keptText and keptFailure, since a
// Shred cannot reach a text.
//
// The values are taken from what the work was given and not from the store: only here are
// they known without a key, also after a Shred. formsOf has what is looked for. A search cannot
// recognise every form, so a text that is stored can still hold a value. What the application made of a
// value, or has from elsewhere, is not known here.
//
// A text that comes from the store goes through storedTexts.
type hiddenError struct {
	error
	hide func(text string) string
}

func (e *hiddenError) Unwrap() error { return e.error }

// LogValue has the log get the error itself.
func (e *hiddenError) LogValue() slog.Value { return slog.AnyValue(e.error) }

// bare is err as the service gave it, for a caller.
func bare(err error) error {
	if hidden, ok := err.(*hiddenError); ok {
		return bare(hidden.error)
	}
	return err
}

func keptText(err error) string {
	err = asked(err)
	return hiddenIn(err, err.Error())
}

// effectText is keptText of the error of an effect, which goes to the reaction once it is recorded. So it is asked for its text alone, as in v0.223.0,
// unless that can have the text of an undecodedError. It has no hiddenError: none is given to the service.
func effectText(err error) string {
	err = asked(err)
	text := err.Error()
	if strings.Contains(text, "decode ") { // as undecoded begins
		text = undecodedIn(err, text)
	}
	return storableText(text)
}

// hiddenIn is text, of an err that is asked already, as Loom stores it. PostgreSQL takes no zero byte and no invalid UTF-8.
func hiddenIn(err error, text string) string {
	text = undecodedIn(err, text)
	var hidden *hiddenError
	if errors.As(err, &hidden) {
		text = hidden.hide(text)
	}
	return storableText(text)
}

// keptFailure is reactionWorkflowFailure as Loom stores it.
func keptFailure(err error) *WorkflowFailure {
	err = asked(err)
	failure := reactionWorkflowFailure(err)
	if failure == nil {
		return nil
	}
	kept := *failure
	for _, text := range append(failureNames(&kept), &kept.Remedy) {
		*text = hiddenIn(err, *text)
	}
	return &kept
}

// failureNames are the short texts of a failure that the application chose, beside its Remedy. A class of
// Loom's own is none.
func failureNames(f *WorkflowFailure) []*string {
	names := []*string{&f.Code, &f.Owner}
	switch f.Class {
	case FailureWork, FailureInfrastructure, FailureCapacity, FailureDependency, FailurePermission, FailureCancellation, FailureInvalidResult:
		return names
	}
	return append(names, (*string)(&f.Class))
}

// knownValues are the @pii fields of a document in the store, opened to look through a text.
type knownValues struct {
	doc    map[string]json.RawMessage
	fields []string
	shape  reflect.Type // of doc, nil if it is not known
}

// storedTexts is the one rule for texts of the application that are in the store and go into another record. Nothing
// says for sure that they were looked through when they were stored: v0.223.0 beside this release can
// have put them there since. So they are looked through again with the values of their event or command. If not all of
// these can be read any more, every text is withheld. A class of Loom's own stays.
func storedTexts(text string, failure *WorkflowFailure, readable bool, known ...*knownValues) (string, *WorkflowFailure) {
	keep := func(text string) string {
		if text == "" {
			return text
		}
		for _, k := range known {
			if !readable {
				break
			}
			text, readable = protectText(text, k.doc, k.fields, k.shape)
		}
		if !readable {
			return withheldError
		}
		return text
	}
	text = keep(text)
	if failure == nil {
		return text, nil
	}
	kept := *failure
	for _, each := range append(failureNames(&kept), &kept.Remedy) {
		*each = keep(*each)
	}
	return text, &kept
}

// openValues opens the fields of a document in the store for storedTexts. It is nil if one of them cannot be
// read any more.
func (c *Client) openValues(ctx context.Context, q querier, namespace string, id uuid.UUID, raw []byte, fields []string, shape reflect.Type, when sealedWhen) (*knownValues, error) {
	var stored map[string]json.RawMessage
	if json.Unmarshal(raw, &stored) != nil || stored == nil {
		return nil, nil
	}
	if c.keys == nil && slices.ContainsFunc(fields, func(name string) bool { return isSealed(stored[name]) }) {
		return nil, nil
	}
	opened, err := c.decryptFields(ctx, q, namespace, id, raw, fields, when)
	if err != nil {
		return nil, err
	}
	known := &knownValues{fields: fields, shape: shape}
	if err := json.Unmarshal(opened, &known.doc); err != nil {
		return nil, err
	}
	for name := range stored {
		if _, ok := known.doc[name]; !ok { // it was erased
			return nil, nil
		}
	}
	return known, nil
}

// loggedValues is openValues of an event as the log has it, which knows more than a copy: a value that was erased before the copy
// was made is a zero value there, like one that never was. fields are those that the build declares and those that are
// sealed. found is false if the log has no such event.
func (c *Client) loggedValues(ctx context.Context, q querier, seq int64, eventType string, id uuid.UUID) (known *knownValues, fields []string, found bool, err error) {
	var namespace string
	var at time.Time
	var raw, packed []byte
	err = q.QueryRow(ctx, `SELECT namespace, at, `+eventPayloadSQL+` FROM loom_events
		WHERE service=$1 AND global_seq=$2 AND type=$3 AND aggregate_id=$4`, c.reg.Service, seq, eventType, id).Scan(&namespace, &at, &raw, &packed)
	if errors.Is(err, ErrNoRows) {
		return nil, nil, false, nil
	}
	if err != nil {
		return nil, nil, false, err
	}
	if raw, err = c.payload(ctx, seq, raw, packed); err != nil {
		return nil, nil, false, err
	}
	var shape reflect.Type
	var unknown error
	if def := c.reg.eventDef(eventType); def != nil {
		fields = def.PII
		shape, unknown = payloadType(def)
	}
	fields = withSealed(fields, raw)
	if unknown != nil {
		return nil, fields, true, nil
	}
	known, err = c.openValues(ctx, q, namespace, id, raw, fields, shape, sealedWhen{seq: seq, at: at})
	if unopened := (*unopenedError)(nil); errors.As(asked(err), &unopened) {
		known, err = nil, nil // too close to tell, or damaged: it cannot be read either way
	}
	return known, fields, true, err
}

// withSealed is fields and the others that are sealed in a document.
func withSealed(fields []string, raw []byte) []string {
	var doc map[string]json.RawMessage
	_ = json.Unmarshal(raw, &doc)
	fields = slices.Clone(fields)
	for name, value := range doc {
		if isSealed(value) && !slices.Contains(fields, name) {
			fields = append(fields, name)
		}
	}
	return fields
}

// hideEvent is err, of work on evt, with the event's @pii values hidden.
//
// The work has the event's Data in its hands, and can have changed it before it failed. So the values are those of the payload as
// it was read too, and of what that decodes to, which upcasts may have changed.
//
// If the service's code panics here, the text is withheld: the failure is still to be recorded.
func (c *Client) hideEvent(evt *Event, err error) error {
	def := c.reg.eventDef(evt.Type)
	if err == nil || def == nil || len(def.PII) == 0 {
		return err
	}
	docs := [][]byte{evt.raw}
	given := []any{evt.Data}
	if len(evt.raw) > 0 {
		data, panicked := guarded(func() (any, error) {
			data, err := c.decode(evt.Type, evt.SchemaVersion, evt.raw)
			if err != nil {
				return nil, nil // there are no other values
			}
			return data, nil
		})
		if panicked != nil {
			docs = append(docs, unreadableDoc)
		}
		given = append(given, data)
	}
	for _, data := range given {
		if data == nil {
			continue
		}
		raw, failed := encoded(data)
		if failed != nil {
			raw = unreadableDoc
		}
		docs = append(docs, raw)
		if writesItself(reflect.TypeOf(data), nil) {
			docs = append(docs, heldValues(data, def.PII))
		}
	}
	shape, unknown := payloadType(def)
	if unknown != nil {
		docs = append(docs, unreadableDoc)
	}
	return hideFields(err, def.PII, shape, docs...)
}

// hideCommand is err, of work on a stored command, with the command's @pii values hidden. raw is
// the command opened, or nil if it was not.
func (c *Client) hideCommand(cmdType string, raw []byte, err error) error {
	fields := c.reg.piiForCommand(cmdType)
	if err == nil || len(fields) == 0 {
		return err
	}
	shape, unknown := c.commandType(cmdType)
	if unknown != nil {
		raw = unreadableDoc
	}
	docs := [][]byte{raw}
	if len(raw) > 0 && writesItself(shape, unknown) {
		held, failed := guarded(func() ([]byte, error) {
			cmd, err := c.decodeCommand(cmdType, raw)
			return heldValues(cmd, fields), err
		})
		if failed != nil {
			held = unreadableDoc
		}
		docs = append(docs, held)
	}
	return hideFields(err, fields, shape, docs...)
}

// heldValues is a document of what the fields of a struct hold, for a type whose encoder can write them under other names (writesItself).
func heldValues(data any, fields []string) []byte {
	doc := map[string]json.RawMessage{}
	v := reflect.ValueOf(data)
	for v.Kind() == reflect.Pointer {
		v = v.Elem()
	}
	if v.Kind() != reflect.Struct {
		return nil
	}
	for _, f := range reflect.VisibleFields(v.Type()) {
		name, _, _ := strings.Cut(f.Tag.Get("json"), ",")
		if !f.IsExported() || !slices.Contains(fields, name) {
			continue
		}
		held, err := v.FieldByIndexErr(f.Index)
		if err != nil {
			continue // in a struct that is not there
		}
		if doc[name], err = encoded(held.Interface()); err != nil {
			return unreadableDoc
		}
	}
	raw, err := json.Marshal(doc)
	if err != nil {
		return unreadableDoc
	}
	return raw
}

// unreadableDoc has hideFields withhold the whole text.
var unreadableDoc = []byte("?")

// hideFields hides the values that fields have in docs, some of which may be empty.
func hideFields(err error, fields []string, shape reflect.Type, docs ...[]byte) error {
	docs = slices.DeleteFunc(docs, func(raw []byte) bool { return len(raw) == 0 })
	if len(docs) == 0 {
		return err
	}
	return &hiddenError{err, func(text string) string {
		for _, raw := range docs {
			var doc map[string]json.RawMessage
			if json.Unmarshal(raw, &doc) != nil {
				return withheldError
			}
			var ok bool
			if text, ok = protectText(text, doc, fields, shape); !ok {
				return withheldError
			}
		}
		return text
	}}
}

// payloadType is the type of an event's data, nil if nothing declares it. If the service's code panics it is an error.
func payloadType(def *EventDef) (reflect.Type, error) {
	if def == nil || def.New == nil {
		return nil, nil
	}
	return guarded(func() (reflect.Type, error) { return reflect.TypeOf(def.New()), nil })
}

// commandType is payloadType of a command. It decodes nothing: the service's decoder may refuse what no command is.
func (c *Client) commandType(name string) (reflect.Type, error) {
	empty := c.newCommand(name)
	if empty == nil {
		return nil, nil
	}
	return guarded(func() (reflect.Type, error) { return reflect.TypeOf(empty()), nil })
}

// guarded runs code of the service where nothing else would catch its panic, which is an error then (errPanicked). It says the type
// of what that held, and not its text, which can quote a value.
func guarded[T any](run func() (T, error)) (out T, err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("%w: a %T", errPanicked, r)
		}
	}()
	return run()
}

// errShielded is that code of the service panicked in shielded.
var errShielded = errors.New("panicked")

// shielded calls what a service gave Loom to reach another system: its KeyWrapper or its ArchiveStore. Work of every kind needs them, also a
// dismissal and the record of a failure, and a block is read in a goroutine that has no caller. If one panics it has failed, like one that answers an
// error, and may do better at the next try: so it is not errPanicked, after which nothing is redriven by itself. The error has the
// type of what the panic held, and the log the text.
func shielded[T any](ctx context.Context, log *slog.Logger, what string, call func() (T, error)) (out T, err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("%s %w: a %T, which the log has", what, errShielded, r)
			log.ErrorContext(ctx, what+" panicked", "panic", panics.Text(r), "stack", string(debug.Stack()))
		}
	}()
	return call()
}

// encoded is v as JSON.
func encoded(v any) ([]byte, error) {
	return guarded(func() ([]byte, error) { return json.Marshal(v) })
}

// protectText replaces the values that fields have in doc wherever text has
// them in one of the forms of formsOf. It is not ok if one of them cannot be read. shape is the type of doc, nil if
// it is not known.
func protectText(text string, doc map[string]json.RawMessage, fields []string, shape reflect.Type) (_ string, ok bool) {
	var values []string
	for _, field := range fields {
		if len(doc[field]) == 0 {
			continue
		}
		dec := json.NewDecoder(strings.NewReader(string(doc[field])))
		dec.UseNumber()
		var value any
		if err := dec.Decode(&value); err != nil {
			return "", false
		}
		of, _ := member(shape, field)
		values = protectedTexts(values, value, of)
	}
	// the longest first, since one may be part of another
	slices.SortFunc(values, func(a, b string) int { return len(b) - len(a) })
	for _, value := range slices.Compact(values) {
		text = replaceProtected(text, value)
	}
	return text, true
}

// protectedTexts appends the forms of the values in a JSON value, and so of the keys of a map. The name
// of a field that shape, the type of the value, declares is none.
func protectedTexts(texts []string, value any, shape reflect.Type) []string {
	switch v := value.(type) {
	case []any:
		var of reflect.Type
		if shape = pointedTo(shape); shape != nil && (shape.Kind() == reflect.Slice || shape.Kind() == reflect.Array) {
			of = shape.Elem()
		}
		for _, each := range v {
			texts = protectedTexts(texts, each, of)
		}
	case map[string]any:
		var key reflect.Type
		if shape = pointedTo(shape); shape != nil && shape.Kind() == reflect.Map {
			key = shape.Key()
		}
		for name, each := range v {
			of, declared := member(shape, name)
			if !declared {
				texts = append(texts, formsOf(name, key)...)
			}
			texts = protectedTexts(texts, each, of)
		}
	default:
		texts = append(texts, formsOf(value, shape)...)
	}
	return texts
}

// formsOf are the forms in which a string, a number or a boolean of a JSON document is looked for in a text. They are the
// usual ones and not all that there can be: the README and docs/notes/shredded-streams.md name them, and say so. It is as JSON has it and as fmt prints the Go value by
// default, a []byte as text too, and each of these as it is between the quotes of %q and of json.Marshal. A boolean
// has both words, since the one that is left would tell the other. White space alone is looked for only as it is in quotes. replaceProtected finds them whatever their case (foldCase).
func formsOf(value any, shape reflect.Type) (forms []string) {
	var as []string
	switch v := value.(type) {
	case string:
		as = append(as, v)
		switch pointedTo(shape) {
		case reflect.TypeFor[time.Time]():
			if at, err := time.Parse(time.RFC3339Nano, v); err == nil {
				as = append(as, at.String())
			}
		case reflect.TypeFor[[]byte]():
			if data, err := base64.StdEncoding.DecodeString(v); err == nil && len(data) > 0 {
				as = append(as, string(data), fmt.Sprint(data))
			}
		}
	case bool:
		as = append(as, "true", "false")
	case json.Number:
		as = append(as, v.String())
		if f, err := v.Float64(); err == nil {
			as = append(as, fmt.Sprint(f), fmt.Sprint(float32(f)))
		}
	}
	for _, text := range as {
		if strings.TrimSpace(text) != "" { // white space would be found between any two words
			forms = append(forms, text)
		}
		quoted := strconv.Quote(text)
		inJSON, _ := json.Marshal(text)
		for _, q := range []string{quoted[1 : len(quoted)-1], string(inJSON[1 : len(inJSON)-1])} {
			if q != text {
				forms = append(forms, q)
			}
		}
	}
	return forms
}

func pointedTo(t reflect.Type) reflect.Type {
	for t != nil && t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	return t
}

// member is the type of what an object of type t has under name, nil if that is not known, and
// whether t declares the name. One that it does not declare is data.
func member(t reflect.Type, name string) (of reflect.Type, declared bool) {
	t = pointedTo(t)
	switch {
	case t == nil:
	case t.Kind() == reflect.Map:
		return t.Elem(), false
	case t.Kind() == reflect.Struct:
		for _, f := range reflect.VisibleFields(t) {
			tag, _, _ := strings.Cut(f.Tag.Get("json"), ",")
			if tag == "" {
				tag = f.Name
			}
			if f.IsExported() && tag == name {
				return f.Type, true
			}
		}
	}
	return nil, false
}

// replaceProtected replaces value in text, whatever the case of either.
func replaceProtected(text, value string) string {
	folded, starts := foldCase(text)
	find, _ := foldCase(value)
	short := utf8.RuneCountInString(value) < 4 || value == "true" || value == "false"
	inWord := func(r rune) bool { return unicode.IsLetter(r) || unicode.IsDigit(r) }
	var out strings.Builder
	from := 0                            // in text
	for next := 0; next < len(folded); { // in folded
		at := strings.Index(folded[next:], find)
		if at < 0 {
			break
		}
		at += next
		next = at + len(find)
		begin, end := starts[at], starts[next]
		before, _ := utf8.DecodeLastRuneInString(text[:begin])
		after, _ := utf8.DecodeRuneInString(text[end:])
		if short && (inWord(before) || inWord(after)) {
			continue
		}
		out.WriteString(text[from:begin])
		out.WriteString(protectedValue)
		from = end
	}
	out.WriteString(text[from:])
	return out.String()
}

// foldCase is text with one letter for all that strings.ToLower, ToUpper and ToTitle make of each other, and those that differ only
// in case for Unicode. (Simple folding, as a regexp does it, leaves out that İ is i in lower case.) starts has where in text
// each rune of folded begins, and its end. What is not UTF-8 is U+FFFD, as these functions make it.
func foldCase(text string) (folded string, starts []int) {
	var out strings.Builder
	for at, r := range text {
		n, _ := out.WriteRune(unicode.ToLower(unicode.ToUpper(r)))
		for range n {
			starts = append(starts, at)
		}
	}
	return out.String(), append(starts, len(text))
}

// apiRetries is GET /retries, for the console.
func (c *Client) apiRetries(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	q := r.URL.Query()
	f := RetryFilter{Namespace: q.Get("namespace"), Process: q.Get("process"), Aggregate: q.Get("aggregate"), After: q.Get("after")}
	var err error
	if text := q.Get("id"); text != "" {
		if f.ID, err = uuid.Parse(text); err != nil {
			apiError(w, http.StatusBadRequest, "bad id")
			return
		}
	}
	if text := q.Get("limit"); text != "" {
		if f.Limit, err = strconv.Atoi(text); err != nil || f.Limit == 0 {
			f.Limit = -1
		}
	}
	page, err := c.Retries(r.Context(), f)
	if _, refused := err.(retryRequestError); refused {
		apiError(w, http.StatusBadRequest, err.Error())
		return
	}
	if err != nil {
		c.log.ErrorContext(r.Context(), "waiting reactions not read", "error", err)
		apiError(w, http.StatusInternalServerError, "the waiting reactions could not be read")
		return
	}
	writeJSON(w, http.StatusOK, page)
}
