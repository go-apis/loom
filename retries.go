package loom

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/google/uuid"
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
	// else its error. It is the application's own text, cut at 4 KiB, in which
	// the values of the event's @pii fields are replaced.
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
	asks := c.timerSQL()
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
	var rec retryRecord
	if err := json.Unmarshal(raw, &rec); err != nil {
		// fireRetry will park it, and say why
		return Retry{Reason: "unreadable retry record"}
	}
	var evt Event
	_ = json.Unmarshal(rec.Event, &evt) // likewise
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
	if rec.NotYet == nil && sealed {
		r.Reason = "withheld until the next attempt: an older release recorded it, and the event has @pii fields"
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

const protectedValue = "[protected]"

// retryReason is the text of cause as a retry record keeps it, without the
// values of the event's @pii fields. It is done here and not when the record is
// read, since only here are they known without a key, also after a Shred.
//
// It finds a value as it is or quoted, whatever its case, and one of fewer than
// four characters only where it stands alone. What the application made of a
// value, or has from elsewhere, it cannot know.
func (c *Client) retryReason(evt *Event, cause error) string {
	text := cause.Error()
	def := c.reg.eventDef(evt.Type)
	if def == nil || len(def.PII) == 0 || evt.Data == nil {
		return text
	}
	const unsafe = "withheld: the event's @pii fields could not be read to keep them out of it"
	raw, err := json.Marshal(evt.Data)
	if err != nil {
		return unsafe
	}
	var doc map[string]json.RawMessage
	if err := json.Unmarshal(raw, &doc); err != nil {
		return unsafe
	}
	text, ok := protectText(text, doc, def.PII)
	if !ok {
		return unsafe
	}
	return text
}

// protectText replaces the values that fields have in doc wherever text has
// them. It is not ok if one of them cannot be read.
func protectText(text string, doc map[string]json.RawMessage, fields []string) (_ string, ok bool) {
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
		values = protectedTexts(values, value)
	}
	// the longest first, since one may be part of another
	slices.SortFunc(values, func(a, b string) int { return len(b) - len(a) })
	for _, value := range slices.Compact(values) {
		text = replaceProtected(text, value)
	}
	return text, true
}

// protectedTexts appends how the strings and numbers in a JSON value may stand
// in a text. A boolean says nothing by itself.
func protectedTexts(texts []string, value any) []string {
	switch v := value.(type) {
	case string:
		if strings.TrimSpace(v) == "" {
			return texts
		}
		texts = append(texts, v)
		quoted := strconv.Quote(v)
		inJSON, _ := json.Marshal(v)
		for _, q := range []string{quoted[1 : len(quoted)-1], string(inJSON[1 : len(inJSON)-1])} {
			if q != v {
				texts = append(texts, q)
			}
		}
	case json.Number:
		texts = append(texts, v.String())
	case []any:
		for _, each := range v {
			texts = protectedTexts(texts, each)
		}
	case map[string]any:
		for _, each := range v {
			texts = protectedTexts(texts, each)
		}
	}
	return texts
}

func replaceProtected(text, value string) string {
	find, err := regexp.Compile(`(?i)` + regexp.QuoteMeta(value))
	if err != nil { // not UTF-8
		return strings.ReplaceAll(text, value, protectedValue)
	}
	short := utf8.RuneCountInString(value) < 4
	inWord := func(r rune) bool { return unicode.IsLetter(r) || unicode.IsDigit(r) }
	var out strings.Builder
	from := 0
	for _, at := range find.FindAllStringIndex(text, -1) {
		before, _ := utf8.DecodeLastRuneInString(text[:at[0]])
		after, _ := utf8.DecodeRuneInString(text[at[1]:])
		if short && (inWord(before) || inWord(after)) {
			continue
		}
		out.WriteString(text[from:at[0]])
		out.WriteString(protectedValue)
		from = at[1]
	}
	out.WriteString(text[from:])
	return out.String()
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
