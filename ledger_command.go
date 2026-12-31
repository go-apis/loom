package loom

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf16"
	"unicode/utf8"

	"github.com/google/uuid"
)

// storedJSON is the command as a plan or a batch keeps it, and a timer with its target (timerJSON). A ledger's
// says what its caller asked, or is refused; any other is its JSON as it is.
func (r *Registry) storedJSON(cmd Command) ([]byte, error) {
	if r.ledgerForCommand(cmd.LoomCommand()) == nil {
		return json.Marshal(cmd)
	}
	content, err := ledgerContent(cmd)
	if err != nil {
		return nil, err
	}
	return json.Marshal(content)
}

// timerJSON is storedJSON for a timer, whose lane the store reads from the JSON itself (timer_lane.go). There a command says
// where it goes as CommandBase does, by "namespace" and "aggregate_id". A ledger's has the ID of its transfer under another name, and
// leaves an empty namespace out. So both are added here, also if they are empty: one command that names no transfer is refused when it
// fires, and until then it has a lane of its own like any other. No transfer declares a field with either name. A plan and a batch
// keep what their caller asked and no more, since a failed item can be sent again as it is.
func (r *Registry) timerJSON(cmd Command) ([]byte, error) {
	if r.ledgerForCommand(cmd.LoomCommand()) == nil {
		return json.Marshal(cmd)
	}
	content, err := ledgerContent(cmd)
	if err != nil {
		return nil, err
	}
	namespace, id := cmd.CommandTarget()
	if content["namespace"], err = json.Marshal(namespace); err != nil {
		return nil, err
	}
	if content["aggregate_id"], err = json.Marshal(id); err != nil {
		return nil, err
	}
	return json.Marshal(content)
}

// withoutTarget is what timerJSON was given. What it did not write itself is left as it is, and refused like any
// field that the command does not have.
func withoutTarget(raw []byte) []byte {
	var fields map[string]json.RawMessage
	var said struct {
		Namespace   *string    `json:"namespace"`
		TransferID  uuid.UUID  `json:"transfer_id"`
		AggregateID *uuid.UUID `json:"aggregate_id"`
	}
	if json.Unmarshal(raw, &fields) != nil || json.Unmarshal(raw, &said) != nil || said.AggregateID == nil || *said.AggregateID != said.TransferID {
		return raw
	}
	delete(fields, "aggregate_id")
	if said.Namespace != nil && *said.Namespace == "" {
		delete(fields, "namespace")
	}
	asked, err := json.Marshal(fields)
	if err != nil {
		return raw
	}
	return asked
}

// ledgerContent is what a ledger's command says, or the declared fields of its event, by the names that its fields have
// in JSON. A field that the caller did not set is left out, and is read back the
// same. So a build that does not have the field may run the command, or compare a
// transfer with it. Text, a list or a pointer to a zero that was set is not left out.
//
// A command that cannot be written down is an error: it has no content that could be
// stored, or compared with that of a transfer.
func ledgerContent(cmd any) (map[string]json.RawMessage, error) {
	content := map[string]json.RawMessage{}
	fields := reflect.Indirect(reflect.ValueOf(cmd))
	for i := range fields.NumField() {
		v := fields.Field(i)
		if at, ok := v.Interface().(time.Time); v.IsZero() || ok && at.IsZero() { // in any zone
			continue
		}
		name, _, _ := strings.Cut(fields.Type().Field(i).Tag.Get("json"), ",")
		said, err := exactly(v)
		if err == nil {
			content[name], err = json.Marshal(said)
		}
		if err != nil {
			return nil, fmt.Errorf("%s has %w", name, err)
		}
	}
	return content, nil
}

var (
	errNotText = errors.New("text that is not UTF-8, and other such text could not be told from it")
	errFarDate = errors.New("a date that JSON cannot carry: its year in UTC is not in 0 to 9999")
)

// exactly is the value of a field, or of an item of its list, as JSON can say it: a
// date is in UTC, since JSON has no seconds in the offset of a zone, and some
// zones had them. Text that is not UTF-8 is an error, since JSON has one and the same
// sign for each wrong byte, and so is a date in a year that JSON does not have.
func exactly(v reflect.Value) (any, error) {
	if at, ok := v.Interface().(time.Time); ok {
		at = at.UTC()
		if at.Year() < 0 || at.Year() > 9999 {
			return nil, errFarDate
		}
		return at, nil
	}
	switch v.Kind() {
	case reflect.String:
		if !utf8.ValidString(v.String()) {
			return nil, errNotText
		}
	case reflect.Pointer:
		if v.IsNil() {
			return nil, nil
		}
		return exactly(v.Elem())
	case reflect.Slice:
		items := make([]any, v.Len())
		for i := range items {
			var err error
			if items[i], err = exactly(v.Index(i)); err != nil {
				return nil, err
			}
		}
		return items, nil
	}
	return v.Interface(), nil
}

// readLedgerCommand reads the JSON of a ledger's command, and refuses a field that
// this build does not have. It also refuses text that is not UTF-8, which the caller of the
// HTTP API may send: Go reads that as other text and says nothing.
func readLedgerCommand(raw []byte, cmd Command) error {
	d := json.NewDecoder(bytes.NewReader(raw))
	d.DisallowUnknownFields()
	if err := d.Decode(cmd); err != nil {
		return err
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		return err
	}
	for _, name := range slices.Sorted(maps.Keys(fields)) {
		if !saysText(fields[name]) {
			return fmt.Errorf("%s has %w", name, errNotText)
		}
	}
	return nil
}

// saysText reports whether all text in raw, which is valid JSON, is UTF-8. JSON may also
// spell a sign as \u and four digits, or as two halves of that kind. Half of a pair
// is no sign, and UTF-8 has none for it.
func saysText(raw []byte) bool {
	if !utf8.Valid(raw) {
		return false
	}
	half := func(at int) rune { // the sign that is spelled there, or -1
		if at+6 > len(raw) || raw[at] != '\\' || raw[at+1] != 'u' {
			return -1
		}
		n, err := strconv.ParseUint(string(raw[at+2:at+6]), 16, 16)
		if err != nil {
			return -1
		}
		return rune(n)
	}
	for i := 0; i < len(raw); i++ {
		if raw[i] != '\\' {
			continue
		}
		if r := half(i); !utf16.IsSurrogate(r) {
			i++ // what follows is part of this escape, also if it is a backslash
		} else if utf16.DecodeRune(r, half(i+6)) == utf8.RuneError {
			return false
		} else {
			i += 11
		}
	}
	return true
}

// readStoredLedger reads a command that storedJSON wrote, maybe in another build. If
// this build cannot say all of it, it is refused: a transfer is never changed, so
// what is lost here would be lost for good, and a repeat would not be the same.
func (r *Registry) readStoredLedger(name string, raw []byte) (Command, error) {
	cmd, stored := r.newLedgerCommand(name), r.storedJSON
	if cmd == nil {
		stored = r.timerJSON
		cmd = &transferTimeout{} // Loom's own, which no caller gives
	} else {
		raw = withoutTarget(raw)
	}
	err := readLedgerCommand(raw, cmd)
	if err == nil {
		var again []byte
		if again, err = stored(cmd); err == nil {
			err = sameJSON(raw, again)
		}
	}
	if err != nil {
		return nil, fmt.Errorf("loom: %s was stored by another build, and this build cannot run it as it was asked: %w", name, err)
	}
	return cmd, nil
}

// sameJSON reports the fields that a Go type of this build has lost or changed of
// raw, where again is what it says after it was read: a field may have the same name and another
// type, such as text that must be there for text that may be left out.
func sameJSON(raw, again []byte) error {
	was, err := decodeExact(raw)
	if err != nil {
		return err
	}
	is, err := decodeExact(again)
	if err != nil {
		return err
	}
	if differs := fieldsThatDiffer(was, is); len(differs) > 0 {
		return fmt.Errorf("it has no field, or one of another type, for %q", differs)
	}
	return nil
}

// storedForLedger says that a stored command is one of a ledger, and loggedByLedger that an event is. No field of these can be @pii, so a text in
// one that begins like a sealed one is what its author wrote. The name alone does not say it: a service that has moved
// a balance to a ledger may have letters and events of that name from before, with sealed fields.
func (r *Registry) storedForLedger(name string, raw []byte) bool {
	if r.ledgerForCommand(name) == nil {
		return false
	}
	_, err := r.readStoredLedger(name, raw)
	return err == nil
}

func (r *Registry) loggedByLedger(event, aggregateType string) bool {
	l := r.ledgerOfEvent(event)
	return l != nil && l.Name == aggregateType
}
