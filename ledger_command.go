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
)

// storedJSON is the command as a timer, a plan or a batch keeps it. A ledger's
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
	cmd := r.newLedgerCommand(name)
	if cmd == nil {
		cmd = &transferTimeout{} // Loom's own, which no caller gives
	}
	err := readLedgerCommand(raw, cmd)
	if err == nil {
		err = r.saysAll(cmd, raw)
	}
	if err != nil {
		return nil, fmt.Errorf("loom: %s was stored by another build, and this build cannot run it as it was asked: %w", name, err)
	}
	return cmd, nil
}

// saysAll reports what the command does not say as raw does: a field may have the
// same name and another type, such as text that must be there for text that may
// be left out.
func (r *Registry) saysAll(cmd Command, raw []byte) error {
	again, err := r.storedJSON(cmd)
	if err != nil {
		return err
	}
	return sameJSON(raw, again)
}

// sameJSON reports the fields that a Go type of this build has lost or changed of
// raw, where again is what it says after it was read.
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
