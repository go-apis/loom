package loom

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
)

// What Loom writes for a step depends on how its transfer was declared then: from where to where it goes, whether it is
// instant, and which fields it has. The schema of today does not say that, and the loom command has no schema. So Migrate
// keeps each form in which a transfer was ever declared (loom_ledger_transfers), and a step has to be right by one of them as a
// whole: it has all fields of that form and none more.

// transferForm is one way in which a transfer was declared, as the store keeps it.
type transferForm struct {
	From    string `json:"from"`
	To      string `json:"to"`
	Instant bool   `json:"instant"`
	// Fields are the types of the declared fields, by their names: uuid, text, int, bool, time or an enum with its values, after a ?
	// for one that need not be given, after a ! for an enum that has to be, and after a [] for a list. The transfers of a ledger share
	// their events, so a step also has the fields of the other ones, which are null (unsetWord).
	Fields map[string]string `json:"fields"`

	// command has the fields of the transfer itself and nothing else.
	command reflect.Type
}

var fieldTypes = map[string]reflect.Type{"text": reflect.TypeFor[string](), "int": reflect.TypeFor[int64](), "bool": reflect.TypeFor[bool](),
	"time": reflect.TypeFor[time.Time](), "uuid": reflect.TypeFor[uuid.UUID]()}

// enumWord is before the values of an enum, which are a list in JSON.
const enumWord = "enum "

// unsetWord is for a field that only other transfers of the ledger have.
const unsetWord = "null"

// fieldWord is the type of a declared field in words.
func (r *Registry) fieldWord(t reflect.Type) (string, error) {
	switch {
	case t == fieldTypes["time"]:
		return "time", nil
	case t.Kind() == reflect.Array:
		return "uuid", nil
	case t.Kind() == reflect.Pointer:
		of, err := r.fieldWord(t.Elem())
		return "?" + of, err
	case t.Kind() == reflect.Slice:
		of, err := r.fieldWord(t.Elem())
		return "[]" + of, err
	case t.Kind() == reflect.String && t.Implements(reflect.TypeFor[interface{ Valid() bool }]()):
		var values []string
		for _, e := range r.Enums {
			if e.Name == t.Name() {
				values = append(values, e.Values...)
			}
		}
		if len(values) == 0 {
			return "", fmt.Errorf("the registry does not have the values of enum %s", t.Name())
		}
		slices.Sort(values)
		raw, err := json.Marshal(slices.Compact(values))
		return enumWord + string(raw), err
	case t.Kind() == reflect.String:
		return "text", nil
	case t.Kind() == reflect.Bool:
		return "bool", nil
	}
	return "int", nil
}

// enumValues are those of an enum, nil if the word is another type.
func enumValues(word string) (values []string) {
	list, is := strings.CutPrefix(word, enumWord)
	if !is || json.Unmarshal([]byte(list), &values) != nil {
		return nil
	}
	return values
}

// hasValues reports whether each enum in v, a declared field of that type, has one of its values.
func hasValues(word string, v reflect.Value) bool {
	if of, is := strings.CutPrefix(word, "!"); is {
		return !v.IsZero() && hasValues(of, v)
	}
	switch v.Kind() {
	case reflect.Pointer:
		return v.IsNil() || slices.Contains(enumValues(word[1:]), v.Elem().String()) || !strings.HasPrefix(word[1:], enumWord)
	case reflect.Slice:
		for i := range v.Len() {
			if !hasValues(strings.TrimPrefix(word, "[]"), v.Index(i)) {
				return false
			}
		}
		return true
	}
	return !strings.HasPrefix(word, enumWord) || v.Kind() == reflect.String && slices.Contains(enumValues(word), v.String())
}

func fieldType(word string) (reflect.Type, bool) {
	if of, is := strings.CutPrefix(word, "?"); is {
		t, ok := fieldType(of)
		if !ok {
			return nil, false
		}
		return reflect.PointerTo(t), true
	}
	if of, is := strings.CutPrefix(word, "[]"); is {
		t, ok := fieldType(of)
		if !ok {
			return nil, false
		}
		return reflect.SliceOf(t), true
	}
	if of, is := strings.CutPrefix(word, "!"); is {
		return fieldTypes["text"], len(enumValues(of)) > 0
	}
	if len(enumValues(word)) > 0 {
		return fieldTypes["text"], true
	}
	t, ok := fieldTypes[word]
	return t, ok
}

// formOf is how this build declares the transfer.
func (r *Registry) formOf(l *LedgerDef, t *LedgerTransferDef) (string, error) {
	f := transferForm{From: t.From, To: t.To, Instant: t.Instant, Fields: map[string]string{}}
	from, to := l.accountFields(t)
	of := append([]string{"namespace", "transfer_id", from, to}, stepFields...)
	command := reflect.Indirect(reflect.ValueOf(t.New())).Type()
	for i := range command.NumField() {
		name, _, _ := strings.Cut(command.Field(i).Tag.Get("json"), ",")
		if slices.Contains(of, name) {
			continue
		}
		word, err := r.fieldWord(command.Field(i).Type)
		if err != nil {
			return "", fmt.Errorf("field %s of transfer %s: %w", name, t.Name, err)
		}
		if strings.HasPrefix(word, enumWord) && slices.Contains(t.Required, name) {
			word = "!" + word
		}
		f.Fields[name] = word
	}
	// what the code writes is the event, with every field that it has
	event := l.Pending
	if t.Instant {
		event = l.Settle.Event
	}
	def := r.eventDef(event)
	if def == nil {
		return "", fmt.Errorf("transfer %s: %w", t.Name, &UnknownEventError{Type: event})
	}
	raw, err := json.Marshal(def.New())
	if err != nil {
		return "", fmt.Errorf("event %s: %w", event, err)
	}
	var written map[string]json.RawMessage
	if err := json.Unmarshal(raw, &written); err != nil {
		return "", fmt.Errorf("event %s: %w", event, err)
	}
	for name := range written {
		if f.Fields[name] == "" && !slices.Contains(stepFields, name) {
			f.Fields[name] = unsetWord
		}
	}
	return f.String(), nil
}

// own are the names of the fields of the transfer itself, in the order that command has.
func (f *transferForm) own() []string {
	return slices.DeleteFunc(sortedKeys(f.Fields, strings.Compare), func(name string) bool { return f.Fields[name] == unsetWord })
}

func (f *transferForm) String() string {
	out, _ := json.Marshal(f) // texts and a boolean, in the order of their names
	return string(out)
}

// readTransferForm reads what formOf has written, and nothing else.
func readTransferForm(text string) (*transferForm, error) {
	f := new(transferForm)
	if err := json.Unmarshal([]byte(text), f); err != nil {
		return nil, err
	}
	if f.From == "" || f.To == "" || f.String() != text {
		return nil, fmt.Errorf("%q is not as Loom writes it", text)
	}
	for name, word := range f.Fields {
		if _, ok := fieldType(word); !ok && word != unsetWord || name == "" || slices.Contains(stepFields, name) || strings.ContainsAny(name, "\",`") {
			return nil, fmt.Errorf("field %q of type %q", name, word)
		}
	}
	var fields []reflect.StructField
	for i, name := range f.own() {
		t, _ := fieldType(f.Fields[name])
		fields = append(fields, reflect.StructField{Name: fmt.Sprintf("F%d", i), Type: t, Tag: reflect.StructTag(fmt.Sprintf(`json:"%s"`, name))})
	}
	f.command = reflect.StructOf(fields)
	return f, nil
}

// posts writes the declared fields of a step again, as the command of this form would, and those of the other transfers. A field
// without a value is null in the event, also one that has to be given and is zero. None is ever left out, so one that the step
// lacks is damage, unless another form does not have it.
func (f *transferForm) posts(has map[string]any) (map[string]json.RawMessage, error) {
	said := map[string]any{}
	own := f.own()
	for _, name := range own {
		if value, there := has[name]; there {
			said[name] = value
		}
	}
	raw, err := json.Marshal(said)
	if err != nil {
		return nil, err
	}
	cmd := reflect.New(f.command).Interface()
	if err := json.NewDecoder(bytes.NewReader(raw)).Decode(cmd); err != nil {
		return nil, err
	}
	for i, name := range own {
		v, needed := reflect.ValueOf(cmd).Elem().Field(i), strings.HasPrefix(f.Fields[name], "!")
		if _, there := said[name]; there && (needed || !v.IsZero()) && !hasValues(f.Fields[name], v) {
			return nil, fmt.Errorf("%s is no value of its enum", name)
		}
	}
	content, err := ledgerContent(cmd)
	if err != nil {
		return nil, err
	}
	for name := range f.Fields {
		if content[name] == nil {
			content[name] = json.RawMessage("null")
		}
	}
	return content, nil
}

// migrateTransfers keeps the forms that this build declares beside those that are there. None is ever changed or removed.
func (c *Client) migrateTransfers(ctx context.Context, tx Tx, l *LedgerDef) error {
	for i := range l.Transfers {
		t := &l.Transfers[i]
		form, err := c.reg.formOf(l, t)
		if err != nil {
			return fmt.Errorf("ledger %s: %w", l.Name, err)
		}
		if _, err := tx.Exec(ctx, `INSERT INTO loom_ledger_transfers (service, ledger, transfer, form) VALUES ($1,$2,$3,$4) ON CONFLICT DO NOTHING`,
			c.reg.Service, l.Name, t.Name, form); err != nil {
			return err
		}
	}
	return nil
}

// keptForms reads the forms of the ledgers' transfers.
func (c *Client) keptForms(ctx context.Context, q querier, of func(string) *declaredLedger, args []any) error {
	rows, err := q.Query(ctx, `SELECT ledger, transfer, form FROM loom_ledger_transfers WHERE service=$1 AND ($2='' OR ledger=$2) ORDER BY ledger, transfer, form`, args...)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var ledger, transfer, form string
		if err := rows.Scan(&ledger, &transfer, &form); err != nil {
			return err
		}
		l := of(ledger)
		f, err := readTransferForm(form)
		if err != nil {
			l.wrong = append(l.wrong, [2]string{fmt.Sprintf("transfer %s: %v", transfer, err), "how it was declared"})
			continue
		}
		if l.forms == nil {
			l.forms = map[string][]*transferForm{}
		}
		l.forms[transfer] = append(l.forms[transfer], f)
	}
	return rows.Err()
}

// checkForms finds forms that cannot be right, and those of this build that the store lacks. If the build is the newest, Migrate
// has kept them, or has not run.
func (l *declaredLedger) checkForms(r *Registry) {
	for _, name := range sortedKeys(l.forms, strings.Compare) {
		for _, f := range l.forms[name] {
			for _, account := range []string{f.From, f.To} {
				if len(l.def.Accounts) > 0 && l.account(account) == nil {
					l.wrong = append(l.wrong, [2]string{fmt.Sprintf("transfer %s with account %q", name, account), "an account of the ledger"})
				}
			}
		}
	}
	if !l.knows {
		return
	}
	for i := range l.build.Transfers {
		t := &l.build.Transfers[i]
		form, err := r.formOf(l.build, t)
		if err != nil {
			l.wrong = append(l.wrong, [2]string{err.Error(), "the values of each enum, and the events of the ledger"})
		} else if !slices.ContainsFunc(l.forms[t.Name], func(f *transferForm) bool { return f.String() == form }) {
			l.wrong = append(l.wrong, [2]string{"", fmt.Sprintf("a row in loom_ledger_transfers for transfer %s as this build declares it, which Migrate writes", t.Name)})
		}
	}
}
