package loom

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"strings"

	"github.com/google/uuid"
)

// AmbiguousKeyError is a natural key that more than one row holds. @key does
// not make its fields unique, and loom never picks one of several.
type AmbiguousKeyError struct{ Type string }

func (e *AmbiguousKeyError) Error() string {
	return fmt.Sprintf("loom: more than one %s has this key: address it by id", e.Type)
}

// BadKeyError is a natural key that cannot name anything: a part is missing,
// unknown, blank, or of another type than its field.
type BadKeyError struct{ Type, Reason string }

func (e *BadKeyError) Error() string { return fmt.Sprintf("loom: %s key: %s", e.Type, e.Reason) }

// ResolveKey is the id of the aggregate or record of a type that has the
// natural key its schema declares (@key), given as every part by its state
// field's name. It is uuid.Nil when the namespace has none, an
// *AmbiguousKeyError when it has several, and a *BadKeyError for a key that
// is not one of the type's.
//
// It authorizes nobody: do not tell a caller what it found before the caller
// may see the thing.
func (c *Client) ResolveKey(ctx context.Context, typ, namespace string, key map[string]any) (uuid.UUID, error) {
	ids, err := c.keyed(ctx, typ, namespace, nil, key)
	switch {
	case err != nil || len(ids) == 0:
		return uuid.Nil, err
	case len(ids) > 1:
		return uuid.Nil, &AmbiguousKeyError{typ}
	}
	return ids[0], nil
}

// HasKey reports whether the thing with this id has this natural key, also
// when others have it too.
func (c *Client) HasKey(ctx context.Context, typ, namespace string, id uuid.UUID, key map[string]any) (bool, error) {
	ids, err := c.keyed(ctx, typ, namespace, &id, key)
	return len(ids) > 0, err
}

// keyed is the ids, two at most, of the rows with a natural key: those of an
// aggregate's mirror table, or the record rows. only looks at one row.
func (c *Client) keyed(ctx context.Context, typ, namespace string, only *uuid.UUID, key map[string]any) ([]uuid.UUID, error) {
	var parts []string
	var state any
	agg, rec := c.reg.aggregateDef(typ), c.reg.recordDef(typ)
	switch {
	case agg != nil:
		parts, state = agg.Key, agg.NewState()
	case rec != nil:
		parts, state = rec.Key, rec.NewState()
	}
	if len(parts) == 0 {
		return nil, fmt.Errorf("loom: %s declares no @key", typ)
	}
	values, err := keyValues(typ, parts, state, key)
	if err != nil {
		return nil, err
	}

	var b strings.Builder
	args := []any{c.reg.Service, namespace}
	if agg != nil {
		table := c.tables[typ]
		if table == nil {
			return nil, fmt.Errorf("loom: %s has a @key and no @table to look it up in", typ)
		}
		colType := map[string]string{}
		for _, col := range table.def.Columns {
			colType[col.Name] = col.Type
		}
		fmt.Fprintf(&b, `SELECT id FROM %s WHERE service=$1 AND namespace=$2`, table.def.Name)
		where := tableFiltersSQL
		if table.sqlite {
			where = sqliteTableFiltersSQL
		}
		if err := where(&b, &args, colType, values); err != nil {
			return nil, err
		}
	} else {
		args = append(args, typ)
		b.WriteString(`SELECT id FROM loom_records WHERE service=$1 AND namespace=$2 AND record_type=$3`)
		for _, v := range values {
			// as text, unlike a list's filter: the code "007" is not 7
			col := "data->>'" + v.Field + "'"
			if c.pool == nil {
				col = "(" + sqliteDocText(v.Field) + ")"
			}
			args = append(args, v.Value)
			fmt.Fprintf(&b, " AND %s = $%d", col, len(args))
		}
	}
	if only != nil {
		args = append(args, *only)
		fmt.Fprintf(&b, " AND id = $%d", len(args))
	}
	b.WriteString(" LIMIT 2")

	rows, err := c.db.Query(ctx, b.String(), args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var ids []uuid.UUID
	for rows.Next() {
		var id uuid.UUID
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}

// keyValues is a key as equality filters on its state fields, each value as
// the store writes that field in text.
func keyValues(typ string, parts []string, state any, key map[string]any) ([]Filter, error) {
	bad := func(format string, a ...any) error { return &BadKeyError{typ, fmt.Sprintf(format, a...)} }
	fields := map[string]reflect.Type{}
	for _, f := range reflect.VisibleFields(reflect.Indirect(reflect.ValueOf(state)).Type()) {
		name, _, _ := strings.Cut(f.Tag.Get("json"), ",")
		fields[name] = f.Type
	}
	out := make([]Filter, 0, len(parts))
	for _, part := range parts {
		t := fields[part]
		if t == nil || !fieldRe.MatchString(part) {
			return nil, fmt.Errorf("loom: %s: @key(%s) is not a state field", typ, part)
		}
		if t.Kind() == reflect.Pointer {
			t = t.Elem()
		}
		given, ok := key[part]
		if !ok || given == nil {
			return nil, bad("%s is missing: a key is given whole", part)
		}
		v := reflect.New(t)
		raw, err := json.Marshal(given)
		if err == nil {
			err = json.Unmarshal(raw, v.Interface())
		}
		if err != nil {
			return nil, bad("%s cannot be %v", part, given)
		}
		text := fmt.Sprint(v.Elem().Interface())
		// what a field holds when nobody set it names nothing
		if text == "" || text == uuid.Nil.String() {
			return nil, bad("%s is blank", part)
		}
		out = append(out, Filter{Field: part, Value: text})
	}
	if len(key) > len(parts) {
		return nil, bad("its parts are %s", strings.Join(parts, ", "))
	}
	return out, nil
}
