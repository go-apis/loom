package loom

import (
	"bytes"
	"encoding/json"
	"fmt"
	"reflect"
	"strconv"
	"strings"
	"sync"
)

// decodeCommandBody decodes a REST command body into cmd, and refuses one
// that holds a property cmd's generated type does not declare, at any depth.
// Commands loom stored itself (decodeCommand) are not held to this: a build
// must still run what an earlier one wrote.
func decodeCommandBody(raw []byte, cmd Command) error {
	if err := json.Unmarshal(raw, cmd); err != nil {
		return err
	}
	unknown, err := unknownFields(raw, reflect.TypeOf(cmd))
	if err != nil {
		return err
	}
	switch len(unknown) {
	case 0:
		return nil
	case 1:
		return fmt.Errorf("unknown field %s", unknown[0])
	}
	return fmt.Errorf("unknown fields %s", strings.Join(unknown, ", "))
}

// unknownFields is the quoted path (`"items[1].colour"`) of each property in
// raw that t does not declare, in the order they appear. raw has already
// been decoded into a t. json.Decoder's DisallowUnknownFields stops at the
// first and gives its name without a path.
func unknownFields(raw []byte, t reflect.Type) ([]string, error) {
	var out []string
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var walk func(t reflect.Type, path string) error
	walk = func(t reflect.Type, path string) error {
		for t.Kind() == reflect.Pointer {
			t = t.Elem()
		}
		if openJSON(t) {
			var skip json.RawMessage
			return dec.Decode(&skip)
		}
		tok, err := dec.Token()
		if err != nil {
			return err
		}
		if _, nested := tok.(json.Delim); !nested {
			return nil // null, or a []byte's string
		}
		for i := 0; dec.More(); i++ {
			if t.Kind() != reflect.Struct && t.Kind() != reflect.Map {
				if err := walk(t.Elem(), path+"["+strconv.Itoa(i)+"]"); err != nil {
					return err
				}
				continue
			}
			key, err := dec.Token()
			if err != nil {
				return err
			}
			name, _ := key.(string)
			at := name
			if path != "" {
				at = path + "." + name
			}
			var field reflect.Type
			if t.Kind() == reflect.Map {
				field = t.Elem()
			} else if field = jsonField(t, name); field == nil {
				out = append(out, strconv.Quote(at))
				field = reflect.TypeFor[any]()
			}
			if err := walk(field, at); err != nil {
				return err
			}
		}
		_, err = dec.Token() // the closing delimiter
		return err
	}
	return out, walk(t, "")
}

// openJSON reports whether t declares no properties to hold a value to: a
// scalar, an `any`, or a type that decodes itself.
func openJSON(t reflect.Type) bool {
	if reflect.PointerTo(t).Implements(reflect.TypeFor[json.Unmarshaler]()) {
		return true
	}
	switch t.Kind() {
	case reflect.Struct, reflect.Map, reflect.Slice, reflect.Array:
		return false
	}
	return true
}

// jsonField is the type of the field that encoding/json decodes the property
// name into, nil for none. Like encoding/json, it takes a name that differs
// only in case when none is equal: that value is not lost.
func jsonField(t reflect.Type, name string) reflect.Type {
	fields := jsonFields(t)
	if f, ok := fields[name]; ok {
		return f
	}
	for declared, f := range fields {
		if strings.EqualFold(declared, name) {
			return f
		}
	}
	return nil
}

var jsonFieldCache sync.Map // reflect.Type -> map[string]reflect.Type

// jsonFields is t's fields by their JSON names, with those of an embedded
// struct (CommandBase) unless t declares the name itself.
func jsonFields(t reflect.Type) map[string]reflect.Type {
	if cached, ok := jsonFieldCache.Load(t); ok {
		return cached.(map[string]reflect.Type)
	}
	own, embedded := map[string]reflect.Type{}, map[string]reflect.Type{}
	for i := range t.NumField() {
		f := t.Field(i)
		tag := f.Tag.Get("json")
		name, _, _ := strings.Cut(tag, ",")
		if f.Anonymous && name == "" {
			ft := f.Type
			if ft.Kind() == reflect.Pointer {
				ft = ft.Elem()
			}
			if ft.Kind() == reflect.Struct {
				for n, inner := range jsonFields(ft) {
					embedded[n] = inner
				}
				continue
			}
		}
		if !f.IsExported() || tag == "-" {
			continue
		}
		if name == "" {
			name = f.Name
		}
		own[name] = f.Type
	}
	for n, inner := range embedded {
		if _, shadowed := own[n]; !shadowed {
			own[n] = inner
		}
	}
	jsonFieldCache.Store(t, own)
	return own
}
