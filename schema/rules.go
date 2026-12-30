package schema

import (
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"
)

// checkConditions reports the first thing a rule asks of a row that a row
// with this state cannot answer. The client checks the same of the rules it
// serves (loom.Client.CheckRules), hand-written ones among them; here the
// author hears of it when compiling.
func (s *Schema) checkConditions(state *Payload, conds []*Condition) error {
	for _, c := range conds {
		if c.Related != nil {
			if err := s.checkRelated(state, c.Related); err != nil {
				return err
			}
			continue
		}
		f, err := ruleField(state, c.Field)
		if err != nil {
			return err
		}
		if err := s.checkComparison(f, c); err != nil {
			return fmt.Errorf("compares %s: %w", c.Field, err)
		}
	}
	return nil
}

func (s *Schema) checkComparison(f *Payload, c *Condition) error {
	sources := 0
	for _, set := range []bool{len(c.Values) > 0, c.Attr != "", c.List != ""} {
		if set {
			sources++
		}
	}
	if c.Op == OpBlank {
		if sources > 0 {
			return fmt.Errorf("blank takes no value")
		}
		return nil
	}
	if sources != 1 {
		return fmt.Errorf("it needs exactly one of a value, caller.<attribute> and caller.<list>")
	}
	switch c.Op {
	case OpEq, OpIn:
		if !s.plain(f) {
			return fmt.Errorf("a field of its type is only blank or not, or a list that contains a value")
		}
		if c.Op == OpEq && len(c.Values) > 1 {
			return fmt.Errorf("`:` takes one value: write `in [%s]`", strings.Join(c.Values, ", "))
		}
	case OpContains:
		if !s.text(f) && (f.Type != "array" || f.Items == nil || !s.plain(f.Items)) {
			return fmt.Errorf("only a string, or a list of strings, uuids, whole numbers or booleans, contains a value")
		}
	default:
		return fmt.Errorf("there is no comparison %q", c.Op)
	}
	for _, v := range c.Values {
		if err := s.checkLiteral(f, c.Op, v); err != nil {
			return err
		}
	}
	return nil
}

// text reports a field that is a string to compare; plain also one that is
// a uuid, a whole number, or true or false.
func (s *Schema) text(f *Payload) bool {
	return s.FindEnum(f.Ref) != nil || f.Type == "string" && !slices.Contains([]string{"uuid", "date-time", "byte"}, f.Format)
}

func (s *Schema) plain(f *Payload) bool {
	return s.text(f) || f.Type == "integer" || f.Type == "boolean" || f.Type == "string" && f.Format == "uuid"
}

func (s *Schema) checkLiteral(f *Payload, op, v string) error {
	if v == "" {
		return fmt.Errorf(`"" is compared as blank`)
	}
	switch {
	case f.Type == "integer":
		if n, err := strconv.ParseInt(v, 10, 64); err != nil || strconv.FormatInt(n, 10) != v {
			return fmt.Errorf("%q is not a whole number", v)
		}
	case f.Type == "boolean":
		if v != "true" && v != "false" {
			return fmt.Errorf("%q is not true or false", v)
		}
	case f.Format == "uuid":
		if !ruleUUID.MatchString(v) {
			return fmt.Errorf("%q is not a uuid", v)
		}
	case op != OpContains:
		if e := s.FindEnum(f.Ref); e != nil && !slices.Contains(e.Values, v) {
			return fmt.Errorf("%q is not one of enum %s", v, e.Name)
		}
	}
	return nil
}

var ruleUUID = regexp.MustCompile(`^[0-9a-fA-F]{8}(-[0-9a-fA-F]{4}){3}-[0-9a-fA-F]{12}$`)

func (s *Schema) checkRelated(state *Payload, rel *Related) error {
	theirs, err := s.ruleRows(rel.Entity)
	if err != nil {
		return err
	}
	if len(rel.On)+len(rel.Where) == 0 {
		return fmt.Errorf("asks for any %s at all: say how it is related (field: this.field)", rel.Entity)
	}
	on := make([]string, 0, len(rel.On))
	for f := range rel.On {
		on = append(on, f)
	}
	slices.Sort(on)
	for _, name := range on {
		for _, side := range []struct {
			state *Payload
			field string
		}{{theirs, name}, {state, rel.On[name]}} {
			f, err := ruleField(side.state, side.field)
			if err != nil {
				return fmt.Errorf("asks for a %s: %w", rel.Entity, err)
			}
			if !s.plain(f) {
				return fmt.Errorf("asks for a %s by %s, whose type two rows cannot be related by", rel.Entity, side.field)
			}
		}
	}
	if err := s.checkConditions(theirs, rel.Where); err != nil {
		return fmt.Errorf("asks for a %s: %w", rel.Entity, err)
	}
	return nil
}

// ruleRows is the state of what a rule may look for a related row of.
func (s *Schema) ruleRows(name string) (*Payload, error) {
	if e := s.FindEntity(name); e != nil {
		return e.State, nil
	}
	for _, r := range s.Records {
		if r.Name == name {
			return r.State, nil
		}
	}
	for _, a := range s.Aggregates {
		if a.Name != name {
			continue
		}
		if !a.Table {
			return nil, fmt.Errorf("asks for a related %s: an aggregate has rows to look in only with @table", name)
		}
		return a.State, nil
	}
	return nil, fmt.Errorf("asks for a related %s, which is no entity, record or @table aggregate of this service", name)
}

// ruleField is a field of a row as rules see it: of the state and stored in
// the clear, or the row's own id or namespace.
func ruleField(state *Payload, name string) (*Payload, error) {
	f := payloadProps(state)[name]
	switch {
	case name == "namespace":
		return &Payload{Type: "string"}, nil
	case f == nil && name == "id":
		return &Payload{Type: "string", Format: "uuid"}, nil
	case f == nil:
		return nil, fmt.Errorf("names field %s, which is not in the state", name)
	case f.PII || f.Secret:
		return nil, fmt.Errorf("names field %s, which is encrypted at rest (@pii, @secret): rows cannot be found by it", name)
	}
	return f, nil
}
