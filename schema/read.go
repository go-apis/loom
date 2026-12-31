package schema

import (
	"regexp"
	"slices"
	"time"
)

// Read is a query the service declares beside the generated ones: it starts
// at rows of Of, and answers an output type nothing stores.
//
//	/// A permit with its badge.
//	read permitCard @of(Permit) @alias(permit_card) @missing(error) -> PermitCard
//	read accessFeed @of(Entry) @max(50) @retain(at, 30d) { zone: Zone } -> [AccessEntry]
//
// loom reads the rows of Of, under its read's gate and this one's, and the
// service's own code makes the output of them. A list output is a page; any
// other is about the one row the caller names.
type Read struct {
	Name string `yaml:"name" json:"name"`
	// File is the path of the .loom source that declares it; empty for a
	// lone unnamed source. Absent from the artifacts.
	File string `yaml:"-" json:"-"`
	// Doc — see Aggregate.Doc.
	Doc string `yaml:"doc,omitempty" json:"-"`
	// Of is the entity, record or aggregate whose rows it starts at.
	Of string `yaml:"of" json:"of"`
	// Output is the declared type it answers; Page is a list of them.
	Output string `yaml:"output" json:"output"`
	Page   bool   `yaml:"page,omitempty" json:"page,omitempty"`
	// Args is what it takes besides what loom gives every read.
	Args *Payload `yaml:"args,omitempty" json:"args,omitempty"`
	// Aliases are other names the gateway serves it under.
	Aliases []string `yaml:"aliases,omitempty" json:"aliases,omitempty"`
	Roles   []string `yaml:"roles,omitempty" json:"roles,omitempty"`
	Allow   []*Rule  `yaml:"allow,omitempty" json:"allow,omitempty"`
	// Max is the largest page it answers: a larger limit is refused, never
	// cut short. Zero leaves the cap every list has.
	Max int `yaml:"max,omitempty" json:"max,omitempty"`
	// RetainField and Retain keep a page to the rows whose timestamp is no
	// older than that: `at` and `30d`.
	RetainField string `yaml:"retain_field,omitempty" json:"retain_field,omitempty"`
	Retain      string `yaml:"retain,omitempty" json:"retain,omitempty"`
	// MissingError answers a row that is not there with an error, not null.
	MissingError bool `yaml:"missing_error,omitempty" json:"missing_error,omitempty"`
}

// MaxReadPage is the largest @max: the most rows one list read answers
// (loom.MaxPage).
const MaxReadPage = 500

// Window parses Retain.
func (r *Read) Window() (time.Duration, error) {
	days, err := ParseRetain(r.Retain)
	return time.Duration(days) * 24 * time.Hour, err
}

// ReadArgs is the arguments loom itself gives a read, which one may not
// declare: as GraphQL names them, for a page or for one row.
func ReadArgs(page bool) []string {
	if page {
		return []string{"namespace", "where", "anyOf", "order", "limit", "after", "fields"}
	}
	return []string{"namespace", "id", "key", "fields"}
}

// readSource is the state a read's rows have and whether they are kept in typed
// columns; nil when Of names nothing.
func (s *Schema) readSource(r *Read) (state *Payload, table, listed bool) {
	if e := s.FindEntity(r.Of); e != nil {
		return e.State, e.Table, true
	}
	for _, rec := range s.Records {
		if rec.Name == r.Of {
			return rec.State, false, true
		}
	}
	for _, a := range s.Aggregates {
		if a.Name == r.Of {
			return a.State, a.Table, a.Table
		}
	}
	return nil, false, false
}

var (
	readName  = regexp.MustCompile(`^[a-z][A-Za-z0-9]*$`)
	aliasName = regexp.MustCompile(`^[A-Za-z][_0-9A-Za-z]*$`)
)

func (s *Schema) validateReads(fail func(string, ...any)) {
	if len(s.Reads) == 0 {
		return
	}
	taken := map[string]string{} // root field → what serves it
	declared := map[string]string{}
	lower := func(n string) string {
		if n == "" {
			return n
		}
		return string(n[0]|0x20) + n[1:]
	}
	serve := func(kind, name string, lists bool) {
		taken[lower(name)] = kind + " " + name
		declared[name] = kind
		if lists {
			taken[lower(name)+"s"] = "the list of " + kind + " " + name
		}
	}
	for _, a := range s.Aggregates {
		serve("aggregate", a.Name, a.Table)
	}
	for _, r := range s.Records {
		serve("record", r.Name, true)
	}
	for _, e := range s.Entities {
		serve("entity", e.Name, true)
	}
	for _, sr := range s.Series {
		serve("series", sr.Name, true)
		taken[lower(sr.Name)+"Buckets"] = "the buckets of series " + sr.Name
	}
	for _, c := range s.allCommands() {
		serve("command", c.Name, false)
	}
	for _, e := range s.Events {
		declared[e.Name] = "event"
	}
	for _, t := range s.Types {
		declared[t.Name] = "type"
	}
	for _, e := range s.Enums {
		declared[e.Name] = "enum"
	}

	for _, r := range s.Reads {
		bad := func(format string, args ...any) { fail("read %s: "+format, append([]any{r.Name}, args...)...) }
		if !readName.MatchString(r.Name) {
			bad("a read is named in lower camel case, as permitCard: @alias gives it other names")
		}
		for i, name := range append([]string{r.Name}, r.Aliases...) {
			if i > 0 && !aliasName.MatchString(name) {
				bad("@alias(%s) is not a name a query can have", name)
			}
			if by := taken[name]; by != "" {
				bad("the query %s is already served by %s", name, by)
			}
			taken[name] = "read " + r.Name
		}
		goName := r.Name
		if goName != "" {
			goName = string(goName[0]&^0x20) + goName[1:]
		}
		for _, name := range []string{goName + "Args", goName + "Read"} {
			if kind := declared[name]; kind != "" {
				bad("its generated type %s is also %s %s: rename one", name, kind, name)
			}
		}
		state, table, listed := s.readSource(r)
		if state == nil {
			bad("@of(%s) is not an aggregate, a record or an entity: name what it starts at", r.Of)
			continue
		}
		if r.Page && !listed {
			bad("a page of %s needs its rows listed: mark the aggregate @table", r.Of)
		}
		out := s.FindType(r.Output)
		if out == nil {
			bad("answers %s, which is not a declared type", r.Output)
		} else if r.Page && payloadProps(out.Payload)["cursor"] != nil {
			bad("%s has a field cursor, which loom puts on every row of a page: rename it", r.Output)
		}
		own := ReadArgs(r.Page)
		for name, f := range payloadProps(r.Args) {
			switch {
			case slices.Contains(own, camelName(name)):
				bad("argument %s is one loom gives it: rename it", name)
			case f.PII || f.Secret || f.Server || len(f.Allow) > 0:
				bad("argument %s takes no @pii, @secret, @server or @allow: it is not stored, and the read's own @allow says who may call", name)
			case f.IsFile():
				bad("argument %s cannot be a file: an upload is how one arrives", name)
			}
		}
		if r.Page && r.MissingError {
			bad("@missing(error) is for a read of one row: a page with nothing on it is empty")
		}
		if !r.Page && (r.Max != 0 || r.Retain != "") {
			bad("@max and @retain are for a page: answer [%s]", r.Output)
		}
		if r.Max < 0 || r.Max > MaxReadPage {
			bad("@max(%d) must be from 1 to %d", r.Max, MaxReadPage)
		}
		if r.Retain == "" {
			continue
		}
		if _, err := r.Window(); err != nil {
			bad("%v", err)
		}
		if r.RetainField == "updated_at" {
			continue
		}
		switch f := payloadProps(state)[r.RetainField]; {
		case f == nil:
			bad("@retain(%s) is neither updated_at nor a field of %s", r.RetainField, r.Of)
		case f.Type != "string" || f.Format != "date-time" || f.Nullable || !slices.Contains(state.Required, r.RetainField):
			bad("@retain(%s) must be a required timestamp field", r.RetainField)
		case f.PII || len(f.Allow) > 0:
			bad("@retain(%s) cannot be a @pii field or one with its own @allow: the order of the page would tell it", r.RetainField)
		case !table:
			bad("@retain(%s) needs %s to be @table: a document keeps a timestamp as text, which does not sort by time. Use updated_at, or @table", r.RetainField, r.Of)
		}
	}
}

// camelName is a field as GraphQL names it.
func camelName(snake string) string {
	out, up := []byte{}, false
	for i := 0; i < len(snake); i++ {
		c := snake[i]
		if c == '_' && i > 0 {
			up = true
			continue
		}
		if up && c >= 'a' && c <= 'z' {
			c -= 0x20
		}
		up = false
		out = append(out, c)
	}
	return string(out)
}

// FindRead is the read declared under name, nil when there is none.
func (s *Schema) FindRead(name string) *Read {
	for _, r := range s.Reads {
		if r.Name == name {
			return r
		}
	}
	return nil
}
