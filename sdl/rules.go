package sdl

import (
	"slices"

	"github.com/go-apis/loom/schema"
)

// scopeUse is one `use name` of a rule.
type scopeUse struct {
	tok  token
	name string
	rule *schema.Rule
}

// scope parses a named set of conditions for rules to share:
//
//	scope covered(this.region in caller.regions, this.closed_at blank)
//
//	aggregate Order @table @allow(kind: agent, use covered) { … }
//
// It takes what @allow takes, but another `use`. A rule that uses one holds
// when the scope's conditions do as well as its own.
func (p *parser) scope() error {
	p.next()
	t := p.peek()
	name, err := p.ident()
	if err != nil {
		return err
	}
	if _, dup := p.scopes[name]; dup {
		return p.errf(t, "scope %s is declared twice", name)
	}
	used := len(p.uses)
	rule, err := p.ruleClauses("scope")
	if err != nil {
		return err
	}
	if len(p.uses) > used {
		return p.errf(p.uses[used].tok, "scope %s uses scope %s: a scope is made of conditions, and a rule may use several", name, p.uses[used].name)
	}
	if p.scopes == nil {
		p.scopes = map[string]*schema.Rule{}
	}
	p.scopes[name] = rule
	return nil
}

// resolveScopes puts each used scope's conditions into the rule that uses it.
func (p *parser) resolveScopes() error {
	for _, u := range p.uses {
		s := p.scopes[u.name]
		if s == nil {
			return p.errf(u.tok, "no scope %s is declared", u.name)
		}
		for _, attr := range sortedAttrs(s.Caller) {
			if err := p.addCaller(u.tok, u.rule, attr, s.Caller[attr]); err != nil {
				return err
			}
		}
		for _, attr := range sortedAttrs(s.CallerIn) {
			if err := p.addCaller(u.tok, u.rule, attr, s.CallerIn[attr]...); err != nil {
				return err
			}
		}
		for _, field := range sortedAttrs(s.Own) {
			if err := p.addOwn(u.tok, u.rule, field, s.Own[field]); err != nil {
				return err
			}
		}
		u.rule.Where = append(u.rule.Where, s.Where...)
	}
	return nil
}

func sortedAttrs[V any](m map[string]V) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	slices.Sort(out)
	return out
}

// addCaller adds what an attribute of the caller must be: one value, or one
// of several.
func (p *parser) addCaller(at token, rule *schema.Rule, attr string, values ...string) error {
	_, one := rule.Caller[attr]
	if _, any := rule.CallerIn[attr]; one || any {
		return p.errf(at, "@allow names caller attribute %s twice", attr)
	}
	if len(values) > 1 {
		if rule.CallerIn == nil {
			rule.CallerIn = map[string][]string{}
		}
		rule.CallerIn[attr] = values
		return nil
	}
	if rule.Caller == nil {
		rule.Caller = map[string]string{}
	}
	rule.Caller[attr] = values[0]
	return nil
}

func (p *parser) addOwn(at token, rule *schema.Rule, field, attr string) error {
	if _, dup := rule.Own[field]; dup {
		return p.errf(at, "@allow names field %s twice", field)
	}
	if rule.Own == nil {
		rule.Own = map[string]string{}
	}
	rule.Own[field] = attr
	return nil
}

// allowRule parses one @allow. All of it must hold:
//
//	@allow(kind: session, project_id: caller.project)
//	@allow(kind in [admin, staff], this.region in caller.regions, this.closed_at blank)
//	@allow(use covered, exists Grant(order_id: this.id, status: active))
//
// `attr: value` says the caller's attribute must have that value, and `attr
// in […]` one of several; `field: caller.attr` says the field of what is
// operated on must equal the caller's attribute. What starts with `this.` is
// about the stored record (comparison), `exists` and `not exists` about one
// related to it, and `use` adds a scope.
func (p *parser) allowRule() (*schema.Rule, error) { return p.ruleClauses("@allow") }

func (p *parser) ruleClauses(what string) (*schema.Rule, error) {
	at := p.peek()
	if err := p.expect("("); err != nil {
		return nil, err
	}
	rule := &schema.Rule{}
	for {
		if err := p.ruleClause(rule); err != nil {
			return nil, err
		}
		if p.accept(")") {
			return rule, nil
		}
		if err := p.expect(","); err != nil {
			return nil, p.errf(at, "%s takes, between commas: attribute: value, attribute in [values], field: caller.attribute, this.field with a comparison, exists, or use", what)
		}
	}
}

func (p *parser) ruleClause(rule *schema.Rule) error {
	t := p.peek()
	then := p.peekAt(1)
	switch {
	case t.kind == tIdent && t.text == "this" && then.text == "." && then.kind == tPunct:
		p.pos += 2
		field, err := p.ident()
		if err != nil {
			return err
		}
		c, err := p.comparison("this."+field, field)
		if err != nil {
			return err
		}
		rule.Where = append(rule.Where, c)
		return nil
	case t.text == "exists" && then.kind == tIdent, t.text == "not" && then.text == "exists":
		not := p.accept("not")
		p.next()
		rel, err := p.related()
		if err != nil {
			return err
		}
		rule.Where = append(rule.Where, &schema.Condition{Not: not, Related: rel})
		return nil
	case t.text == "use" && then.kind == tIdent && then.text != "in":
		p.next()
		p.uses = append(p.uses, scopeUse{tok: then, name: p.next().text, rule: rule})
		return nil
	}
	key, err := p.ident()
	if err != nil {
		return err
	}
	if p.accept("in") {
		at := p.peek()
		values, err := p.literals()
		if err != nil {
			return err
		}
		return p.addCaller(at, rule, key, values...)
	}
	if err := p.expect(":"); err != nil {
		return err
	}
	v := p.peek()
	if attr, ok, err := p.callerRef(); err != nil {
		return err
	} else if ok {
		return p.addOwn(v, rule, key, attr)
	}
	p.next()
	if v.kind != tIdent && v.kind != tString && v.kind != tNumber {
		return p.errf(v, "bad @allow value %q (a value, or caller.<attribute>)", v.text)
	}
	return p.addCaller(v, rule, key, v.text)
}

// comparison parses what follows a field of a record; said is how the source
// has it:
//
//	this.status: open              one value
//	this.owner_id: caller.user     the caller's attribute
//	this.status in [open, held]    any of several
//	this.region in caller.regions  the caller's list, of the record's namespace
//	this.tags contains urgent      in a list, or a substring of a string;
//	                               also caller.<attribute>, any […] and
//	                               any caller.<list>
//	this.closed_at blank           nothing in it
//
// `not` goes before in, contains and blank.
func (p *parser) comparison(said, field string) (*schema.Condition, error) {
	c := &schema.Condition{Field: field, Not: p.accept("not")}
	at := p.peek()
	switch {
	case p.accept("blank"):
		c.Op = schema.OpBlank
		return c, nil
	case p.accept("in"):
		c.Op = schema.OpIn
		return c, p.oneOf(c)
	case p.accept("contains"):
		c.Op = schema.OpContains
		if p.peek().text == "any" && (p.peekAt(1).text == "[" || p.peekAt(1).text == "caller") {
			p.next()
			return c, p.oneOf(c)
		}
	case !c.Not && p.accept(":"):
		c.Op = schema.OpEq
	default:
		return nil, p.errf(at, "%s: expected `:`, in, contains or blank, with `not` before the last three, got %q", said, at.text)
	}
	attr, ok, err := p.callerRef()
	if err != nil {
		return nil, err
	}
	if ok {
		c.Attr = attr
		return c, nil
	}
	v, err := p.literal()
	c.Values = []string{v}
	return c, err
}

// oneOf parses the several values a field is compared with: […] or the
// caller's list.
func (p *parser) oneOf(c *schema.Condition) error {
	list, ok, err := p.callerRef()
	if ok || err != nil {
		c.List = list
		return err
	}
	c.Values, err = p.literals()
	return err
}

// callerRef parses `caller.name`, when that is what is next.
func (p *parser) callerRef() (string, bool, error) {
	if t := p.peek(); t.kind != tIdent || t.text != "caller" || p.peekAt(1).text != "." {
		return "", false, nil
	}
	p.pos += 2
	name, err := p.ident()
	return name, true, err
}

func (p *parser) literals() ([]string, error) {
	if err := p.expect("["); err != nil {
		return nil, err
	}
	var out []string
	for {
		v, err := p.literal()
		if err != nil {
			return nil, err
		}
		out = append(out, v)
		if p.accept("]") {
			return out, nil
		}
		if err := p.expect(","); err != nil {
			return nil, err
		}
	}
}

func (p *parser) literal() (string, error) {
	t := p.next()
	switch {
	case t.kind != tIdent && t.kind != tString && t.kind != tNumber:
		return "", p.errf(t, "expected a value, got %q", t.text)
	case t.kind == tIdent && (t.text == "blank" || t.text == "null"):
		return "", p.errf(t, "%s is not a value: write `blank` after the field, or %q for the word", t.text, t.text)
	}
	return t.text, nil
}

// related parses what follows `exists`: the entity, and what its row must
// have. A field on the left is the related row's, and `this.` the record's.
//
//	Grant(depot_id: this.depot_id, status: active, members contains caller.user)
func (p *parser) related() (*schema.Related, error) {
	entity, err := p.ident()
	if err != nil {
		return nil, err
	}
	rel := &schema.Related{Entity: entity}
	if err := p.expect("("); err != nil {
		return nil, err
	}
	for {
		at := p.peek()
		field, err := p.ident()
		if err != nil {
			return nil, err
		}
		if p.peek().text == ":" && p.peekAt(1).text == "this" && p.peekAt(2).text == "." {
			p.pos += 3
			ours, err := p.ident()
			if err != nil {
				return nil, err
			}
			if _, dup := rel.On[field]; dup {
				return nil, p.errf(at, "exists %s names field %s twice", entity, field)
			}
			if rel.On == nil {
				rel.On = map[string]string{}
			}
			rel.On[field] = ours
		} else {
			c, err := p.comparison(field, field)
			if err != nil {
				return nil, err
			}
			rel.Where = append(rel.Where, c)
		}
		if p.accept(")") {
			return rel, nil
		}
		if err := p.expect(","); err != nil {
			return nil, err
		}
	}
}
