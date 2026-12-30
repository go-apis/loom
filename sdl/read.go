package sdl

import (
	"strconv"

	"github.com/go-apis/loom/schema"
)

// read parses a query the service declares:
//
//	/// A permit with its badge.
//	read permitCard @of(Permit) @alias(permit_card) @missing(error) -> PermitCard
//	read accessFeed @of(Entry) @max(50) @retain(at, 30d) { zone: Zone } -> [AccessEntry]
func (p *parser) read() error {
	at := p.next()
	name, err := p.ident()
	if err != nil {
		return err
	}
	dirs, err := p.directives()
	if err != nil {
		return err
	}
	r := &schema.Read{Name: name, File: at.file, Doc: at.doc, Allow: p.allows}
	for d, args := range dirs {
		ok := true
		switch d {
		case "of":
			if ok = len(args) == 1; ok {
				r.Of = args[0]
			}
		case "alias":
			r.Aliases, ok = args, len(args) > 0
		case "role":
			r.Roles, ok = args, len(args) > 0
		case "allow":
		case "max":
			if ok = len(args) == 1; ok {
				r.Max, err = strconv.Atoi(args[0])
				ok = err == nil && r.Max > 0
			}
		case "retain":
			if ok = len(args) == 2; ok {
				r.RetainField, r.Retain = args[0], args[1]
			}
		case "missing":
			ok = len(args) == 1 && args[0] == "error"
			r.MissingError = ok
		default:
			ok = false
		}
		if !ok {
			return p.errf(at, "read %s: unknown or malformed directive @%s (reads take @of(Type), @alias(name, …), @role(name, …), @allow(…), @max(50), @retain(field, 30d), @missing(error))", name, d)
		}
	}
	if r.Of == "" {
		return p.errf(at, "read %s: add @of(<the aggregate, record or entity it starts at>)", name)
	}
	if p.peek().text == "{" {
		if r.Args, err = p.fieldBlock(); err != nil {
			return err
		}
	}
	if err := p.expect("->"); err != nil {
		return err
	}
	r.Page = p.accept("[")
	if r.Output, err = p.ident(); err != nil {
		return err
	}
	if r.Page {
		if err := p.expect("]"); err != nil {
			return err
		}
	}
	p.out.Reads = append(p.out.Reads, r)
	return nil
}
