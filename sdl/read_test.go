package sdl

import (
	"slices"
	"strings"
	"testing"
	"time"
)

const readSource = `service gates

enum Zone { public staff }

/// What a reader is told of a permit.
type PermitCard { code: string! holder: Holder? }
type Holder { name: string! }
type Passage { door: int! }
type Marked { cursor: string! }

record Permit {
  state { code: string! }
  command SavePermit { code: string! }
}

aggregate Door {
  state { number: int }
  command Hang -> Hung
  event Hung {}
}

event Passed { at: timestamp! door: int! }

entity Entry @table { at: timestamp! door: int! seen: timestamp }
entity Note { at: timestamp! }
projection entries -> Entry { on Passed }
projection notes -> Note { on Passed }

`

func TestReads(t *testing.T) {
	s, err := Parse(readSource + `
/// A permit and who holds it.
read permitCard @of(Permit) @alias(permit_card, card) @role(clerk) @allow(kind: admin) @missing(error) {
  /// Which language.
  locale: string!
} -> PermitCard

read passages @of(Entry) @max(50) @retain(at, 30d) { zone: Zone } -> [Passage]
`)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Validate(); err != nil {
		t.Fatal(err)
	}
	s.Sort()
	page, card := s.Reads[0], s.Reads[1]
	if s.FindRead("permitCard") != card || card.Of != "Permit" || card.Output != "PermitCard" || card.Page || !card.MissingError ||
		card.Doc != "A permit and who holds it." || !slices.Equal(card.Aliases, []string{"permit_card", "card"}) ||
		!slices.Equal(card.Roles, []string{"clerk"}) || len(card.Allow) != 1 || card.Args.Properties["locale"].Doc != "Which language." {
		t.Errorf("permitCard is %+v", card)
	}
	window, err := page.Window()
	if err != nil || window != 30*24*time.Hour || page.RetainField != "at" || page.Max != 50 || !page.Page || len(page.Allow) != 0 {
		t.Errorf("passages is %+v, kept %v (%v)", page, window, err)
	}
}

func TestReadsRefused(t *testing.T) {
	for decl, want := range map[string]string{
		`read card -> PermitCard`:                                                  "add @of(",
		`read card @of(Permit) @loud -> PermitCard`:                                "@loud",
		`read card @of(Permit) @max(lots) -> [PermitCard]`:                         "@max",
		`read card @of(Permit) @missing(null) -> PermitCard`:                       "@missing",
		`read Card @of(Permit) -> PermitCard`:                                      "lower camel case",
		`read card @of(Nothing) -> PermitCard`:                                     "@of(Nothing)",
		`read card @of(Permit) -> Nothing`:                                         "not a declared type",
		`read permits @of(Permit) -> [PermitCard]`:                                 "the list of record Permit",
		`read card @of(Permit) @alias(hang) -> PermitCard`:                         "command Hang",
		`read card @of(Permit) @alias(card) -> PermitCard`:                         "already served by read card",
		`read doorsOf @of(Door) -> [Passage]`:                                      "mark the aggregate @table",
		`read card @of(Permit) { id: uuid } -> PermitCard`:                         "argument id",
		`read cards @of(Permit) { any_of: string } -> [PermitCard]`:                "argument any_of",
		`read card @of(Permit) { code: string @pii } -> PermitCard`:                "@pii",
		`read card @of(Permit) { code: Missing } -> PermitCard`:                    "undeclared types",
		`read card @of(Permit) @max(5) -> PermitCard`:                              "are for a page",
		`read cards @of(Permit) @missing(error) -> [PermitCard]`:                   "a page with nothing on it",
		`read cards @of(Permit) @max(501) -> [PermitCard]`:                         "from 1 to 500",
		`read cards @of(Permit) -> [Marked]`:                                       "field cursor",
		`read feed @of(Entry) @retain(at, soon) -> [Passage]`:                      "bad duration",
		`read feed @of(Entry) @retain(door, 3d) -> [Passage]`:                      "required timestamp",
		`read feed @of(Entry) @retain(seen, 3d) -> [Passage]`:                      "required timestamp",
		`read feed @of(Note) @retain(at, 3d) -> [Passage]`:                         "@table",
		`read card @of(Permit) @allow(kind: caller.kind) -> PermitCard`:            "neither in its state",
		`type CardArgs {} read card @of(Permit) -> PermitCard`:                     "CardArgs",
		"read card @of(Permit) -> PermitCard\nread card @of(Permit) -> PermitCard": "already served by read card",
	} {
		s, err := Parse(readSource + decl)
		if err == nil {
			err = s.Validate()
		}
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s\n\tsays %v; want %q", decl, err, want)
		}
	}
}
