//go:build !v0223

package main

import (
	"os"

	"github.com/go-apis/loom"
)

const build = "this Loom"

// processes has notify at version 1, or once VERSION=2 is set at 2 and still able to run 1.
func processes() []*loom.ReactorDef {
	p := &loom.ReactorDef{Name: "notify", Events: []string{"Paid"}, From: loom.FromOrigin, Version: 1, React: react(1)}
	if os.Getenv("VERSION") == "2" {
		p.Version, p.React = 2, react(2)
		p.Carried = []loom.ReactionDef{{Version: 1, Events: p.Events, React: react(1)}}
	}
	return []*loom.ReactorDef{p}
}
