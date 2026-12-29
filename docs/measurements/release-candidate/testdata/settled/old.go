//go:build v0223

package main

import "github.com/go-apis/loom"

const build = "v0.223.0"

func processes() []*loom.ReactorDef {
	return []*loom.ReactorDef{{Name: "notify", Events: []string{"Paid"}, From: loom.FromOrigin, React: react(0)}}
}
