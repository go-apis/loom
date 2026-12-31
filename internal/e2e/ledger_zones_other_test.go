//go:build !linux

package e2e_test

import "testing"

func hideZones(t *testing.T) { t.Fatal("only Linux can hide the zones of the machine") }
