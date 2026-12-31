// Package ledgerbook lets loomtest open a ledger in memory with loom's internals, without a reverse import.
package ledgerbook

var open any

// RegisterOpener is called by package loom.
func RegisterOpener[Registry any](f func(*Registry) any) { open = f }

// Open answers a book for the ledgers of the registry.
func Open[Registry any](reg *Registry) any { return open.(func(*Registry) any)(reg) }
