package main

import (
	"flag"
	"fmt"
	"strconv"

	"github.com/go-apis/loom"
)

func archiveCostFlags(fs *flag.FlagSet, m *loom.ArchiveCostModel) {
	fs.BoolVar(&m.ColdSweep, "cold-sweep", false, "model one uncached read of each referenced block")
	fs.BoolVar(&m.Sampled, "sampled", false, "supplied counters cover only sampled traffic")
	fs.StringVar(&m.Currency, "currency", "", "three uppercase currency letters")
	fs.DurationVar(&m.Window, "window", 0, "duration covered by the counters")
	// Negative defaults require explicit rates, including intentionally free units.
	fs.Float64Var(&m.StoragePerGiBMonth, "storage-per-gib-month", -1, "price per GiB per 30 days")
	fs.Float64Var(&m.ReadPer1000, "read-per-1000", -1, "price per thousand read requests")
	fs.Float64Var(&m.WritePer1000, "write-per-1000", -1, "price per thousand write requests")
	fs.Float64Var(&m.RetrievalPerGiB, "retrieval-per-gib", -1, "price per GiB retrieved")
	counter := func(name string, dest **uint64) {
		fs.Func(name, "measured delta for this selector and window", func(s string) error {
			n, err := strconv.ParseUint(s, 10, 64)
			if err != nil || *dest != nil {
				return fmt.Errorf("invalid %s", name)
			}
			*dest = &n
			return nil
		})
	}
	counter("read-requests", &m.ReadRequests)
	counter("write-requests", &m.WriteRequests)
	counter("retrieved-bytes", &m.RetrievedBytes)
}
