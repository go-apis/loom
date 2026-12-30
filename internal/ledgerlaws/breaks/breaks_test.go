package main

import "testing"

// TestBreaks: each law has a break, and the code still has the place of each.
func TestBreaks(t *testing.T) {
	of := map[int]map[string]bool{}
	for _, b := range Breaks {
		if _, err := b.apply("../../.."); err != nil {
			t.Error(err)
		}
		for _, store := range []string{"postgres", "sqlite"} {
			if of[b.Law] == nil {
				of[b.Law] = map[string]bool{}
			}
			of[b.Law][store] = of[b.Law][store] || b.breaks(store)
		}
	}
	for law := 1; law <= 11; law++ {
		for _, store := range []string{"postgres", "sqlite"} {
			if !of[law][store] {
				t.Errorf("law %d has no break on %s", law, store)
			}
		}
	}
}
