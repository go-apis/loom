package adopt

import (
	"regexp"
	"strings"
)

var (
	statefulBlock = regexp.MustCompile(`^\s*(record|aggregate)\s+([A-Za-z0-9_]+)[^{]*\{`)
	stateBlock    = regexp.MustCompile(`\bstate\s*\{`)
	balanceField  = regexp.MustCompile(`\b((?:[A-Za-z0-9]+_)*balances?(?:_[A-Za-z0-9]+)*)\s*:\s*int\b`)
)

// balances finds records and aggregates whose state has a whole number called a
// balance, at the line of the field: one finding for each block.
func balances(lines []string, rel string) []Finding {
	bare := make([]string, len(lines)) // without comments
	for i, l := range lines {
		bare[i], _, _ = strings.Cut(l, "//")
	}
	var out []Finding
	for i, l := range bare {
		m := statefulBlock.FindStringSubmatch(l)
		if m == nil {
			continue
		}
		end := blockEnd(bare, i)
		inState := false
		for j := i; j <= end; j++ {
			text := bare[j]
			if !inState {
				at := stateBlock.FindStringIndex(text)
				if at == nil {
					continue
				}
				inState, text = true, text[at[1]:]
			}
			text, _, closed := strings.Cut(text, "}")
			if f := balanceField.FindStringSubmatch(text); f != nil {
				out = append(out, finding("hand-kept-balance", rel, j+1, i+1, end-i+1, m[1]+" "+m[2]+" keeps "+f[1]+" by hand"))
				break
			}
			if closed {
				break
			}
		}
	}
	return out
}
