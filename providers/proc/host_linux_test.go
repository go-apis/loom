package proc

import "testing"

func TestParseStat(t *testing.T) {
	const rest = " 1 42 42 0 -1 4194560 1 0 0 0 0 0 0 0 20 0 "
	for text, want := range map[string]process{
		"43 (sh) S" + rest + "1 0 12345 0 0":           {PID: 43, Group: 42, Start: "12345"},
		"43 (a) Z 1 (b) R" + rest + "1 0 12345 0 0\n":  {PID: 43, Group: 42, Start: "12345"},
		"43 (sh) Z" + rest + "1 0 12345 0 0":           {PID: 43, Group: 42, Start: "12345", Ended: true},
		"43 (threads left) Z" + rest + "2 0 12345 0 0": {PID: 43, Group: 42, Start: "12345"},
	} {
		if got, err := parseStat(text); err != nil || got != want {
			t.Errorf("parseStat(%q) = %+v, %v; want %+v", text, got, err, want)
		}
	}
	for _, text := range []string{"", "43", "43 (sh) S 1 42", "x (sh) S" + rest + "1 0 12345 0", "43 (sh) S" + rest + "1 0 -5 0"} {
		if got, err := parseStat(text); err == nil {
			t.Errorf("parseStat(%q) = %+v", text, got)
		}
	}
}
