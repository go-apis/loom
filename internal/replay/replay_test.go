package replay

import (
	"encoding/json"
	"math/rand/v2"
	"reflect"
	"slices"
	"testing"
	"time"
)

func sample() *Record {
	at := time.Date(2026, 3, 2, 9, 0, 0, 0, time.UTC)
	return &Record{
		Commands: []Command{{At: at, Command: "Note", Data: json.RawMessage(`{"text":"yes","run_id":"1"}`)}},
		Deadlines: []Deadline{
			{Kind: "look", At: at, Seen: at}, {Kind: "wait", Name: "a", At: at, Seen: at},
			{Kind: "wait", Name: "b", At: at, Seen: at}, {Kind: "look", At: at, Seen: at.Add(1)},
		},
		Effects: []Effect{{Scope: "p/1", Key: "a"}, {Scope: "p/1", Key: "b"}, {Scope: "p/2", Key: "a"}},
		Repairs: []Repair{{InputDigest: "a"}, {InputDigest: "b"}},
		Refused: []Call{{Kind: "bus.publish", Key: "1", Count: 1}, {Kind: "bus.publish", Key: "2", Count: 1}, {Kind: "mesh.offer", Count: 1}},
	}
}

func shuffle[T any](s []T) { rand.Shuffle(len(s), func(i, j int) { s[i], s[j] = s[j], s[i] }) }

func TestSort(t *testing.T) {
	want := sample()
	for range 20 {
		got := sample()
		shuffle(got.Deadlines)
		shuffle(got.Effects)
		shuffle(got.Repairs)
		shuffle(got.Refused)
		if got.Sort(); !reflect.DeepEqual(got, want) {
			t.Fatalf("sorted %+v", got)
		}
	}
}

func TestCompare(t *testing.T) {
	for name, test := range map[string]struct {
		change func(*Record)
		ignore []string
		want   []Difference
	}{
		"equal":       {change: func(*Record) {}},
		"JSON layout": {change: func(r *Record) { r.Commands[0].Data = json.RawMessage(`{ "run_id": "1", "text": "yes" }`) }},
		"empty":       {change: func(r *Record) { r.Failures = []Failure{} }},
		"payload": {change: func(r *Record) { r.Commands[0].Data = json.RawMessage(`{"text":"no","run_id":"2"}`) }, ignore: []string{"commands.data.run_id"},
			want: []Difference{{"commands[0].data.text", `"yes"`, `"no"`}}},
		"one fewer": {change: func(r *Record) { r.Repairs = r.Repairs[:1] }, ignore: []string{"repairs.aggregate"},
			want: []Difference{{"repairs[1]", `{"aggregate":"","findings":null,"id":"","input_digest":"b","namespace":"","operation_id":""}`, ""}}},
		"a new field": {change: func(r *Record) { r.Effects[1].Refused = true }, want: []Difference{{"effects[1].refused", "", "true"}}},
	} {
		t.Run(name, func(t *testing.T) {
			other := sample()
			test.change(other)
			got, err := sample().Compare(other, test.ignore...)
			if err != nil || !slices.Equal(got, test.want) {
				t.Errorf("got %v, %v, want %v", got, err, test.want)
			}
		})
	}
	if _, err := sample().Compare(nil); err == nil {
		t.Error("compared with nothing")
	}
}
