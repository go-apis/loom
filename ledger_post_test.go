package loom

import (
	"encoding/json"
	"math"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/go-apis/loom/internal/ledgerlaws"
	"github.com/go-apis/loom/internal/replay"
	"github.com/google/uuid"
)

// TestLedgerSameTransfer: what a repeat is compared by, as two builds may have
// written it.
func TestLedgerSameTransfer(t *testing.T) {
	recorded := time.Date(2026, 3, 2, 9, 30, 0, 5000, time.UTC)
	const at = `,"at":"2026-03-02T09:30:00.000005Z","counts_from":"2026-03-02T09:30:00.000005Z"}`
	for name, tc := range map[string]struct {
		stored, asked string
		want          []string
	}{
		"the same digits":                   {`{"n": 9007199254740993`, `{"n":9007199254740993}`, nil},
		"digits that a float has not":       {`{"n":9007199254740993`, `{"n":9007199254740992}`, []string{"n"}},
		"such digits in a list":             {`{"n":[9007199254740993]`, `{"n":[9007199254740992]}`, []string{"n"}},
		"another sign":                      {`{"n":5`, `{"n":-5}`, []string{"n"}},
		"text for a number":                 {`{"n":"1"`, `{"n":1}`, []string{"n"}},
		"text as another store writes it":   {`{"text":"<é>"`, `{"text":"\u003c\u00e9\u003e"}`, nil},
		"text that reads as the same date":  {`{"text":"2026-03-02T09:30:00Z"`, `{"text":"2026-03-02T10:30:00+01:00"}`, []string{"text"}},
		"another date":                      {`{"due":"2026-03-02T09:30:00Z"`, `{"due":"2026-03-02T09:30:01Z"}`, []string{"due"}},
		"a field of another transfer, null": {`{"n":1,"other":null`, `{"n":1}`, nil},
		"a field given later, a zero":       {`{"n":1`, `{"n":1,"count":0}`, []string{"count"}},
		"a field given later, used":         {`{"n":1`, `{"n":1,"memo":"x"}`, []string{"memo"}},
		"a field that was null, now zero":   {`{"n":null`, `{"n":0}`, []string{"n"}},
		"fields that this build lacks":      {`{"n":1,"memo":"","no":false,"none":null,"tags":[]`, `{"n":1}`, []string{"memo", "no", "tags"}},
		"lists":                             {`{"n":["a", null, "b"]`, `{"n":["a",null,"b"]}`, nil},
		"lists in another order":            {`{"n":["a","b"]`, `{"n":["b","a"]}`, []string{"n"}},
		"a list with a null more":           {`{"n":["a"]`, `{"n":["a",null]}`, []string{"n"}},
		"a list that was null, now empty":   {`{"tags":null`, `{"tags":[]}`, []string{"tags"}},
	} {
		p := &posting{}
		if err := json.Unmarshal([]byte(tc.asked), &p.content); err != nil {
			t.Fatal(err)
		}
		got, err := p.differsFrom(&Event{At: recorded, raw: []byte(tc.stored + at)})
		if err != nil || !slices.Equal(got, tc.want) {
			t.Errorf("%s: differs in %v, %v, want %v", name, got, err, tc.want)
		}
	}
}

// TestLedgerRoom: a counter that may take an amount has room for it.
func TestLedgerRoom(t *testing.T) {
	for _, amount := range []int64{1, 2, ledgerLimit / 2, ledgerLimit - 1, ledgerLimit} {
		if low, _ := ledgerRoom(-amount, ledgerLimit); low-amount != -ledgerLimit {
			t.Errorf("taking %d may start at %d", amount, low)
		}
		if _, high := ledgerRoom(amount, ledgerLimit); high+amount != ledgerLimit {
			t.Errorf("adding %d may start at %d", amount, high)
		}
		if _, high := ledgerRoom(amount, math.MaxInt64); high+amount != math.MaxInt64 {
			t.Errorf("adding %d to all that moved may start at %d", amount, high)
		}
	}
}

// TestLedgerCommandOf: a command of a ledger is read back as its own type, with its
// numbers as they were, and only with the fields that it has.
func TestLedgerCommandOf(t *testing.T) {
	l := &LedgerDef{Name: "L", Settle: LedgerStepDef{Command: "SettleL", New: func() Command { return &ledgerTestCommand{} }},
		Transfers: []LedgerTransferDef{{Command: "PostT", New: func() Command { return &ledgerTestOlder{} }}}}
	c := &Client{reg: &Registry{Ledgers: []*LedgerDef{l}}}
	if cmd, err := c.decodeCommand("SettleL", []byte(`{"count":9007199254740993}`)); err != nil || !reflect.DeepEqual(cmd, Command(&ledgerTestCommand{Count: 9007199254740993})) {
		t.Errorf("SettleL is read as %+v, %v", cmd, err)
	}
	if cmd, err := c.decodeCommand("PostT", []byte(`{"note":"x"}`)); err != nil || !reflect.DeepEqual(cmd, Command(&ledgerTestOlder{Note: "x"})) {
		t.Errorf("PostT is read as %+v, %v", cmd, err)
	}
	// a batch that comes over the API says all its fields, and only those there are
	if _, err := c.decodeCommand("PostT", []byte(`{"count":0}`)); err == nil || !strings.Contains(err.Error(), `"count"`) {
		t.Errorf("a field that no command has: got %v", err)
	}
	if _, err := c.decodeCommand("PostU", []byte(`{}`)); err == nil {
		t.Error("a command that no ledger has was read")
	}
}

// TestLedgerContent: a command is stored with its dates in UTC and without what its
// caller did not set, and the caller's own command is not changed.
func TestLedgerContent(t *testing.T) {
	reg := &Registry{Ledgers: []*LedgerDef{{Name: "L", Transfers: []LedgerTransferDef{{Command: "PostT"}}}}}
	odd := time.FixedZone("", 19*60+32) // JSON has no seconds in a zone
	day := time.Date(1930, 5, 1, 0, 10, 0, 0, odd)
	const utc = `"1930-04-30T23:50:28Z"`
	for what, tc := range map[string]struct {
		cmd  ledgerTestCommand
		want string
	}{
		"nothing":        {ledgerTestCommand{}, `{}`},
		"no date, there": {ledgerTestCommand{Due: time.Time{}.In(odd)}, `{}`},
		"dates":          {ledgerTestCommand{Due: day, Until: &day, Days: []time.Time{day}}, `{"days":[` + utc + `],"due":` + utc + `,"until":` + utc + `}`},
		"zeros":          {ledgerTestCommand{Memo: new(""), Until: new(time.Time{}), Tags: []*string{}}, `{"memo":"","tags":[],"until":"0001-01-01T00:00:00Z"}`},
		"a list":         {ledgerTestCommand{Tags: []*string{new("a"), nil, new("")}}, `{"tags":["a",null,""]}`},
		"the rest":       {ledgerTestCommand{Count: math.MinInt64, Note: "x"}, `{"count":-9223372036854775808,"note":"x"}`},
	} {
		if raw, err := reg.storedJSON(&tc.cmd); err != nil || string(raw) != tc.want {
			t.Errorf("%s is stored as %s, %v, want %s", what, raw, err, tc.want)
		}
	}
	cmd := &ledgerTestCommand{Due: day, Until: &day, Days: []time.Time{day}, Note: "\xff"}
	if _, err := reg.storedJSON(cmd); err == nil || !strings.Contains(err.Error(), "note has text that is not UTF-8") {
		t.Errorf("bytes that are no text: got %v", err)
	}
	far := &ledgerTestCommand{Until: new(time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC))}
	if _, err := reg.storedJSON(far); err == nil || !strings.Contains(err.Error(), "until has a date that JSON cannot carry") {
		t.Errorf("a date past JSON: got %v", err)
	}
	if cmd.Due.Location() != odd || cmd.Until.Location() != odd || cmd.Days[0].Location() != odd {
		t.Errorf("the caller's dates are now %+v", cmd)
	}
	// a command that no ledger has is its JSON as it always was
	plain, _ := json.Marshal(cmd)
	if raw, err := (&Registry{}).storedJSON(cmd); err != nil || string(raw) != string(plain) {
		t.Errorf("another command is stored as %s, %v, want %s", raw, err, plain)
	}
}

// TestLedgerStoredByAnotherBuild: a build runs a stored command only if it can say
// all that the command does.
func TestLedgerStoredByAnotherBuild(t *testing.T) {
	build := func(empty func() Command) *Client {
		return &Client{reg: &Registry{Ledgers: []*LedgerDef{{Name: "L", Transfers: []LedgerTransferDef{{Command: "PostT", New: empty}}}}}}
	}
	from, to := build(func() Command { return &ledgerTestCommand{} }), build(func() Command { return &ledgerTestOlder{} })
	// It has no version of its own to go by, so Migrate passes it (checkStoredCommands), and what it cannot say is refused as it is read.
	if _, versioned := from.commandShape("PostT"); versioned || from.commandVersion("PostT") != 1 {
		t.Errorf("a command of a ledger has a version: %t, stored as %d", versioned, from.commandVersion("PostT"))
	}
	for what, tc := range map[string]struct {
		cmd     ledgerTestCommand
		refused string // by the older build
	}{
		"nothing":                        {ledgerTestCommand{}, ""},
		"what both have":                 {ledgerTestCommand{Note: "x", Memo: new("y")}, ""},
		"a field that it lacks":          {ledgerTestCommand{Count: 5}, `"count"`},
		"an empty list that it lacks":    {ledgerTestCommand{Tags: []*string{}}, `"tags"`},
		"empty text that it cannot tell": {ledgerTestCommand{Memo: new("")}, `another type, for ["memo"]`},
	} {
		raw, err := from.reg.storedJSON(&tc.cmd)
		if err != nil {
			t.Fatal(err)
		}
		if got, err := from.decodeStoredCommand("PostT", 1, raw); err != nil || !reflect.DeepEqual(got, Command(&tc.cmd)) {
			t.Errorf("%s: %s is read back as %+v, %v", what, raw, got, err)
		}
		_, err = to.decodeStoredCommand("PostT", 1, raw)
		if tc.refused == "" && err != nil || tc.refused != "" && (err == nil || !strings.Contains(err.Error(), tc.refused)) {
			t.Errorf("%s: the older build says %v, want %q", what, err, tc.refused)
		}
	}
}

// TestLedgerTimerJSON: a timer's command says where it goes by the names that the store looks for, and is read back as it
// was asked. Nothing else is taken for that.
func TestLedgerTimerJSON(t *testing.T) {
	reg := lawRegistry("", &ledgerlaws.Rules{})
	c, id := &Client{reg: reg}, uuid.New()
	for what, cmd := range map[string]Command{
		"a post":              &lawGive[lawCash]{Namespace: "eu", TransferID: id, Maker: uuid.New(), Amount: math.MaxInt64, Note: "<x>", Memo: new("")},
		"a settle":            &lawSettle[lawCoins]{Namespace: "eu", TransferID: id},
		"nothing":             &lawFail[lawCash]{},
		"no namespace":        &lawSettle[lawCash]{TransferID: id},
		"no transfer":         &lawSettle[lawCash]{Namespace: "eu"},
		"a timeout":           &transferTimeout{Ledger: "Cash", Namespace: "eu", TransferID: id},
		"a timeout of nobody": &transferTimeout{Ledger: "Cash"},
	} {
		raw, err := reg.timerJSON(cmd)
		if err != nil {
			t.Fatal(err)
		}
		var said map[string]any
		if err := json.Unmarshal(raw, &said); err != nil {
			t.Fatal(err)
		}
		namespace, target := cmd.CommandTarget()
		if said["namespace"] != namespace || said["aggregate_id"] != target.String() {
			t.Errorf("%s is stored as %s", what, raw)
		}
		if got, err := c.decodeStoredCommand(cmd.LoomCommand(), 1, raw); err != nil || !reflect.DeepEqual(got, cmd) {
			t.Errorf("%s: %s is read back as %+v, %v", what, raw, got, err)
		}
		// A build that has the ledger no more still knows what holds amounts.
		_, timeout := cmd.(*transferTimeout)
		if is := (&Registry{}).isLedgerCommand(cmd.LoomCommand(), raw); is != (!timeout && namespace != "" && target != uuid.Nil) {
			t.Errorf("%s: %s is taken for a command of a ledger: %t", what, raw, is)
		}
	}
	for what, raw := range map[string]string{
		"another aggregate_id":  `{"namespace":"eu","transfer_id":"` + id.String() + `","aggregate_id":"` + uuid.NewString() + `"}`,
		"one that is no ID":     `{"namespace":"eu","transfer_id":"` + id.String() + `","aggregate_id":"x"}`,
		"one without the other": `{"namespace":"eu","aggregate_id":"` + id.String() + `"}`,
	} {
		if got, err := c.decodeStoredCommand("SettleCash", 1, []byte(raw)); err == nil {
			t.Errorf("%s: %s is read as %+v", what, raw, got)
		}
	}
	if raw := `{"namespace":"eu","aggregate_id":"` + id.String() + `","transfer_id":"` + uuid.NewString() + `","amount":5}`; (&Registry{}).isLedgerCommand("Old", []byte(raw)) {
		t.Errorf("the command of an aggregate is taken for one of a ledger: %s", raw)
	}
	if raw, err := reg.timerJSON(&lawFail[lawCash]{Reason: "\xff"}); err == nil {
		t.Errorf("text that is no text is stored as %s", raw)
	}
}

// TestLedgerCommandInAReplay: a replay notes a command of a ledger as Loom stores it, and one that Loom refuses to store as refused.
func TestLedgerCommandInAReplay(t *testing.T) {
	reg, id := lawRegistry("", &ledgerlaws.Rules{}), uuid.New()
	settle := &lawSettle[lawCash]{Namespace: "eu", TransferID: id}
	fail := &lawFail[lawCash]{Namespace: "eu", TransferID: id, Reason: "\xff"}
	var notes []replay.Command
	var failed error
	for _, cmd := range []Command{settle, At(settle, time.Time{}), AsBatch(settle), fail} {
		if failed != nil {
			t.Fatal(failed)
		}
		var more []replay.Command
		more, failed = reg.describeCommand(cmd, time.Time{}, "", func(sc *scheduledCommand) time.Time { return sc.at })
		notes = append(notes, more...)
	}
	want := `{"namespace":"eu","transfer_id":"` + id.String() + `"}`
	if len(notes) != 4 || failed == nil {
		t.Fatalf("%d notes: %+v, %v", len(notes), notes, failed)
	}
	for _, n := range notes[:3] {
		if string(n.Data) != want || n.Command != "SettleCash" || n.Target != id.String() {
			t.Errorf("%s is noted as %+v with %s, want %s", n.How, n, n.Data, want)
		}
	}
	if n := notes[3]; !strings.Contains(string(n.Data), "reason has text that is not UTF-8") {
		t.Errorf("text that is no text is noted as %s", n.Data)
	}
}

// TestLedgerEventSaysAll: no event is written that says less than its command.
func TestLedgerEventSaysAll(t *testing.T) {
	type event struct {
		At         time.Time  `json:"at"`
		CountsFrom time.Time  `json:"counts_from"`
		Note       *string    `json:"note"`
		Due        *time.Time `json:"due"`
		Ref        *uuid.UUID `json:"ref"`
	}
	c := &Client{reg: &Registry{Events: []*EventDef{{Name: "LPending", New: func() any { return &event{} }}}}}
	now := time.Date(2026, 3, 2, 9, 30, 0, 5000, time.UTC)
	for content, want := range map[string]string{
		`{}`: "",
		`{"note":"","due":"2026-03-02T09:30:00Z"}`:       "",
		`{"note":null,"count":null}`:                     "",
		`{"count":0,"note":"x"}`:                         `"count"`,
		`{"ref":"FFFFFFFF-FFFF-FFFF-FFFF-FFFFFFFFFFFF"}`: `"ref"`, // text in the command
		`{"note":5}`: "note",
	} {
		var said map[string]json.RawMessage
		if err := json.Unmarshal([]byte(content), &said); err != nil {
			t.Fatal(err)
		}
		_, err := c.ledgerEvent("LPending", said, now, now)
		if want == "" && err != nil || want != "" && (err == nil || !strings.Contains(err.Error(), want)) {
			t.Errorf("%s: got %v, want %q", content, err, want)
		}
	}
}

type ledgerTestCommand struct {
	Count int64       `json:"count"`
	Note  string      `json:"note"`
	Memo  *string     `json:"memo"`
	Due   time.Time   `json:"due"`
	Until *time.Time  `json:"until"`
	Tags  []*string   `json:"tags"`
	Days  []time.Time `json:"days"`
}

func (*ledgerTestCommand) LoomCommand() string                { return "PostT" }
func (*ledgerTestCommand) CommandTarget() (string, uuid.UUID) { return "eu", uuid.Max }

// ledgerTestOlder is the command in a build that has fewer fields, and memo as text
// that is always there.
type ledgerTestOlder struct {
	Note string `json:"note"`
	Memo string `json:"memo"`
}

func (*ledgerTestOlder) LoomCommand() string                { return "PostT" }
func (*ledgerTestOlder) CommandTarget() (string, uuid.UUID) { return "eu", uuid.Max }
