package compat_test

import (
	"bytes"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/go-apis/loom/schema"
)

// loopOf and processOf are one workflow with the given head and lines.
func loopOf(head, body string) string {
	return "service shop\naggregate Item " + head + " {\n" + body + `
  state { phase: string }
  command Open -> Opened
  command Note -> Noted
  event Opened { phase: string }
  event Noted { phase: string }
}`
}

func processOf(head, body string) string {
	return loopOf("", "") + "\nprocess notify " + head + " {\n" + body + "\n}"
}

const (
	stale  = "deadline stale after 1d while phase in (\"a\", \"b\")\n"
	triage = "agent triage { kind: \"triage\", deadline: 1h }\n"
	box    = "resource box { driver: \"proc\" }\n"
)

func TestCompatReportsADroppedWorkflowVersion(t *testing.T) {
	for _, tc := range []struct {
		name, old, next string
		want            []string // severity path rule before after
	}{
		// a removed version
		{"a carried look is dropped", loopOf("@loop @v(2)", "look @v(1)"), loopOf("@loop @v(2)", ""),
			[]string{`breaking @v(1) workflow_version_removed "" ""`}},
		{"the current one is not carried on", loopOf("@loop @v(1)", ""), loopOf("@loop @v(2)", ""),
			[]string{`breaking @v(1) workflow_version_removed "" ""`}},
		{"@v is taken away", loopOf("@loop @v(2)", "look @v(1)"), loopOf("@loop", ""),
			[]string{`breaking @v(2) workflow_version_removed "" ""`}},
		{"the loop is taken away", loopOf("@loop @v(2)", "look @v(1)"), loopOf("", ""),
			[]string{`breaking @v(1) workflow_version_removed "" ""`, `breaking @v(2) workflow_version_removed "" ""`}},
		{"a carried reaction is dropped", processOf("@v(2)", "on Opened\nreact @v(1) { on Opened }"), processOf("@v(2)", "on Opened"),
			[]string{`breaking @v(1) workflow_version_removed "" ""`}},
		{"the process is dropped", processOf("@v(1)", "on Opened"), loopOf("", ""),
			[]string{`breaking @v(1) workflow_version_removed "" ""`}},
		{"a safe rollout, first deploy", loopOf("@loop @v(1)", ""), loopOf("@loop @v(1)", "look @v(2)"), nil},
		{"a safe rollout, second deploy", loopOf("@loop @v(1)", "look @v(2)"), loopOf("@loop @v(2)", "look @v(1)"), nil},

		// a first @v above 1
		{"a loop begins at 2", loopOf("@loop", ""), loopOf("@loop @v(2)", "look @v(1)"),
			[]string{`breaking  first_version_above_one "" "2"`}},
		{"a process begins at 2 without 1", processOf("", "on Opened"), processOf("@v(2)", "on Opened"),
			[]string{`breaking  first_version_above_one "" "2"`, `breaking @v(1) workflow_version_removed "" ""`}},
		{"a new process begins at 2", loopOf("", ""), processOf("@v(2)", "on Opened"),
			[]string{`additive  first_version_above_one "" "2"`}},
		{"a first @v of 1", processOf("", "on Opened"), processOf("@v(1)", "on Opened"), nil},

		// a changed declaration that a carried version uses
		{"a deadline changes under a carried version", loopOf("@loop @v(1)", stale), loopOf("@loop @v(2)", "look @v(1)\n"+strings.Replace(stale, "1d", "2d", 1)),
			[]string{`breaking @v(1) deadline stale carried_version_changed "after 24h0m0s while phase in (a, b)" "after 48h0m0s while phase in (a, b)"`}},
		{"it changes for the new version only", loopOf("@loop @v(1)", stale),
			loopOf("@loop @v(2)", "look @v(1)\n"+strings.TrimSpace(stale)+" @in(1)\n"+strings.Replace(stale, "stale after 1d", "old after 2d", 1)+"@in(2)"), nil},
		{"@in takes it from a carried version", loopOf("@loop @v(1)", stale+triage+box),
			loopOf("@loop @v(2)", "look @v(1)\n"+strings.TrimSpace(stale)+" @in(2)\n"+strings.TrimSpace(triage)+" @in(2)\n"+strings.TrimSpace(box)+" @in(2)"),
			[]string{
				`breaking @v(1) agent triage carried_version_changed "kind triage, deadline 1h0m0s" ""`,
				`breaking @v(1) deadline stale carried_version_changed "after 24h0m0s while phase in (a, b)" ""`,
				`breaking @v(1) resource box carried_version_changed "driver proc, start_timeout 5m0s, stop_timeout 1m0s" ""`,
			}},
		// a wait would start by itself, but the old look asks for no new agent
		{"what is new reaches a carried version", loopOf("@loop @v(1)", ""), loopOf("@loop @v(2)", "look @v(1)\n"+stale+triage),
			[]string{
				`additive @v(1) agent triage carried_version_changed "" "kind triage, deadline 1h0m0s"`,
				`breaking @v(1) deadline stale carried_version_changed "" "after 24h0m0s while phase in (a, b)"`,
			}},
		{"the same, written otherwise", loopOf("@loop @v(1)", stale+box),
			loopOf("@loop @v(2)", "look @v(1)\ndeadline stale after 24h while phase in (\"b\", \"a\")\nresource box { driver: \"proc\", stop_timeout: 60s }"), nil},
		// to keep the version is to say that the change is compatible
		{"the current version changes", loopOf("@loop @v(2)", "look @v(1)\n"+strings.TrimSpace(stale)+" @in(2)"),
			loopOf("@loop @v(2)", "look @v(1)\n"+strings.Replace(strings.TrimSpace(stale), "1d", "3d", 1)+" @in(2)"), nil},
		{"a carried reaction changes", processOf("@retry(5, 1s..1m) @v(1)", "on Opened -> Note\non Noted\neffect charge\neffect audit"),
			processOf("@retry(6, 1s..1m) @v(2)", "on Opened\nreact @v(1) { on Opened -> Open effect capture effect audit @idempotent }"),
			[]string{
				`breaking @v(1) @retry carried_version_changed "5, 1s..1m0s" "6, 1s..1m0s"`,
				`breaking @v(1) effect audit carried_version_changed "once" "@idempotent"`,
				`additive @v(1) effect capture carried_version_changed "" "once"`,
				`breaking @v(1) effect charge carried_version_changed "once" ""`,
				`breaking @v(1) on Noted carried_version_changed "handled" ""`,
				`breaking @v(1) on Opened -> Note carried_version_changed "allowed" ""`,
				`additive @v(1) on Opened -> Open carried_version_changed "" "allowed"`,
			}},

		// a workflow without versions is reported as before: not at all
		{"undeclared", processOf("@retry(5, 1s..1m)", "on Opened -> Note"), processOf("", "on Noted"), nil},
		{"an undeclared loop goes", loopOf("@loop", stale), loopOf("", ""), nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := compare(t, []*schema.Schema{parse(t, tc.old)}, []*schema.Schema{parse(t, tc.next)})
			var got []string
			for _, c := range r.Changes {
				got = append(got, fmt.Sprintf("%s %s %s %q %q", c.Severity, c.Path, c.Rule, c.Before, c.After))
				if c.Declaration != "aggregate shop.Item" && c.Declaration != "process shop.notify" {
					t.Errorf("found in %s", c.Declaration)
				}
			}
			if !slices.Equal(got, tc.want) {
				t.Errorf("got\n  %s\nwant\n  %s", strings.Join(got, "\n  "), strings.Join(tc.want, "\n  "))
			}
			breaking := slices.ContainsFunc(tc.want, func(w string) bool { return strings.HasPrefix(w, "breaking") })
			if r.Breaking != breaking {
				t.Errorf("breaking = %v", r.Breaking)
			}
		})
	}

	// the impact of a process is what each of its versions dispatches
	r := compare(t, []*schema.Schema{parse(t, processOf("@v(2)", "on Noted -> Open\nreact @v(1) { on Opened -> Note }"))},
		[]*schema.Schema{parse(t, processOf("@v(2)", "on Noted -> Open"))})
	if len(r.Changes) != 1 || !slices.Contains(r.Changes[0].Impact, "command shop.Item.Note") || !slices.Contains(r.Changes[0].Impact, "command shop.Item.Open") {
		t.Errorf("impact %+v", r.Changes)
	}
	var out bytes.Buffer
	if err := r.Write(&out, "human"); err != nil || !strings.Contains(out.String(), "breaking process shop.notify.@v(1) workflow_version_removed") {
		t.Errorf("report %q, %v", &out, err)
	}
	if r := compare(t, []*schema.Schema{fixture(t, "shipping")}, []*schema.Schema{fixture(t, "shipping")}); r.Breaking || r.Changes == nil {
		t.Errorf("unchanged: %+v", r)
	}
}
