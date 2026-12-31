package main

import (
	"strings"
	"testing"
	"time"

	"github.com/go-apis/loom"
)

func TestWorkflowOperationHoldIsShown(t *testing.T) {
	since := time.Date(2026, 12, 26, 10, 4, 0, 0, time.UTC)
	hold := &loom.OperationHold{Code: loom.UnsupportedOperationChild, Child: "dns-7", Reason: `this build cannot run kind "dns_record_v2"`,
		Since: since, Release: 412, Owner: "build-ops", Deadline: since.Add(24 * time.Hour), Remedy: "deploy a build that supports it, or migrate the policy"}
	show := func(hold *loom.OperationHold) string {
		var out strings.Builder
		writeWorkflowOperation(&out, loom.OperationView{ID: "apply", Hold: hold}, since)
		return out.String()
	}
	want := `hold=unsupported_child since=2026-12-26T10:04:00Z release=412 child="dns-7" reason="this build cannot run kind \"dns_record_v2\"" owner="build-ops" by=2026-12-27T10:04:00Z next="deploy a build that supports it, or migrate the policy"` + "\n"
	if got := show(hold); !strings.HasSuffix(got, "\n"+want) {
		t.Errorf("got %s\nwant %s", got, want)
	}
	if got := show(nil); strings.Contains(got, "hold=") {
		t.Errorf("a hold in %s", got)
	}
}
