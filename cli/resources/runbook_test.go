package resources_test

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/http/httptest"
	"os"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/cli/resources"
	"github.com/go-apis/loom/internal/e2e"
	"github.com/go-apis/loom/loomtest"
)

// The runbook in docs/notes/held-resources.md is run here as it is written:
// each procedure's commands and queries are read from the guide, and only the
// variables it names are filled in. A command that is added, removed or
// renamed there without its case here fails the test.
//
// It runs on SQLite alone, against a backend in memory. What the commands do
// on PostgreSQL is TestResourceCLI's to show.

const (
	guide          = "../../docs/notes/held-resources.md"
	runbookHeading = "## Operator runbook"
)

type runbookStep struct {
	text string // a command as one line, or a query
	sql  bool
	ran  bool
}

// readRunbook answers the steps of each "### " procedure of the runbook.
func readRunbook(t *testing.T) map[string][]*runbookStep {
	t.Helper()
	raw, err := os.ReadFile(guide)
	if err != nil {
		t.Fatal(err)
	}
	_, text, ok := strings.Cut(string(raw), "\n"+runbookHeading+"\n")
	if !ok {
		t.Fatalf("%s has no %q", guide, runbookHeading)
	}
	text, _, _ = strings.Cut(text, "\n## ")
	all := map[string][]*runbookStep{}
	for _, section := range strings.Split(text, "\n### ")[1:] {
		name, body, _ := strings.Cut(section, "\n")
		all[name] = nil
		for _, block := range regexp.MustCompile("(?ms)^ *```(sh|sql)\n(.*?)\n *```$").FindAllStringSubmatch(body, -1) {
			if block[1] == "sql" {
				all[name] = append(all[name], &runbookStep{text: block[2], sql: true})
				continue
			}
			for _, line := range strings.Split(strings.ReplaceAll(block[2], "\\\n", " "), "\n") {
				if line = strings.TrimSpace(line); line != "" && !strings.HasPrefix(line, "#") {
					all[name] = append(all[name], &runbookStep{text: line})
				}
			}
		}
	}
	return all
}

// procedure is one service on which one procedure of the runbook is run.
type procedure struct {
	*service
	steps []*runbookStep
	vars  map[string]string

	mu     sync.Mutex
	keys   map[string]loom.ResourceKey // everything created, by outside name
	hold   func()                      // called by Start after it created an instance
	late   []func()                    // starts without an answer, which take effect when called
	defers bool
}

func newProcedure(t *testing.T, steps []*runbookStep, configure ...func(*loom.Config)) *procedure {
	t.Helper()
	p := &procedure{steps: steps, keys: map[string]loom.ResourceKey{}}
	p.service = newService(t, e2e.ResourceStore{SQLitePath: loomtest.SQLitePath(t)}, append(configure, func(cfg *loom.Config) {
		cfg.ResourceDrivers = map[string]loom.ResourceDriver{"fake": &recorded{cfg.ResourceDrivers["fake"], p}}
	})...)
	p.vars = map[string]string{
		"INSTALLATION": p.installation.String(), "HOST_ID": "host-1", "ACTOR": "operator", "EVIDENCE": "record-1",
		"AGGREGATE": "Lease", "NAMESPACE": "ns", "RESOURCE": "pod", "ID": p.lease.AggregateID.String(),
	}
	return p
}

// recorded notes what is created, and can keep a start from answering.
type recorded struct {
	loom.ResourceDriver
	p *procedure
}

func (d *recorded) Start(ctx context.Context, key loom.ResourceKey, spec json.RawMessage) (loom.ResourceHandle, error) {
	create := func(ctx context.Context) (loom.ResourceHandle, error) {
		h, err := d.ResourceDriver.Start(ctx, key, spec)
		if err == nil {
			d.p.mu.Lock()
			defer d.p.mu.Unlock()
			d.p.keys[key.Name] = key
		}
		return h, err
	}
	d.p.mu.Lock()
	hold, defers := d.p.hold, d.p.defers
	if defers {
		d.p.late = append(d.p.late, func() {
			if _, err := create(context.Background()); err != nil {
				d.p.t.Errorf("the late start: %v", err)
			}
		})
	}
	d.p.mu.Unlock()
	if defers {
		return loom.ResourceHandle{}, errors.New(backendText + ": lost reply")
	}
	h, err := create(ctx)
	if hold != nil {
		hold()
	}
	return h, err
}

// counts is how many instances were created, and how many stops the driver
// was asked for.
func (p *procedure) counts() (created, stops int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, key := range p.keys {
		stops += p.driver.Counts(key).Stops
	}
	return len(p.keys), stops
}

func (p *procedure) wantCounts(created, stops int) {
	p.t.Helper()
	if c, s := p.counts(); c != created || s != stops {
		p.t.Fatalf("%d created and %d stopped, want %d and %d", c, s, created, stops)
	}
}

// step runs the nth step of the procedure, counted from 1.
func (p *procedure) step(n int) (string, error) {
	p.t.Helper()
	if n > len(p.steps) {
		p.t.Fatalf("the guide has %d steps, not %d", len(p.steps), n)
	}
	step := p.steps[n-1]
	step.ran = true
	expand := func(s string) string {
		return os.Expand(s, func(name string) string {
			v, ok := p.vars[name]
			if !ok {
				p.t.Fatalf("%q uses $%s, which nothing has set", step.text, name)
			}
			return v
		})
	}
	if step.sql {
		return p.query(step.text), nil
	}
	var args []string
	for _, word := range regexp.MustCompile(`"[^"]*"|\S+`).FindAllString(step.text, -1) {
		args = append(args, expand(strings.Trim(word, `"`)))
	}
	if len(args) < 3 || args[1] != "resources" {
		p.t.Fatalf("not a resources command: %q", step.text)
	}
	switch args[0] {
	case "leasectl": // the service's own operator binary
		return p.run(args[2:]...)
	case "loom": // the standalone tool, which has no client
		var out bytes.Buffer
		err := resources.Run(p.t.Context(), nil, args[2:], &out)
		return out.String(), err
	}
	p.t.Fatalf("not a command of the guide's: %q", step.text)
	return "", nil
}

func (p *procedure) do(n int, want ...string) string {
	p.t.Helper()
	out, err := p.step(n)
	if err != nil {
		p.t.Fatalf("%s: %v\n%s", p.steps[n-1].text, err, out)
	}
	for _, text := range want {
		if !strings.Contains(out, text) {
			p.t.Fatalf("%s: no %q in\n%s", p.steps[n-1].text, text, out)
		}
	}
	return out
}

func (p *procedure) refuses(n int, want string) string {
	p.t.Helper()
	out, err := p.step(n)
	if err == nil || !strings.Contains(err.Error(), want) {
		p.t.Fatalf("%s: %v, want %q", p.steps[n-1].text, err, want)
	}
	return out
}

// query runs one of the guide's queries read only and answers its rows.
func (p *procedure) query(text string) string {
	p.t.Helper()
	var out strings.Builder
	columns, rows := p.rows(text)
	for _, row := range rows {
		for _, column := range columns {
			fmt.Fprintf(&out, "%s=%s ", column, row[column])
		}
		out.WriteByte('\n')
	}
	return out.String()
}

func (p *procedure) rows(text string) (columns []string, all []map[string]string) {
	p.t.Helper()
	db, err := sql.Open("sqlite", "file:"+p.config.SQLitePath+"?mode=ro&_pragma=busy_timeout(5000)")
	if err != nil {
		p.t.Fatal(err)
	}
	defer db.Close()
	rows, err := db.QueryContext(p.t.Context(), text)
	if err != nil {
		p.t.Fatalf("%s: %v", text, err)
	}
	defer rows.Close()
	if columns, err = rows.Columns(); err != nil {
		p.t.Fatal(err)
	}
	for rows.Next() {
		row := make([]any, len(columns))
		for i := range row {
			row[i] = new(any)
		}
		if err := rows.Scan(row...); err != nil {
			p.t.Fatal(err)
		}
		named := map[string]string{}
		for i := range row {
			named[columns[i]] = fmt.Sprint(*row[i].(*any))
		}
		all = append(all, named)
	}
	if err := rows.Err(); err != nil {
		p.t.Fatal(err)
	}
	return columns, all
}

// bound binds and trusts the empty store, without the guide.
func (p *procedure) bound() *procedure {
	p.t.Helper()
	auth := p.authority()
	b, err := p.client.BindResources(p.t.Context(), auth)
	if err == nil {
		auth.Incarnation = b.Incarnation
		_, err = p.client.TrustResources(p.t.Context(), auth)
	}
	if err != nil {
		p.t.Fatal(err)
	}
	p.vars["BINDING"] = b.Incarnation.String()
	return p
}

func (p *procedure) authority() loom.ResourceAuthority {
	auth := loom.ResourceAuthority{InstallationID: p.installation, HostID: "host-1", Actor: "operator", Reason: "test", Evidence: "record-1"}
	if text := p.vars["BINDING"]; text != "" {
		auth.Incarnation = uuid.MustParse(text)
	}
	return auth
}

// start runs a controller until stop, or the end of the test.
func (p *procedure) start() (stop func()) {
	p.t.Helper()
	ctx, cancel := context.WithCancel(p.t.Context())
	stop = sync.OnceFunc(func() {
		cancel()
		time.Sleep(300 * time.Millisecond) // what is under way records its answer
	})
	p.t.Cleanup(stop)
	if err := p.client.Start(ctx, 200*time.Millisecond); err != nil {
		p.t.Fatal(err)
	}
	return stop
}

func (p *procedure) take() {
	p.t.Helper()
	if err := p.client.Dispatch(p.t.Context(), &take{p.lease}); err != nil {
		p.t.Fatal(err)
	}
}

// becomes waits for an attempt and fills in the variables that name it.
func (p *procedure) becomes(n int, status string) loom.ResourceInspection {
	p.t.Helper()
	var r loom.ResourceInspection
	p.until(fmt.Sprintf("attempt %d to be %s", n, status), func() bool {
		r, _ = p.attempt(n)
		return r.Status == status
	})
	p.name(r)
	return r
}

func (p *procedure) name(r loom.ResourceInspection) {
	p.vars["ATTEMPT"], p.vars["INCARNATION"] = fmt.Sprint(r.Attempt), r.Incarnation
	p.vars["ID"] = r.InstanceID
	p.vars["OUTSIDE"], p.vars["EPOCH"] = r.Outside, fmt.Sprint(r.ClaimEpoch)
}

func (p *procedure) binding(out string) {
	p.t.Helper()
	var b struct{ Incarnation string }
	if err := json.Unmarshal([]byte(out), &b); err != nil || b.Incarnation == "" {
		p.t.Fatalf("no incarnation in %s", out)
	}
	p.vars["BINDING"] = b.Incarnation
}

func (p *procedure) plant() loom.ResourceHandle {
	p.t.Helper()
	h, err := p.driver.PlantOrphan("pod")
	if err != nil {
		p.t.Fatal(err)
	}
	return h
}

func startWithin(d time.Duration) func(*loom.Config) {
	return func(cfg *loom.Config) { cfg.Registry.Aggregates[0].Resources[0].StartTimeout = d }
}

func TestResourceRunbook(t *testing.T) {
	procedures := map[string]func(*testing.T, []*runbookStep){
		"First binding":                  runbookFirstBinding,
		"Dry-run inventory":              runbookInventory,
		"Audit export":                   runbookAuditExport,
		"Backup restore and trust reset": runbookRestore,
		"Late start":                     runbookLateStart,
		"Unknown outcome":                runbookUnknown,
		"Parked release":                 runbookParked,
		"Stale claim":                    runbookStaleClaim,
		"Over-limit sweep":               runbookOverLimit,
		"Refused sweep":                  runbookRefusedSweep,
		"Manual resolution":              runbookResolution,
		"Instance after a resolution":    runbookAfterResolution,
	}
	runbook := readRunbook(t)
	for name := range procedures {
		if runbook[name] == nil {
			t.Errorf("the guide has no steps for %q", name)
		}
	}
	for name, steps := range runbook {
		run := procedures[name]
		if run == nil {
			if len(steps) > 0 {
				t.Errorf("no case runs the steps of %q", name)
			}
			continue
		}
		t.Run(strings.ReplaceAll(name, " ", "_"), func(t *testing.T) {
			t.Parallel()
			run(t, steps)
			for _, step := range steps {
				if !step.ran && !t.Failed() {
					t.Errorf("the guide's step was not run: %s", step.text)
				}
			}
		})
	}
}

func runbookFirstBinding(t *testing.T, steps []*runbookStep) {
	p := newProcedure(t, steps)
	if err := p.client.Start(t.Context(), time.Second); err == nil {
		t.Fatal("started on an unbound store")
	}
	p.do(1, `"bound": false`, `"listed": 0`)
	out := p.do(2, `"outcome": "applied"`, `"trusted": false`, "before --trust", "settle-grant")
	p.binding(out)
	wantForgottenInGuide(t, out)
	p.do(3, `"outcome": "applied"`, `"trusted": true`)
	p.start()
	p.take()
	p.becomes(1, loom.ResourceRunning)
	p.do(4, `"pod" attempt=1 status="running" next="observe"`)
}

// wantForgottenInGuide checks that both ways to a trusted store say in the
// command's own words what has to be repeated first.
func wantForgottenInGuide(t *testing.T, out string) {
	t.Helper()
	var bound struct{ Next string }
	if err := json.Unmarshal([]byte(out), &bound); err != nil {
		t.Fatal(err)
	}
	words, _, ok := strings.Cut(strings.TrimPrefix(bound.Next, "before --trust: "), " See ")
	if !ok || words == "" {
		t.Fatalf("next is %q", bound.Next)
	}
	raw, err := os.ReadFile(guide)
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"First binding", "Backup restore and trust reset"} {
		_, section, _ := strings.Cut(string(raw), "\n### "+name+"\n")
		section, _, _ = strings.Cut(section, "\n### ")
		plain := strings.Join(strings.Fields(strings.NewReplacer("`", "", "*", "").Replace(section)), " ")
		if !strings.Contains(strings.ToLower(plain), strings.ToLower(words)) {
			t.Errorf("%q in the guide does not say: %s", name, words)
		}
	}
}

func runbookInventory(t *testing.T, steps []*runbookStep) {
	p := newProcedure(t, steps).bound()
	p.start()
	p.take()
	p.becomes(1, loom.ResourceRunning)
	orphan := p.plant()
	before := p.audited()
	p.do(1, `"listed": 2`, `"matched": 1`, `"trusted": true`, orphan.Key.Name)
	srv := httptest.NewServer(p.client.HTTPHandler())
	defer srv.Close()
	p.vars["URL"] = srv.URL
	p.do(2, `"pod" attempt=1 status="running"`)
	p.do(3)
	if !slices.Equal(p.audited(), before) {
		t.Fatal("a report decided something")
	}
	if n := p.driver.Counts(orphan.Key); n.Stops != 0 {
		t.Fatalf("a report stopped the orphan: %+v", n)
	}
	p.wantCounts(1, 0)
}

// revoke releases the lease's nth attempt, as "Parked release" does, and waits
// for its end.
func (p *procedure) revoke(n int) {
	p.t.Helper()
	r, _ := p.attempt(n)
	target := loom.ResourceTarget{ResourceOwner: p.owner(), Incarnation: uuid.MustParse(r.Incarnation), Attempt: n}
	if _, err := p.client.ReleaseResource(p.t.Context(), target, "operator", "authority revoked"); err != nil {
		p.t.Fatal(err)
	}
	p.becomes(n, loom.ResourceReleased)
}

func (p *procedure) owner() loom.ResourceOwner {
	return loom.ResourceOwner{Aggregate: "Lease", Namespace: "ns", InstanceID: p.lease.AggregateID, Resource: "pod"}
}

func (p *procedure) reauthorize(generation uint64, grant string) error {
	auth := p.authority()
	auth.Evidence = grant
	_, err := p.client.ReauthorizeResource(p.t.Context(), p.owner(), generation, auth)
	return err
}

// another has the service take a lease of its own.
func (p *procedure) another() loom.CommandBase {
	p.t.Helper()
	p.lease.AggregateID = uuid.New()
	p.take()
	p.becomes(1, loom.ResourceRunning)
	return p.lease
}

// apply fills in the variables from a row of the exported audit, by the names
// that the guide gives them.
func (p *procedure) apply(row map[string]string) {
	for name, column := range map[string]string{"AGGREGATE": "aggregate_type", "NAMESPACE": "namespace", "ID": "aggregate_id", "RESOURCE": "name",
		"INCARNATION": "incarnation", "ATTEMPT": "attempt", "EVIDENCE": "evidence"} {
		p.vars[name] = row[column]
	}
}

func runbookAuditExport(t *testing.T, steps []*runbookStep) {
	p := newProcedure(t, steps).bound()
	p.start()
	p.another()
	id := p.vars["ID"]
	p.do(2, `"driver": "fake"`, `"instance_id": "`+id+`"`, `"incarnation": "`+p.vars["INCARNATION"]+`"`, `"attempt": 1`)
	p.revoke(1)
	if err := p.reauthorize(0, "grant-0"); err == nil { // refused, and so not in it
		t.Fatal("cleared another generation")
	}
	if err := p.reauthorize(1, "grant-1"); err != nil {
		t.Fatal(err)
	}
	out := p.do(1, "action=release aggregate_type=Lease namespace=ns aggregate_id="+id+" name=pod incarnation="+p.vars["INCARNATION"]+" attempt=1 ",
		"action=reauthorize aggregate_type=Lease namespace=ns aggregate_id="+id+" name=pod ", "evidence=grant-1 ")
	if strings.Count(out, "\n") != 2 {
		t.Fatalf("exported\n%s", out)
	}
}

func runbookRestore(t *testing.T, steps []*runbookStep) {
	p := newProcedure(t, steps).bound()
	stop := p.start()
	p.take()
	kept, first := p.becomes(1, loom.ResourceRunning), p.lease
	revoked := p.another() // since the backup, which shows it running
	granted := p.another() // before it, and reauthorized since
	p.revoke(1)
	renewed := p.another() // since the backup revoked, reauthorized and restarted
	backup := loomtest.SQLitePath(t) + ".backup"
	db, err := sql.Open("sqlite", "file:"+p.config.SQLitePath+"?_pragma=busy_timeout(5000)")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	export := readRunbook(t)["Audit export"][0].text
	_, before := p.rows(export)
	if _, err := db.ExecContext(t.Context(), `VACUUM INTO ?`, backup); err != nil {
		t.Fatal(err)
	}
	// What the backup has never heard of: work, two revocations and a grant.
	work := p.another()
	since, _ := p.attempt(1)
	opened := p.another()
	p.revoke(1)
	p.lease = revoked
	p.revoke(1)
	p.lease = granted
	if err := p.reauthorize(1, "grant-1"); err != nil {
		t.Fatal(err)
	}
	p.take()
	regranted := p.becomes(2, loom.ResourceRunning)
	p.lease = renewed
	superseded, _ := p.attempt(1)
	p.revoke(1)
	if err := p.reauthorize(1, "grant-2"); err != nil {
		t.Fatal(err)
	}
	p.take()
	proven := p.becomes(2, loom.ResourceRunning)
	_, audit := p.rows(export)
	audit = audit[len(before):]
	stop()

	p.config.SQLitePath = backup
	p.open()
	old := p.vars["BINDING"]
	p.binding(p.do(1, `"trusted": true`, since.Outside))
	if p.vars["BINDING"] != old {
		t.Fatal("the backup has another incarnation")
	}
	p.refuses(6, "--reset-trust") // the operator who missed step 4
	p.binding(p.do(2, `"action": "reset_trust"`, `"trusted": false`, "before --trust", "settle-grant"))
	if p.vars["BINDING"] == old {
		t.Fatal("the reset kept the incarnation")
	}

	// Only a release with a later reauthorize of the same resource is left out,
	// and the grant of that one is settled as used.
	reauthorized := func(i int) bool {
		return slices.ContainsFunc(audit[i+1:], func(later map[string]string) bool {
			return later["action"] == "reauthorize" && !slices.ContainsFunc([]string{"aggregate_type", "namespace", "aggregate_id", "name"},
				func(column string) bool { return later[column] != audit[i][column] })
		})
	}
	var actions []string
	for i, row := range audit {
		p.apply(row)
		if row["action"] == "release" && reauthorized(i) {
			actions = append(actions, "left out")
			continue
		}
		actions = append(actions, row["action"])
		if row["action"] == "release" {
			p.do(3, `"outcome": "applied"`)
			p.do(5, "barrier barred=true generation=1")
		} else {
			p.do(4, `"outcome": "applied"`)
		}
	}
	if !slices.Equal(actions, []string{"release", "release", "reauthorize", "left out", "reauthorize"}) {
		t.Fatalf("exported %q", actions)
	}
	p.vars["EVIDENCE"] = "record-1"

	if out := p.refuses(6, "refused_unaccounted"); !strings.Contains(out, since.Outside) || !strings.Contains(out, regranted.Outside) || !strings.Contains(out, proven.Outside) || strings.Contains(out, kept.Outside) {
		t.Fatalf("unaccounted\n%s", out)
	}
	// The guide's Go: independent evidence of the attempts without a row.
	spec, err := json.Marshal(loomtest.FakeResourceSpec{Template: "job"})
	if err != nil {
		t.Fatal(err)
	}
	proof := func(r loom.ResourceInspection) loom.ResourceOwnership {
		return loom.ResourceOwnership{
			Driver: r.Scope.Driver, Aggregate: r.Aggregate, Namespace: r.Namespace, InstanceID: uuid.MustParse(r.InstanceID),
			Resource: r.Name, Attempt: r.Attempt, Incarnation: uuid.MustParse(r.Incarnation), Spec: spec,
		}
	}
	// Proof does not bring back what is barred, so the operator ends that one.
	report, err := p.client.TrustResources(t.Context(), p.authority(), proof(since), proof(regranted), proof(proven))
	if loom.ResourceRefusal(err) != "refused_unaccounted" || !slices.Equal(report.Unaccounted, []string{regranted.Outside}) {
		t.Fatalf("%+v, %v", report, err)
	}
	p.end(regranted.Outside)
	report, err = p.client.TrustResources(t.Context(), p.authority(), proof(since), proof(proven))
	if err != nil || len(report.Adopted) != 3 || len(report.Missing) != 1 || !slices.Equal(report.Superseded, []string{superseded.Outside}) {
		t.Fatalf("%+v, %v", report, err)
	}
	p.start()
	// Its authority is proven, so it runs on, and its loop holds it.
	p.lease = renewed
	p.becomes(1, "released")
	if r := p.becomes(2, loom.ResourceRunning); r.Outside != proven.Outside || r.Blocked {
		t.Fatalf("the proven instance is %+v", r)
	}
	// No loop of the backup holds it, so an operator releases it.
	p.lease = work
	adopted := p.becomes(1, loom.ResourceRunning)
	if adopted.Outside != since.Outside {
		t.Fatalf("re-keyed as %+v", adopted)
	}
	p.do(7, `"barrier_generation": 1`)
	p.becomes(1, "released")
	p.lease = first
	if r := p.becomes(1, loom.ResourceRunning); r.Outside != kept.Outside {
		t.Fatalf("re-keyed as %+v", r)
	}

	// What was revoked stays so, however often its loop asks for it.
	p.lease = revoked
	p.becomes(1, "released")
	for _, lease := range []loom.CommandBase{revoked, opened, granted, renewed} {
		p.lease = lease
		p.take()
	}
	time.Sleep(time.Second)
	for lease, attempts := range map[loom.CommandBase]int{revoked: 1, opened: 0, granted: 1} {
		p.lease = lease
		if _, more := p.attempt(attempts + 1); more {
			t.Errorf("a revoked resource of %s was held again", lease.AggregateID)
		}
		if b, err := p.client.ResourceBarrier(t.Context(), p.owner()); err != nil || !b.Barred || b.Generation != 1 {
			t.Errorf("barrier %+v, %v", b, err)
		}
	}
	p.lease = granted
	if err := p.reauthorize(1, "grant-1"); loom.ResourceRefusal(err) != "refused_grant" {
		t.Errorf("the grant was used again: %v", err)
	}
	p.lease = renewed
	p.mu.Lock()
	key := p.keys[proven.Outside]
	p.mu.Unlock()
	if r, _ := p.attempt(2); r.Status != loom.ResourceRunning || p.driver.Counts(key).Stops != 0 {
		t.Errorf("the proven instance is %+v", r)
	}
	if _, more := p.attempt(3); more {
		t.Error("the proven instance has a successor")
	}
	p.revoke(2) // with its instance gone, its grant is still used up
	if err := p.reauthorize(1, "grant-2"); loom.ResourceRefusal(err) != "refused_grant" {
		t.Errorf("the grant was used again: %v", err)
	}
	if c, _ := p.counts(); c != 8 {
		t.Errorf("%d created, want the 8 from before the restore", c)
	}
}

// end is what an operator does with the backend's own tools.
func (p *procedure) end(outside string) {
	p.t.Helper()
	all, err := p.driver.List(p.t.Context(), loom.ResourceScope{InstallationID: p.installation.String(), Service: "lease", Driver: "fake"})
	if err != nil {
		p.t.Fatal(err)
	}
	for _, h := range all {
		if h.Key.Name == outside {
			if err := p.driver.Stop(p.t.Context(), h); err != nil {
				p.t.Fatal(err)
			}
			return
		}
	}
	p.t.Fatalf("no %s", outside)
}

func runbookLateStart(t *testing.T, steps []*runbookStep) {
	// The deadline is not to pass during the test, however slow the machine.
	p := newProcedure(t, steps, startWithin(10*time.Minute)).bound()
	p.defers = true
	p.start()
	p.take()
	p.becomes(1, "unknown")
	p.do(1, `error="start_unresolved"`, `next="reconcile"`)
	p.do(2, `"barrier_generation": 1`)
	r, _ := p.attempt(1)
	p.name(r)
	// Before the deadline it is not an operator's to resolve.
	target := loom.ResourceTarget{ResourceOwner: loom.ResourceOwner{Aggregate: "Lease", Namespace: "ns", InstanceID: p.lease.AggregateID, Resource: "pod"},
		Incarnation: uuid.MustParse(r.Incarnation), Attempt: 1}
	var err error
	p.until("a resolution on the current epoch", func() bool {
		r, _ = p.attempt(1)
		err = p.client.ResolveResource(t.Context(), loom.ResourceResolution{ResourceTarget: target, ClaimEpoch: r.ClaimEpoch, Terminated: true, NoPendingLaunch: true}, p.authority())
		return loom.ResourceRefusal(err) != "refused_stale_target"
	})
	if loom.ResourceRefusal(err) != "refused_pending" {
		t.Fatalf("resolved before the deadline: %v", err)
	}
	if r, _ := p.attempt(1); r.Status == "released" {
		t.Fatal("released with its start still open")
	}
	p.wantCounts(0, 0)
	p.mu.Lock()
	late := p.late
	p.mu.Unlock()
	if len(late) != 1 {
		t.Fatalf("%d starts", len(late))
	}
	late[0]()
	p.becomes(1, "released")
	p.do(3, `status="released"`, "barrier barred=true generation=1")
	p.wantCounts(1, 1)
}

func runbookUnknown(t *testing.T, steps []*runbookStep) {
	p := newProcedure(t, steps).bound()
	p.start()
	p.take()
	pod := p.becomes(1, loom.ResourceRunning)
	p.driver.Wedge(pod.Outside)
	p.becomes(1, "unknown")
	p.do(1, `status="unknown" next="reconcile"`, `error="driver_error"`, `last="running"`)
	p.driver.Unwedge(pod.Outside)
	p.becomes(1, loom.ResourceRunning)
	p.do(2, `status="running" next="observe"`)
	p.wantCounts(1, 0)
}

func runbookParked(t *testing.T, steps []*runbookStep) {
	p := newProcedure(t, steps, func(cfg *loom.Config) { cfg.LoopFailureLimit = 2 }).bound()
	p.start()
	p.take()
	p.becomes(1, loom.ResourceRunning)
	p.holds.Store(false)
	parked := func() bool {
		due, ok, err := p.client.LoopDue(t.Context(), "Lease", "ns", p.lease.AggregateID)
		return err == nil && ok && due.Parked
	}
	p.until("the loop to park", parked)
	p.do(1, `status="running"`, "barrier barred=false generation=0")
	p.do(2, `"barrier_generation": 1`)
	p.becomes(1, "released")
	if !parked() {
		t.Fatal("the release resumed the loop")
	}
	p.do(3, `status="released"`, "barrier barred=true generation=1")
	p.vars["GENERATION"], p.vars["EVIDENCE"] = "1", "grant-1"
	p.do(4, `"barrier_generation": 2`)
	if _, opened := p.attempt(2); opened {
		t.Fatal("the reauthorization opened an attempt")
	}
	p.holds.Store(true)
	p.take()
	p.becomes(2, loom.ResourceRunning)
	p.wantCounts(2, 1)
}

func runbookStaleClaim(t *testing.T, steps []*runbookStep) {
	p := newProcedure(t, steps).bound()
	reached, resume := make(chan struct{}, 1), make(chan struct{})
	release := sync.OnceFunc(func() { close(resume) })
	defer release()
	p.hold = func() { reached <- struct{}{}; <-resume }
	stop := p.start()
	p.take()
	<-reached
	stop() // it has created the instance, and never says so
	before := p.becomes(1, "starting")
	p.do(1, `status="starting"`, before.Outside)
	if out := p.do(2, "claim_epoch=1", "status=starting"); strings.Contains(out, "claimed_by=<nil>") {
		t.Fatalf("no claim is held:\n%s", out)
	}
	p.open()
	p.start()
	from := time.Now()
	time.Sleep(3 * loom.LoopSoon) // the new controller has had its turns
	if r, _ := p.attempt(1); r.Status != "starting" || r.ClaimEpoch != before.ClaimEpoch {
		t.Fatalf("%+v was taken over while its claim is live", r)
	}
	const longest = 65 * time.Second // of any claim: a minute and 5s
	if !p.passed(1, "lease_until", longest, true) {
		t.Fatal("the dead controller's claim is gone")
	}
	p.becomes(1, loom.ResourceRunning)
	p.inTime("the takeover", from, longest)
	after, _ := p.attempt(1)
	if after.ClaimEpoch <= before.ClaimEpoch || after.Outside != before.Outside {
		t.Fatalf("%+v after %+v", after, before)
	}
	release() // the dead controller's answer comes too late to count
	time.Sleep(time.Second)
	p.do(3, `attempt=1 status="running"`)
	p.wantCounts(1, 0)
}

func runbookOverLimit(t *testing.T, steps []*runbookStep) {
	p := newProcedure(t, steps, func(cfg *loom.Config) { cfg.ResourceSweepCleanup, cfg.ResourceSweepMax = true, 1 }).bound()
	orphans := []loom.ResourceHandle{p.plant(), p.plant()}
	p.start()
	p.until("the sweep to alert", func() bool { return strings.Contains(p.do(1), "outcome=over_limit") })
	p.do(1, "evidence=orphans=2 limit=1", "reason=cleanup")
	p.do(2, orphans[0].Key.Name, orphans[1].Key.Name)
	for _, h := range orphans {
		if n := p.driver.Counts(h.Key); n.Stops != 0 {
			t.Fatalf("stopped above the limit: %+v", n)
		}
	}
	// The operator ends one of them at the backend.
	if err := p.driver.Stop(t.Context(), orphans[0]); err != nil {
		t.Fatal(err)
	}
	if out := p.do(3, `"listed": 1`, orphans[1].Key.Name); strings.Contains(out, orphans[0].Key.Name) {
		t.Fatalf("still listed\n%s", out)
	}
}

// Both forms of a refusal, each on a service of its own: its first sweep is
// the one at the start.
func runbookRefusedSweep(t *testing.T, steps []*runbookStep) {
	for _, outcome := range []string{"refused_ownership", "refused_inventory"} {
		p := newProcedure(t, steps, func(cfg *loom.Config) { cfg.ResourceSweepCleanup = true }).bound()
		orphan := p.plant()
		foreign, err := p.driver.Plant(backendText + "-foreign")
		if err != nil {
			t.Fatal(err)
		}
		// As providers/podman does for labels it cannot trust.
		p.driver.PartialInventory(outcome == "refused_inventory")
		stop := p.start()
		p.take()
		pod := p.becomes(1, loom.ResourceRunning) // what is held goes on
		p.until("the refusal", func() bool { return strings.Contains(p.do(1), "outcome="+outcome) })
		p.do(1, "reason=cleanup")
		if outcome == "refused_inventory" {
			p.refuses(2, outcome)
		} else {
			p.do(2, `"conflicting": [`, `"outside": "unrecognized"`)
		}
		p.do(3, pod.Outside)
		// The operator removes exactly that instance at the backend.
		if err := p.driver.Stop(t.Context(), foreign); err != nil {
			t.Fatal(err)
		}
		p.driver.PartialInventory(false)
		p.do(4, `"conflicting": []`, `"listed": 2`, `"matched": 1`, orphan.Key.Name)
		// A sweep is due within LoopEvery, or as a new controller starts. That
		// one never saw the refusal, and the audit alone has to tell its end.
		p.do(5, "outcome="+outcome)
		stop()
		p.open()
		p.start()
		p.until("the end of the refusal", func() bool { return strings.Contains(p.do(5), "outcome=complete") })
		if rows := strings.Count(p.do(1), "\n"); rows != 2 {
			t.Fatalf("%d outcomes on record, want the refusal and its end\n%s", rows, p.do(1))
		}
		if n := p.driver.Counts(orphan.Key); n.Stops != 0 {
			t.Fatalf("stopped by a refused sweep: %+v", n)
		}
		p.wantCounts(1, 0)
	}
}

func runbookAfterResolution(t *testing.T, steps []*runbookStep) {
	p := newProcedure(t, steps, startWithin(time.Second)).bound()
	p.driver.lost.Store(true)
	p.start()
	p.take()
	p.until("the resolution", func() bool {
		r, _ := p.attempt(1)
		if r.NextAction != loom.ResourceActionResolve {
			return false
		}
		p.name(r)
		target := loom.ResourceTarget{ResourceOwner: loom.ResourceOwner{Aggregate: "Lease", Namespace: "ns", InstanceID: p.lease.AggregateID, Resource: "pod"},
			Incarnation: uuid.MustParse(r.Incarnation), Attempt: 1}
		return p.client.ResolveResource(t.Context(), loom.ResourceResolution{ResourceTarget: target, ClaimEpoch: r.ClaimEpoch, Terminated: true, NoPendingLaunch: true}, p.authority()) == nil
	})
	gone := p.becomes(1, loom.ResourceGone)
	key := *p.driver.asked.Load()
	if _, err := p.driver.PlantKey(key); err != nil {
		t.Fatal(err)
	}
	p.driver.lost.Store(false)
	p.do(1, `"matched": 0`, `"conflicting": [`, `"outside": "`+gone.Outside+`"`, `"status": "gone"`)
	p.do(2, `"barrier_generation": 1`)
	p.becomes(1, "released")
	p.do(3, `"listed": 0`, `"conflicting": []`)
	if n := p.driver.Counts(key); n.Stops != 1 {
		t.Fatalf("%+v", n)
	}
	p.vars["GENERATION"], p.vars["EVIDENCE"] = "1", "grant-1"
	p.do(4, `"barrier_generation": 2`)
	p.becomes(2, loom.ResourceRunning)
}

func runbookResolution(t *testing.T, steps []*runbookStep) {
	p := newProcedure(t, steps).bound()
	p.driver.lost.Store(true)
	p.start()
	p.take()
	p.overdue(1)
	p.becomes(1, "unknown")
	p.holds.Store(false)
	p.do(1, `status="unknown" next="resolve"`)
	p.vars["EVIDENCE"] = "case-1"
	p.until("the resolution", func() bool {
		r, _ := p.attempt(1) // the epoch moves with every lookup
		p.name(r)
		out, err := p.step(2)
		return err == nil && strings.Contains(out, `"outcome": "applied"`)
	})
	p.do(3, `status="gone" next="decide"`)
	if all := p.audited(); !slices.Contains(all, "resolve applied") {
		t.Fatalf("audited %q", all)
	}
	p.wantCounts(0, 0)
}
