package e2e_test

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/cli/resources"
	"github.com/go-apis/loom/internal/e2e"
)

// Everything private in this test starts with sentinel: the spec, the backend
// identities, the environment the driver reads, and the text of its errors
// and panics.
const (
	sentinel    = "SENTINEL"
	sentinelEnv = "LOOM_TEST_RESOURCE_SECRET"
)

// leakyDriver puts sentinels wherever a driver can put text.
type leakyDriver struct {
	*resourceBackend
	mu     sync.Mutex
	fails  map[string]string // operation to "error" or "panic"
	listed []loom.ResourceHandle
}

func (d *leakyDriver) set(operation, how string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.fails[operation] = how
}

func (d *leakyDriver) fail(operation string, about any) error {
	d.mu.Lock()
	how := d.fails[operation]
	d.mu.Unlock()
	text := fmt.Sprintf("%s-error %s env=%s %+v", sentinel, operation, os.Getenv(sentinelEnv), about)
	switch how {
	case "panic":
		panic(text)
	case "error":
		return errors.New(text)
	}
	return nil
}

const sentinelRef = `{"id":"` + sentinel + `-ref-%s"}`

func leakyHandle(h loom.ResourceHandle) loom.ResourceHandle {
	if len(h.Ref) > 0 {
		h.Ref = json.RawMessage(fmt.Sprintf(sentinelRef, h.Ref))
	}
	return h
}

func plainHandle(h loom.ResourceHandle) loom.ResourceHandle {
	var ref struct{ ID string }
	_ = json.Unmarshal(h.Ref, &ref)
	h.Ref = json.RawMessage(strings.TrimPrefix(ref.ID, sentinel+"-ref-"))
	return h
}

func (d *leakyDriver) Start(ctx context.Context, key loom.ResourceKey, spec json.RawMessage) (loom.ResourceHandle, error) {
	if err := d.fail("start", string(spec)); err != nil {
		return loom.ResourceHandle{}, err
	}
	h, err := d.resourceBackend.Start(ctx, key, spec)
	return leakyHandle(h), err
}

func (d *leakyDriver) Find(ctx context.Context, key loom.ResourceKey) (loom.ResourceHandle, bool, error) {
	if err := d.fail("find", key); err != nil {
		return loom.ResourceHandle{}, false, err
	}
	h, found, err := d.resourceBackend.Find(ctx, key)
	return leakyHandle(h), found, err
}

func (d *leakyDriver) Alive(ctx context.Context, h loom.ResourceHandle) (loom.ResourceStatus, error) {
	if err := d.fail("alive", string(h.Ref)); err != nil {
		return loom.ResourceStatus{}, err
	}
	status, err := d.resourceBackend.Alive(ctx, plainHandle(h))
	status.Reason = sentinel + "-reason"
	return status, err
}

func (d *leakyDriver) Stop(ctx context.Context, h loom.ResourceHandle) error {
	if err := d.fail("stop", string(h.Ref)); err != nil {
		return err
	}
	return d.resourceBackend.Stop(ctx, plainHandle(h))
}

func (d *leakyDriver) List(ctx context.Context, scope loom.ResourceScope) ([]loom.ResourceHandle, error) {
	if err := d.fail("list", scope); err != nil {
		return nil, err
	}
	all, err := d.resourceBackend.List(ctx, scope)
	for i := range all {
		all[i] = leakyHandle(all[i])
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	return append(all, d.listed...), err
}

func (d *leakyDriver) Watch(ctx context.Context, scope loom.ResourceScope) (<-chan loom.ResourceHandle, error) {
	if err := d.fail("watch", scope); err != nil {
		return nil, err
	}
	return d.resourceBackend.Watch(ctx, scope)
}

type lockedBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.b.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.b.String()
}

// dumpTable is every value of a table as text, read beside the client.
func dumpTable(t *testing.T, store e2e.ResourceStore, table string) string {
	t.Helper()
	var out strings.Builder
	if store.DB != nil {
		rows, err := store.DB.Query(t.Context(), `SELECT to_jsonb(x)::text FROM `+table+` x`)
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		for rows.Next() {
			var row string
			if err := rows.Scan(&row); err != nil {
				t.Fatal(err)
			}
			out.WriteString(row + "\n")
		}
		return out.String()
	}
	db, err := sql.Open("sqlite", "file:"+store.SQLitePath+"?mode=ro&_pragma=busy_timeout(5000)")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	rows, err := db.QueryContext(t.Context(), `SELECT * FROM `+table)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	columns, _ := rows.Columns()
	for rows.Next() {
		values, into := make([]sql.NullString, len(columns)), make([]any, len(columns))
		for i := range values {
			into[i] = &values[i]
		}
		if err := rows.Scan(into...); err != nil {
			t.Fatal(err)
		}
		for i, v := range values {
			fmt.Fprintf(&out, "%s=%s ", columns[i], v.String)
		}
		out.WriteByte('\n')
	}
	return out.String()
}

func TestResourceSurfaceRedaction(t *testing.T) {
	t.Setenv(sentinelEnv, sentinel+"-env")
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		ctx := t.Context()
		reader, spans := sdkmetric.NewManualReader(), tracetest.NewSpanRecorder()
		tracers, meters := otel.GetTracerProvider(), otel.GetMeterProvider()
		otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans)))
		otel.SetMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)))
		t.Cleanup(func() { otel.SetTracerProvider(tracers); otel.SetMeterProvider(meters) })

		h := newHeldLease(t, store, 2*time.Second, false)
		driver := &leakyDriver{resourceBackend: h.backend, fails: map[string]string{"watch": "error"}}
		logs := &lockedBuffer{}
		h.driver, h.logs, h.refs = driver, logs, []string{sentinel + "-alias"}
		h.fresh, h.retain, h.stop = time.Millisecond, time.Millisecond, 5*time.Second
		spec := map[string]any{"template": sentinel + "-spec", "refs": []loom.ResourceSecretRef{{Name: sentinel + "-alias"}}}
		var refused []string // the errors of intents a look was refused
		h.say(func(ctx context.Context) error {
			err := loom.Hold(ctx, "pod", map[string]any{"password": sentinel + "-inline"})
			if err == nil {
				return errors.New("held an inline secret")
			}
			h.mu.Lock()
			refused = append(refused, err.Error())
			h.mu.Unlock()
			return nil
		})
		c, stop := h.open(t, true)
		h.more(t, 1)

		// safe fails the test if text of any output holds private text.
		safe := func(what, text string) {
			t.Helper()
			if i := strings.Index(text, sentinel); i >= 0 {
				t.Errorf("%s shows %q", what, text[max(0, i-80):min(len(text), i+80)])
			}
		}
		srv := httptest.NewServer(c.HTTPHandler())
		defer srv.Close()
		command := func(client *loom.Client, args ...string) (string, error) {
			t.Helper()
			var out bytes.Buffer
			err := resources.Run(ctx, client, args, &out)
			safe("resources "+args[0], fmt.Sprintf("%s\n%v", &out, err))
			return out.String(), err
		}
		id := h.base.AggregateID.String()
		// surfaces reads everything an operator or a look can.
		surfaces := func(during string) {
			t.Helper()
			one, err := c.Resources(ctx, "Lease", h.base.Namespace, h.base.AggregateID)
			if err != nil {
				t.Fatal(err)
			}
			held, err := c.HeldResources(ctx, "")
			if err != nil {
				t.Fatal(err)
			}
			h.mu.Lock()
			told, err := json.Marshal([]any{h.told, h.notes, refused, one, held})
			// The look itself is told the Ref, on purpose. Its JSON, and all
			// else that it is told, must not have it.
			printed := h.told
			printed.Resources = slices.Clone(h.told.Resources)
			for i := range printed.Resources {
				printed.Resources[i].Ref = nil
			}
			safe(during+": a look or an inspection", fmt.Sprintf("%s %+v %+v", told, printed, one))
			h.mu.Unlock()
			if err != nil {
				t.Fatal(err)
			}
			for _, path := range []string{"/resources", "/resources?driver=fake&namespace=ns", "/console", "/registry", "/stats", "/runners",
				"/timers", "/health", "/diagnostics", "/perf", "/dead_letters", "/dead_letters/dismissed", "/retries", "/effects", "/events", "/retention", "/batches"} {
				resp, err := http.Get(srv.URL + path)
				if err != nil {
					t.Fatal(err)
				}
				body, err := io.ReadAll(resp.Body)
				resp.Body.Close()
				if err != nil || resp.StatusCode != http.StatusOK {
					t.Fatalf("%s: HTTP %d, %v", path, resp.StatusCode, err)
				}
				safe(during+": GET "+path, string(body))
				if path == "/console" && !strings.Contains(string(body), `data-tab="resources"`) {
					t.Error("the console has no Resources tab")
				}
			}
			for _, args := range [][]string{{"list"}, {"list", "--json"}, {"list", "--aggregate", "Lease", "--namespace", "ns", "--id", id, "--resource", "pod", "--json"}} {
				if _, err := command(c, args...); err != nil {
					t.Fatal(err)
				}
			}
			for _, args := range [][]string{{"list", "--url", srv.URL + "/resources"}, {"list", "--json", "--url", srv.URL + "/resources"}} {
				if _, err := command(nil, args...); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := command(c, "reconcile"); err != nil && loom.ResourceRefusal(errors.Unwrap(err)) == "" {
				t.Fatal(err)
			}
			safe(during+": the log", logs.String())
		}
		status := func(attempt int) loom.ResourceInspection {
			for _, r := range h.attempts(t, c) {
				if r.Attempt == attempt {
					return r
				}
			}
			return loom.ResourceInspection{}
		}

		// traced is the service's driver calls so far, as "span outcome".
		traced := func() map[string]bool {
			calls := map[string]bool{}
			for _, span := range spans.Ended() {
				if !slices.Contains(span.Attributes(), attribute.String("loom.service", h.service)) {
					continue
				}
				for _, a := range span.Attributes() {
					if a.Key == "loom.resource.outcome" {
						calls[span.Name()+" "+a.Value.AsString()] = true
					}
				}
			}
			return calls
		}

		h.say(func(ctx context.Context) error { return loom.Hold(ctx, "pod", spec) })
		h.until(t, "the pod to run", func() bool { return status(1).Status == loom.ResourceRunning })
		surfaces("running")
		// The control: what must not be shown is really there.
		if private := dumpTable(t, store, "loom_resources"); !strings.Contains(private, sentinel+"-spec") || !strings.Contains(private, sentinel+"-ref") {
			t.Fatalf("the store holds no sentinel: %s", private)
		}
		for _, how := range []string{"error", "panic"} {
			driver.set("alive", how)
			h.until(t, "a probe to fail", func() bool { return status(1).Status == "unknown" })
			surfaces("unknown by " + how)
			driver.set("alive", "")
			h.until(t, "the pod to recover", func() bool { return status(1).Status == loom.ResourceRunning })
		}

		// A start that gets no answer, and a lookup that fails.
		driver.set("start", "error")
		driver.set("find", "error")
		h.say(func(ctx context.Context) error {
			if pod, _ := loom.LookingAt(ctx).Resource("pod"); pod.Attempt == 1 && pod.Status == loom.ResourceRunning {
				return loom.Restart(ctx, "pod", spec)
			}
			return nil
		})
		h.until(t, "the start to need an operator", func() bool { return status(2).NextAction == loom.ResourceActionResolve })
		surfaces("unresolved")
		binding, _, err := c.ResourceBinding(ctx)
		if err != nil {
			t.Fatal(err)
		}
		authority := []string{"--installation", heldInstallation.String(), "--binding-incarnation", binding.Incarnation.String(), "--actor", "operator", "--reason", "test", "--evidence", "case-1"}
		target := func(attempt int) []string {
			r := status(attempt)
			return []string{"--aggregate", "Lease", "--namespace", "ns", "--id", id, "--resource", "pod",
				"--incarnation", r.Incarnation, "--attempt", fmt.Sprint(attempt), "--confirm", r.Outside}
		}
		resolve := func() error {
			_, err := command(c, slices.Concat([]string{"resolve"}, target(2), authority, []string{"--epoch", fmt.Sprint(status(2).ClaimEpoch), "--terminated", "--no-pending-launch"})...)
			return err
		}
		h.until(t, "a resolution the driver cannot confirm", func() bool {
			err := resolve()
			return err != nil && strings.Contains(err.Error(), "refused_unverified")
		})
		driver.set("find", "")
		h.until(t, "the resolution", func() bool { return resolve() == nil })
		driver.set("start", "")

		// Stops that fail, and then the archive takes what is released.
		h.say(func(ctx context.Context) error {
			if pod, _ := loom.LookingAt(ctx).Resource("pod"); pod.Attempt == 2 && pod.Status == loom.ResourceGone {
				return loom.Restart(ctx, "pod", spec)
			}
			return nil
		})
		h.until(t, "the third pod to run", func() bool { return status(3).Status == loom.ResourceRunning })
		driver.set("stop", "error")
		if _, err := command(c, slices.Concat([]string{"release"}, target(3), []string{"--actor", "operator", "--reason", "test"})...); err != nil {
			t.Fatal(err)
		}
		for _, how := range []string{"error", "panic"} {
			driver.set("stop", how)
			h.until(t, "a stop to fail", func() bool { return traced()["loom.resource.stop "+how] })
			surfaces("stopping, " + how)
		}
		driver.set("stop", "")
		h.until(t, "the pod to be released", func() bool { return status(3).Status == "released" })
		h.until(t, "the archive", func() bool {
			if _, err := c.ArchiveEvents(ctx, "Lease"); err != nil {
				t.Fatal(err)
			}
			return dumpTable(t, store, "loom_resource_archive") != ""
		})
		surfaces("released")
		stop()

		// Inventories: one that fails, and one with an instance whose name and
		// metadata are the backend's own text.
		driver.set("list", "error")
		surfaces("no inventory")
		if _, err := c.InspectResourceInventory(ctx); err == nil {
			t.Fatal("reported on an inventory that failed")
		}
		driver.set("list", "")
		foreign := loom.ResourceHandle{Ref: json.RawMessage(fmt.Sprintf(sentinelRef, "x"))}
		foreign.Key = loom.ResourceKey{
			Scope: loom.ResourceScope{InstallationID: heldInstallation.String(), Service: h.service, Driver: "fake"},
			Name:  sentinel + "-name", OwnerDigest: strings.Repeat("ab", 32), SpecDigest: strings.Repeat("cd", 32),
		}
		driver.mu.Lock()
		driver.listed = append(driver.listed, foreign)
		driver.mu.Unlock()
		out, err := command(c, "reconcile")
		if err != nil || !strings.Contains(out, loom.ResourceUnrecognized) {
			t.Fatalf("reconcile: %v\n%s", err, out)
		}
		if _, err := command(c, slices.Concat([]string{"reconcile", "--reset-trust"}, authority)...); err != nil {
			t.Fatal(err)
		}
		if binding, _, err = c.ResourceBinding(ctx); err != nil {
			t.Fatal(err)
		}
		authority[3] = binding.Incarnation.String()
		out, err = command(c, slices.Concat([]string{"reconcile", "--trust"}, authority)...)
		if err == nil || !strings.Contains(out, loom.ResourceUnrecognized) {
			t.Fatalf("trusted a foreign instance: %v\n%s", err, out)
		}
		driver.mu.Lock()
		driver.listed = nil
		driver.mu.Unlock()
		if _, err := command(c, slices.Concat([]string{"reconcile", "--trust"}, authority)...); err != nil {
			t.Fatal(err)
		}

		// All that is stored beside the attempts themselves, and all telemetry.
		for _, table := range []string{"loom_resource_audit", "loom_resource_archive", "loom_resource_cleanups", "loom_resource_endings",
			"loom_resource_owners", "loom_events", "loom_loop_due", "loom_dead_letters"} {
			safe(table, dumpTable(t, store, table))
		}
		if len(refused) == 0 || !strings.Contains(logs.String(), "resource driver panicked") {
			t.Fatalf("refusals %q, log %s", refused, logs)
		}
		for _, span := range spans.Ended() {
			safe("span "+span.Name(), fmt.Sprintf("%s %v %v %v %v", span.Name(), span.Attributes(), span.Events(), span.Status(), span.Links()))
		}
		calls := traced()
		for _, want := range []string{"start ok", "start error", "find error", "find not_found", "alive ok", "alive error", "alive panic",
			"stop ok", "stop error", "stop panic", "list ok", "list error", "watch error"} {
			if !calls["loom.resource."+want] {
				t.Errorf("no span for %q: %v", want, calls)
			}
		}

		var measured metricdata.ResourceMetrics
		if err := reader.Collect(ctx, &measured); err != nil {
			t.Fatal(err)
		}
		all, err := json.Marshal(measured.ScopeMetrics)
		if err != nil {
			t.Fatal(err)
		}
		safe("the metrics", string(all))
		found := boundedResourceMetrics(t, measured)
		for _, want := range []string{"driver.duration", "retries", "transitions", "sweeps", "held"} {
			if !found["loom.resource."+want] {
				t.Errorf("no loom.resource.%s: %v", want, found)
			}
		}
	})
}

// boundedResourceMetrics fails the test for a resource metric with a label,
// or a label value, that is not of a fixed list. It answers their names.
func boundedResourceMetrics(t *testing.T, measured metricdata.ResourceMetrics) map[string]bool {
	t.Helper()
	bounds := map[attribute.Key]*regexp.Regexp{
		"loom.service":            regexp.MustCompile(`^lease-[0-9a-f]{8}$`),
		"loom.resource.driver":    regexp.MustCompile(`^fake$`),
		"loom.resource.operation": regexp.MustCompile(`^(start|find|alive|stop|list|watch|settle)$`),
		"loom.resource.outcome": regexp.MustCompile(`^(ok|not_found|not_started|timeout|canceled|error|panic` +
			`|requested|starting|started|running|unknown|recovered|exited|gone|start_failed|stopping|stop_failed|released` +
			`|complete|quarantined|would_stop|refused_[a-z_]+)$`),
	}
	names := map[string]bool{}
	check := func(name string, attrs attribute.Set) {
		names[name] = true
		for _, a := range attrs.ToSlice() {
			if bounds[a.Key] == nil || !bounds[a.Key].MatchString(a.Value.AsString()) {
				t.Errorf("%s has the label %s=%q", name, a.Key, a.Value.AsString())
			}
		}
	}
	for _, scope := range measured.ScopeMetrics {
		for _, m := range scope.Metrics {
			if !strings.HasPrefix(m.Name, "loom.resource.") {
				continue
			}
			switch data := m.Data.(type) {
			case metricdata.Sum[int64]:
				for _, p := range data.DataPoints {
					check(m.Name, p.Attributes)
				}
			case metricdata.Gauge[int64]:
				for _, p := range data.DataPoints {
					check(m.Name, p.Attributes)
				}
			case metricdata.Histogram[float64]:
				for _, p := range data.DataPoints {
					check(m.Name, p.Attributes)
				}
			default:
				t.Errorf("%s is a %T", m.Name, data)
			}
		}
	}
	return names
}
