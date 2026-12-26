package opprofile

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

func testJob() Job {
	return Job{Product: "inventory", Kind: "sync", ID: "job-1", LeaseID: "private-lease", Tenant: "tenant-1", ExpiresAt: time.Now().Add(time.Hour)}
}

func testConfig() Config {
	return Config{
		Bindings:    []Binding{{Product: "inventory", Kind: "sync", Operations: []string{"query:Read", "mutation:Write"}}},
		LeaseActive: func(context.Context, Job) bool { return true },
	}
}

func newTestProfiles(t testing.TB, cfg Config) *Profiles {
	t.Helper()
	p, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func bindTestJob(t testing.TB, p *Profiles, ctx context.Context, job Job) context.Context {
	t.Helper()
	bound, err := p.Bind(ctx, job)
	if err != nil {
		t.Fatal(err)
	}
	if !Restricted(bound) {
		t.Fatal("bound context must be restricted")
	}
	return bound
}

func TestNewValidatesConfig(t *testing.T) {
	for _, operation := range []string{
		"", "*", "query:*", "query:__schema", "mutation:__type", "subscription:Read",
		"Query:Read", "Read", "query:", "query:1Read", "query:Read:More", "query:Réad",
		"query:Read-All", "query:Read()", " query:Read", "query: Read", "query:Read\n",
	} {
		t.Run(fmt.Sprintf("%q", operation), func(t *testing.T) {
			cfg := testConfig()
			cfg.Bindings[0].Operations = []string{operation}
			if _, err := New(cfg); err == nil {
				t.Fatalf("accepted invalid operation %q", operation)
			}
		})
	}
	for _, tc := range []struct {
		name   string
		change func(*Config)
	}{
		{"nil lease callback", func(cfg *Config) { cfg.LeaseActive = nil }},
		{"blank product", func(cfg *Config) { cfg.Bindings[0].Product = " " }},
		{"blank kind", func(cfg *Config) { cfg.Bindings[0].Kind = "" }},
		{"duplicate binding", func(cfg *Config) { cfg.Bindings = append(cfg.Bindings, cfg.Bindings[0]) }},
		{"duplicate operation", func(cfg *Config) { cfg.Bindings[0].Operations = []string{"query:Read", "query:Read"} }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := testConfig()
			tc.change(&cfg)
			if _, err := New(cfg); err == nil {
				t.Fatal("accepted invalid configuration")
			}
		})
	}
}

func TestNewManyBindings(t *testing.T) {
	const count = 2048
	cfg := testConfig()
	cfg.Bindings = make([]Binding, count)
	job := testJob()
	for i := range cfg.Bindings {
		cfg.Bindings[i] = Binding{Product: job.Product, Kind: fmt.Sprint(i), Operations: []string{"query:_Read9", "mutation:_Read9"}}
	}
	job.Kind = cfg.Bindings[count-1].Kind
	ctx := bindTestJob(t, newTestProfiles(t, cfg), context.Background(), job)
	if err := Check(ctx, "graphql", "query:_Read9", false); err != nil {
		t.Fatal(err)
	}
}

func TestUnboundCheck(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if Restricted(ctx) {
		t.Fatal("unbound context is restricted")
	}
	for _, probe := range []bool{false, true} {
		if err := Check(ctx, "graphql", "invalid input", probe); err != nil {
			t.Fatal(err)
		}
	}
}

func TestChecksUseExactSnapshot(t *testing.T) {
	cfg := testConfig()
	p := newTestProfiles(t, cfg)
	cfg.Bindings[0].Operations[0] = "query:Added"
	cfg.Bindings[0].Operations = nil
	cfg.Bindings[0].Product = "changed"
	ctx := bindTestJob(t, p, context.Background(), testJob())

	for _, transport := range []string{"graphql", "mcp", "rest", ""} {
		for _, operation := range []string{"query:Read", "mutation:Write"} {
			if err := Check(ctx, transport, operation, false); err != nil {
				t.Errorf("%s should be allowed on %q: %v", operation, transport, err)
			}
		}
	}
	for _, operation := range []string{"mutation:Read", "query:Write", "query:Added", "query:read", "query:Read ", ""} {
		if err := Check(ctx, "graphql", operation, false); err == nil {
			t.Errorf("%q should be denied", operation)
		}
	}
}

func TestFailedBindIsRestricted(t *testing.T) {
	var denial Denial
	cfg := testConfig()
	cfg.OnDeny = func(_ context.Context, d Denial) { denial = d }
	cfg.LeaseActive = func(_ context.Context, job Job) bool { return job.LeaseID != "inactive" }
	p := newTestProfiles(t, cfg)
	var generic string
	for _, tc := range []struct {
		name   string
		reason string
		change func(*Job)
	}{
		{"blank product", "invalid_job", func(job *Job) { job.Product = "" }},
		{"blank kind", "invalid_job", func(job *Job) { job.Kind = " " }},
		{"unknown product", "outside_profile", func(job *Job) { job.Product = "Inventory" }},
		{"inexact kind", "outside_profile", func(job *Job) { job.Kind += " " }},
		{"blank tenant", "invalid_job", func(job *Job) { job.Tenant = "\t" }},
		{"blank job ID", "invalid_job", func(job *Job) { job.ID = " " }},
		{"blank lease ID", "invalid_job", func(job *Job) { job.LeaseID = "" }},
		{"expired", "expired", func(job *Job) { job.ExpiresAt = time.Now() }},
		{"inactive", "inactive_lease", func(job *Job) { job.LeaseID = "inactive" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			job := testJob()
			tc.change(&job)
			denial = Denial{}
			ctx, err := p.Bind(context.Background(), job)
			if err == nil || !Restricted(ctx) {
				t.Fatalf("failed bind must return an error and a restricted context: %v", err)
			}
			if generic == "" {
				generic = err.Error()
			}
			if err.Error() != generic {
				t.Errorf("bind error varied with the denial reason: %v", err)
			}
			want := Denial{Product: job.Product, Kind: job.Kind, JobID: job.ID, Tenant: job.Tenant, Reason: tc.reason}
			if denial != want {
				t.Errorf("bind denial = %+v, want %+v", denial, want)
			}
			for _, probe := range []bool{false, true} {
				if err := Check(ctx, "graphql", "query:Read", probe); err == nil || err.Error() != generic {
					t.Errorf("failed bind must deny even a configured operation: %v", err)
				}
			}
			rebound, err := p.Bind(ctx, testJob())
			if err == nil || !Restricted(rebound) || Check(rebound, "graphql", "query:Read", true) == nil {
				t.Fatal("rebind recovered grants from a failed bind")
			}
		})
	}
}

func TestRebindCannotExpand(t *testing.T) {
	cfg := testConfig()
	cfg.Bindings = append(cfg.Bindings, Binding{Product: "inventory", Kind: "admin", Operations: []string{"mutation:Admin"}})
	p := newTestProfiles(t, cfg)
	job := testJob()
	ctx := bindTestJob(t, p, context.Background(), job)
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	admin := job
	admin.Kind = "admin"
	for _, profiles := range []*Profiles{p, newTestProfiles(t, cfg)} {
		rebound, err := profiles.Bind(ctx, admin)
		if err == nil || !Restricted(rebound) {
			t.Fatalf("rebind must fail with a restricted context: %v", err)
		}
		for _, operation := range []string{"query:Read", "mutation:Admin"} {
			if err := Check(rebound, "graphql", operation, false); err == nil {
				t.Errorf("rebound context granted %q", operation)
			}
		}
	}
	if err := Check(ctx, "graphql", "query:Read", false); err != nil {
		t.Fatal(err)
	}
}

func TestLeaseIsRecheckedAndProbesDoNotReport(t *testing.T) {
	job := testJob()
	active := true
	checks := 0
	var denials []Denial
	cfg := testConfig()
	cfg.LeaseActive = func(_ context.Context, got Job) bool {
		checks++
		if got != job {
			t.Errorf("lease callback received %+v, want %+v", got, job)
		}
		return active
	}
	cfg.OnDeny = func(_ context.Context, d Denial) { denials = append(denials, d) }
	ctx := bindTestJob(t, newTestProfiles(t, cfg), context.Background(), job)
	if err := Check(ctx, "graphql", "query:Read", true); err != nil {
		t.Fatal(err)
	}
	for range 100 {
		if err := Check(ctx, "mcp", "query:Other", true); err == nil {
			t.Fatal("probe granted an operation outside the profile")
		}
	}
	active = false
	if err := Check(ctx, "mcp", "query:Read", true); err == nil {
		t.Fatal("probe granted a revoked lease")
	}
	if len(denials) != 0 || checks != 103 {
		t.Fatalf("got %d denials and %d lease checks, want 0 and 103", len(denials), checks)
	}
	if err := Check(ctx, "mcp", "query:Read", false); err == nil {
		t.Fatal("check granted a revoked lease")
	}
	active = true
	if err := Check(ctx, "graphql", "mutation:Read", false); err == nil {
		t.Fatal("check granted an operation outside the profile")
	}
	want := []Denial{
		{Product: job.Product, Kind: job.Kind, JobID: job.ID, Tenant: job.Tenant, Transport: "mcp", Operation: "query:Read", Reason: "inactive_lease"},
		{Product: job.Product, Kind: job.Kind, JobID: job.ID, Tenant: job.Tenant, Transport: "graphql", Operation: "mutation:Read", Reason: "outside_profile"},
	}
	if len(denials) != len(want) || denials[0] != want[0] || denials[1] != want[1] {
		t.Fatalf("denials = %+v, want %+v", denials, want)
	}

	if err := Check(ctx, "Authorization: secret", "query:Read(secret: \"value\")", false); err == nil {
		t.Fatal("check granted an operation payload")
	}
	if got := denials[len(denials)-1]; got.Operation != "" || got.Transport != "" {
		t.Fatalf("denial included raw inputs: %+v", got)
	}
}

func TestCanceledLease(t *testing.T) {
	for _, beforeBind := range []bool{true, false} {
		t.Run(fmt.Sprint(beforeBind), func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			var reason string
			cfg := testConfig()
			cfg.OnDeny = func(_ context.Context, d Denial) { reason = d.Reason }
			p := newTestProfiles(t, cfg)
			if beforeBind {
				cancel()
				bound, err := p.Bind(ctx, testJob())
				if err == nil || !Restricted(bound) || reason != "canceled" {
					t.Fatalf("canceled bind returned %v, reason %q", err, reason)
				}
				return
			}
			bound := bindTestJob(t, p, ctx, testJob())
			cancel()
			if err := Check(bound, "mcp", "query:Read", false); err == nil || reason != "canceled" {
				t.Fatalf("canceled check returned %v, reason %q", err, reason)
			}
		})
	}
}

func TestExpiryDuringCheck(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		job := testJob()
		job.ExpiresAt = time.Now().Add(200 * time.Millisecond)
		var duringCheck bool
		var reason string
		cfg := testConfig()
		cfg.LeaseActive = func(context.Context, Job) bool {
			if duringCheck {
				time.Sleep(time.Until(job.ExpiresAt))
			}
			return true
		}
		cfg.OnDeny = func(_ context.Context, d Denial) { reason = d.Reason }
		ctx := bindTestJob(t, newTestProfiles(t, cfg), context.Background(), job)
		duringCheck = true
		if err := Check(ctx, "graphql", "query:Read", false); err == nil || reason != "expired" {
			t.Fatalf("expired check returned %v, reason %q", err, reason)
		}
	})
}

func TestConcurrentBindAndCheck(t *testing.T) {
	var denials atomic.Int32
	cfg := testConfig()
	cfg.OnDeny = func(context.Context, Denial) { denials.Add(1) }
	p := newTestProfiles(t, cfg)
	ctx := bindTestJob(t, p, context.Background(), testJob())
	const workers = 32
	var wg sync.WaitGroup
	for range workers {
		wg.Go(func() {
			if _, err := p.Bind(context.Background(), testJob()); err != nil {
				t.Error(err)
			}
			if err := Check(ctx, "graphql", "query:Read", false); err != nil {
				t.Error(err)
			}
			if err := Check(ctx, "graphql", "mutation:Read", false); err == nil {
				t.Error("concurrent check granted an operation outside the profile")
			}
		})
	}
	wg.Wait()
	if got := denials.Load(); got != workers {
		t.Errorf("got %d denials, want %d", got, workers)
	}
}

func BenchmarkCheck(b *testing.B) {
	ctx := bindTestJob(b, newTestProfiles(b, testConfig()), context.Background(), testJob())
	b.ReportAllocs()
	for b.Loop() {
		if err := Check(ctx, "graphql", "query:Read", false); err != nil {
			b.Fatal(err)
		}
	}
}
