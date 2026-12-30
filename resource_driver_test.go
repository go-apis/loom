package loom

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/go-apis/loom/internal/e2e"
	"github.com/google/uuid"
)

type resourceTestDriver struct {
	ResourceDriver // A call other than pure validation fails the test.
	validations    int
}

func (d *resourceTestDriver) ValidateSpec(raw json.RawMessage) error {
	d.validations++
	var spec struct {
		Template string              `json:"template"`
		Refs     []ResourceSecretRef `json:"refs,omitempty"`
	}
	if err := DecodeResourceSpec(raw, &spec); err != nil {
		return err
	}
	if spec.Template == "driver-error-SENTINEL" {
		return errors.New(spec.Template)
	}
	return nil
}

func TestResourceDriver(t *testing.T) {
	var log bytes.Buffer
	used := &resourceTestDriver{}
	var absent *resourceTestDriver
	cfg := Config{
		SQLitePath: filepath.Join(t.TempDir(), "loom.db"),
		Registry: &Registry{Service: "test", Aggregates: []*AggregateDef{{
			Name: "Lease", Resources: []ResourceDef{{Name: "pod", Driver: "pod"}, {Name: "egress", Driver: "proc"}},
		}}},
		Logger:                 slog.New(slog.NewTextHandler(&log, nil)),
		ResourceInstallationID: uuid.New(),
		ResourceDrivers:        map[string]ResourceDriver{"pod": used, "proc": absent, "unused": &resourceTestDriver{}},
		ResourceSecretRefs:     []string{"database_token"},
	}
	if _, err := New(cfg); err == nil || !strings.Contains(err.Error(), `"proc"`) {
		t.Fatalf("typed nil driver for the second declaration: %v", err)
	}
	delete(cfg.ResourceDrivers, "proc")
	if _, err := New(cfg); err == nil || !strings.Contains(err.Error(), `"proc"`) {
		t.Fatalf("missing driver for the second declaration: %v", err)
	}
	cfg.ResourceDrivers["proc"] = used
	noID := cfg
	noID.ResourceInstallationID = uuid.Nil
	if _, err := New(noID); err == nil {
		t.Fatal("accepted a zero installation ID for a service with resources")
	}
	unsafeRef := cfg
	unsafeRef.ResourceSecretRefs = []string{"/unsafe/ref"}
	if _, err := New(unsafeRef); err == nil {
		t.Fatal("accepted an unsafe reference alias")
	}
	c, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.db.(*sqliteStorage).db.Close() })
	if len(c.resourceDrivers) != 3 || c.resourceDrivers["unused"] == nil || c.resourceDrivers["pod"] != used || !strings.Contains(log.String(), "level=WARN") || !strings.Contains(log.String(), "driver=unused") {
		t.Fatalf("drivers %v, log %q", c.resourceDrivers, log.String())
	}
	delete(cfg.ResourceDrivers, "pod")
	cfg.ResourceSecretRefs[0] = "changed"
	if _, err := c.prepareResourceSpec("pod", json.RawMessage(`{"template":"trusted","refs":[{"secret_ref":"database_token"}]}`)); err != nil {
		t.Fatalf("client's registration and allowlist should be independent of config: %v", err)
	}
	cfg = Config{SQLitePath: cfg.SQLitePath, Registry: &Registry{Service: "legacy"}}
	legacy, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = legacy.db.(*sqliteStorage).db.Close() })
}

// A runner's drivers can do nothing without an installation, whether or not a
// resource names them.
func TestProductGapG01(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		config := func(change func(*Config)) Config {
			cfg := resourceTestConfig(store, &resourceTestDriver{})
			cfg.Logger = slog.New(slog.DiscardHandler)
			cfg.Registry = &Registry{Service: "test"}
			cfg.ResourceRunner, cfg.ResourceInstallationID = true, uuid.Nil
			change(&cfg)
			return cfg
		}
		for name, change := range map[string]func(*Config){
			"no aggregates": func(*Config) {},
			"no resources":  func(cfg *Config) { cfg.Registry.Aggregates = []*AggregateDef{{Name: "Lease"}} },
			"a declared resource": func(cfg *Config) {
				cfg.Registry.Aggregates = []*AggregateDef{{Name: "Lease", Resources: []ResourceDef{{Name: "pod", Driver: "fake"}}}}
			},
			// These registrations are dropped without a word otherwise.
			"an unusable name": func(cfg *Config) {
				cfg.ResourceDrivers = map[string]ResourceDriver{"": &resourceTestDriver{}}
			},
			"an unusable service": func(cfg *Config) { cfg.Registry.Service = "" },
		} {
			c, err := New(config(change))
			if err == nil || !strings.Contains(err.Error(), "Config.ResourceInstallationID") {
				t.Errorf("%s: New answered %v, want an error that names Config.ResourceInstallationID", name, err)
			}
			if c != nil && c.pool == nil {
				_ = c.db.(*sqliteStorage).db.Close()
			}
		}

		var absent *resourceTestDriver
		for name, change := range map[string]func(*Config){
			"no drivers":      func(cfg *Config) { cfg.ResourceDrivers = nil },
			"a nil driver":    func(cfg *Config) { cfg.ResourceDrivers["fake"] = absent },
			"not a runner":    func(cfg *Config) { cfg.ResourceRunner = false },
			"an installation": func(cfg *Config) { cfg.ResourceInstallationID = uuid.New() },
		} {
			t.Run(name, func(t *testing.T) { openResourceTest(t, config(change)) })
		}
	})
}

func TestASpecIsLimited(t *testing.T) {
	driver := &resourceTestDriver{}
	c := Client{resourceDrivers: map[string]ResourceDriver{"test": driver}}
	const format = `{"template":"%s"}`
	exact := fmt.Sprintf(format, strings.Repeat("a", (64<<10)-len(fmt.Sprintf(format, ""))))
	if raw, err := c.prepareResourceSpec("test", json.RawMessage(exact)); err != nil || len(raw) != 64<<10 {
		t.Fatalf("exact limit: len=%d err=%v", len(raw), err)
	}
	for _, input := range []any{
		json.RawMessage(exact + " "),
		map[string]string{"template": strings.Repeat("x", 65<<10)},
		json.RawMessage(`{"template":}`),
		json.RawMessage(`{"template":"one"}{}`),
		json.RawMessage("{\"template\":\"\xff\"}"),
		json.RawMessage(`{"template":"\ud800"}`),
		json.RawMessage(`{"template":"\udc00"}`),
		json.RawMessage(`{"\ud800":"invalid key"}`),
		json.RawMessage(`{"template":"\ud800\u0061"}`),
		json.RawMessage(`[]`),
		nil,
	} {
		if raw, err := c.prepareResourceSpec("test", input); err == nil || raw != nil {
			t.Fatalf("accepted an invalid or oversized %T", input)
		}
	}
	if driver.validations != 1 {
		t.Fatalf("driver saw unchecked input: %d calls", driver.validations)
	}
	for _, input := range []string{`{"template":"\ud83d\ude80"}`, `{"template":"\\ud800"}`, `{"template":"�"}`} {
		if _, err := c.prepareResourceSpec("test", json.RawMessage(input)); err != nil {
			t.Errorf("valid Unicode rejected in %s: %v", input, err)
		}
	}

	// A look's Hold meets the same limit, and nothing is written.
	h := newIntentTurns(t, e2e.ResourceStore{SQLitePath: filepath.Join(t.TempDir(), "loom.db")})
	in := newResourceTestInstance()
	h.refused(t, in, errResourceSpecSize, func(ctx context.Context) error {
		return Hold(ctx, "pod", map[string]string{"template": strings.Repeat("x", 65<<10)})
	})
	h.turn(t, in, func(ctx context.Context) error { return Hold(ctx, "pod", json.RawMessage(exact)) })
	if all := h.attempts(t, in); len(all) != 1 || len(all[0].spec) != 64<<10 {
		t.Fatalf("%d attempts at the exact limit", len(all))
	}
}

func TestResourceRedaction(t *testing.T) {
	c := Client{resourceDrivers: map[string]ResourceDriver{"test": &resourceTestDriver{}}, resourceSecretRefs: map[string]struct{}{"database_token": {}}}
	for _, input := range []string{
		`{"template":"SENTINEL","password":"SENTINEL"}`,
		`{"template":"SENTINEL","env":{"PASSWORD":"SENTINEL"}}`,
		`{"template":"SENTINEL","refs":[{"secret_ref":"unknown"}]}`,
		`{"template":"SENTINEL","refs":[{"SECRET_REF":"database_token"}]}`,
		`{"template":"SENTINEL","refs":[{"secret_ref":"database_token","value":"SENTINEL"}]}`,
		`{"template":"SENTINEL","refs":[{"secret_ref":["database_token"]}]}`,
		`{"template":"SENTINEL","refs":[null]}`,
		`{"template":"SENTINEL","refs":[{}]}`,
		`{"template":"SENTINEL","Template":"replacement"}`,
		`{"template":"SENTINEL","template":"replacement"}`,
		`{"template":"prefix pi\u0069:v1:SENTINEL"}`,
		`{"template":"prefix secret:sha256:SENTINEL"}`,
		`{"template":"SENTINEL","pi\u0069:v1:key":true}`,
		`{"template":"driver-error-SENTINEL"}`,
	} {
		raw, err := c.prepareResourceSpec("test", json.RawMessage(input))
		if err == nil || raw != nil || strings.Contains(err.Error(), "SENTINEL") {
			t.Errorf("spec acceptance or leak for %s: %s, %v", input, raw, err)
		}
	}
	input := json.RawMessage(`{"template":"trusted","refs":[{"secret_ref":"database_token"}]}`)
	raw, err := c.prepareResourceSpec("test", input)
	if err != nil || !bytes.Equal(input, raw) {
		t.Fatalf("allowed alias: %s, %v", raw, err)
	}
	input[0] = 'x'
	if raw[0] != '{' {
		t.Fatal("validated spec shares caller memory")
	}

	handle := ResourceHandle{Ref: json.RawMessage(`"handle-SENTINEL"`)}
	privateErr := fmt.Errorf("backend-error-SENTINEL %s %s", handle.Ref, strings.Repeat("x", 1024))
	status := ResourceStatus{State: ResourceExited, Reason: string(handle.Ref)}
	record := (ResourceRecord{Name: "pod", Status: "status-SENTINEL", Error: privateErr.Error(), Last: &status}).public()
	note := (ResourceNote{Name: "pod", What: "note-SENTINEL", Error: privateErr.Error()}).public()
	public, err := json.Marshal([]any{record, note})
	if err != nil || bytes.Contains(public, []byte("SENTINEL")) || len(public) > 1024 {
		t.Fatalf("public diagnostics: %q, %v", public, err)
	}
	for _, field := range []string{`"ref"`, `"handle"`, `"spec"`} {
		if bytes.Contains(public, []byte(field)) {
			t.Errorf("private field %s in public JSON: %s", field, public)
		}
	}
	if record.Last == nil || record.Last.State != ResourceExited || record.Last.Reason != "" || record.Error != ResourceDriverError || note.Error != ResourceDriverError {
		t.Fatalf("redacted record=%+v observation=%+v note=%+v", record, record.Last, note)
	}
	if got := resourceErrorCode(fmt.Errorf("private-SENTINEL: %w", &ResourceNotStarted{})); got != ResourceStartRefused {
		t.Fatalf("definite failure classified as %q", got)
	}
	for _, err := range []error{context.DeadlineExceeded, context.Canceled, privateErr} {
		if got := resourceErrorCode(err); got != ResourceDriverError {
			t.Fatalf("ambiguous failure classified as %q", got)
		}
	}
}

// Whatever a driver puts into it, a refused inventory shows only what can be
// a kind and an ID.
func TestResourceInventoryRefusedShowsOnlyIDs(t *testing.T) {
	id := strings.Repeat("0a", 32)
	refused := &ResourceInventoryRefused{Objects: []ResourceObject{
		{"container", id}, {"pod", "my pod"}, {"Some Kind", id}, {"pod", "a\nb"}, {"pod", ""}, {"pod", strings.Repeat("a", 129)}, {"vm", "i-0abc"},
	}}
	if got, want := refusedResourceObjects(fmt.Errorf("private: %w", refused)), ": container "+id+", vm i-0abc"; got != want {
		t.Errorf("%q, want %q", got, want)
	}
	if got := refusedResourceObjects(&ResourceInventoryRefused{Objects: slices.Repeat([]ResourceObject{{"pod", id}}, 9)}); strings.Count(got, id) != maxRefusedObjects {
		t.Error(got)
	}
	for _, err := range []error{nil, errors.New("private"), &ResourceInventoryRefused{}, (*ResourceInventoryRefused)(nil)} {
		if got := refusedResourceObjects(err); got != "" {
			t.Errorf("%v: %q", err, got)
		}
	}
}

// The schema refuses these, but a registry can be written by hand.
func TestResourceRegistryNames(t *testing.T) {
	open := func(service, name, driver string) error {
		c, err := New(Config{
			SQLitePath: filepath.Join(t.TempDir(), "loom.db"), Logger: slog.New(slog.DiscardHandler),
			Registry:               &Registry{Service: service, Aggregates: []*AggregateDef{{Name: "Lease", Resources: []ResourceDef{{Name: name, Driver: driver}}}}},
			ResourceInstallationID: uuid.New(), ResourceDrivers: map[string]ResourceDriver{driver: &resourceTestDriver{}},
		})
		if err == nil {
			_ = c.db.(*sqliteStorage).db.Close()
		}
		return err
	}
	for _, tc := range []struct{ service, name, driver, want string }{
		{"lease", "Pod_2", "proc", ""},
		{"lease", strings.Repeat("a", 128), "proc", ""},
		{"lease", strings.Repeat("a", 129), "proc", "longer than 128 characters"},
		{"lease", "", "proc", "must be ASCII letters"},
		{"lease", "pod-2", "proc", "must be ASCII letters"},
		{"lease", "pod", "pro\xff", "must be UTF-8 text without NUL"},
		{"lease", "pod", "pro\x00c", "must be UTF-8 text without NUL"},
		{"lea\xffse", "pod", "proc", "a service name of UTF-8 text without NUL"},
		{"", "pod", "proc", "a service name of UTF-8 text without NUL"},
	} {
		err := open(tc.service, tc.name, tc.driver)
		if tc.want == "" && err != nil || tc.want != "" && (err == nil || !strings.Contains(err.Error(), tc.want)) {
			t.Errorf("service %q, resource %q, driver %q: %v, want %q", tc.service, tc.name, tc.driver, err, tc.want)
		}
		if tc.service != "lease" || tc.driver != "proc" {
			continue
		}
		// What is accepted is recognized again, and nothing else is.
		key, err := newResourceKey(ResourceScope{Service: tc.service, Driver: tc.driver}, uuid.New(), "Lease", "ns", uuid.New(), tc.name, 1, json.RawMessage(`{}`))
		if err != nil || completeResourceKey(key) != (tc.want == "") {
			t.Errorf("resource %q: its own instance is recognized=%v, %v", tc.name, completeResourceKey(key), err)
		}
	}
}
