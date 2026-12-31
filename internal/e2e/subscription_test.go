package e2e_test

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/go-apis/loom"
	loomgql "github.com/go-apis/loom/graphql"
	"github.com/go-apis/loom/internal/e2e"
)

// A Batch runs an operation of one check from its look; its Parts are rows
// that say how often they were written.
type batchState struct {
	Joined bool `json:"joined"`
}

func (s *batchState) Fold(typ string, _ any) error {
	s.Joined = s.Joined || typ == "BatchJoined"
	return nil
}

type batchOpened struct{}

func (*batchOpened) LoomEvent() string { return "BatchOpened" }

type batchDispatched struct{}

func (*batchDispatched) LoomEvent() string { return "BatchDispatched" }

type batchJoined struct{}

func (*batchJoined) LoomEvent() string { return "BatchJoined" }

type openBatch struct{ loom.CommandBase }

func (*openBatch) LoomCommand() string { return "OpenBatch" }

type dispatchBatch struct{ loom.CommandBase }

func (*dispatchBatch) LoomCommand() string { return "DispatchBatch" }

type joinBatch struct{ loom.CommandBase }

func (*joinBatch) LoomCommand() string { return "JoinBatch" }

type partState struct {
	Batch string `json:"batch"`
	N     int64  `json:"n"`
	Saves int64  `json:"saves"`
}

func (s *partState) Fold(_ string, data any) error {
	e := data.(*partSaved)
	s.Batch, s.N = e.Batch, e.N
	s.Saves++
	return nil
}

type partSaved struct {
	Batch string `json:"batch"`
	N     int64  `json:"n"`
}

func (*partSaved) LoomEvent() string { return "PartSaved" }

type savePart struct {
	loom.CommandBase
	Batch string `json:"batch"`
	N     int64  `json:"n"`
}

func (*savePart) LoomCommand() string { return "SavePart" }

const batchOperation = "checks"

func lookAtBatch(ctx context.Context) ([]loom.Command, error) {
	if _, found, err := loom.LoadOperationPlan(ctx, batchOperation); err != nil {
		return nil, err
	} else if !found {
		if err := loom.FreezeOperationPlan(ctx, loom.OperationPlan{
			ID: batchOperation, Version: loom.OperationPlanVersion, InputDigest: "tree", PolicyRevision: "p1",
			Policy: json.RawMessage(`{}`), Deadline: time.Now().Add(time.Hour).UTC().Truncate(time.Microsecond),
			Groups: []loom.OperationGroup{{ID: "build", Heading: "Build", Children: []loom.OperationChild{
				{ID: "compile", Heading: "Compile", Requirement: loom.OperationRequired},
			}}},
		}); err != nil {
			return nil, err
		}
	}
	at := loom.LookingAt(ctx)
	base := loom.CommandBase{Namespace: at.Namespace, AggregateID: at.ID}
	turn, err := loom.AdvanceOperation(ctx, batchOperation, loom.OperationAdvance{
		Dispatch: loom.OperationDispatch{MaxConcurrent: 1, MaxAttempts: 1, Owner: "test"},
	}, func(loom.OperationAction) (loom.Command, error) { return &dispatchBatch{base}, nil })
	if err != nil {
		return nil, err
	}
	loom.LookDone(ctx)
	if turn.Joining {
		return []loom.Command{&joinBatch{base}}, nil
	}
	return nil, nil
}

func subscriptionRegistry() *loom.Registry {
	command := func(name, emits string, fresh func() loom.Command, event func(loom.Command) any) *loom.CommandDef {
		return &loom.CommandDef{Name: name, New: fresh, Emits: []string{emits},
			Handle: func(_ context.Context, _ loom.AggregateState, cmd loom.Command) ([]any, error) {
				return []any{event(cmd)}, nil
			}}
	}
	return &loom.Registry{
		Service: "sub",
		Aggregates: []*loom.AggregateDef{{
			Name:     "Batch",
			NewState: func() loom.AggregateState { return &batchState{} },
			Look:     lookAtBatch,
			Commands: []*loom.CommandDef{
				command("OpenBatch", "BatchOpened", func() loom.Command { return &openBatch{} }, func(loom.Command) any { return &batchOpened{} }),
				command("DispatchBatch", "BatchDispatched", func() loom.Command { return &dispatchBatch{} }, func(loom.Command) any { return &batchDispatched{} }),
				command("JoinBatch", "BatchJoined", func() loom.Command { return &joinBatch{} }, func(loom.Command) any { return &batchJoined{} }),
			},
		}, {
			Name:     "Part",
			NewState: func() loom.AggregateState { return &partState{} },
			// how often it was written is not for the callers of this test
			FieldAllow: map[string][]loom.Rule{"saves": {{Caller: map[string]string{"kind": "admin"}}}},
			Commands: []*loom.CommandDef{
				command("SavePart", "PartSaved", func() loom.Command { return &savePart{} }, func(cmd loom.Command) any {
					c := cmd.(*savePart)
					return &partSaved{Batch: c.Batch, N: c.N}
				}),
			},
		}},
		Events: []*loom.EventDef{
			{Name: "BatchOpened", SchemaVersion: 1, New: func() any { return &batchOpened{} }},
			{Name: "BatchDispatched", SchemaVersion: 1, New: func() any { return &batchDispatched{} }},
			{Name: "BatchJoined", SchemaVersion: 1, New: func() any { return &batchJoined{} }},
			{Name: "PartSaved", SchemaVersion: 1, New: func() any { return &partSaved{} }},
		},
		Tables: []*loom.TableDef{
			versionTable("Part", "loom_t_sub_part",
				func(s loom.EntityState) []any {
					p := s.(*partState)
					return []any{p.Batch, p.N, p.Saves}
				},
				loom.TableColumn{Name: "batch", Type: "text"}, loom.TableColumn{Name: "n", Type: "bigint"},
				loom.TableColumn{Name: "saves", Type: "bigint"}),
		},
	}
}

// refusal is a product's own policy error, wrapped by the time Loom has it.
type refusal struct{ reason string }

func (r *refusal) Error() string { return r.reason }
func (r *refusal) Extensions() map[string]any {
	return map[string]any{"code": "PLAN_REQUIRED", "plan": "pro"}
}

// slowPayload is still being encoded when the grant it was read under ends.
type slowPayload struct{ until time.Time }

func (p slowPayload) MarshalJSON() ([]byte, error) {
	time.Sleep(time.Until(p.until) + 20*time.Millisecond)
	return []byte(`"encoded too late"`), nil
}

// largePayload is more than the connection holds for a client not reading.
const largePayload = 16 << 20

type subFixture struct {
	ctx context.Context
	cli *loom.Client
	url string
	// closed holds the batches the Final hook calls finished
	closed sync.Map
	// held keeps the hook from answering for a batch until the hold is lifted
	held sync.Map
	// deadline is when a grant asked for with "Authorization: expiring" ends
	deadline atomic.Pointer[time.Time]
	// halt ends the "endless" subscription field
	halt chan struct{}
}

// hold stops a subscription between two reads.
type hold struct {
	reached, lifted chan struct{}
	once            sync.Once
}

func (h *hold) wait(ctx context.Context) {
	h.once.Do(func() { close(h.reached) })
	select {
	case <-h.lifted:
	case <-ctx.Done():
	}
}

func newSubFixture(t *testing.T, store e2e.ResourceStore) *subFixture {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	t.Cleanup(cancel)
	cli, err := loom.New(loom.Config{DB: store.DB, SQLitePath: store.SQLitePath, Registry: subscriptionRegistry()})
	if err != nil {
		t.Fatal(err)
	}
	if err := cli.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	if err := cli.Start(ctx, 20*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	f := &subFixture{ctx: ctx, cli: cli}
	auth := func(r *http.Request) (loomgql.Access, error) {
		a := loomgql.Access{Namespaces: []string{"default"}, Mutate: true}
		if r.Header.Get("Authorization") == "expiring" {
			a.ExpiresAt = *f.deadline.Load()
		}
		return a, nil
	}
	gateway, err := loomgql.New(loomgql.Config{
		Services:   []*loom.Client{cli},
		Auth:       auth,
		Operations: true,
		Policy: func(_ context.Context, d loomgql.Decision) error {
			if d.Namespace == "paid" {
				return fmt.Errorf("refused: %w", &refusal{"this needs a plan"})
			}
			if slices.Contains([]string{"countdown", "crash", "slow", "large"}, d.Field) { // of no namespace
				return nil
			}
			return loomgql.DefaultPolicy(d)
		},
		Final: func(ctx context.Context, on loomgql.Following) (bool, error) {
			switch on.Field {
			case "partsAdded", "partsChanged", "partsPaged", "partsDelta":
				where, _ := on.Args["where"].([]any)
				if len(where) == 0 {
					return false, nil
				}
				batch := where[0].(map[string]any)["value"].(string)
				if batch == "broken" {
					return false, fmt.Errorf("final: %w", &refusal{"cannot tell"})
				}
				if h, ok := f.held.Load(batch); ok {
					h.(*hold).wait(ctx)
				}
				_, closed := f.closed.Load(batch)
				return closed, nil
			case "partChanged":
				batch, _ := on.Doc["batch"].(string)
				return batch == "last", nil
			}
			return false, nil
		},
		Fields: []loomgql.Field{{
			On: "Subscription", Name: "countdown", Returns: "Long", Args: map[string]string{"from": "Long!", "fail": "Boolean"},
			Subscribe: func(_ context.Context, args map[string]any, emit func(any) error) error {
				if err := emit(nil); err != nil {
					return err
				}
				from, err := loomInt(args["from"])
				if err != nil {
					return err
				}
				for n := from; n > 0; n-- {
					if err := emit(n); err != nil {
						return err
					}
				}
				if fail, _ := args["fail"].(bool); fail {
					return fmt.Errorf("countdown: %w", &refusal{"aborted"})
				}
				return nil
			},
		}, {
			On: "Subscription", Name: "slow", Returns: "Map",
			Subscribe: func(_ context.Context, _ map[string]any, emit func(any) error) error {
				return emit(slowPayload{*f.deadline.Load()})
			},
		}, {
			On: "Subscription", Name: "large", Returns: "Map",
			Subscribe: func(_ context.Context, _ map[string]any, emit func(any) error) error {
				return emit(strings.Repeat("x", largePayload))
			},
		}, {
			On: "Subscription", Name: "crash", Returns: "Long",
			Subscribe: func(context.Context, map[string]any, func(any) error) error { panic("secret detail") },
		}, {
			On: "Subscription", Name: "restricted", Returns: "Long", Args: map[string]string{"namespace": "Namespace!"}, Roles: []string{"owner"},
			Subscribe: func(context.Context, map[string]any, func(any) error) error {
				return errors.New("ran without the role")
			},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	mux.Handle("/", gateway)
	mux.Handle("/streams/", http.StripPrefix("/streams", loomgql.Protect(auth, loomgql.Streams(cli))))
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	t.Cleanup(cancel) // ends the subscriptions before the server waits for them
	f.url = srv.URL
	return f
}

func loomInt(v any) (int64, error) {
	var n int64
	_, err := fmt.Sscan(fmt.Sprint(v), &n)
	return n, err
}

func (f *subFixture) save(id uuid.UUID, batch string, n int64) error {
	return f.cli.Dispatch(f.ctx, &savePart{loom.CommandBase{AggregateID: id, Namespace: "default"}, batch, n})
}

func (f *subFixture) mustSave(t *testing.T, id uuid.UUID, batch string, n int64) {
	t.Helper()
	if err := f.save(id, batch, n); err != nil {
		t.Fatal(err)
	}
}

func (f *subFixture) get(t *testing.T, path string, header map[string]string) *http.Response {
	t.Helper()
	req, err := http.NewRequestWithContext(f.ctx, http.MethodGet, f.url+path, nil)
	if err != nil {
		t.Fatal(err)
	}
	for k, v := range header {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = resp.Body.Close() })
	return resp
}

type subResult struct {
	Data   map[string]any `json:"data"`
	Errors []struct {
		Message    string         `json:"message"`
		Extensions map[string]any `json:"extensions"`
	} `json:"errors"`
}

// answer is a request answered as JSON.
func (f *subFixture) answer(t *testing.T, q string, header map[string]string) (int, subResult) {
	t.Helper()
	resp := f.get(t, "/?query="+url.QueryEscape(q), header)
	if ct := resp.Header.Get("Content-Type"); !strings.HasPrefix(ct, "application/json") {
		t.Fatalf("%s: answered as %q", q, ct)
	}
	var out subResult
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		t.Fatal(err)
	}
	return resp.StatusCode, out
}

type subStream struct {
	t       *testing.T
	scanner *bufio.Scanner
	close   func()
}

func (f *subFixture) open(t *testing.T, q string, header map[string]string) *subStream {
	t.Helper()
	resp := f.get(t, "/?query="+url.QueryEscape("subscription { "+q+" }"), header)
	if ct := resp.Header.Get("Content-Type"); resp.StatusCode != 200 || ct != "text/event-stream" {
		raw, _ := io.ReadAll(resp.Body)
		t.Fatalf("%s: %d as %q: %s", q, resp.StatusCode, ct, raw)
	}
	s := bufio.NewScanner(resp.Body)
	s.Buffer(nil, 1<<20)
	return &subStream{t, s, func() { _ = resp.Body.Close() }}
}

// next is the root field of the next payload.
func (s *subStream) next() any {
	s.t.Helper()
	event, data := readSSE(s.t, s.scanner)
	if event != "next" {
		s.t.Fatalf("want next, got %q: %s", event, data)
	}
	var out subResult
	if err := json.Unmarshal([]byte(data), &out); err != nil || len(out.Errors) > 0 || len(out.Data) != 1 {
		s.t.Fatalf("payload %s (%v)", data, err)
	}
	for _, v := range out.Data {
		return v
	}
	return nil
}

func (s *subStream) completes() {
	s.t.Helper()
	if event, data := readSSE(s.t, s.scanner); event != "complete" {
		s.t.Fatalf("want complete, got %q: %s", event, data)
	}
	s.ends()
}

// ends fails on anything but the end of the response.
func (s *subStream) ends() {
	s.t.Helper()
	for s.scanner.Scan() {
		if line := s.scanner.Text(); line != "" && !strings.HasPrefix(line, ":") {
			s.t.Fatalf("after the end: %q", line)
		}
	}
	if err := s.scanner.Err(); err != nil {
		s.t.Fatalf("stream did not end cleanly: %v", err)
	}
}

// fails wants an error with these extensions, then the end: no complete.
func (s *subStream) fails(extensions map[string]any) string {
	s.t.Helper()
	event, data := readSSE(s.t, s.scanner)
	var out subResult
	if err := json.Unmarshal([]byte(data), &out); err != nil || event != "next" || out.Data != nil || len(out.Errors) != 1 {
		s.t.Fatalf("want one error, got %q: %s (%v)", event, data, err)
	}
	if !reflect.DeepEqual(out.Errors[0].Extensions, extensions) {
		s.t.Fatalf("extensions %v, want %v", out.Errors[0].Extensions, extensions)
	}
	s.ends()
	return out.Errors[0].Message
}

func partsOf(batch, more string) string {
	return fmt.Sprintf(`partsAdded(namespace: "default", where: [{field: "batch", op: EQ, value: %q}]%s) { id n cursor }`, batch, more)
}

type gotPart struct {
	id, cursor string
	n          int64
}

func parts(t *testing.T, payload any) (out []gotPart) {
	t.Helper()
	list, ok := payload.([]any)
	if !ok {
		t.Fatalf("payload %v is no list", payload)
	}
	for _, r := range list {
		doc := r.(map[string]any)
		p := gotPart{id: doc["id"].(string), n: int64(doc["n"].(float64))}
		p.cursor, _ = doc["cursor"].(string)
		if p.cursor == "" {
			t.Fatalf("row without a cursor: %v", doc)
		}
		out = append(out, p)
	}
	return out
}

// Subscriptions say what is missing, deliver a list incrementally and once,
// end when what they follow is final, and otherwise end with an error.
func TestProductGapG31(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		f := newSubFixture(t, store)
		t.Run("absent object", f.absentObject)
		t.Run("pages then final", f.pagesThenFinal)
		t.Run("concurrent writers", f.concurrentWriters)
		t.Run("resume", f.resume)
		t.Run("live list final", f.liveListFinal)
		t.Run("expiring grant", f.expiringGrant)
		t.Run("expiry during delivery", f.expiryDuringDelivery)
		t.Run("errors", f.errors)
		t.Run("field refusals", f.fieldRefusals)
		t.Run("transport", f.transport)
		t.Run("subscription fields", f.fields)
		t.Run("operation views", f.operations)
	})
}

func (f *subFixture) absentObject(t *testing.T) {
	id := uuid.New()
	s := f.open(t, fmt.Sprintf(`partChanged(namespace: "default", id: %q) { batch n }`, id), nil)
	if got := s.next(); got != nil {
		t.Fatalf("a missing object: %v, want null", got)
	}
	f.mustSave(t, id, "first", 1)
	if got := s.next(); !reflect.DeepEqual(got, map[string]any{"batch": "first", "n": 1.0}) {
		t.Fatalf("got %v", got)
	}
	f.mustSave(t, id, "last", 2) // final, by the hook
	if got := s.next(); !reflect.DeepEqual(got, map[string]any{"batch": "last", "n": 2.0}) {
		t.Fatalf("got %v", got)
	}
	s.completes()
}

// More than two pages are appended, then finality is signalled: every page
// comes before complete, to who was following and to who comes after.
func (f *subFixture) pagesThenFinal(t *testing.T) {
	s := f.open(t, partsOf("paged", ", limit: 3"), nil)
	if got := parts(t, s.next()); len(got) != 0 {
		t.Fatalf("before any row: %v", got)
	}
	var cmds []loom.Command
	var want []string
	for n := range 8 {
		id := uuid.New()
		want = append(want, id.String())
		cmds = append(cmds, &savePart{loom.CommandBase{AggregateID: id, Namespace: "default"}, "paged", int64(n)})
	}
	if err := f.cli.Dispatch(f.ctx, cmds...); err != nil {
		t.Fatal(err)
	}
	f.closed.Store("paged", true)
	for _, s := range []*subStream{s, f.open(t, partsOf("paged", ", limit: 3"), nil)} {
		// a page can be short: its limit counts what the filter left out
		var got []string
		for len(got) < len(want) {
			page := parts(t, s.next())
			if len(page) == 0 || len(page) > 3 {
				t.Fatalf("page of %d rows, want 1 to 3", len(page))
			}
			for _, p := range page {
				got = append(got, p.id)
			}
		}
		s.completes()
		if !slices.Equal(got, want) {
			t.Fatalf("got %v, want %v", got, want)
		}
	}
	// nothing to deliver, and final: that is said, then completed
	f.closed.Store("nothing", true)
	s = f.open(t, partsOf("nothing", ""), nil)
	if got := parts(t, s.next()); len(got) != 0 {
		t.Fatalf("got %v", got)
	}
	s.completes()
}

// Rows are written by several writers, and written again after they were
// delivered, while the stream is open. The last ones land just before the
// finality.
func (f *subFixture) concurrentWriters(t *testing.T) {
	const writers, each = 4, 15
	s := f.open(t, partsOf("busy", ", limit: 4"), nil)
	if got := parts(t, s.next()); len(got) != 0 {
		t.Fatalf("before any row: %v", got)
	}
	done := make(chan error, 1)
	go func() {
		errs := make(chan error, writers)
		for w := range writers {
			go func() {
				for i := range each {
					id, n := uuid.New(), int64(w*each+i)
					for range 2 {
						if err := f.save(id, "busy", n); err != nil {
							errs <- err
							return
						}
					}
				}
				errs <- nil
			}()
		}
		var err error
		for range writers {
			err = errors.Join(err, <-errs)
		}
		f.closed.Store("busy", true)
		done <- err
	}()
	seen := map[int64]bool{}
	lastOf := map[int64]int64{}
	for len(seen) < writers*each {
		page := parts(t, s.next())
		if len(page) == 0 || len(page) > 4 {
			t.Fatalf("page of %d rows", len(page))
		}
		for _, p := range page {
			if seen[p.n] {
				t.Fatalf("row %d arrived twice", p.n)
			}
			seen[p.n] = true
			if last, ok := lastOf[p.n/each]; ok && p.n < last {
				t.Fatalf("row %d after %d", p.n, last)
			}
			lastOf[p.n/each] = p.n
		}
	}
	s.completes()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func (f *subFixture) resume(t *testing.T) {
	ids := make([]uuid.UUID, 7)
	for i := range ids {
		ids[i] = uuid.New()
	}
	for i := range 5 {
		f.mustSave(t, ids[i], "resumed", int64(i))
	}
	s := f.open(t, partsOf("resumed", ", limit: 2"), nil)
	var first []gotPart
	for len(first) < 2 {
		first = append(first, parts(t, s.next())...)
	}
	s.close()
	// while nobody listens: an update to a row delivered, and new rows
	f.mustSave(t, ids[0], "resumed", 0)
	f.mustSave(t, ids[5], "resumed", 5)
	s = f.open(t, partsOf("resumed", fmt.Sprintf(", limit: 2, after: %q", first[len(first)-1].cursor)), nil)
	var got []int64
	for _, p := range first[2:] {
		got = append(got, p.n)
	}
	for len(got) < 4 {
		for _, p := range parts(t, s.next()) {
			got = append(got, p.n)
		}
	}
	f.mustSave(t, ids[6], "resumed", 6)
	last := parts(t, s.next())
	got = append(got, last[0].n)
	if want := []int64{2, 3, 4, 5, 6}; !slices.Equal(got, want) {
		t.Fatalf("resumed with %v, want %v", got, want)
	}
	// resumed at the end, there is nothing new yet, which is said
	s = f.open(t, partsOf("resumed", fmt.Sprintf(", after: %q", last[0].cursor)), nil)
	if got := parts(t, s.next()); len(got) != 0 {
		t.Fatalf("after the last row: %v", got)
	}

	// a page cursor and this one are not taken for each other
	_, page := f.answer(t, `{ parts(namespace: "default", limit: 1) { cursor } }`, nil)
	other := page.Data["parts"].([]any)[0].(map[string]any)["cursor"].(string)
	for _, after := range []string{other, "junk"} {
		f.open(t, partsOf("resumed", fmt.Sprintf(", after: %q", after)), nil).fails(nil)
	}
	if _, res := f.answer(t, fmt.Sprintf(`{ parts(namespace: "default", after: %q) { id } }`, first[0].cursor), nil); len(res.Errors) != 1 {
		t.Fatalf("a list took a subscription's cursor: %+v", res)
	}
}

func (f *subFixture) liveListFinal(t *testing.T) {
	s := f.open(t, `partsChanged(namespace: "default", where: [{field: "batch", op: EQ, value: "live"}]) { n }`, nil)
	if got := s.next(); !reflect.DeepEqual(got, []any{}) {
		t.Fatalf("got %v", got)
	}
	f.mustSave(t, uuid.New(), "live", 1)
	if got := s.next(); !reflect.DeepEqual(got, []any{map[string]any{"n": 1.0}}) {
		t.Fatalf("got %v", got)
	}
	f.closed.Store("live", true)
	s.completes()
}

func (f *subFixture) expiringGrant(t *testing.T) {
	expired := map[string]any{"code": loomgql.AccessExpired}
	grant := map[string]string{"Authorization": "expiring"}
	deadline := time.Now().Add(1500 * time.Millisecond)
	f.deadline.Store(&deadline)
	id := uuid.New()
	list := f.open(t, partsOf("leased", ""), grant)
	doc := f.open(t, fmt.Sprintf(`partChanged(namespace: "default", id: %q) { n }`, id), grant)
	raw := f.get(t, "/streams/sub/aggregates/Part/"+id.String()+"/stream?namespace=default", grant)
	list.next()
	doc.next()
	f.mustSave(t, id, "leased", 1)
	if got := parts(t, list.next()); len(got) != 1 {
		t.Fatalf("under the grant: %v", got)
	}
	doc.next()
	if raw.StatusCode != 200 {
		t.Fatalf("raw watch: %d", raw.StatusCode)
	}
	time.Sleep(time.Until(deadline) + time.Millisecond)
	f.mustSave(t, id, "leased", 2) // committed after the expiry, never delivered
	f.mustSave(t, uuid.New(), "leased", 3)
	list.fails(expired)
	doc.fails(expired)
	if body, err := io.ReadAll(raw.Body); err != nil || strings.Contains(string(body), `"n":2`) {
		t.Fatalf("raw watch after the expiry: %s (%v)", body, err)
	}

	for _, q := range []string{`{ parts(namespace: "default") { id } }`, `subscription { ` + partsOf("leased", "") + ` }`} {
		status, res := f.answer(t, q, grant)
		if status != 401 || len(res.Errors) != 1 || !reflect.DeepEqual(res.Errors[0].Extensions, expired) {
			t.Fatalf("%s with an expired grant: %d %+v", q, status, res)
		}
	}
	if resp := f.get(t, "/streams/sub/aggregates/Part/"+id.String()+"/stream?namespace=default", grant); resp.StatusCode != 401 {
		t.Fatalf("raw watch with an expired grant: %d", resp.StatusCode)
	}
}

// A result that was ready in time is not delivered once the grant has ended,
// whether that is while it is encoded or while it is being written.
func (f *subFixture) expiryDuringDelivery(t *testing.T) {
	grant := map[string]string{"Authorization": "expiring"}
	expireIn := func(d time.Duration) time.Time {
		deadline := time.Now().Add(d)
		f.deadline.Store(&deadline)
		return deadline
	}
	expireIn(500 * time.Millisecond)
	f.open(t, `slow`, grant).fails(map[string]any{"code": loomgql.AccessExpired})

	deadline := expireIn(5 * time.Second) // encoding it takes a while under -race
	resp := f.get(t, "/?query="+url.QueryEscape(`subscription { large }`), grant)
	if resp.StatusCode != 200 {
		t.Fatalf("large: %d", resp.StatusCode)
	}
	time.Sleep(time.Until(deadline) + 200*time.Millisecond)
	n, err := io.Copy(io.Discard, resp.Body)
	if n < 64<<10 {
		t.Fatalf("the grant ended before the result was being written: read %d bytes (%v)", n, err)
	}
	if err == nil || n >= largePayload {
		t.Fatalf("read %d bytes of a result begun before the expiry (%v)", n, err)
	}
}

// The same refusal has the same extensions on both transports.
func (f *subFixture) errors(t *testing.T) {
	want := map[string]any{"code": "PLAN_REQUIRED", "plan": "pro"}
	for _, q := range []string{
		`partChanged(namespace: "paid", id: "` + uuid.NewString() + `") { n }`,
		`partsChanged(namespace: "paid") { n }`,
		`partsAdded(namespace: "paid") { n }`,
		`batchOperationChanged(namespace: "paid", id: "` + uuid.NewString() + `", operationId: "x") { verdict }`,
	} {
		if msg := f.open(t, q, nil).fails(want); msg != "refused: this needs a plan" {
			t.Fatalf("%s: %q", q, msg)
		}
	}
	status, res := f.answer(t, `{ parts(namespace: "paid") { n } }`, nil)
	if status != 200 || len(res.Errors) != 1 || !reflect.DeepEqual(res.Errors[0].Extensions, want) {
		t.Fatalf("query: %d %+v", status, res)
	}
	// an error of the hook ends the stream as well
	f.open(t, partsOf("broken", ""), nil).fails(want)
	// and so does a document that does not validate
	f.open(t, `partsAdded(namespace: "default") { nope }`, nil).fails(nil)
}

// A field refused inside a result leaves the rest of it readable: every page
// arrives, each with its errors, and the stream does not end as a success.
func (f *subFixture) fieldRefusals(t *testing.T) {
	hidden := map[string]any{"code": loomgql.FieldHidden}
	for n := range 3 {
		f.mustSave(t, uuid.New(), "hidden", int64(n))
	}
	f.closed.Store("hidden", true)
	where := `(namespace: "default", where: [{field: "batch", op: EQ, value: "hidden"}], limit: 2)`
	for _, field := range []string{"partsAdded", "partsChanged"} {
		s := f.open(t, field+where+` { n saves }`, nil)
		rows, want := 0, map[string]int{"partsAdded": 3, "partsChanged": 2}[field]
		for rows < want {
			event, data := readSSE(t, s.scanner)
			var out subResult
			if err := json.Unmarshal([]byte(data), &out); err != nil || event != "next" {
				t.Fatalf("%s: got %q: %s (%v)", field, event, data, err)
			}
			page, _ := out.Data[field].([]any)
			if len(page) == 0 || len(out.Errors) != len(page) {
				t.Fatalf("%s: want rows with an error each: %s", field, data)
			}
			for i, r := range page {
				doc := r.(map[string]any)
				if saves, ok := doc["saves"]; !ok || saves != nil || doc["n"] == nil || !reflect.DeepEqual(out.Errors[i].Extensions, hidden) {
					t.Fatalf("%s: %s", field, data)
				}
			}
			rows += len(page)
		}
		event, data := readSSE(t, s.scanner)
		var out subResult
		if err := json.Unmarshal([]byte(data), &out); err != nil || event != "next" || out.Data != nil || len(out.Errors) == 0 || !reflect.DeepEqual(out.Errors[0].Extensions, hidden) {
			t.Fatalf("%s: want the errors in the place of complete, got %q: %s (%v)", field, event, data, err)
		}
		s.ends()
	}
}

func (f *subFixture) transport(t *testing.T) {
	const query = `{ parts(namespace: "default", limit: 1) { id } }`
	sub := partsOf("transport", "")
	accept := func(v string) map[string]string { return map[string]string{"Accept": v} }

	for _, v := range []string{"", "*/*", "application/json", "application/*", "application/json, text/event-stream", "text/event-stream, */*;q=0.1", "application/json; charset=UTF-8"} {
		if status, res := f.answer(t, query, accept(v)); status != 200 || len(res.Errors) > 0 {
			t.Fatalf("query accepting %q: %d %+v", v, status, res)
		}
	}
	for _, v := range []string{"", "*/*", "text/*", "text/event-stream", "application/json, text/event-stream",
		"text/event-stream; charset=utf-8", `text/event-stream;charset="UTF-8";q=0.5`, "text/*;charset=utf-8",
		"text/event-stream;charset=iso-8859-1, */*;q=0.1", "text/event-stream;q=0, text/event-stream;charset=utf-8"} {
		s := f.open(t, sub, accept(v))
		s.next()
		s.close()
	}
	refused := func(q, v string, want int, code string) {
		t.Helper()
		status, res := f.answer(t, q, accept(v))
		if status != want || res.Data != nil || len(res.Errors) != 1 || res.Errors[0].Extensions["code"] != code {
			t.Fatalf("%s accepting %q: %d %+v", q, v, status, res)
		}
	}
	for _, v := range []string{"application/json", "text/html", "text/event-stream;q=0, */*",
		"text/event-stream; charset=iso-8859-1", "text/*;charset=iso-8859-1", "*/*;charset=utf-16",
		"text/event-stream;version=2", "text/event-stream;charset=utf-8;version=2",
		"text/event-stream, text/event-stream;charset=utf-8;q=0"} {
		refused("subscription { "+sub+" }", v, 406, loomgql.NotAcceptable)
	}
	for _, v := range []string{
		"text/event-stream",
		"text/event-stream, application/graphql-response+json",
		"text/event-stream, */*;q=0",
		"application/json;q=0, text/event-stream;q=0",
		"application/json;q=0, */*",
		"application/graphql-response+json",
		"application/json; charset=iso-8859-1",
		"text/html",
	} {
		refused(query, v, 406, loomgql.NotAcceptable)
	}
	refused(`subscription { a: `+sub+` b: `+sub+` }`, "text/event-stream", 400, loomgql.SubscriptionUnsupported)
}

func (f *subFixture) fields(t *testing.T) {
	s := f.open(t, `countdown(from: 2)`, nil)
	for _, want := range []any{nil, 2.0, 1.0} {
		if got := s.next(); got != want {
			t.Fatalf("got %v, want %v", got, want)
		}
	}
	s.completes()

	s = f.open(t, `countdown(from: 1, fail: true)`, nil)
	s.next()
	s.next()
	s.fails(map[string]any{"code": "PLAN_REQUIRED", "plan": "pro"})

	if msg := f.open(t, `crash`, nil).fails(nil); strings.Contains(msg, "secret") {
		t.Fatalf("a panic was sent out: %q", msg)
	}
	if msg := f.open(t, `restricted(namespace: "default")`, nil).fails(nil); strings.Contains(msg, "ran") {
		t.Fatalf("the role was not asked for: %q", msg)
	}

	resolve := func(context.Context, map[string]any) (any, error) { return nil, nil }
	subscribe := func(context.Context, map[string]any, func(any) error) error { return nil }
	for _, field := range []loomgql.Field{
		{On: "Subscription", Name: "x", Returns: "Long"},
		{On: "Subscription", Name: "x", Returns: "Long", Resolve: resolve, Subscribe: subscribe},
		{On: "Query", Name: "x", Returns: "Long", Resolve: resolve, Subscribe: subscribe},
	} {
		if _, err := loomgql.New(loomgql.Config{Services: []*loom.Client{f.cli}, Fields: []loomgql.Field{field}}); err == nil {
			t.Fatalf("field %s with Resolve %t and Subscribe %t was taken", field.On, field.Resolve != nil, field.Subscribe != nil)
		}
	}
}

func (f *subFixture) operations(t *testing.T) {
	id := uuid.New()
	const fields = `{ id verdict joined close { mode } groups { id heading settled children { id status attempt endedAt attempts { number status } } } }`
	args := fmt.Sprintf(`(namespace: "default", id: %q, operationId: %q) %s`, id, batchOperation, fields)
	if status, res := f.answer(t, `{ batchOperation`+args+` }`, nil); status != 200 || len(res.Errors) > 0 || res.Data["batchOperation"] != nil {
		t.Fatalf("an operation not started: %d %+v", status, res)
	}
	s := f.open(t, `batchOperationChanged`+args, nil)
	if got := s.next(); got != nil {
		t.Fatalf("an operation not started: %v, want null", got)
	}
	if err := f.cli.Dispatch(f.ctx, &openBatch{loom.CommandBase{AggregateID: id, Namespace: "default"}}); err != nil {
		t.Fatal(err)
	}
	child := func(view map[string]any) map[string]any {
		group := view["groups"].([]any)[0].(map[string]any)
		if view["id"] != batchOperation || group["heading"] != "Build" {
			t.Fatalf("view %v", view)
		}
		return group["children"].([]any)[0].(map[string]any)
	}
	view := s.next().(map[string]any)
	for child(view)["attempt"] != 1.0 {
		view = s.next().(map[string]any)
	}
	if view["joined"] != false || child(view)["endedAt"] != nil {
		t.Fatalf("running: %v", view)
	}
	ref := loom.ChildRef{Aggregate: "Batch", Namespace: "default", ID: id}
	if ok, err := f.cli.FinishOperationChild(f.ctx, ref, batchOperation, "compile", 1, loom.OperationFinish{Result: json.RawMessage(`{"passed":true}`)}); err != nil || !ok {
		t.Fatalf("finish: %t %v", ok, err)
	}
	for view["joined"] != true {
		view = s.next().(map[string]any)
	}
	if c := child(view); c["endedAt"] == nil || len(c["attempts"].([]any)) != 1 {
		t.Fatalf("joined: %v", view)
	}
	s.completes()
	_, res := f.answer(t, `{ batchOperation`+args+` }`, nil)
	if !reflect.DeepEqual(res.Data["batchOperation"], any(view)) {
		t.Fatalf("query %v, subscription %v", res.Data, view)
	}
}
