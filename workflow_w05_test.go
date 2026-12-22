package loom

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
	"testing"
)

func w05Stores(t *testing.T, test func(*testing.T, string)) {
	t.Helper()
	for _, store := range []string{"sqlite", "postgres"} {
		t.Run(store, func(t *testing.T) {
			if store == "postgres" && os.Getenv("LOOM_TEST_STORE") == "sqlite" {
				t.Skip("PostgreSQL case is reserved for the PostgreSQL suite")
			}
			test(t, store)
		})
	}
}

func w05Reaction(c *Client, react func(context.Context, *Event) ([]Command, error)) *ReactorDef {
	p := &ReactorDef{Name: "submitWork", From: FromOrigin, Events: []string{"Started"}, Effects: []string{"submit", "notify"}, React: react}
	c.reg.Processes = []*ReactorDef{p}
	return p
}

func w05Step(c *Client, p *ReactorDef) func(context.Context) (int, error) {
	c.leader.Store(true)
	step := c.processStep(p, p.Events, newRunnerPos("process:"+p.Name, nil))
	return func(ctx context.Context) (int, error) {
		head, err := c.maxLogSeq(ctx)
		if err != nil {
			return 0, err
		}
		c.fan.setHead(head) // A manual step reads from the durable log without starting the reader.
		return step(ctx)
	}
}

func w05Open(t *testing.T, c *Client, restart bool) *Client {
	t.Helper()
	if s, ok := c.db.(*sqliteStorage); restart && ok {
		if err := s.db.Close(); err != nil {
			t.Fatal(err)
		}
	}
	next, err := New(Config{DB: c.pool, SQLitePath: c.sqlitePath, Registry: c.reg, Generation: -1})
	if err != nil {
		t.Fatal(err)
	}
	if s, ok := next.db.(*sqliteStorage); ok {
		t.Cleanup(func() { s.db.Close() })
	}
	return next
}

func w05Record(t testing.TB, c *Client, key string) EffectRecord {
	t.Helper()
	rows, err := c.Effects(t.Context(), "", 0)
	if err != nil {
		t.Fatal(err)
	}
	for _, row := range rows {
		if row.Key == key {
			return row
		}
	}
	t.Fatalf("missing effect %q in %+v", key, rows)
	return EffectRecord{}
}

func w05Exec(t testing.TB, c *Client, query string, args ...any) {
	t.Helper()
	if _, err := c.db.Exec(t.Context(), query, args...); err != nil {
		t.Fatal(err)
	}
}

func TestWorkflowW05AcceptedReplyLost(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		c := workflowClient(t, store)
		c.reg = retentionTestRegistry(c.reg.Service)
		const key, tenant = "submit/job-7", "tenant-a"
		payload := json.RawMessage(`{ "operation": "job-7" }`)
		stepCtx, stop := context.WithCancel(t.Context())
		defer stop()

		provider := map[string]string{}
		var calls []string
		var receipt string
		var id uuid.UUID
		var seq int64
		p := w05Reaction(c, func(ctx context.Context, _ *Event) ([]Command, error) {
			out, err := OnceReconciled(ctx, key, payload, func(ctx context.Context, req EffectIntent) (string, error) {
				calls = append(calls, "submit")
				scope := fmt.Sprintf("process:submitWork/workflow:%d", seq)
				wantKey := fmt.Sprintf("%x", sha256.Sum256([]byte(fmt.Sprintf(
					`["workflow",%q,%q,"tenant-a","Workflow",%q]`, scope, key, id.String()))))
				var storedKey, raw string
				err := c.db.QueryRow(ctx, `SELECT provider_key, intent FROM loom_effects
					WHERE service=$1 AND scope=$2 AND key=$3 AND status='running'`, c.reg.Service, scope, key).Scan(&storedKey, &raw)
				var stored EffectIntent
				if err != nil || json.Unmarshal([]byte(raw), &stored) != nil || storedKey != wantKey || req.ProviderKey != storedKey ||
					stored.Namespace != tenant || stored.AggregateType != "Workflow" || stored.AggregateID != id ||
					string(stored.Payload) != `{"operation":"job-7"}` || string(req.Payload) != string(stored.Payload) {
					t.Fatalf("provider called before scoped intent committed: request=%+v stored=%+v provider key=%q err=%v", req, stored, storedKey, err)
				}
				provider[req.ProviderKey] = "job-7"
				stop()
				return "", errors.New("acceptance reply lost")
			}, func(_ context.Context, req EffectIntent) (string, EffectAcceptance, error) {
				calls = append(calls, "lookup")
				if job, found := provider[req.ProviderKey]; found && string(req.Payload) == `{"operation":"job-7"}` {
					return job, EffectAccepted, nil
				}
				return "", EffectUnknown, nil
			})
			receipt = out
			return nil, err
		})
		id, seq = startWorkflow(t, t.Context(), c, tenant, nowUTC())
		if _, err := w05Step(c, p)(stepCtx); !errors.Is(err, context.Canceled) {
			t.Fatalf("interrupted step: %v", err)
		}
		before := w05Record(t, c, key)
		if before.Status != "running" || before.InDoubtAt == nil || before.Attempts != 1 || !strings.Contains(before.Error, "reply lost") {
			t.Fatalf("lost reply was not stored as uncertain: %+v", before)
		}
		c = w05Open(t, c, true)
		if n, err := w05Step(c, p)(t.Context()); err != nil || n != 1 {
			t.Fatalf("resumed step: n=%d err=%v", n, err)
		}
		after := w05Record(t, c, key)
		if !slices.Equal(calls, []string{"submit", "lookup"}) || receipt != "job-7" || after.Status != "done" ||
			after.ProviderKey != before.ProviderKey || after.Attempts != 1 || after.InDoubtAt != nil || string(after.Result) != `"job-7"` {
			t.Fatalf("after restart: calls=%v receipt=%q journal=%+v", calls, receipt, after)
		}
	})
}

func TestWorkflowW05KnownNonExecution(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		for _, throughLookup := range []bool{false, true} {
			name := "submit rejection"
			if throughLookup {
				name = "lookup confirms absence"
			}
			t.Run(name, func(t *testing.T) {
				c := workflowClient(t, store)
				c.reg = retentionTestRegistry(c.reg.Service)
				var calls []string
				var providerKey string
				p := w05Reaction(c, func(ctx context.Context, _ *Event) ([]Command, error) {
					_, err := OnceReconciled(ctx, "submit", nil, func(_ context.Context, req EffectIntent) (string, error) {
						calls = append(calls, "submit")
						if providerKey == "" {
							providerKey = req.ProviderKey
							if throughLookup {
								return "", errors.New("reply lost")
							}
							return "", EffectNotExecuted(errors.New("declined before acceptance"))
						}
						if req.ProviderKey != providerKey {
							t.Fatalf("retry got a new provider key: %s", req.ProviderKey)
						}
						return "job-9", nil
					}, func(_ context.Context, req EffectIntent) (string, EffectAcceptance, error) {
						calls = append(calls, "lookup")
						if req.ProviderKey != providerKey {
							t.Fatalf("lookup got a new provider key: %s", req.ProviderKey)
						}
						return "", EffectAbsent, nil
					})
					return nil, err
				})
				startWorkflow(t, t.Context(), c, "tenant-a", nowUTC())
				if n, err := w05Step(c, p)(t.Context()); err != nil || n != 1 {
					t.Fatalf("reaction: n=%d err=%v", n, err)
				}
				want := []string{"submit", "submit"}
				if throughLookup {
					want = []string{"submit", "lookup", "submit"}
				}
				record := w05Record(t, c, "submit")
				if !slices.Equal(calls, want) || record.Status != "done" || record.Attempts != 2 || string(record.Result) != `"job-9"` {
					t.Fatalf("calls=%v want=%v record=%+v", calls, want, record)
				}
			})
		}
	})
}

func TestWorkflowW05UnknownAcceptance(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		for _, lookupErr := range []error{nil, errors.New("lookup unavailable")} {
			name := "unknown"
			if lookupErr != nil {
				name = "lookup error"
			}
			t.Run(name, func(t *testing.T) {
				c := workflowClient(t, store)
				c.reg = retentionTestRegistry(c.reg.Service)
				submits, lookups, notifications := 0, 0, 0
				hook := func(_ context.Context, row EffectRecord) {
					notifications++
					if row.ProviderKey == "" || row.InDoubtAt == nil || row.Key != "submit" {
						t.Errorf("in-doubt notification: %+v", row)
					}
				}
				c.onEffectInDoubt = hook
				p := w05Reaction(c, func(ctx context.Context, _ *Event) ([]Command, error) {
					_, err := OnceReconciled(ctx, "submit", nil, func(context.Context, EffectIntent) (string, error) {
						submits++
						return "", errors.New("submission timed out")
					}, func(context.Context, EffectIntent) (string, EffectAcceptance, error) {
						lookups++
						if lookupErr != nil {
							// Even a nominally negative answer with an error is uncertain.
							return "", EffectAbsent, lookupErr
						}
						return "", EffectUnknown, nil
					})
					return nil, err
				})
				startWorkflow(t, t.Context(), c, "tenant-a", nowUTC())
				if n, err := w05Step(c, p)(t.Context()); err != nil || n != 1 {
					t.Fatalf("reaction: n=%d err=%v", n, err)
				}
				record := w05Record(t, c, "submit")
				letters, err := c.DeadLetters(t.Context(), 0)
				if err != nil || len(letters) != 1 || !strings.Contains(letters[0].Error, "in doubt") ||
					submits != 1 || lookups != 1 || record.Status != "running" || record.Attempts != 1 || record.InDoubtAt == nil {
					t.Fatalf("uncertain operation: submits=%d lookups=%d journal=%+v dead letters=%+v err=%v", submits, lookups, record, letters, err)
				}
				res := httptest.NewRecorder()
				c.HTTPHandler().ServeHTTP(res, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/effects?status=running", nil))
				var body struct{ Items []EffectRecord }
				if err := json.Unmarshal(res.Body.Bytes(), &body); res.Code != http.StatusOK || err != nil ||
					len(body.Items) != 1 || body.Items[0].ProviderKey != record.ProviderKey || body.Items[0].InDoubtAt == nil {
					t.Fatalf("effect API did not surface uncertainty: status=%d body=%s err=%v", res.Code, res.Body, err)
				}
				if err := c.notifyInDoubt(t.Context()); err != nil {
					t.Fatal(err)
				}
				c = w05Open(t, c, true)
				c.onEffectInDoubt = hook
				err = c.RedriveDeadLetter(t.Context(), letters[0].ID)
				var doubt *EffectInDoubtError
				if !errors.As(err, &doubt) || submits != 1 || lookups != 2 {
					t.Fatalf("redrive of uncertain effect: submits=%d lookups=%d err=%v", submits, lookups, err)
				}
				if err := c.notifyInDoubt(t.Context()); err != nil || notifications != 1 {
					t.Fatalf("doubt notification repeated after restart: calls=%d err=%v", notifications, err)
				}
				if id, err := c.ResolveEffectRedrive(t.Context(), record.Scope, record.Key, json.RawMessage(`"receipt-from-operator"`)); err != nil || id != letters[0].ID {
					t.Fatalf("resolve and redrive: id=%d err=%v", id, err)
				}
				settled := w05Record(t, c, "submit")
				if settled.Status != "done" || settled.InDoubtAt != nil || string(settled.Result) != `"receipt-from-operator"` ||
					settled.ProviderKey != record.ProviderKey || submits != 1 || lookups != 2 {
					t.Fatalf("operator settlement: %+v, submits=%d lookups=%d", settled, submits, lookups)
				}
			})
		}
	})
}

func TestWorkflowW05NotificationRetry(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		c := workflowClient(t, store)
		c.reg = retentionTestRegistry(c.reg.Service)
		submits, notices, lookups := 0, 0, 0
		work := w05Reaction(c, func(ctx context.Context, _ *Event) ([]Command, error) {
			_, err := OnceReconciled(ctx, "submit", nil, func(context.Context, EffectIntent) (string, error) {
				submits++
				return "job-10", nil
			}, func(context.Context, EffectIntent) (string, EffectAcceptance, error) {
				lookups++
				return "", EffectUnknown, nil
			})
			return nil, err
		})
		notification := &ReactorDef{Name: "sendNotice", From: FromOrigin, Events: work.Events, Effects: []string{"notify"},
			React: func(ctx context.Context, _ *Event) ([]Command, error) {
				return nil, Do(ctx, "notify", func(context.Context) error {
					notices++
					if notices <= processRetries {
						return errors.New("notification rejected before sending")
					}
					return nil
				})
			},
		}
		c.reg.Processes = append(c.reg.Processes, notification)
		_, seq := startWorkflow(t, t.Context(), c, "tenant-a", nowUTC())
		for _, p := range []*ReactorDef{work, notification} {
			if n, err := w05Step(c, p)(t.Context()); err != nil || n != 1 {
				t.Fatalf("%s: n=%d err=%v", p.Name, n, err)
			}
		}
		letters, err := c.DeadLetters(t.Context(), 0)
		if err != nil || len(letters) != 1 || letters[0].Runner != "process:sendNotice" {
			t.Fatalf("notification did not park independently: %+v %v", letters, err)
		}
		workBefore := w05Record(t, c, "submit")
		noticeBefore := w05Record(t, c, "notify")
		if workBefore.Status != "done" || noticeBefore.Status != "failed" || noticeBefore.Attempts != processRetries {
			t.Fatalf("before redrive: work=%+v notice=%+v", workBefore, noticeBefore)
		}
		c = w05Open(t, c, true)
		if err := c.RedriveDeadLetter(t.Context(), letters[0].ID); err != nil {
			t.Fatal(err)
		}
		notice := w05Record(t, c, "notify")
		workSeq, err := c.readCheckpoint(t.Context(), "process:"+work.Name)
		if err != nil || workSeq != seq || submits != 1 || lookups != 0 || notices != processRetries+1 ||
			notice.Status != "done" || notice.Attempts != processRetries+1 {
			t.Fatalf("after notification redrive: checkpoint=%d err=%v submits=%d lookups=%d notices=%d journal=%+v",
				workSeq, err, submits, lookups, notices, notice)
		}
	})
}

func TestWorkflowW05ConcurrentRecoveryFencesLateSubmitter(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		c := workflowClient(t, store)
		other := w05Open(t, c, false)
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		entered := make(chan string, 1)
		release := make(chan struct{})
		defer close(release)
		firstDone := make(chan error, 1)
		p := w05Reaction(c, nil)
		evt := &Event{Service: c.reg.Service, GlobalSeq: 1, Namespace: "tenant-a", AggregateType: "Workflow", AggregateID: uuid.New()}
		first := withEffectScope(ctx, c, p, evt)
		second := withEffectScope(ctx, other, p, evt)
		go func() {
			_, err := OnceReconciled(first, "submit", nil, func(_ context.Context, req EffectIntent) (string, error) {
				entered <- req.ProviderKey
				select {
				case <-release:
				case <-ctx.Done():
				}
				return "late-receipt", nil
			}, func(context.Context, EffectIntent) (string, EffectAcceptance, error) {
				return "", EffectUnknown, errors.New("unexpected lookup")
			})
			firstDone <- err
		}()
		var key string
		select {
		case key = <-entered:
		case err := <-firstDone:
			t.Fatalf("first claim did not enter submit: %v", err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		submits, lookups := 0, 0
		run := func() (string, error) {
			return OnceReconciled(second, "submit", nil, func(_ context.Context, req EffectIntent) (string, error) {
				submits++
				return "", errors.New("reconciliation should replay")
			}, func(_ context.Context, req EffectIntent) (string, EffectAcceptance, error) {
				lookups++
				if req.ProviderKey != key {
					t.Fatalf("lookup changed provider key: %q", req.ProviderKey)
				}
				return "authoritative-receipt", EffectAccepted, nil
			})
		}
		if _, err := run(); !errors.Is(err, ErrEffectInProgress) || submits != 0 || lookups != 0 {
			t.Fatalf("live claim was not exclusive: err=%v submits=%d lookups=%d", err, submits, lookups)
		}
		row := w05Record(t, c, "submit")
		if err := other.ResolveEffect(ctx, row.Scope, row.Key, nil); err == nil {
			t.Fatal("operator settlement interrupted a live submitter")
		}
		// Advance the durable claim past its deadline without waiting for wall time.
		w05Exec(t, c, `UPDATE loom_effects SET submit_until=now() - interval '1 second' WHERE service=$1 AND scope=$2 AND key=$3`,
			c.reg.Service, row.Scope, row.Key)
		if out, err := run(); err != nil || out != "authoritative-receipt" || submits != 0 || lookups != 1 {
			t.Fatalf("recovery: receipt=%q err=%v submits=%d lookups=%d", out, err, submits, lookups)
		}
		cancel()
		if err := <-firstDone; !errors.Is(err, ErrEffectInProgress) {
			t.Fatalf("late submitter was not fenced: %v", err)
		}
		if settled := w05Record(t, c, "submit"); settled.Attempts != 1 || string(settled.Result) != `"authoritative-receipt"` {
			t.Fatalf("late submit overwrote receipt: %+v", settled)
		}
	})
}

func TestWorkflowW05ConcurrentRetryClaims(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		c := workflowClient(t, store)
		other := w05Open(t, c, false)
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		p := w05Reaction(c, nil)
		evt := &Event{Service: c.reg.Service, GlobalSeq: 1, Namespace: "tenant-a", AggregateType: "Workflow", AggregateID: uuid.New()}
		scope := withEffectScope(ctx, c, p, evt)
		otherScope := withEffectScope(ctx, other, p, evt)
		var key string
		_, err := OnceReconciled(scope, "submit", nil, func(_ context.Context, req EffectIntent) (string, error) {
			key = req.ProviderKey
			return "", errors.New("reply lost")
		}, func(context.Context, EffectIntent) (string, EffectAcceptance, error) {
			t.Fatal("initial attempt performed a lookup")
			return "", EffectUnknown, nil
		})
		var doubt *EffectInDoubtError
		if !errors.As(err, &doubt) {
			t.Fatalf("initial submission: %v", err)
		}
		lookupStarted := make(chan struct{})
		canFinishLookup := make(chan struct{})
		stale := make(chan error, 1)
		go func() {
			_, err := OnceReconciled(otherScope, "submit", nil, func(context.Context, EffectIntent) (string, error) {
				t.Error("second lookup claimed the same retry")
				return "duplicate", nil
			}, func(_ context.Context, req EffectIntent) (string, EffectAcceptance, error) {
				if req.ProviderKey != key {
					t.Error("second lookup changed provider key")
				}
				close(lookupStarted)
				select {
				case <-canFinishLookup:
					return "", EffectAbsent, nil
				case <-ctx.Done():
					return "", EffectUnknown, ctx.Err()
				}
			})
			stale <- err
		}()
		select {
		case <-lookupStarted:
		case err := <-stale:
			t.Fatalf("competing lookup did not start: %v", err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		out, err := OnceReconciled(scope, "submit", nil, func(_ context.Context, req EffectIntent) (string, error) {
			close(canFinishLookup)
			select {
			case err := <-stale:
				if !errors.Is(err, ErrEffectInProgress) {
					t.Fatalf("stale lookup was not fenced: %v", err)
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			if req.ProviderKey != key {
				t.Fatalf("claimed retry changed provider key: %q", req.ProviderKey)
			}
			return "accepted", nil
		}, func(context.Context, EffectIntent) (string, EffectAcceptance, error) {
			return "", EffectAbsent, nil
		})
		row := w05Record(t, c, "submit")
		if err != nil || out != "accepted" || row.Attempts != 2 || row.Status != "done" {
			t.Fatalf("receipt=%q err=%v journal=%+v", out, err, row)
		}
	})
}

type w05JournalFault struct {
	Storage
	statement string
	committed bool
	fired     bool
}

func (s *w05JournalFault) Exec(ctx context.Context, q string, args ...any) (CommandTag, error) {
	if s.fired || !strings.Contains(q, s.statement) {
		return s.Storage.Exec(ctx, q, args...)
	}
	s.fired = true
	if s.committed {
		if _, err := s.Storage.Exec(ctx, q, args...); err != nil {
			return nil, err
		}
	}
	return nil, errors.New("interrupted journal write")
}

func TestWorkflowW05JournalFailuresAcrossRestart(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		for _, tc := range []struct {
			name, statement             string
			committed, expires          bool
			beforeSubmits, afterLookups int
		}{
			{"claim failed", "INSERT INTO loom_effects", false, false, 0, 0},
			{"claim ack lost", "INSERT INTO loom_effects", true, true, 0, 1},
			{"receipt write failed", "SET status=$5, result=$6", false, true, 1, 1},
			{"receipt ack lost", "SET status=$5, result=$6", true, false, 1, 0},
		} {
			t.Run(tc.name, func(t *testing.T) {
				c := workflowClient(t, store)
				submits, lookups := 0, 0
				remote := map[string]string{}
				p := w05Reaction(c, func(ctx context.Context, _ *Event) ([]Command, error) {
					_, err := OnceReconciled(ctx, "submit", nil, func(_ context.Context, req EffectIntent) (string, error) {
						submits++
						remote[req.ProviderKey] = "receipt"
						return "receipt", nil
					}, func(_ context.Context, req EffectIntent) (string, EffectAcceptance, error) {
						lookups++
						if receipt, ok := remote[req.ProviderKey]; ok {
							return receipt, EffectAccepted, nil
						}
						return "", EffectAbsent, nil
					})
					return nil, err
				})
				evt := &Event{Service: c.reg.Service, GlobalSeq: 1, Namespace: "tenant-a", AggregateType: "Workflow", AggregateID: uuid.New()}
				fault := &w05JournalFault{Storage: c.db, statement: tc.statement, committed: tc.committed}
				c.db = fault
				err := c.react(t.Context(), p, evt)
				c.db = fault.Storage
				if err == nil || !strings.Contains(err.Error(), "interrupted journal write") || !fault.fired || submits != tc.beforeSubmits || lookups != 0 {
					t.Fatalf("journal failure: injected=%t submits=%d lookups=%d err=%v", fault.fired, submits, lookups, err)
				}
				c = w05Open(t, c, true)
				if tc.expires {
					w05Exec(t, c, `UPDATE loom_effects SET submit_until=now() - interval '1 second' WHERE service=$1`, c.reg.Service)
				}
				if err := c.react(t.Context(), p, evt); err != nil {
					t.Fatal(err)
				}
				row := w05Record(t, c, "submit")
				if submits != 1 || lookups != tc.afterLookups || row.Status != "done" || string(row.Result) != `"receipt"` {
					t.Fatalf("after restart: submits=%d lookups=%d journal=%+v", submits, lookups, row)
				}
			})
		}
	})
}

func TestWorkflowW05LegacyMigrationAndIntentMismatch(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		c := workflowClient(t, store)
		p := w05Reaction(c, nil)
		evt := &Event{Service: c.reg.Service, GlobalSeq: 1, Namespace: "tenant-a", AggregateType: "Workflow", AggregateID: uuid.New()}
		scope := withEffectScope(t.Context(), c, p, evt)
		if _, err := Once(scope, "submit/legacy", func(context.Context) (string, error) { return "stored", nil }); err != nil {
			t.Fatal(err)
		}
		// Reconstruct the three pre-W05 column omissions with existing data.
		w05Exec(t, c, `ALTER TABLE loom_effects DROP COLUMN provider_key`)
		w05Exec(t, c, `ALTER TABLE loom_effects DROP COLUMN intent`)
		w05Exec(t, c, `ALTER TABLE loom_effects DROP COLUMN submit_until`)
		plan, err := c.MigrationPlan(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		for _, name := range []string{"provider_key", "intent", "submit_until"} {
			if !slices.ContainsFunc(plan.Changes, func(change MigrationChange) bool {
				return change.Object == "loom_effects."+name && change.Action == "add_column"
			}) {
				t.Fatalf("migration plan omitted %s: %+v", name, plan)
			}
		}
		for range 2 {
			if err := c.Migrate(t.Context()); err != nil {
				t.Fatal(err)
			}
		}
		if plan, err := c.MigrationPlan(t.Context()); err != nil || plan.Status != "current" {
			t.Fatalf("migrated effects schema: %+v err=%v", plan, err)
		}
		neverSubmit := func(context.Context, EffectIntent) (string, error) {
			t.Fatal("legacy replay or intent mismatch reached submit")
			return "", nil
		}
		neverLookup := func(context.Context, EffectIntent) (string, EffectAcceptance, error) {
			t.Fatal("legacy replay or intent mismatch reached lookup")
			return "", EffectUnknown, nil
		}
		if out, err := OnceReconciled(scope, "submit/legacy", nil, neverSubmit, neverLookup); err != nil || out != "stored" {
			t.Fatalf("legacy replay: receipt=%q err=%v", out, err)
		}
		payload := json.RawMessage(`{"revision":1}`)
		if _, err := OnceReconciled(scope, "submit/current", payload,
			func(context.Context, EffectIntent) (string, error) { return "", errors.New("reply lost") }, neverLookup); err == nil {
			t.Fatal("submit did not report uncertainty")
		}
		had := w05Record(t, c, "submit/current")
		for _, input := range []json.RawMessage{json.RawMessage(`{"revision":2}`), json.RawMessage(`invalid`)} {
			if _, err := OnceReconciled(scope, "submit/current", input, neverSubmit, neverLookup); err == nil {
				t.Fatalf("accepted a changed or invalid intent: %s", input)
			}
		}
		for _, target := range []struct {
			ns string
			id uuid.UUID
		}{{"tenant-b", evt.AggregateID}, {evt.Namespace, uuid.New()}} {
			mismatched := *evt
			mismatched.Namespace, mismatched.AggregateID = target.ns, target.id
			other := withEffectScope(t.Context(), c, p, &mismatched)
			if _, err := OnceReconciled(other, "submit/current", payload, neverSubmit, neverLookup); err == nil {
				t.Fatalf("reused the intent for a different target: %+v", target)
			}
		}
		p.IdempotentEffects = []string{"submit"}
		if _, err := Once(scope, "submit/current", func(context.Context) (string, error) {
			t.Fatal("legacy Once retried a reconciled effect")
			return "", nil
		}); err == nil {
			t.Fatal("legacy Once accepted an unsettled reconciled record")
		}
		kept := w05Record(t, c, "submit/current")
		if kept.ProviderKey != had.ProviderKey || kept.Status != "running" || kept.InDoubtAt == nil || kept.Attempts != 1 {
			t.Fatalf("journal changed after invalid retries: %+v", kept)
		}
	})
}

func BenchmarkWorkflowW05Journal(b *testing.B) {
	for _, mode := range []string{"submit", "replay"} {
		b.Run(mode+"/sqlite", func(b *testing.B) {
			c := workflowClient(b, "sqlite")
			p := w05Reaction(c, nil)
			evt := &Event{Service: c.reg.Service, GlobalSeq: 1, Namespace: "tenant-a", AggregateType: "Workflow", AggregateID: uuid.New()}
			ctx := withEffectScope(b.Context(), c, p, evt)
			payload := json.RawMessage(`{"operation":"job-7"}`)
			submits := 0
			submit := func(context.Context, EffectIntent) (string, error) {
				submits++
				return "job-7", nil
			}
			lookup := func(context.Context, EffectIntent) (string, EffectAcceptance, error) {
				b.Fatal("unexpected provider lookup")
				return "", EffectUnknown, nil
			}
			if mode == "replay" {
				if _, err := OnceReconciled(ctx, "submit", payload, submit, lookup); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportAllocs()
			for i := 0; b.Loop(); i++ {
				key := "submit"
				if mode == "submit" {
					key = fmt.Sprintf("submit/%d", i)
				}
				if out, err := OnceReconciled(ctx, key, payload, submit, lookup); err != nil || out != "job-7" {
					b.Fatalf("receipt=%q err=%v", out, err)
				}
			}
			want := b.N
			if mode == "replay" {
				want = 1
			}
			if submits != want {
				b.Fatalf("submissions=%d want=%d", submits, want)
			}
		})
	}
}
