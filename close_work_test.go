package loom

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"regexp"
	"runtime"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-apis/loom/internal/e2e"
	"github.com/go-apis/loom/mesh"
	"github.com/google/uuid"
)

// A redrive that the application asked for is work of the client: Close waits
// for it, and whatever it does outside is on record before the store closes.
func TestCloseWaitsForARedrive(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		redrive := func(ctx context.Context, c *Client, id int64) error { return c.RedriveDeadLetter(ctx, id) }
		for name, test := range map[string]struct {
			timer   bool // the letter is of a timer, not of a process
			inCall  bool // Close comes during the outside call, not before it
			version int  // of the process
			redrive func(context.Context, *Client, int64) error
		}{
			"before its outside call": {redrive: redrive},
			"during its outside call": {redrive: redrive, inCall: true},
			"at another version": {version: 2, redrive: func(ctx context.Context, c *Client, id int64) error {
				_, err := c.RedriveDeadLetterAs(operator(ctx, "ana"), id, WorkflowRedrive{To: 2, Reason: "fixed"})
				return err
			}},
			"after its effect is resolved": {redrive: func(ctx context.Context, c *Client, id int64) error {
				var scope string
				if err := c.db.QueryRow(ctx, `SELECT scope FROM loom_effects WHERE key='pay/first'`).Scan(&scope); err != nil {
					return err
				}
				got, err := c.ResolveEffectRedrive(ctx, scope, "pay/first", nil)
				if err == nil && got != id {
					err = fmt.Errorf("it redrove letter %d, want %d", got, id)
				}
				return err
			}},
			"of a timer": {redrive: redrive, timer: true},
		} {
			t.Run(name, func(t *testing.T) {
				var calls atomic.Int32
				g := newCloseGate(t)
				react := func(ctx context.Context, _ *Event) ([]Command, error) {
					if !test.inCall {
						g.wait()
					}
					err := Do(ctx, "pay", func(context.Context) error {
						if test.inCall {
							g.wait()
						}
						calls.Add(1)
						return nil
					})
					return []Command{noteLease()}, err
				}
				cfg := closeConfig(store.Another(t))
				var redriving atomic.Bool
				if test.timer {
					cfg.Registry.Aggregates[0].Commands[0].Handle = func(context.Context, AggregateState, Command) ([]any, error) {
						if redriving.Load() {
							g.wait()
						}
						return []any{&intentEvent{}}, nil
					}
				} else {
					cfg.Registry.Processes = []*ReactorDef{{Name: "react", Events: []string{"LeaseNoted"}, Effects: []string{"pay"}, React: react, Version: test.version}}
				}
				c := openCloseTest(t, cfg)
				var id int64
				if test.timer {
					raw, err := json.Marshal(noteLease())
					if err == nil {
						err = c.parkTimer(t.Context(), c.db, "tick", "NoteLease", 1, raw, time.Now(), errors.New("down"))
					}
					if err != nil {
						t.Fatal(err)
					}
					id = int64(countResource(t, c, `SELECT max(id) FROM loom_dead_letters`))
				} else {
					evt := closeEvent(t, c)
					id = parkOne(t, c, evt, errors.New("down"))
					if test.version == 0 { // of a version, one in doubt would keep the letter from moving
						if _, _, err := c.claimEffect(t.Context(), cfg.Registry.Processes[0], fmt.Sprintf("process:react/Lease:%d", evt.GlobalSeq), "pay/first"); err != nil {
							t.Fatal(err)
						}
					}
				}
				before := closeEvents(t, cfg)

				redriving.Store(true)
				redriven, over := make(chan error, 1), make(chan struct{})
				go func() { defer close(over); redriven <- test.redrive(context.Background(), c, id) }()
				defer func() { g.release(); <-over }() // before the store of a failed test goes
				g.reached(t, "the redrive")
				if running := closeRunning(t, c); !slices.Contains(running, "redrive") {
					t.Fatalf("Close waits for %v, want the redrive", running)
				}
				// While it is under way, another is refused and takes no claim.
				if err := c.RedriveDeadLetter(t.Context(), id); !errors.Is(err, ErrClosed) {
					t.Errorf("a redrive while closing: %v", err)
				}
				closed := make(chan error, 1)
				go func() {
					err := c.Close(context.Background())
					if !g.left.Load() {
						err = errors.Join(err, errors.New("Close returned before the redrive had ended"))
					}
					closed <- err
				}()
				g.release()
				if err := <-redriven; err != nil {
					t.Errorf("the redrive failed: %v", err)
				}
				if err := <-closed; err != nil {
					t.Fatal(err)
				}

				// All of it is on record.
				next := openResourceTest(t, cfg)
				if left := openLetters(t, next); len(left) != 0 {
					t.Errorf("letters %v are left", left)
				}
				if n := closeEvents(t, cfg); n != before+1 {
					t.Errorf("%d events, want %d", n, before+1)
				}
				if !test.timer {
					if n := calls.Load(); n != 1 {
						t.Errorf("%d outside calls, want 1", n)
					}
					if n := countResource(t, next, `SELECT count(*) FROM loom_effects WHERE key='pay' AND status='done'`); n != 1 {
						t.Errorf("the result of the outside call is not recorded")
					}
				}
				if err := next.Close(t.Context()); err != nil {
					t.Error(err)
				}
			})
		}

		// One that begins after Close makes no outside call and claims nothing.
		t.Run("after Close", func(t *testing.T) {
			var calls atomic.Int32
			own := store.Another(t)
			open := func() *Client {
				return dismissTest(t, own, func(ctx context.Context, _ *Event) ([]Command, error) {
					return nil, Do(ctx, "pay", func(context.Context) error { calls.Add(1); return nil })
				}, nil)
			}
			c := open()
			id := parkOne(t, c, closeEvent(t, c), errors.New("down"))
			if err := c.Close(t.Context()); err != nil {
				t.Fatal(err)
			}
			if err := c.RedriveDeadLetter(t.Context(), id); !errors.Is(err, ErrClosed) {
				t.Errorf("a redrive after Close: %v", err)
			}
			if n := calls.Load(); n != 0 {
				t.Errorf("%d outside calls after Close", n)
			}
			// So the next client has the letter at once, not after a lease.
			if err := open().RedriveDeadLetter(t.Context(), id); err != nil || calls.Load() != 1 {
				t.Errorf("the next client's redrive: %v, %d outside calls", err, calls.Load())
			}
		})
	})
}

// closeEvent dispatches a command and answers its event, as a runner reads it.
func closeEvent(t *testing.T, c *Client) *Event {
	t.Helper()
	if err := c.Dispatch(t.Context(), noteLease()); err != nil {
		t.Fatal(err)
	}
	evts, err := c.readLog(t.Context(), c.db, 0, 1)
	if err != nil || len(evts) != 1 {
		t.Fatalf("%d events: %v", len(evts), err)
	}
	evt, err := c.decodeEvent(t.Context(), evts[0])
	if err != nil {
		t.Fatal(err)
	}
	return evt
}

// closeWrites has every exported call that writes: into the store, the blob
// store, an archive, or a file of the client's. docs/notes/shutdown.md lists
// the same ones.
var closeWrites = func() map[string]func(context.Context, *Client) error {
	id := uuid.MustParse("5d1c5a4e-93a4-4a5e-8f0a-6d3b0a5c1e01")
	ref := ChildRef{Aggregate: "Lease", Namespace: "ns", ID: id}
	owner := ResourceOwner{Aggregate: "Lease", Namespace: "ns", InstanceID: id, Resource: "pod"}
	auth := func(c *Client) ResourceAuthority { return resourceTestAuthority(c, id) }
	note := func() Command {
		return &intentCommand{CommandBase: CommandBase{Namespace: "ns", AggregateID: id}}
	}
	reaction := func(ctx context.Context, c *Client) context.Context {
		return withEffectScope(ctx, c, c.reg.Processes[0], &Event{Service: "Lease", Namespace: "ns", AggregateType: "Lease", AggregateID: id, GlobalSeq: 1})
	}
	called := func() error { return errors.New("an outside call was made") }
	return map[string]func(context.Context, *Client) error{
		"Dispatch": func(ctx context.Context, c *Client) error { return c.Dispatch(ctx, note()) },
		"DispatchResults": func(ctx context.Context, c *Client) error {
			_, err := c.DispatchResults(ctx, note())
			return err
		},
		"Begin": func(ctx context.Context, c *Client) error {
			tx, err := c.Begin(ctx)
			if err != nil {
				return err
			}
			defer tx.Rollback(ctx)
			if err := tx.Dispatch(ctx, note()); err != nil {
				return err
			}
			return tx.Commit(ctx)
		},
		"Schedule": func(ctx context.Context, c *Client) error { return c.Schedule(ctx, After(note(), time.Hour)) },
		"EnqueueBatch": func(ctx context.Context, c *Client) error {
			_, err := c.EnqueueBatch(ctx, "ns", []Command{note()})
			return err
		},
		"Plan":    func(ctx context.Context, c *Client) error { _, err := c.Plan(ctx, note(), time.Hour); return err },
		"RunPlan": func(ctx context.Context, c *Client) error { return c.RunPlan(ctx, "ns", id) },

		"RedriveDeadLetter": func(ctx context.Context, c *Client) error { return c.RedriveDeadLetter(ctx, 1) },
		"RedriveDeadLetterAs": func(ctx context.Context, c *Client) error {
			_, err := c.RedriveDeadLetterAs(ctx, 1, WorkflowRedrive{To: 1, Reason: "fixed"})
			return err
		},
		"DismissDeadLetter": func(ctx context.Context, c *Client) error {
			_, err := c.DismissDeadLetter(ctx, 1, "done by hand")
			return err
		},
		"ReplayProcess": func(ctx context.Context, c *Client) error {
			_, err := c.ReplayProcess(ctx, "react", ReplayOptions{})
			return err
		},
		"ResolveEffect": func(ctx context.Context, c *Client) error {
			return c.ResolveEffect(ctx, "process:react/Lease:1", "pay", nil)
		},
		"ResolveEffectRedrive": func(ctx context.Context, c *Client) error {
			_, err := c.ResolveEffectRedrive(ctx, "process:react/Lease:1", "pay", nil)
			return err
		},
		"Once": func(ctx context.Context, c *Client) error {
			_, err := Once(reaction(ctx, c), "pay", func(context.Context) (int, error) { return 0, called() })
			return err
		},
		"Do": func(ctx context.Context, c *Client) error {
			return Do(reaction(ctx, c), "pay", func(context.Context) error { return called() })
		},
		"OnceReconciled": func(ctx context.Context, c *Client) error {
			_, err := OnceReconciled(reaction(ctx, c), "pay", json.RawMessage(`{}`),
				func(context.Context, EffectIntent) (int, error) { return 0, called() },
				func(context.Context, EffectIntent) (int, EffectAcceptance, error) { return 0, EffectAbsent, called() })
			return err
		},

		"Wait": func(ctx context.Context, c *Client) error {
			return c.Wait(ctx, "Lease", "ns", id, Wait{Name: "paid", Owner: "ana", Deadline: time.Now().Add(time.Hour)})
		},
		"EndWait":  func(ctx context.Context, c *Client) error { return c.EndWait(ctx, "Lease", "ns", id, "paid") },
		"WakeLoop": func(ctx context.Context, c *Client) error { return c.WakeLoop(ctx, "Lease", "ns", id) },
		"DeliverWorkflowMessage": func(ctx context.Context, c *Client) error {
			_, err := c.DeliverWorkflowMessage(ctx, "Lease", "ns", id, WorkflowDelivery{Source: "mail", DeliveryID: "1", Payload: json.RawMessage(`{}`)})
			return err
		},
		"AskApproval": func(ctx context.Context, c *Client) error {
			return c.AskApproval(ctx, "Lease", "ns", id, Approval{Name: "pay", What: "the bill", Role: "boss", Deadline: time.Now().Add(time.Hour), AtDeadline: AtDeadlineExpire})
		},
		"AnswerApproval": func(ctx context.Context, c *Client) error {
			_, err := c.AnswerApproval(ctx, "Lease", "ns", id, "pay", ApprovalAnswer{})
			return err
		},
		"AnswerApprovalWith": func(ctx context.Context, c *Client) error {
			_, err := c.AnswerApprovalWith(ctx, "Lease", "ns", id, "pay", ApprovalAnswer{}, note())
			return err
		},
		"WithdrawApproval": func(ctx context.Context, c *Client) error {
			_, err := c.WithdrawApproval(ctx, "Lease", "ns", id, "pay", "not needed")
			return err
		},
		"AdoptLoop": func(ctx context.Context, c *Client) error { _, err := c.AdoptLoop(ctx, "Lease"); return err },
		"ObserveAgent": func(ctx context.Context, c *Client) error {
			_, err := c.ObserveAgent(ctx, "Lease", "ns", id, "writer", AgentObservation{Kind: AgentStarted, Attempt: 1, JobID: "job"})
			return err
		},
		"MigrateWorkflow": func(ctx context.Context, c *Client) error {
			_, err := c.MigrateWorkflow(ctx, ref, WorkflowMigrationRequest{To: 2, Reason: "fixed"})
			return err
		},
		"MigrateOperation": func(ctx context.Context, c *Client) error {
			_, err := c.MigrateOperation(ctx, ref, "op", OperationMigrationRequest{From: "a", To: "b", Reason: "fixed", ExpectedVersion: 1})
			return err
		},
		"FinishOperationChild": func(ctx context.Context, c *Client) error {
			_, err := c.FinishOperationChild(ctx, ref, "op", "child", 1, OperationFinish{Result: json.RawMessage(`{}`)})
			return err
		},
		"FinishOperationChildWithEvidence": func(ctx context.Context, c *Client) error {
			_, err := c.FinishOperationChildWithEvidence(ctx, ref, "op", "child", 1, OperationFinish{Result: json.RawMessage(`{}`)}, []string{"log"})
			return err
		},
		"InterveneOperationChild": func(ctx context.Context, c *Client) error {
			_, err := c.InterveneOperationChild(ctx, ref, "op", "child", OperationIntervention{Action: OperationPauseChild, Actor: "ana", Reason: "look", ExpectedVersion: 1})
			return err
		},

		"SetSetting":   func(ctx context.Context, c *Client) error { return c.SetSetting(ctx, "ns", "limit", 2, "more") },
		"ResetSetting": func(ctx context.Context, c *Client) error { return c.ResetSetting(ctx, "ns", "limit", "less") },
		"SetSettingRevision": func(ctx context.Context, c *Client) error {
			_, err := c.SetSettingRevision(ctx, "ns", "limit", 2, "more")
			return err
		},
		"ResetSettingRevision": func(ctx context.Context, c *Client) error {
			_, err := c.ResetSettingRevision(ctx, "ns", "limit", "less")
			return err
		},
		"SeedSetting": func(ctx context.Context, c *Client) error {
			_, err := c.SeedSetting(ctx, SettingSeed{Namespace: "ns", Name: "limit", Value: int64(3), At: time.Now().Add(-time.Hour), Actor: "bob", Reason: "imported"})
			return err
		},
		"AppendSeries": func(ctx context.Context, c *Client) error {
			_, err := c.AppendSeries(ctx, "ns", sqliteSeriesTestRow{SKU: "a", Store: "b", At: time.Now()})
			return err
		},
		"RetractSeries": func(ctx context.Context, c *Client) error {
			_, err := c.RetractSeries(ctx, "ns", sqliteSeriesTestRow{SKU: "a", Store: "b", At: time.Now()})
			return err
		},
		"CreateUpload": func(ctx context.Context, c *Client) error {
			_, err := c.CreateUpload(ctx, UploadRequest{Upload: "scan", Namespace: "ns", StreamID: id, Name: "a.pdf", Size: 1})
			return err
		},
		"FinalizeUpload": func(ctx context.Context, c *Client) error {
			return c.FinalizeUpload(ctx, c.uploadKey("ns", id, id, "scan"))
		},

		"BindResources":      func(ctx context.Context, c *Client) error { _, err := c.BindResources(ctx, auth(c)); return err },
		"TrustResources":     func(ctx context.Context, c *Client) error { _, err := c.TrustResources(ctx, auth(c)); return err },
		"ResetResourceTrust": func(ctx context.Context, c *Client) error { _, err := c.ResetResourceTrust(ctx, auth(c)); return err },
		"ReleaseResource": func(ctx context.Context, c *Client) error {
			_, err := c.ReleaseResource(ctx, ResourceTarget{ResourceOwner: owner, Incarnation: id, Attempt: 1}, "ana", "stuck")
			return err
		},
		"ReauthorizeResource": func(ctx context.Context, c *Client) error {
			_, err := c.ReauthorizeResource(ctx, owner, 1, auth(c))
			return err
		},
		"SettleResourceGrant": func(ctx context.Context, c *Client) error { return c.SettleResourceGrant(ctx, owner, auth(c)) },
		"ResolveResource": func(ctx context.Context, c *Client) error {
			return c.ResolveResource(ctx, ResourceResolution{ResourceTarget: ResourceTarget{ResourceOwner: owner, Incarnation: id, Attempt: 1}}, auth(c))
		},

		"DeleteStream": func(ctx context.Context, c *Client) error { _, err := c.DeleteStream(ctx, "ns", id); return err },
		"Shred":        func(ctx context.Context, c *Client) error { return c.Shred(ctx, "ns", id) },
		"ForkStream": func(ctx context.Context, c *Client) error {
			_, err := c.ForkStream(ctx, ForkOptions{Aggregate: "Lease", Namespace: "ns", ID: id, ToNamespace: "copy"})
			return err
		},
		"Rebuild":       func(ctx context.Context, c *Client) error { return c.Rebuild(ctx, "notes") },
		"RebuildOnline": func(ctx context.Context, c *Client) error { return c.RebuildOnline(ctx, "notes", nil) },
		"SkipStalled":   func(ctx context.Context, c *Client) error { _, err := c.SkipStalled(ctx, "notes"); return err },
		"BackfillSnapshots": func(ctx context.Context, c *Client) error {
			_, err := c.BackfillSnapshots(ctx, SnapshotBackfillOptions{Apply: true})
			return err
		},
		"EnableProjectionPaging": func(ctx context.Context, c *Client) error { return c.EnableProjectionPaging(ctx, "notes", "ns") },
		"EnableFollowing":        func(ctx context.Context, c *Client) error { return c.EnableFollowing(ctx, "Note") },
		"Follow": func(ctx context.Context, c *Client) error {
			f, err := c.Follow(ctx, "Note", Query{Namespace: "ns"})
			if err == nil {
				err = f.Close(ctx)
			}
			return err
		},
		"MigrateRecords":  func(ctx context.Context, c *Client) error { _, err := c.MigrateRecords(ctx, "Former"); return err },
		"ArchiveEvents":   func(ctx context.Context, c *Client) error { _, err := c.ArchiveEvents(ctx, "Lease"); return err },
		"OffloadArchives": func(ctx context.Context, c *Client) error { _, err := c.OffloadArchives(ctx, "Lease"); return err },
		"RestoreStream": func(ctx context.Context, c *Client) error {
			_, err := c.RestoreStream(ctx, "Lease", "ns", id)
			return err
		},
		"ClearArchiveDisk": func(_ context.Context, c *Client) error { return c.ClearArchiveDisk() },
		"CompactDedup": func(ctx context.Context, c *Client) error {
			_, err := c.CompactDedup(ctx, "react", "billing", 1)
			return err
		},
		"MaintainSeries": func(ctx context.Context, c *Client) error { return c.MaintainSeries(ctx) },
		"Migrate":        func(ctx context.Context, c *Client) error { return c.Migrate(ctx) },
		"LoadFixture": func(ctx context.Context, c *Client) error {
			return c.LoadFixture(ctx, &InstanceFixture{Format: InstanceFixtureFormat, Service: "Lease", Instances: []ChildRef{ref}})
		},
		"Reset": func(ctx context.Context, c *Client) error { _, err := c.Reset(ctx); return err },
		"Start": func(ctx context.Context, c *Client) error { return c.Start(ctx, closePoll) },
	}
}()

// closeOther has the exported methods of Client that are not in closeWrites.
// Whoever adds a method says here that it writes nothing, or adds it there.
var closeOther = strings.Fields(`
	Agent Approval Approvals ArchiveCacheStats AwaitProjection BatchFailures CacheStats CaptureFixture
	CompareFork CompareOperationPolicy ConsumedReactions DeadLetters DedupStats Diagnostics DismissedDeadLetters
	Effects Entities Entity EstimateArchiveCost EvaluateShadow EventFloors ExportEvents GetBatch Head Health
	HeldResources InspectHistory InspectResourceInventory InspectWorkflow Leading ListEntities ListRecords
	ListResources Load LogStats LoopDue LoopsStatus MigrationPlan NamespaceLoopsStatus OperationInterventions
	OperationMigrations OperationOutcome OperationPlan OperationRepair OperationRun OperationRunControl
	OperationView OutboxDepth PlannedCommand PreviewArchive PreviewArchiveOrphans PreviewDeleteStream
	PreviewRetention QueryEntities QueryEntityGroups QueryLog QueryRecords QuerySeries QuerySeriesBuckets
	Reactions ReadProjectionPage ReadTrustedProjectionPage RebuildOperationView Record Registry
	RehearseRestoreStream ResourceBarrier ResourceBinding ResourceControllerElsewhere Resources Retries
	RunnersBehind ServeFile Setting SettingBool SettingFloat SettingHistory SettingInt SettingString
	SettingValue Settings Status VerifyArchiveScope VerifyArchives VerifyReplaySample Watch WatchReplay
	WorkflowInbox WorkflowRecords WorkflowVersions
	CheckConditions CheckRules Claims HasKey ListWaits LoadMany MatchRows QueryAdded QueryDeadLetters
	QueryWaits Readiness Records ResolveKey RunRead VisibleApproval WatchChanges WorkerID

	Close Every Daily ClearAggregateCache ClearArchiveCache
	HTTPHandler OperatorHandler MeshHook StartRelay
`) // the last two lines: memory alone, and those with no error to return, which have tests of their own

// touched is a store, a blob store and an archive that note each use of them.
type touched struct {
	Storage
	BlobStore
	c    *Client
	uses []string // under the mutex of c.work, as uncounted
	// uncounted are the uses that Close would not have waited for.
	uncounted []string
}

func (s *touched) use(what string) {
	s.c.work.mu.Lock()
	defer s.c.work.mu.Unlock()
	s.uses = append(s.uses, what)
	if len(s.c.work.running) == 0 {
		s.uncounted = append(s.uncounted, what)
	}
}

// awaitIdle waits for what a call has left running, such as the log notifier.
func awaitIdle(t *testing.T, c *Client) {
	t.Helper()
	for deadline := time.Now().Add(20 * time.Second); ; runtime.Gosched() {
		c.work.mu.Lock()
		running := len(c.work.running)
		c.work.mu.Unlock()
		if running == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("the client does not come to rest")
		}
	}
}

func (s *touched) Query(ctx context.Context, sql string, args ...any) (Rows, error) {
	s.use("Query")
	return s.Storage.Query(ctx, sql, args...)
}

func (s *touched) QueryRow(ctx context.Context, sql string, args ...any) ScanRow {
	s.use("QueryRow")
	return s.Storage.QueryRow(ctx, sql, args...)
}

func (s *touched) Exec(ctx context.Context, sql string, args ...any) (CommandTag, error) {
	s.use("Exec")
	return s.Storage.Exec(ctx, sql, args...)
}

func (s *touched) Begin(ctx context.Context) (Tx, error) {
	s.use("Begin")
	return s.Storage.Begin(ctx)
}

func (s *touched) Acquire(ctx context.Context) (Conn, error) {
	s.use("Acquire")
	return s.Storage.Acquire(ctx)
}

func (s *touched) CreateUpload(ctx context.Context, init UploadInit) (*UploadSession, error) {
	s.use("CreateUpload")
	return s.BlobStore.CreateUpload(ctx, init)
}

func (s *touched) Stat(ctx context.Context, key string) (*BlobInfo, error) {
	s.use("Stat")
	return s.BlobStore.Stat(ctx, key)
}

func (s *touched) DeletePrefix(ctx context.Context, prefix string) error {
	s.use("DeletePrefix")
	return s.BlobStore.DeletePrefix(ctx, prefix)
}

func (s *touched) CreateArchive(context.Context, string, []byte) error {
	s.use("CreateArchive")
	return nil
}

func (s *touched) Open(context.Context, string) (io.ReadCloser, error) {
	s.use("Open")
	return nil, fs.ErrNotExist
}

// storeContent is a digest of all that a store holds.
func storeContent(t *testing.T, store e2e.ResourceStore) string {
	t.Helper()
	sum := sha256.New()
	if store.DB == nil {
		for _, suffix := range []string{"", "-wal"} {
			raw, err := os.ReadFile(store.SQLitePath + suffix)
			if err != nil && !errors.Is(err, fs.ErrNotExist) {
				t.Fatal(err)
			}
			fmt.Fprintf(sum, "%s %d %s\n", suffix, len(raw), raw)
		}
		return fmt.Sprintf("%x", sum.Sum(nil))
	}
	rows, err := store.DB.Query(t.Context(), `SELECT tablename::text FROM pg_tables WHERE schemaname=current_schema() ORDER BY tablename`)
	if err != nil {
		t.Fatal(err)
	}
	var tables []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			t.Fatal(err)
		}
		tables = append(tables, name)
	}
	if err := rows.Err(); err != nil || len(tables) == 0 {
		t.Fatalf("%d tables: %v", len(tables), err)
	}
	for _, name := range tables {
		var content string
		if err := store.DB.QueryRow(t.Context(), `SELECT coalesce(string_agg(r::text, E'\n' ORDER BY r::text), '') FROM `+quoteIdent(name)+` r`).Scan(&content); err != nil {
			t.Fatal(err)
		}
		fmt.Fprintf(sum, "%s %d %s\n", name, len(content), content)
	}
	return fmt.Sprintf("%x", sum.Sum(nil))
}

// From the moment Close is called, every exported call that writes is refused
// before it touches anything, whether Close timed out or has finished.
func TestCloseRefusesNewWork(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		open := func(t *testing.T) (*Client, *touched, e2e.ResourceStore) {
			own := store.Another(t)
			seen := &touched{BlobStore: NewDirBlobStore(t.TempDir(), "http://files")}
			cfg := closeConfig(own)
			held := resourceTestConfig(e2e.ResourceStore{}, &fenceBackend{live: map[string]ResourceHandle{}})
			cfg.ResourceInstallationID, cfg.ResourceDrivers = held.ResourceInstallationID, held.ResourceDrivers
			cfg.Blobs, cfg.ArchiveStore, cfg.MeshHookSecret = seen, seen, []byte("secret")
			r := cfg.Registry
			r.Aggregates[0].Look = func(context.Context) ([]Command, error) { return nil, nil }
			r.Aggregates[0].Resources = held.Registry.Aggregates[0].Resources
			r.Aggregates[0].ArchiveDays, r.Aggregates[0].SnapshotEvery = 1, 1
			r.Settings = []*SettingDef{{Name: "limit", Type: "int", Default: int64(1)}}
			r.Uploads = []*UploadDef{{Name: "scan", Owner: "Lease", OnUploaded: "NoteLease", UploadedField: "file"}}
			r.Series = []*SeriesDef{sqliteSeriesTestDef(1, false)}
			r.Processes = []*ReactorDef{{Name: "react", Events: []string{"LeaseNoted"}, Effects: []string{"pay"},
				React: func(context.Context, *Event) ([]Command, error) { return nil, nil }}}
			r.Projections = []*ProjectionDef{{Name: "notes", Entity: "Note", Events: []string{"LeaseNoted"},
				EntityID: func(e *Event) uuid.UUID { return e.AggregateID }, NewState: func() EntityState { return &intentState{} }}}
			// an aggregate that was a record, for MigrateRecords
			r.Aggregates = append(r.Aggregates, &AggregateDef{Name: "Former", NewState: func() AggregateState { return &intentState{} },
				FormerRecord: &FormerRecord{Map: func(json.RawMessage) (AggregateState, error) { return &intentState{}, nil }}})
			c := openResourceTest(t, cfg)
			provisionResources(t, c)
			// Something to change, for any call that is let through.
			if err := c.Dispatch(t.Context(), noteLease()); err != nil {
				t.Fatal(err)
			}
			parkOne(t, c, closeEvent(t, c), errors.New("down"))
			awaitIdle(t, c)
			seen.Storage, c.db, seen.c = c.db, seen, c
			return c, seen, own
		}
		refused := func(t *testing.T, c *Client, seen *touched, own e2e.ResourceStore) {
			before := storeContent(t, own)
			for name, call := range closeWrites {
				t.Run(name, func(t *testing.T) {
					callers := []context.Context{operator(t.Context(), "ana")}
					if c.work.drained { // not even for what is left of the client's own work
						callers = append(callers, c.ownWork(callers[0]))
					}
					for _, ctx := range callers {
						seen.uses = nil
						if err := call(ctx, c); !errors.Is(err, ErrClosed) {
							t.Errorf("it returned %v, want ErrClosed", err)
						}
						if len(seen.uses) != 0 {
							t.Errorf("it used the store: %v", seen.uses)
						}
					}
				})
			}
			t.Run("StartRelay", func(t *testing.T) {
				seen.uses = nil
				c.StartRelay(t.Context(), closePoll)
				if c.work.running["relay"] != 0 || len(seen.uses) != 0 {
					t.Error("the relay runs")
				}
			})
			post := func(h http.Handler, path string, body []byte) int {
				seen.uses = nil
				r := httptest.NewRequest(http.MethodPost, path, strings.NewReader(string(body)))
				r.Header.Set(mesh.HeaderSignature, mesh.Sign([]byte("secret"), body))
				w := httptest.NewRecorder()
				h.ServeHTTP(w, r)
				if len(seen.uses) != 0 {
					t.Errorf("%s used the store: %v", path, seen.uses)
				}
				return w.Code
			}
			t.Run("HTTPHandler", func(t *testing.T) {
				src, err := os.ReadFile("api.go")
				if err != nil {
					t.Fatal(err)
				}
				routes := regexp.MustCompile(`"POST (/[^"]*)"`).FindAllStringSubmatch(string(src), -1)
				if len(routes) < 10 {
					t.Fatalf("found only the routes %v", routes)
				}
				for _, route := range routes {
					if code := post(c.HTTPHandler(), regexp.MustCompile(`\{\w+\}`).ReplaceAllString(route[1], "1"), []byte(`{}`)); code != http.StatusServiceUnavailable {
						t.Errorf("POST %s answered %d", route[1], code)
					}
				}
			})
			t.Run("MeshHook", func(t *testing.T) {
				for _, event := range []string{mesh.EventJobTaken, mesh.EventJobEnded} {
					if code := post(c.MeshHook(), "/", []byte(`{"seq":1,"event":"`+event+`","job":{"id":"job","refs":{"loom":{"service":"Lease","agent":"writer"}}},"outcome":{"end":"done"}}`)); code != http.StatusServiceUnavailable {
						t.Errorf("%s answered %d", event, code)
					}
				}
			})
			if storeContent(t, own) != before {
				t.Error("what the store holds has changed")
			}
			if len(c.work.running) > 1 {
				t.Errorf("runs: %v", c.work.running)
			}
		}

		// Close can also come while a call is under way. It then waits for the
		// call, if whatever the call uses the store for is counted.
		t.Run("counted", func(t *testing.T) {
			c, seen, _ := open(t)
			for name, call := range closeWrites {
				if name == "Start" { // it launches work: TestStartReportsClose
					continue
				}
				seen.uses, seen.uncounted = nil, nil
				err := call(operator(t.Context(), "ana"), c)
				awaitIdle(t, c)                                        // what one call leaves would hide what the next does not count
				if len(seen.uses) == 0 && name != "ClearArchiveDisk" { // that has files alone
					t.Errorf("%s did not get to the store, so this shows nothing: %v", name, err)
				}
				if len(seen.uncounted) != 0 {
					t.Errorf("%s used the store where Close does not wait for it: %v", name, seen.uncounted)
				}
			}
		})
		// A backfill is counted step by step. Its first write is one of them.
		t.Run("during a backfill's first write", func(t *testing.T) {
			own, g := store.Another(t), newCloseGate(t)
			cfg := closeConfig(own)
			cfg.Registry.Aggregates[0].SnapshotEvery = 1
			c := openCloseTest(t, cfg)
			c.db = &heldStorage{c.db, map[string]*closeGate{"BackfillSnapshots": g}}
			var answer error
			over := make(chan struct{})
			go func() {
				defer close(over)
				_, answer = c.BackfillSnapshots(context.Background(), SnapshotBackfillOptions{Apply: true})
			}()
			defer func() { g.release(); <-over }() // before the store of a failed test goes
			g.reached(t, "the first write")
			if running := closeRunning(t, c); !slices.Equal(running, []string{"snapshot backfill"}) {
				t.Fatalf("Close waits for %v", running)
			}
			g.release()
			if err := c.Close(t.Context()); err != nil {
				t.Fatal(err)
			}
			closed := storeContent(t, own)
			<-over
			if !errors.Is(answer, ErrClosed) {
				t.Errorf("the backfill returned %v, want ErrClosed", answer)
			}
			if storeContent(t, own) != closed {
				t.Error("it wrote after Close had returned")
			}
		})
		t.Run("closed", func(t *testing.T) {
			c, seen, own := open(t)
			if err := c.Close(t.Context()); err != nil {
				t.Fatal(err)
			}
			refused(t, c, seen, own)
		})
		// The store is still open here, so nothing but the client refuses.
		t.Run("timed out", func(t *testing.T) {
			c, seen, own := open(t)
			leave := c.work.join("held")
			if running := closeRunning(t, c); !slices.Equal(running, []string{"held"}) {
				t.Fatalf("Close waits for %v", running)
			}
			refused(t, c, seen, own)
			leave()
			if err := c.Close(t.Context()); err != nil {
				t.Fatal(err)
			}
		})
	})
}

// The table above has every exported call that writes, and so has the document.
func TestCloseListsEveryWrite(t *testing.T) {
	doc, err := os.ReadFile("docs/notes/shutdown.md")
	if err != nil {
		t.Fatal(err)
	}
	_, section, _ := strings.Cut(string(doc), "\n## What a closed client refuses\n")
	section, _, _ = strings.Cut(section, "\n## ")
	var listed []string
	for line := range strings.Lines(section) {
		if strings.HasPrefix(line, "|") {
			for _, m := range regexp.MustCompile("`(\\w+)`").FindAllStringSubmatch(line, -1) {
				listed = append(listed, m[1])
			}
		}
	}
	slices.Sort(listed)
	var want []string
	for name := range closeWrites {
		want = append(want, name)
		if slices.Contains(closeOther, name) {
			t.Errorf("%s is said to write, and not to", name)
		}
	}
	slices.Sort(want)
	if !slices.Equal(listed, want) {
		t.Errorf("docs/notes/shutdown.md lists %v\nwant %v", listed, want)
	}
	methods := reflect.TypeFor[*Client]()
	for i := range methods.NumMethod() {
		if name := methods.Method(i).Name; closeWrites[name] == nil && !slices.Contains(closeOther, name) {
			t.Errorf("Client.%s: add it to closeWrites if it writes, and to closeOther if not", name)
		}
	}
}
