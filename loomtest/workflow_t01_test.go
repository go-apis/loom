package loomtest_test

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/internal/e2e/clock/loomgen"
	"github.com/go-apis/loom/loomtest"
	"github.com/go-apis/loom/mesh"
)

func TestWorkflowT01RunForOnTimeFinishObservedAtDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ticket, loop := openTicket(t)
		fake := &mesh.Fake{}
		start := time.Now()
		loop.Mesh(fake, "acme").RunFor(0)
		job := loop.Agents()["triage"].JobID
		go func() {
			time.Sleep(29*time.Minute + 30*time.Second)
			if err := fake.Finish(t.Context(), job, json.RawMessage(`{"verdict":"duplicate"}`)); err != nil {
				t.Error(err)
			}
		}()
		loop.RunFor(30 * time.Minute)
		if at := loop.Told().At; !at.Equal(start.Add(30 * time.Minute)) {
			t.Fatalf("observed at %s after start, want 30m", at.Sub(start))
		}
		got, _ := loop.Told().Agent("triage")
		if got.Status != loom.AgentFinished {
			t.Fatalf("finish at 29m30s observed at 30m: status %s, want finished", got.Status)
		}
		_, finishedAt, finished := fake.EndedAt(job)
		if !finished || !finishedAt.Equal(start.Add(29*time.Minute+30*time.Second)) {
			t.Fatalf("fake recorded finish at %v, want 29m30s after %v", finishedAt, start)
		}
		if got.EndedAt == nil || !got.EndedAt.Equal(finishedAt) {
			t.Fatalf("look recorded finish at %v, want fake finish time %v", got.EndedAt, finishedAt)
		}
		if _, expired := loop.Told().ExpiredWait(loom.AgentWait("triage")); expired {
			t.Fatal("on-time finish also expired the wait")
		}
		if reason, cancelled := fake.Cancelled(job); cancelled {
			t.Fatalf("on-time finish cancelled the fake job: %s", reason)
		}
		loop.Then(&loomgen.CloseTicket{CommandBase: ticket, Verdict: "duplicate"})
		t.Logf("fake finished at +%s, look at +%s closed the ticket as duplicate", finishedAt.Sub(start), loop.Told().At.Sub(start))
	})
}

func TestWorkflowT01FinishExpiryPaths(t *testing.T) {
	for _, finishAfter := range []time.Duration{30 * time.Minute, 30*time.Minute + 30*time.Second} {
		t.Run(finishAfter.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ticket, loop := openTicket(t)
				fake := &mesh.Fake{}
				loop.Mesh(fake, "acme").RunFor(0)
				a := loop.Agents()["triage"]
				time.Sleep(finishAfter)
				// Deliver before polling, as in the on-time regression.
				if err := fake.Finish(t.Context(), a.JobID, json.RawMessage(`{"verdict":"duplicate"}`)); err != nil {
					t.Fatal(err)
				}
				loop.RunFor(0).Then(&loomgen.CloseTicket{CommandBase: ticket, Verdict: "unanswered"})
				if got, _ := loop.Told().Agent("triage"); got.Status != loom.AgentExpired {
					t.Fatalf("finish at %s: status %s, want expired", finishAfter, got.Status)
				}
				if _, cancelled := fake.Cancelled(a.JobID); !cancelled {
					t.Fatal("expired request did not cancel the fake job")
				}
			})
		})
	}

	t.Run("explicit time", func(t *testing.T) {
		for _, offset := range []time.Duration{29*time.Minute + 30*time.Second, 30 * time.Minute, 30*time.Minute + 30*time.Second} {
			t.Run(offset.String(), func(t *testing.T) {
				ticket, loop := openTicket(t)
				fake := &mesh.Fake{}
				start := time.Date(1980, 1, 1, 0, 0, 0, 0, time.UTC)
				s := loomtest.NewFaultSchedule(280, start)
				s.At(0, "ask triage", func(at time.Time) error {
					loop.Mesh(fake, "acme").Look(at).ThenNothing()
					return nil
				})
				s.Message(time.Minute, "triage finished", func(time.Time) error {
					return fake.Finish(t.Context(), loop.Agents()["triage"].JobID, json.RawMessage(`{"verdict":"duplicate"}`))
				}, offset-time.Minute)
				s.At(offset, "observe triage", func(at time.Time) error {
					wantStatus, verdict := loom.AgentFinished, "duplicate"
					if offset >= 30*time.Minute {
						wantStatus, verdict = loom.AgentExpired, "unanswered"
					}
					loop.Look(at).Then(&loomgen.CloseTicket{CommandBase: ticket, Verdict: verdict})
					got, _ := loop.Told().Agent("triage")
					if got.Status != wantStatus || got.EndedAt == nil || !got.EndedAt.Equal(at) {
						t.Fatalf("explicit time %v: %+v, want %s at explicit time", at, got, wantStatus)
					}
					return nil
				})
				if err := s.Run(t.Logf); err != nil {
					t.Fatal(err)
				}
			})
		}
	})
}

func TestWorkflowT01ExplicitLookUsesDeliveryTime(t *testing.T) {
	ticket, loop := openTicket(t)
	start := time.Date(1980, 1, 1, 0, 0, 0, 0, time.UTC)
	s := loomtest.NewFaultSchedule(280, start)
	fake := &mesh.Fake{Clock: s.Now}
	var job string
	s.At(0, "ask triage", func(at time.Time) error {
		loop.Mesh(fake, "acme").Look(at).ThenNothing()
		job = loop.Agents()["triage"].JobID
		return nil
	})
	s.Message(29*time.Minute+30*time.Second, "fake records finish", func(time.Time) error {
		return fake.Finish(t.Context(), job, json.RawMessage(`{"verdict":"duplicate"}`))
	}, 0)
	s.At(30*time.Minute, "explicit delivery at deadline", func(at time.Time) error {
		if _, finished, ok := fake.EndedAt(job); !ok || !finished.Equal(start.Add(29*time.Minute+30*time.Second)) {
			return fmt.Errorf("fake recorded finish at %v, want 29m30s after start", finished)
		}
		loop.Look(at)
		got, _ := loop.Told().Agent("triage")
		if got.Status != loom.AgentExpired || got.Outcome != nil || got.EndedAt == nil || !got.EndedAt.Equal(at) {
			return fmt.Errorf("finish recorded at 29m30s delivered at explicit 30m look: status %s, want expired at %v", got.Status, at)
		}
		loop.Then(&loomgen.CloseTicket{CommandBase: ticket, Verdict: "unanswered"})
		return nil
	})
	if err := s.Run(t.Logf); err != nil {
		t.Fatal(err)
	}
}

func TestWorkflowT01ScheduleReplaysFailure(t *testing.T) {
	interrupted := errors.New("interrupted consumer")
	run := func(seed uint64) ([]string, string) {
		t.Helper()
		s := loomtest.NewFaultSchedule(seed, noon)
		var trace strings.Builder
		var received []string
		receive := func(name string, offset time.Duration) func(time.Time) error {
			return func(at time.Time) error {
				if !at.Equal(noon.Add(offset)) {
					return fmt.Errorf("received %s at %v, want +%s", name, at, offset)
				}
				received = append(received, name)
				return nil
			}
		}
		s.Message(0, "dropped", func(time.Time) error { return errors.New("drop was delivered") })
		s.Message(0, "first", receive("first", 2*time.Second), 2*time.Second)
		s.Message(time.Second, "second", receive("second", time.Second), 0, 0)
		for _, name := range []string{"a", "b", "c", "d"} {
			s.Message(time.Second, name, receive(name, 2*time.Second), time.Second)
		}
		s.At(2*time.Second, "interrupt before commit", func(time.Time) error { return interrupted })
		s.At(3*time.Second, "unreachable", func(time.Time) error {
			t.Error("ran a checkpoint after failure")
			return nil
		})
		err := s.Run(func(format string, args ...any) {
			t.Logf(format, args...)
			fmt.Fprintf(&trace, format+"\n", args...)
		})
		if !errors.Is(err, interrupted) || !strings.Contains(err.Error(), fmt.Sprintf("seed=%d at +2s", seed)) {
			t.Fatalf("schedule error = %v, want interruption and replay coordinates", err)
		}
		if len(received) != 7 || !slices.Equal(received[:2], []string{"second", "second"}) ||
			!slices.Equal(slices.Sorted(slices.Values(received[2:])), []string{"a", "b", "c", "d", "first"}) {
			t.Fatalf("unexpected deliveries %v", received)
		}
		return received, trace.String()
	}
	first, trace := run(280)
	for _, line := range []string{"fault schedule seed=280 start=", `+0s drop "dropped"`, `+1s deliver "second" copy 2`, `+2s checkpoint "interrupt before commit"`} {
		if !strings.Contains(trace, line) {
			t.Fatalf("trace missing %q:\n%s", line, trace)
		}
	}
	replayed, replayTrace := run(280)
	if !slices.Equal(first, replayed) || trace != replayTrace {
		t.Fatalf("replay differed:\n%s\n%s", trace, replayTrace)
	}
	another, _ := run(281)
	if slices.Equal(first, another) {
		t.Fatalf("seeds 280 and 281 chose the same order: %v", first)
	}
}

func TestWorkflowT01InvalidScheduleDoesNotRun(t *testing.T) {
	for _, tc := range []struct {
		name string
		add  func(*loomtest.FaultSchedule)
	}{
		{"negative checkpoint", func(s *loomtest.FaultSchedule) { s.At(-time.Second, "bad", func(time.Time) error { return nil }) }},
		{"missing callback", func(s *loomtest.FaultSchedule) { s.Message(0, "bad", nil, 0) }},
		{"negative delay", func(s *loomtest.FaultSchedule) { s.Message(0, "bad", func(time.Time) error { return nil }, -1) }},
		{"overflowing delay", func(s *loomtest.FaultSchedule) { s.Message(1<<63-1, "bad", func(time.Time) error { return nil }, 1) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := loomtest.NewFaultSchedule(280, noon)
			s.At(0, "never runs", func(time.Time) error {
				t.Error("invalid script executed")
				return nil
			})
			tc.add(s)
			if err := s.Run(t.Logf); err == nil {
				t.Fatal("invalid script succeeded")
			}
		})
	}
}

func BenchmarkWorkflowT01ScheduleBurst(b *testing.B) {
	const messages = 100
	s := loomtest.NewFaultSchedule(280, noon)
	deliveries := 0
	for i := range messages {
		s.Message(0, fmt.Sprintf("result-%d", i), func(time.Time) error {
			deliveries++
			return nil
		}, time.Second, 2*time.Second)
	}
	b.ReportAllocs()
	for b.Loop() {
		if err := s.Run(nil); err != nil {
			b.Fatal(err)
		}
	}
	if want := b.N * messages * 2; deliveries != want {
		b.Fatalf("delivered %d copies, want %d", deliveries, want)
	}
	b.ReportMetric(float64(deliveries)/b.Elapsed().Seconds(), "deliveries/s")
}
