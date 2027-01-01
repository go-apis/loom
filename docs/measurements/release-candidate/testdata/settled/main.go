// Command settled is a service with one process that builds against v0.223.0 and
// against this Loom. rollback.sh runs both on one PostgreSQL database, one after the
// other: see ../../README.md. Build the old one with -tags v0223.
package main

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"os"
	"slices"
	"strings"
	"syscall"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/go-apis/loom"
)

func must(err error) {
	if err != nil {
		panic(err)
	}
}

func check(ok bool, format string, args ...any) {
	line := fmt.Sprintf(format, args...)
	if !ok {
		fmt.Println("FAIL", line)
		os.Exit(1)
	}
	fmt.Println("ok  ", line)
}

type (
	paid struct{ Name string }
	pay  struct {
		loom.CommandBase
		Name string
	}
	order struct{}
)

func (*paid) LoomEvent() string       { return "Paid" }
func (*pay) LoomCommand() string      { return "Pay" }
func (*order) Fold(string, any) error { return nil }

const runner = "process:notify"

var journal = os.Args[2] // what the reactions did: "name version build" for each

// react notes the call, once for each event and version, and fails while the gate is shut.
func react(version int) func(context.Context, *loom.Event) ([]loom.Command, error) {
	return func(_ context.Context, evt *loom.Event) ([]loom.Command, error) {
		name := evt.Data.(*paid).Name
		if _, err := os.Stat(journal + ".open"); err != nil && name == "settled" {
			return nil, loom.Persistent(errors.New("the bank is closed"))
		}
		f, err := os.OpenFile(journal, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0600)
		must(err)
		_, err = fmt.Fprintln(f, name, version, build)
		must(errors.Join(err, f.Close()))
		return nil, nil
	}
}

func ran() map[string][]string {
	by := map[string][]string{}
	f, err := os.Open(journal)
	if errors.Is(err, os.ErrNotExist) {
		return by
	}
	must(err)
	defer f.Close()
	for lines := bufio.NewScanner(f); lines.Scan(); {
		name, rest, _ := strings.Cut(lines.Text(), " ")
		by[name] = append(by[name], rest)
	}
	return by
}

func within(what string, f func() bool) {
	// real time: it waits for a service that runs, 20 s at most
	for end := time.Now().Add(20 * time.Second); !f(); time.Sleep(20 * time.Millisecond) {
		if time.Now().After(end) {
			check(false, "in time: %s", what)
		}
	}
}

func main() {
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, os.Args[3])
	must(err)
	one := func(sql string) (n int64) { must(pool.QueryRow(ctx, sql).Scan(&n)); return n }
	c, err := loom.New(loom.Config{DB: pool, Generation: -1, Logger: slog.New(slog.NewTextHandler(io.Discard, nil)), Registry: &loom.Registry{
		Service: "shop", Processes: processes(),
		Events: []*loom.EventDef{{Name: "Paid", SchemaVersion: 1, New: func() any { return new(paid) }}},
		Aggregates: []*loom.AggregateDef{{Name: "Order", NewState: func() loom.AggregateState { return new(order) }, Commands: []*loom.CommandDef{
			{Name: "Pay", New: func() loom.Command { return new(pay) }, Emits: []string{"Paid"},
				Handle: func(_ context.Context, _ loom.AggregateState, cmd loom.Command) ([]any, error) {
					return []any{&paid{cmd.(*pay).Name}}, nil
				}}}}}}})
	must(err)
	send := func(name string) {
		must(c.Dispatch(ctx, &pay{CommandBase: loom.CommandBase{Namespace: "ns", AggregateID: uuid.New()}, Name: name}))
	}
	passed := func() bool {
		return one(`SELECT count(*) FROM loom_checkpoints c WHERE runner='`+runner+`' AND global_seq >= (SELECT max(global_seq) FROM loom_events)`) == 1
	}
	switch os.Args[1] {
	case "settle": // the process dies between a dead letter and the checkpoint, which a lock holds up
		must(c.Migrate(ctx))
		must(c.Start(ctx, 50*time.Millisecond))
		send("first")
		within("the first event is passed", passed)
		// Only a write that moves the checkpoint waits, and not the mark that comes with the letter.
		_, err := pool.Exec(ctx, `
			CREATE FUNCTION held() RETURNS trigger LANGUAGE plpgsql AS 'BEGIN PERFORM pg_advisory_xact_lock(7); RETURN NEW; END';
			CREATE TRIGGER held BEFORE UPDATE ON loom_checkpoints FOR EACH ROW WHEN (NEW.global_seq <> OLD.global_seq) EXECUTE FUNCTION held()`)
		must(err)
		tx, err := pool.Begin(ctx)
		must(err)
		_, err = tx.Exec(ctx, `SELECT pg_advisory_xact_lock(7)`)
		must(err)
		send("settled")
		within("a dead letter", func() bool { return one(`SELECT count(*) FROM loom_dead_letters`) == 1 })
		within("the checkpoint waits", func() bool {
			return one(`SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() AND wait_event_type='Lock'`) == 1
		})
		// else the server would still write it once the lock is gone
		_, err = tx.Exec(ctx, `SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname=current_database() AND wait_event_type='Lock'`)
		must(err)
		must(syscall.Kill(os.Getpid(), syscall.SIGKILL))
		select {}
	case "redrive": // by an operator, while no service runs
		check(!passed(), "%s: the checkpoint is before the event", build)
		must(os.WriteFile(journal+".open", nil, 0600))
		must(c.RedriveDeadLetter(ctx, one(`SELECT id FROM loom_dead_letters`)))
		check(!passed() && one(`SELECT count(*) FROM loom_dead_letters`) == 0, "%s: the redrive succeeded, and the checkpoint is still before the event", build)
	case "serve":
		must(c.Migrate(ctx))
		must(c.Start(ctx, 50*time.Millisecond))
		send(os.Args[4])
		within("all events are passed", passed)
		time.Sleep(500 * time.Millisecond) // real time: a reaction that should not come would come now
		fmt.Printf("ok   %s served, and passed every event\n", build)
	case "check":
		by := ran()
		for _, name := range slices.Sorted(maps.Keys(by)) {
			fmt.Printf("     %-8s ran as %s\n", name, strings.Join(by[name], ", then as "))
		}
		events := one(`SELECT count(*) FROM loom_events`)
		check(int64(len(by)) == events, "each of the %d events was reacted to", events)
		check(fmt.Sprint(len(by["settled"])) == os.Args[4], "the settled delivery ran %s time(s)", os.Args[4])
		check(one(`SELECT count(*) FROM loom_dead_letters`) == 0, "no dead letter is left")
		check(one(`SELECT (SELECT count(*) FROM loom_delivery_versions) + (SELECT count(*) FROM loom_delivery_attempts)`) == 0, "no row of a delivery is left")
	}
}
