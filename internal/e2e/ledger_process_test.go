package e2e_test

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/internal/e2e"
	booksgen "github.com/go-apis/loom/internal/e2e/books/loomgen"
)

// The second process is this test binary again: a test that finds ledgerProcessEnv set
// is the child, and dispatches what the parent writes to it, a line for each command.
const ledgerProcessEnv = "LOOM_TEST_LEDGER_PROCESS"

type ledgerProcessStore struct{ DSN, Name string }

type ledgerAsk struct {
	Command string
	Body    json.RawMessage
}

// ledgerAnswer is an answer of the child: State or Replaced, if the error is one.
type ledgerAnswer struct {
	Error    string
	State    *loom.TransferStateError
	Replaced *loom.TransferReplacedError
}

const ledgerAnswerMark = "answer: "

// ledgerProcessChild is the whole of the child, and false in any other process.
func ledgerProcessChild(t *testing.T) bool {
	raw := os.Getenv(ledgerProcessEnv)
	if raw == "" {
		return false
	}
	var store ledgerProcessStore
	if err := json.Unmarshal([]byte(raw), &store); err != nil {
		t.Fatal(err)
	}
	cfg, err := pgxpool.ParseConfig(store.DSN)
	if err != nil {
		t.Fatal(err)
	}
	cfg.ConnConfig.Database, cfg.MaxConns = store.Name, 2
	pool, err := pgxpool.NewWithConfig(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	c := ledgerClient(t, e2e.ResourceStore{DB: pool}, 0, nil)
	answer := func(a ledgerAnswer) {
		raw, err := json.Marshal(a)
		if err != nil {
			t.Fatal(err)
		}
		fmt.Println(ledgerAnswerMark + string(raw))
	}
	answer(ledgerAnswer{}) // it is ready
	for asks := bufio.NewScanner(os.Stdin); asks.Scan(); {
		var ask ledgerAsk
		if err := json.Unmarshal(asks.Bytes(), &ask); err != nil {
			t.Fatal(err)
		}
		var cmd loom.Command
		switch ask.Command {
		case "PostPay":
			cmd = &booksgen.PostPay{}
		case "SettlePayouts":
			cmd = &booksgen.SettlePayouts{}
		case "FailPayouts":
			cmd = &booksgen.FailPayouts{}
		case "ReturnPayouts":
			cmd = &booksgen.ReturnPayouts{}
		default:
			t.Fatalf("no command %q", ask.Command)
		}
		if err := json.Unmarshal(ask.Body, cmd); err != nil {
			t.Fatal(err)
		}
		var a ledgerAnswer
		if err := c.Dispatch(t.Context(), cmd); err != nil {
			a.Error = err.Error()
			errors.As(err, &a.State)
			errors.As(err, &a.Replaced)
		}
		answer(a)
	}
	return true
}

type ledgerProcess struct {
	t       *testing.T
	in      io.Writer
	answers chan ledgerAnswer
}

func startLedgerProcess(t *testing.T, store e2e.ResourceStore) *ledgerProcess {
	t.Helper()
	raw, err := json.Marshal(ledgerProcessStore{DSN: store.DB.Config().ConnString(), Name: store.DB.Config().ConnConfig.Database})
	if err != nil {
		t.Fatal(err)
	}
	test, _, _ := strings.Cut(t.Name(), "/")
	cmd := exec.Command(os.Args[0], "-test.run=^"+test+"$", "-test.v")
	cmd.Env = append(os.Environ(), ledgerProcessEnv+"="+string(raw))
	in, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	cmd.Stderr = cmd.Stdout
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	p := &ledgerProcess{t: t, in: in, answers: make(chan ledgerAnswer, 1)}
	read := make(chan string, 1)
	go func() {
		defer close(p.answers)
		var other strings.Builder
		for lines := bufio.NewScanner(out); lines.Scan(); {
			said, ok := strings.CutPrefix(lines.Text(), ledgerAnswerMark)
			var a ledgerAnswer
			if !ok || json.Unmarshal([]byte(said), &a) != nil {
				fmt.Fprintln(&other, lines.Text())
				continue
			}
			p.answers <- a
		}
		read <- other.String()
	}()
	t.Cleanup(func() {
		in.Close() // the child ends when there is nothing more to read
		late := time.AfterFunc(30*time.Second, func() { _ = cmd.Process.Kill() })
		defer late.Stop()
		for range p.answers {
		}
		said := <-read
		if err := cmd.Wait(); err != nil {
			t.Errorf("the other process: %v\n%s", err, said)
		}
	})
	if err := p.answer(); err != nil {
		t.Fatal(err)
	}
	return p
}

func (p *ledgerProcess) tell(cmd loom.Command) {
	p.t.Helper()
	body, err := json.Marshal(cmd)
	if err != nil {
		p.t.Fatal(err)
	}
	line, err := json.Marshal(ledgerAsk{Command: cmd.LoomCommand(), Body: body})
	if err != nil {
		p.t.Fatal(err)
	}
	if _, err := fmt.Fprintf(p.in, "%s\n", line); err != nil {
		p.t.Fatal(err)
	}
}

func (p *ledgerProcess) answer() error {
	p.t.Helper()
	select {
	case a, ok := <-p.answers:
		switch {
		case !ok:
			p.t.Fatal("the other process has ended")
		case a.State != nil:
			return a.State
		case a.Replaced != nil:
			return a.Replaced
		case a.Error != "":
			return errors.New(a.Error)
		}
		return nil
	case <-time.After(60 * time.Second):
		p.t.Fatal("the other process does not answer")
		return nil
	}
}

func (p *ledgerProcess) ask(cmd loom.Command) error {
	p.t.Helper()
	p.tell(cmd)
	return p.answer()
}

// withOther dispatches one command here and one in the other process at the same
// moment: the test holds the log lock until both wait for it.
func (b *ledgerBooks) withOther(p *ledgerProcess, mine, theirs loom.Command) (here, there error) {
	b.t.Helper()
	ctx := b.t.Context()
	tx, err := b.store.DB.Begin(ctx)
	if err != nil {
		b.t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtext('loom_log_books'))`); err != nil {
		b.t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- b.Dispatch(ctx, mine) }()
	p.tell(theirs)
	waitFor(b.t, ctx, "both processes to wait for the log lock", func() bool {
		return b.lines(`SELECT COUNT(DISTINCT pid) FROM pg_locks WHERE locktype='advisory' AND NOT granted
			AND database=(SELECT oid FROM pg_database WHERE datname=current_database())`)[0] == "2"
	})
	if err := tx.Rollback(ctx); err != nil {
		b.t.Fatal(err)
	}
	return <-done, p.answer()
}
