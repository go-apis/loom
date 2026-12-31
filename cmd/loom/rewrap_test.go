package main

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/internal/e2e"
	"github.com/go-apis/loom/internal/e2e/billing"
	billinggen "github.com/go-apis/loom/internal/e2e/billing/loomgen"
)

func rewrapMaster(t *testing.T, of string) (hexed string, keys loom.KeyWrapper) {
	t.Helper()
	raw := bytes.Repeat([]byte(of), 32)
	keys, err := loom.LocalKeys(raw)
	if err != nil {
		t.Fatal(err)
	}
	return hex.EncodeToString(raw), keys
}

// rewrapRegister makes a stream with sealed data, whose data key is under keys if it had none.
func rewrapRegister(t *testing.T, store e2e.ResourceStore, id uuid.UUID, keys loom.KeyWrapper) {
	t.Helper()
	c, err := loom.New(loom.Config{DB: store.DB, SQLitePath: store.SQLitePath, Registry: billing.NewRegistry(), Keys: keys})
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := c.Dispatch(t.Context(), &billinggen.RegisterPayee{
		CommandBase: loom.CommandBase{AggregateID: id, Namespace: "default"}, Name: "Ada", Tin: "123-45-6789", TinLast4: "6789", BankToken: "tok",
	}); err != nil {
		t.Fatal(err)
	}
	if err := c.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
}

// rewrapStore is how the command is told of a store: a flag and its value.
func rewrapStore(store e2e.ResourceStore) (name, value string) {
	if store.DB == nil {
		return "--sqlite", store.SQLitePath
	}
	c := store.DB.Config().ConnConfig // its database is not that of its connection string
	return "--db", fmt.Sprintf("host='%s' port=%d user='%s' password='%s' dbname='%s'", c.Host, c.Port, c.User, c.Password, c.Database)
}

// TestRewrapCommand: the command moves the keys of either store, reports what it did, and only counts with --dry-run.
func TestRewrapCommand(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		ctx := t.Context()
		oldHex, old := rewrapMaster(t, "o")
		newHex, _ := rewrapMaster(t, "n")
		otherHex, other := rewrapMaster(t, "x")
		register := func(id uuid.UUID, keys loom.KeyWrapper) { t.Helper(); rewrapRegister(t, store, id, keys) }
		flagName, dsn := rewrapStore(store)
		database := []string{flagName, dsn}
		run := func(args ...string) (string, error) {
			var out bytes.Buffer
			err := runRewrap(ctx, append(append([]string{}, database...), args...), &out)
			said := out.String()
			if err != nil {
				said += err.Error()
			}
			for _, key := range []string{oldHex, newHex, otherHex} {
				if strings.Contains(said, key) {
					t.Errorf("%v prints a key: %s", args, said)
				}
			}
			return out.String(), err
		}
		says := func(want string, args ...string) {
			t.Helper()
			if out, err := run(args...); err != nil || !strings.HasPrefix(out, want+"\n") {
				t.Fatalf("%v (%v), want %q", out, err, want)
			} else if strings.HasPrefix(want, "rewrapped") && !strings.Contains(out, "then with --dry-run until that finds none under it") {
				t.Errorf("a run does not say what tells that the old key can go: %s", out)
			}
		}
		move := []string{"--from-local", oldHex, "--to-local", newHex}
		register(uuid.MustParse("10000000-0000-4000-8000-000000000000"), old)
		register(uuid.MustParse("20000000-0000-4000-8000-000000000000"), old)
		says("dry run, nothing is changed: under the old key 2, rewrapped 0, already on the new key 0, gone meanwhile 0, failed 0", append(move, "--dry-run")...)
		says("rewrapped 2, already on the new key 0, gone meanwhile 0, failed 0", move...)
		register(uuid.MustParse("30000000-0000-4000-8000-000000000000"), old)
		says("rewrapped 1, already on the new key 2, gone meanwhile 0, failed 0", move...)
		says("dry run, nothing is changed: under the old key 0, rewrapped 0, already on the new key 3, gone meanwhile 0, failed 0", append(move, "--dry-run")...)

		// One that neither key opens ends the run, which still reports.
		stray := "40000000-0000-4000-8000-000000000000"
		register(uuid.MustParse(stray), other)
		out, err := run(move...)
		if err == nil || !strings.Contains(err.Error(), "billing/default/"+stray) || out != "rewrapped 0, already on the new key 3, gone meanwhile 0, failed 1\n" {
			t.Errorf("a key that neither opens: %q, %v", out, err)
		}
	})
}

func TestRewrapCommandRefuses(t *testing.T) {
	key, _ := rewrapMaster(t, "k")
	missing := filepath.Join(t.TempDir(), "missing.db")
	for name, args := range map[string][]string{
		"no store":                {"--from-local", key, "--to-local", key},
		"two stores":              {"--db", "postgres://localhost/x", "--sqlite", missing, "--from-local", key, "--to-local", key},
		"no old key":              {"--sqlite", missing, "--to-local", key},
		"two new keys":            {"--sqlite", missing, "--from-local", key, "--to-local", key, "--to-kms", "projects/P"},
		"a key that is not hex":   {"--sqlite", missing, "--from-local", key[:62] + "zz", "--to-local", key},
		"a key that is too short": {"--sqlite", missing, "--from-local", key[:62], "--to-local", key},
		"a key for the DSN":       {"--db", key, "--from-local", key, "--to-local", key},
		"a key for a flag":        {"--sqlite", missing, "--from-local=" + key, "--" + key},
		"an argument too many":    {"--sqlite", missing, "--from-local", key, "--to-local", key, key, "--dry-run"},
		"a file that is missing":  {"--sqlite", missing, "--from-local", key, "--to-local", key},
	} {
		var out bytes.Buffer
		err := runRewrap(context.Background(), args, &out)
		if err == nil {
			t.Errorf("%s: no error", name)
			continue
		}
		if said := out.String() + err.Error(); strings.Contains(said, key[:62]) || strings.Contains(said, "'z'") {
			t.Errorf("%s: it prints a key: %s", name, said)
		}
	}
	if _, err := os.Stat(missing); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("a file was made: %v", err)
	}
	var out bytes.Buffer
	if err := runRewrap(context.Background(), []string{"--help"}, &out); err != nil || !strings.Contains(out.String(), "--dry-run") {
		t.Errorf("help: %q, %v", out.String(), err)
	}
	for _, says := range []string{"not safe while services run", "loom.MultiKeys(old, new)", "  5. Deploy with the new key alone", "To go back", "  from 5 ", "Calls to KMS"} {
		if !strings.Contains(out.String(), says) {
			t.Errorf("the help does not say %q", says)
		}
	}
}

// kmsSays is a Cloud KMS that repeats what it was given in each answer.
type kmsSays struct{ code codes.Code }

func (k kmsSays) Wrap(_ context.Context, dek []byte) ([]byte, error) { return k.Unwrap(nil, dek) }

func (k kmsSays) Unwrap(_ context.Context, wrapped []byte) ([]byte, error) {
	return nil, fmt.Errorf("gkms: %w", status.Errorf(k.code, "no: %x", wrapped))
}

// TestRewrapCommandSaysTheStatus: what Cloud KMS answered is told by its code, and not by its text.
func TestRewrapCommandSaysTheStatus(t *testing.T) {
	_, old := rewrapMaster(t, "o")
	path := filepath.Join(t.TempDir(), "loom.db")
	c, err := loom.New(loom.Config{SQLitePath: path, Registry: billing.NewRegistry(), Keys: old})
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := c.Dispatch(t.Context(), &billinggen.RegisterPayee{CommandBase: loom.CommandBase{AggregateID: uuid.New(), Namespace: "default"}, Name: "Ada", Tin: "1", BankToken: "tok"}); err != nil {
		t.Fatal(err)
	}
	if err := c.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	for want, keys := range map[string][2]loom.KeyWrapper{
		"(Cloud KMS answered InvalidArgument, then PermissionDenied)": {kmsSays{codes.InvalidArgument}, kmsSays{codes.PermissionDenied}},
		"wrap with the new key": {old, kmsSays{codes.PermissionDenied}},
	} {
		_, err := loom.RewrapKeys(t.Context(), loom.RewrapConfig{SQLitePath: path, From: keys[0], To: keys[1]})
		if err == nil {
			t.Fatal("no error")
		}
		if said := rewrapFailed(err).Error(); !strings.Contains(said, want) || !strings.HasSuffix(said, "PermissionDenied)") || strings.Contains(said, "no: ") {
			t.Errorf("it says %q, want %q", said, want)
		}
	}
}

// TestRewrapCommandRepeatsNoArgument: the driver has a part of the connection string, or the path, in its errors. What the command says has not.
func TestRewrapCommandRepeatsNoArgument(t *testing.T) {
	key, _ := rewrapMaster(t, "k")
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := listener.Addr().(*net.TCPAddr).Port
	listener.Close() // nobody listens there now
	noFile := filepath.Join(t.TempDir(), "secret-file")
	text := filepath.Join(t.TempDir(), "secret-text")
	if err := os.WriteFile(text, []byte("secret-content, which is no database, and longer than its header is"), 0o600); err != nil {
		t.Fatal(err)
	}
	cases := map[string][]string{
		"nobody listens":        {"--db", fmt.Sprintf("host=127.0.0.1 port=%d user=secret-user password=secret-word dbname=secret-base sslmode=disable", port)},
		"nobody listens, a URL": {"--db", fmt.Sprintf("postgres://secret-user:secret-word@127.0.0.1:%d/secret-base", port)},
		"no such host":          {"--db", "host=/secret-dir user=secret-user password=secret-word"},
		"no valid DSN":          {"--db", "host=secret-host port=secret-port password=secret-word"},
		"no such file":          {"--sqlite", noFile},
		"no database":           {"--sqlite", text},
	}
	if os.Getenv("LOOM_TEST_STORE") != "sqlite" && os.Getenv("LOOM_TEST_PG") != "" {
		c, err := pgxpool.ParseConfig(os.Getenv("LOOM_TEST_PG"))
		if err != nil {
			t.Fatal(err)
		}
		cases["the server refuses"] = []string{"--db", fmt.Sprintf("host='%s' port=%d user='%s' password=secret-word dbname=secret-base", c.ConnConfig.Host, c.ConnConfig.Port, c.ConnConfig.User)}
		cases["the server does not know the user"] = []string{"--db", fmt.Sprintf("host='%s' port=%d user=secret-user password=secret-word dbname=secret-base", c.ConnConfig.Host, c.ConnConfig.Port)}
	}
	for name, database := range cases {
		for _, more := range [][]string{nil, {"--dry-run"}} {
			var out bytes.Buffer
			err := runRewrap(t.Context(), append(append(append([]string{}, database...), "--from-local", key, "--to-local", key), more...), &out)
			if err == nil {
				t.Errorf("%s: no error", name)
				continue
			}
			if said := out.String() + err.Error(); strings.Contains(said, "secret-") || strings.Contains(said, key) {
				t.Errorf("%s: it repeats what it was given: %s", name, said)
			} else if strings.Contains(said, "withheld") {
				t.Errorf("%s: it does not say why: %s", name, said)
			}
		}
	}
}

// TestKeyMoveCommands runs every loom rewrap that the runbook and the README print, as a shell reads it. The flags go to the real parser as they are. Then the
// command runs, with a local key for each name of a KMS key, since no test asks a real KMS.
func TestKeyMoveCommands(t *testing.T) {
	oldHex, old := rewrapMaster(t, "o")
	newHex, _ := rewrapMaster(t, "n")
	const oldName, newName = "projects/P/locations/L/keyRings/R/cryptoKeys/OLD", "projects/P/locations/L/keyRings/R/cryptoKeys/NEW"
	local := map[string]string{oldName: oldHex, newName: newHex, oldHex: oldHex, "projects/P/locations/L/keyRings/R/cryptoKeys/K": newHex}
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		rewrapRegister(t, store, uuid.New(), old)
		flagName, dsn := rewrapStore(store)
		for file, want := range map[string]int{"docs/notes/key-move.md": 5, "README.md": 1} {
			raw, err := os.ReadFile(filepath.Join("..", "..", file))
			if err != nil {
				t.Fatal(err)
			}
			commands := printedRewraps(string(raw))
			if len(commands) != want {
				t.Fatalf("%s prints %d commands, want %d: %q", file, len(commands), want, commands)
			}
			for _, command := range commands {
				// A shell function in place of the program says which arguments it got.
				shell := exec.CommandContext(t.Context(), "sh", "-euc", `loom() { printf '%s\n' "$@"; }`+"\n"+command)
				shell.Env = append(os.Environ(), "DSN="+dsn, "OLD="+oldName, "NEW="+newName, "OLD_HEX="+oldHex)
				said, err := shell.Output()
				args := strings.Split(strings.TrimSuffix(string(said), "\n"), "\n")
				if err != nil || args[0] != "rewrap" {
					t.Fatalf("%s: %s: %q, %v", file, command, said, err)
				}
				f, err := parseRewrap(args[1:])
				if err != nil {
					t.Errorf("%s: %s: %v", file, command, err)
					continue
				}
				if f.dsn != dsn || f.dry != strings.Contains(command, "--dry-run") {
					t.Errorf("%s: %s is read as %+v", file, command, f)
				}
				run := []string{flagName, dsn, "--from-local", local[f.fromLocal+f.fromKMS], "--to-local", local[f.toLocal+f.toKMS]}
				if f.dry {
					run = append(run, "--dry-run")
				}
				var out bytes.Buffer
				if err := runRewrap(t.Context(), run, &out); err != nil {
					t.Errorf("%s: %s: %v", file, command, err)
				}
				if strings.Contains(command, "must say: under the old key 0") && !strings.Contains(out.String(), "under the old key 0,") {
					t.Errorf("%s: %s says %s", file, command, out.String())
				}
			}
		}
	})
}

// printedRewraps are the commands in the text and in the shell blocks of a document. One without a flag is only its name.
func printedRewraps(doc string) []string {
	doc = strings.ReplaceAll(doc, "\\\n", " ")
	return regexp.MustCompile("loom rewrap +--[^`\n]+").FindAllString(doc, -1)
}

// moodyStatus is an error of which one method panics.
type moodyStatus struct{ panics string }

func (e moodyStatus) in(method string) {
	if e.panics == method {
		panic(method)
	}
}

func (e moodyStatus) Error() string { e.in("Error"); return "no" }
func (e moodyStatus) Is(error) bool { e.in("Is"); return false }
func (e moodyStatus) As(any) bool   { e.in("As"); return false }
func (e moodyStatus) Unwrap() error { e.in("Unwrap"); return status.Error(codes.NotFound, "no") }
func (e moodyStatus) GRPCStatus() *status.Status {
	e.in("GRPCStatus")
	return status.New(codes.NotFound, "no")
}

// TestRewrapPanicHasNoStatus: the command looks for the status in what the wrappers answered, and one that panics then does not end it.
func TestRewrapPanicHasNoStatus(t *testing.T) {
	_, keys := rewrapMaster(t, "k")
	store := e2e.ResourceStore{SQLitePath: filepath.Join(t.TempDir(), "loom.db")}
	rewrapRegister(t, store, uuid.New(), keys)
	for _, method := range []string{"Error", "Is", "As", "Unwrap", "GRPCStatus"} {
		moody := answersError{moodyStatus{method}}
		_, err := loom.RewrapKeys(t.Context(), loom.RewrapConfig{SQLitePath: store.SQLitePath, From: moody, To: moody})
		if err == nil {
			t.Fatalf("%s: no error", method)
		}
		if said := rewrapFailed(err).Error(); !strings.Contains(said, "open with the old key") && !strings.Contains(said, "neither key opens it") {
			t.Errorf("%s: %s", method, said)
		}
		if said := rewrapFailed(fmt.Errorf("x: %w", moodyStatus{method})); !strings.HasPrefix(said.Error(), "x: ") {
			t.Errorf("%s, without a guard around it: %v", method, said)
		}
	}
}

type answersError struct{ err error }

func (a answersError) Wrap(context.Context, []byte) ([]byte, error)   { return nil, a.err }
func (a answersError) Unwrap(context.Context, []byte) ([]byte, error) { return nil, a.err }
