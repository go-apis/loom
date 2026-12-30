package main

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/google/uuid"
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

// TestRewrapCommand: the command moves the keys of either store, reports what it did, and only counts with --dry-run.
func TestRewrapCommand(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		ctx := t.Context()
		oldHex, old := rewrapMaster(t, "o")
		newHex, _ := rewrapMaster(t, "n")
		otherHex, other := rewrapMaster(t, "x")
		register := func(id uuid.UUID, keys loom.KeyWrapper) {
			t.Helper()
			c, err := loom.New(loom.Config{DB: store.DB, SQLitePath: store.SQLitePath, Registry: billing.NewRegistry(), Keys: keys})
			if err != nil {
				t.Fatal(err)
			}
			if err := c.Migrate(ctx); err != nil {
				t.Fatal(err)
			}
			if err := c.Dispatch(ctx, &billinggen.RegisterPayee{
				CommandBase: loom.CommandBase{AggregateID: id, Namespace: "default"}, Name: "Ada", Tin: "123-45-6789", TinLast4: "6789", BankToken: "tok",
			}); err != nil {
				t.Fatal(err)
			}
			if err := c.Close(ctx); err != nil {
				t.Fatal(err)
			}
		}
		database := []string{"--sqlite", store.SQLitePath}
		if store.DB != nil {
			c := store.DB.Config().ConnConfig // its database is not that of its connection string
			database = []string{"--db", fmt.Sprintf("host='%s' port=%d user='%s' password='%s' dbname='%s'", c.Host, c.Port, c.User, c.Password, c.Database)}
		}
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
