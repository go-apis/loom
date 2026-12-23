package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/url"
	"path/filepath"
	"strings"
	"time"

	"github.com/go-apis/loom"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

const workflowUsage = `usage: loom workflow status --service NAME --namespace NS (--sqlite FILE | --postgres)
       loom workflow inspect --service NAME --namespace NS --aggregate NAME --id UUID [--agent NAME] (--sqlite FILE | --postgres)
`

var errWorkflowRead = errors.New("workflow: cannot read the requested scope. Check database access, schema migration and stored metadata")

func runWorkflow(ctx context.Context, args []string, out io.Writer) error {
	if len(args) == 1 && (args[0] == "--help" || args[0] == "-h") {
		_, err := io.WriteString(out, workflowUsage)
		return err
	}
	if len(args) == 0 || (args[0] != "status" && args[0] != "inspect") {
		return errors.New("workflow requires status or inspect. See loom workflow --help")
	}
	action := args[0]
	flags := flag.NewFlagSet("workflow "+action, flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	service := flags.String("service", "", "exact service")
	namespace := flags.String("namespace", "", "exact namespace")
	sqlite := flags.String("sqlite", "", "existing SQLite file")
	postgres := flags.Bool("postgres", false, "use the PostgreSQL environment")
	var aggregate, rawID, agent string
	if action == "inspect" {
		flags.StringVar(&aggregate, "aggregate", "", "exact aggregate")
		flags.StringVar(&rawID, "id", "", "workflow aggregate ID")
		flags.StringVar(&agent, "agent", "", "read one agent request, operation number and timing")
	}
	if err := flags.Parse(args[1:]); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			_, err := io.WriteString(out, workflowUsage)
			return err
		}
		return fmt.Errorf("workflow: %w", err)
	}
	if flags.NArg() != 0 || strings.TrimSpace(*service) == "" || strings.TrimSpace(*namespace) == "" ||
		*namespace == "*" || (*sqlite != "") == *postgres {
		return errors.New("workflow requires an exact service and namespace and one of --sqlite FILE or --postgres")
	}
	var id uuid.UUID
	if action == "inspect" {
		var err error
		id, err = uuid.Parse(rawID)
		if strings.TrimSpace(aggregate) == "" || err != nil || id == uuid.Nil {
			return errors.New("workflow inspect requires --aggregate NAME and --id UUID")
		}
	}

	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	cfg := loom.Config{Registry: &loom.Registry{Service: *service}, Generation: -1}
	if *postgres {
		poolConfig, err := pgxpool.ParseConfig("")
		if err != nil {
			return errors.New("workflow: invalid PostgreSQL configuration")
		}
		poolConfig.ConnConfig.RuntimeParams["default_transaction_read_only"] = "on"
		pool, err := pgxpool.NewWithConfig(ctx, poolConfig)
		if err != nil {
			return errWorkflowRead
		}
		defer pool.Close()
		cfg.DB = pool
	} else {
		path, err := filepath.Abs(*sqlite)
		if err != nil {
			return err
		}
		cfg.SQLitePath = (&url.URL{Scheme: "file", Path: path, RawQuery: "mode=ro"}).String()
	}
	c, err := loom.New(cfg)
	if err != nil {
		return errWorkflowRead
	}
	var report strings.Builder
	if action == "status" {
		st, err := c.NamespaceLoopsStatus(ctx, *namespace)
		if err != nil {
			return errWorkflowRead
		}
		fmt.Fprintf(&report, "service=%q namespace=%q instances=%d ready=%d leased=%d expired_leases=%d failing=%d parked=%d\n",
			*service, *namespace, st.Instances, st.Ready, st.Leased, st.ExpiredLeases, st.Failing, st.Parked)
		for _, sample := range []struct {
			label string
			loop  *loom.ReadyLoop
		}{{"oldest_due", st.OldestDue}, {"oldest_ready", st.OldestReady}} {
			if sample.loop != nil {
				fmt.Fprintf(&report, "%s aggregate=%q id=%s at=%s\n",
					sample.label, sample.loop.Aggregate, sample.loop.ID, sample.loop.NextLook.UTC().Format(time.RFC3339Nano))
			}
		}
		for _, parked := range st.ParkedLoops {
			fmt.Fprintf(&report, "parked aggregate=%q id=%s ", parked.Aggregate, parked.ID)
			writeWorkflowAction(&report, parked.NextAction)
		}
	} else if agent != "" {
		record, err := c.Agent(ctx, aggregate, *namespace, id, agent)
		if err != nil {
			return errWorkflowRead
		}
		if record == nil {
			return fmt.Errorf("no agent request in the requested scope: %w", loom.ErrWorkflowInactive)
		}
		fmt.Fprintf(&report, "service=%q namespace=%q aggregate=%q id=%s agent=%q\n", *service, *namespace, aggregate, id, agent)
		writeWorkflowAgent(&report, *record, time.Now())
	} else {
		due, ok, err := c.LoopDue(ctx, aggregate, *namespace, id)
		if err != nil {
			return errWorkflowRead
		}
		if !ok {
			return fmt.Errorf("no active workflow row. Outcome unavailable: %w", loom.ErrWorkflowInactive)
		}
		lease, worker, leaseDeadline := "none", "none", "none"
		if due.LeasedUntil != nil {
			lease = "live"
			if due.LeaseExpired {
				lease = "expired"
			}
			worker, leaseDeadline = workflowLabel(due.Worker), workflowTime(due.LeasedUntil)
		}
		fmt.Fprintf(&report, "service=%q namespace=%q aggregate=%q id=%s\n", *service, *namespace, aggregate, id)
		fmt.Fprintf(&report, "ready=%t lease=%s worker=%s lease_until=%s failures=%d parked=%t\n",
			due.Ready, lease, worker, leaseDeadline, due.Failures, due.Parked)
		fmt.Fprintf(&report, "next_look=%s ", workflowTime(&due.NextLook))
		writeWorkflowAction(&report, due.NextAction)
	}
	_, err = io.WriteString(out, report.String())
	return err
}

func writeWorkflowAgent(out *strings.Builder, record loom.AgentRecord, now time.Time) {
	fmt.Fprintf(out, "status=%s attempt=%d deadline=%s\n", record.Status, record.Attempt, workflowTime(&record.Deadline))
	if record.Ask.Operation != 0 {
		fmt.Fprintf(out, "operation=%d\n", record.Ask.Operation)
	}
	timing := record.Timing
	if timing == nil {
		return
	}
	elapsed := record.ElapsedAt(now)
	fmt.Fprintf(out, "limit=%s overall_deadline=%s queue_age=%s attempt_runtime=%s heartbeat_silence=%s progress_silence=%s\n",
		timing.Limit, workflowTime(&timing.OverallDeadline), elapsed.QueueAge, workflowDuration(elapsed.AttemptRuntime),
		workflowDuration(elapsed.HeartbeatSilence), workflowDuration(elapsed.ProgressSilence))
	fmt.Fprintf(out, "started_at=%s last_heartbeat=%s last_progress=%s\n",
		workflowTime(timing.StartedAt), workflowTime(timing.LastHeartbeat), workflowTime(timing.LastProgress))
	if record.Status == loom.AgentExpired {
		failure := record.Failure()
		fmt.Fprintf(out, "timeout=%s reason=%q remote_end_recorded=%t offer_uncertain=%t\n",
			failure.Code, failure.Remedy, timing.RemoteEnded, record.OfferUncertain)
	}
}

func workflowDuration(value *time.Duration) string {
	if value == nil {
		return "unavailable"
	}
	return value.String()
}

func writeWorkflowAction(out *strings.Builder, action loom.LoopAction) {
	fmt.Fprintf(out, "next_action=%s wait=%s owner=%s deadline=%s",
		action.Kind, workflowLabel(action.Wait), workflowLabel(action.Owner), workflowTime(action.Deadline))
	if action.Reason != "" {
		fmt.Fprintf(out, " reason=%s", action.Reason)
	}
	out.WriteByte('\n')
}

func workflowLabel(value string) string {
	if value == "" {
		return "unavailable"
	}
	return fmt.Sprintf("%q", value)
}

func workflowTime(value *time.Time) string {
	if value == nil {
		return "unavailable"
	}
	return value.UTC().Format(time.RFC3339Nano)
}
