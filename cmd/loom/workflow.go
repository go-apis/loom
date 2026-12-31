package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/url"
	"path/filepath"
	"strings"
	"time"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/cli/workflow"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

const workflowUsage = `usage: loom workflow status --service NAME --namespace NS (--sqlite FILE | --postgres)
       loom workflow inspect --service NAME --namespace NS --aggregate NAME --id UUID [--agent NAME | --operation ID [--format summary|json] | --open] (--sqlite FILE | --postgres)
       loom workflow retries --service NAME --namespace NS [--process NAME] [--aggregate NAME] [--id UUID] [--limit N] [--after CURSOR] (--sqlite FILE | --postgres)
       loom workflow versions --service NAME (--sqlite FILE | --postgres)
       loom workflow <migrate|redrive> --help (application-bound operator command)

inspect --open adds what is open on the instance, and the token that a migration of it takes.
retries lists the process reactions that wait to run again, and inspect those of its instance. The reason
is the application's own text.
versions counts the open work at each version of a loop or a process, over all namespaces of the service.
A build may drop a loop's version that it counts nothing at.
`

var errWorkflowRead = errors.New("workflow: cannot read the requested scope. Check database access, schema migration and stored metadata")

func runWorkflow(ctx context.Context, args []string, out io.Writer) error {
	if len(args) == 1 && (args[0] == "--help" || args[0] == "-h") {
		_, err := io.WriteString(out, workflowUsage)
		return err
	}
	if len(args) > 0 && (args[0] == "migrate" || args[0] == "redrive") {
		return workflow.Run(ctx, nil, args, out)
	}
	if len(args) == 0 || (args[0] != "status" && args[0] != "inspect" && args[0] != "retries" && args[0] != "versions") {
		return errors.New("workflow requires status, inspect, retries, versions, migrate or redrive. See loom workflow --help")
	}
	action := args[0]
	flags := flag.NewFlagSet("workflow "+action, flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	service := flags.String("service", "", "exact service")
	namespace := new(string)
	if action != "versions" {
		flags.StringVar(namespace, "namespace", "", "exact namespace")
	}
	sqlite := flags.String("sqlite", "", "existing SQLite file")
	postgres := flags.Bool("postgres", false, "use the PostgreSQL environment")
	var aggregate, rawID, agent, operation, format string
	var waiting loom.RetryFilter
	var open bool
	if action == "inspect" || action == "retries" {
		flags.StringVar(&aggregate, "aggregate", "", "exact aggregate")
		flags.StringVar(&rawID, "id", "", "workflow aggregate ID")
	}
	if action == "retries" {
		flags.StringVar(&waiting.Process, "process", "", "exact process")
		flags.IntVar(&waiting.Limit, "limit", 100, "reactions to list, at most 1000")
		flags.StringVar(&waiting.After, "after", "", "cursor that the page before ended with")
	}
	if action == "inspect" {
		flags.StringVar(&agent, "agent", "", "read one agent request, operation number and timing")
		flags.StringVar(&operation, "operation", "", "read one grouped operation")
		flags.BoolVar(&open, "open", false, "print what is open on the instance, and its token")
		flags.StringVar(&format, "format", "", "operation view format (summary or json)")
	}
	if err := flags.Parse(args[1:]); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			_, err := io.WriteString(out, workflowUsage)
			return err
		}
		return fmt.Errorf("workflow: %w", err)
	}
	if action == "versions" {
		// A version is dropped for the whole service, so a count of one
		// namespace would mislead.
		if flags.NArg() != 0 || strings.TrimSpace(*service) == "" || (*sqlite != "") == *postgres {
			return errors.New("workflow versions requires an exact service and one of --sqlite FILE or --postgres")
		}
	} else if flags.NArg() != 0 || strings.TrimSpace(*service) == "" || strings.TrimSpace(*namespace) == "" ||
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
		if (operation != "" && (agent != "" || strings.TrimSpace(operation) == "")) ||
			(format != "" && (operation == "" || (format != "summary" && format != "json"))) {
			return errors.New("workflow inspect requires one of --agent or --operation when specified, and --format summary|json requires --operation")
		}
		if open && (agent != "" || operation != "") {
			return errors.New("workflow inspect takes --open for the whole instance, without --agent or --operation")
		}
	}

	if action == "retries" {
		var err error
		if rawID != "" {
			if id, err = uuid.Parse(rawID); err != nil || id == uuid.Nil {
				return errors.New("workflow retries requires a UUID for --id")
			}
		}
		if waiting.Limit < 1 || waiting.Limit > 1000 {
			return errors.New("workflow retries requires a --limit from 1 to 1000")
		}
	}
	waiting.Namespace, waiting.Aggregate, waiting.ID = *namespace, aggregate, id

	limit := 15 * time.Second
	if action == "versions" {
		limit = time.Minute // it reads the whole journal of effects
	}
	ctx, cancel := context.WithTimeout(ctx, limit)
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
	if action == "versions" {
		counts, err := c.WorkflowVersions(ctx)
		if err != nil {
			return errWorkflowRead
		}
		writeWorkflowVersions(&report, *service, counts)
	} else if action == "status" {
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
	} else if action == "retries" {
		page, err := c.Retries(ctx, waiting)
		if err != nil {
			return errWorkflowRead
		}
		fmt.Fprintf(&report, "service=%q namespace=%q waiting_reactions=%d more=%t\n", *service, *namespace, len(page.Items), page.Next != "")
		writeWorkflowRetries(&report, page)
		if page.Next != "" {
			fmt.Fprintf(&report, "next_page --after %q\n", page.Next)
		}
	} else if operation != "" {
		view, found, err := c.OperationView(ctx, loom.ChildRef{Aggregate: aggregate, Namespace: *namespace, ID: id}, operation)
		if errors.Is(err, loom.ErrOperationHistoryGap) {
			return errors.New("workflow: operation history has a revision gap. Run Client.Migrate for this service after stopping older writers. If the gap persists, check the operation history backup")
		}
		if err != nil {
			return errWorkflowRead
		}
		if !found {
			return fmt.Errorf("no operation run in the requested scope: %w", loom.ErrWorkflowInactive)
		}
		now := time.Now().UTC()
		if format == "json" {
			return json.NewEncoder(out).Encode(struct {
				loom.OperationView
				ObservedAt time.Time `json:"observed_at"`
			}{view, now})
		}
		fmt.Fprintf(&report, "service=%q namespace=%q aggregate=%q id=%s\n", *service, *namespace, aggregate, id)
		writeWorkflowOperation(&report, view, now)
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
		// An instance need not be a loop to have reactions that wait.
		waiting.Limit = 20
		retries, err := c.Retries(ctx, waiting)
		if err != nil {
			return errWorkflowRead
		}
		if !ok && len(retries.Items) == 0 {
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
		if ok {
			fmt.Fprintf(&report, "ready=%t lease=%s worker=%s lease_until=%s failures=%d parked=%t\n",
				due.Ready, lease, worker, leaseDeadline, due.Failures, due.Parked)
			fmt.Fprintf(&report, "next_look=%s ", workflowTime(&due.NextLook))
			writeWorkflowAction(&report, due.NextAction)
			if open {
				in, found, err := c.InspectWorkflow(ctx, loom.ChildRef{Aggregate: aggregate, Namespace: *namespace, ID: id})
				if err != nil {
					return errWorkflowRead
				}
				if found {
					writeWorkflowOpen(&report, in)
				}
			}
		} else {
			report.WriteString("loop=none\n")
		}
		writeWorkflowRetries(&report, retries)
		if retries.Next != "" {
			report.WriteString("more reactions wait: list them with loom workflow retries\n")
		}
	}
	_, err = io.WriteString(out, report.String())
	return err
}

// writeWorkflowOpen names what a migration of the instance has to name, and the
// stored commands, which it does not.
func writeWorkflowOpen(out *strings.Builder, in loom.WorkflowInspection) {
	fmt.Fprintf(out, "version=%d token=%s\n", in.Version, in.Token)
	for _, w := range in.Open.Waits {
		fmt.Fprintf(out, "open wait=%q owner=%q deadline=%s\n", w.Name, w.Owner, workflowTime(&w.Deadline))
	}
	for _, a := range in.Open.Approvals {
		fmt.Fprintf(out, "open approval=%q role=%q deadline=%s\n", a.Name, a.Owner, workflowTime(a.Deadline))
	}
	for _, a := range in.Open.Agents {
		fmt.Fprintf(out, "open agent=%q attempt=%d deadline=%s\n", a.Name, a.Attempt, workflowTime(a.Deadline))
	}
	for _, r := range in.Open.Resources {
		fmt.Fprintf(out, "open resource=%q attempt=%d status=%s\n", r.Name, r.Attempt, r.Status)
	}
	for _, o := range in.Open.Operations {
		fmt.Fprintf(out, "open operation=%q version=%d revision=%d\n", o.Name, o.Version, o.Revision)
	}
	for _, s := range in.Open.Commands {
		fmt.Fprintf(out, "stored command=%q in=%s version=%d at=%s\n", s.Name, s.Owner, s.Version, workflowTime(s.Deadline))
	}
}

func writeWorkflowVersions(out *strings.Builder, service string, counts []loom.WorkflowVersion) {
	var open, held int64
	for _, v := range counts {
		open, held = open+v.Open, held+v.Held
	}
	fmt.Fprintf(out, "service=%q open=%d held=%d\n", service, open, held)
	for _, v := range counts {
		fmt.Fprintf(out, "%s name=%q version=%d open=%d", v.Kind, v.Name, v.Version, v.Open)
		if v.Kind == "loop" {
			fmt.Fprintf(out, " held=%d", v.Held)
		}
		out.WriteByte('\n')
	}
}

func writeWorkflowRetries(out *strings.Builder, page loom.RetryPage) {
	for _, r := range page.Items {
		next := "running"
		if !r.Running {
			next = workflowTime(r.NextAt)
		}
		answer := "error"
		if r.LeaseWait {
			answer = "effect_lease"
		} else if r.NotYet {
			answer = "not_yet"
		}
		fmt.Fprintf(out, "waiting process=%q event=%q position=%s:%d aggregate=%q id=%s attempts=%d max_attempts=%d total_attempts=%d next=%s answer=%s reason=%q\n",
			r.Process, r.Event, r.Service, r.Position, r.Aggregate, r.ID, r.Attempts, r.MaxAttempts, r.TotalAttempts, next, answer, r.Reason)
	}
}

func writeWorkflowOperation(out *strings.Builder, view loom.OperationView, at time.Time) {
	fmt.Fprintf(out, "operation=%q verdict=%s joined=%t revision=%d policy_revision=%q owner=%q elapsed=%s history_complete=%t\n",
		view.ID, view.Verdict, view.Joined, view.Revision, view.PolicyRevision, view.Owner, workflowOperationElapsed(view.OperationWallTime, at), view.HistoryComplete)
	if h := view.Hold; h != nil {
		fmt.Fprintf(out, "hold=%s since=%s release=%d", h.Code, workflowTime(&h.Since), h.Release)
		if h.Child != "" {
			fmt.Fprintf(out, " child=%q", h.Child)
		}
		fmt.Fprintf(out, " reason=%q owner=%q by=%s next=%q\n", h.Reason, h.Owner, workflowTime(&h.Deadline), h.Remedy)
	}
	for _, group := range view.Groups {
		fmt.Fprintf(out, "\n### %q (%q) verdict=%s settled=%t elapsed=%s\n\n",
			workflowOperationHeading(group.Heading, group.ID), group.ID, group.Verdict, group.Settled, workflowOperationElapsed(group.OperationWallTime, at))
		for _, child := range group.Children {
			check := "- [ ] "
			if child.Status == loom.OperationSucceeded && !child.Blocking {
				check = "- [x] "
			}
			fmt.Fprintf(out, "%s%q (%q) %s status=%s attempt=%d elapsed=%s", check,
				workflowOperationHeading(child.Heading, child.ID), child.ID, child.Requirement, child.Status, child.Attempt,
				workflowOperationElapsed(child.OperationWallTime, at))
			if child.Control != "" {
				fmt.Fprintf(out, " control=%s", child.Control)
			}
			if child.Blocking {
				out.WriteString(" blocking")
			}
			if child.Reason != "" {
				fmt.Fprintf(out, " reason=%q", child.Reason)
			}
			if len(child.WaitingOn) > 0 {
				fmt.Fprintf(out, " waiting_on=%q", child.WaitingOn)
			}
			if child.Status == loom.OperationRetryWait && child.Failure != nil {
				fmt.Fprintf(out, " retry_at=%s", workflowTime(&child.Failure.RetryAt))
			}
			out.WriteByte('\n')
			for _, attempt := range child.Attempts {
				fmt.Fprintf(out, "  - attempt=%d status=%s elapsed=%s", attempt.Number, attempt.Status, workflowOperationElapsed(attempt.OperationWallTime, at))
				if attempt.Reason != "" {
					fmt.Fprintf(out, " reason=%q", attempt.Reason)
				}
				if len(attempt.Evidence) > 0 {
					fmt.Fprintf(out, " evidence=%q", attempt.Evidence)
				}
				out.WriteByte('\n')
			}
		}
	}
}

func workflowOperationHeading(heading, id string) string {
	if heading == "" {
		return id
	}
	return heading
}

func workflowOperationElapsed(timing loom.OperationWallTime, at time.Time) string {
	if elapsed, ok := timing.ElapsedAt(at); ok {
		return elapsed.String()
	}
	return "unavailable"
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
	if h := action.Hold; h != nil {
		fmt.Fprintf(out, " version=%d carries=%v since=%s remedy=%q", h.Version, h.Carries, workflowTime(&h.Since), h.Remedy)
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
