// Package resources implements the operator's resources command: it lists,
// releases, reconciles, resolves and reauthorizes a service's held resources,
// and settles the grants that a restored store has forgotten.
//
// Bound to the application's client it does all of that through the client's
// operator methods, which audit what they decide. Without one it only lists,
// from a running service's resources endpoint. It authorizes nobody: ship it
// only to trusted operators.
package resources

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/go-apis/loom"
)

const usage = `usage: resources list [--driver D] [--status S] [--namespace NS] [--limit N] [--json] [--url URL]
       resources list --aggregate A --namespace NS --id UUID [--resource NAME] [--driver D] [--status S] [--json]
       resources release TARGET --actor WHO --reason WHY --confirm OUTSIDE
       resources resolve TARGET --epoch N --terminated --no-pending-launch AUTHORITY --confirm OUTSIDE
       resources reauthorize --aggregate A --namespace NS --id UUID --resource NAME --generation N AUTHORITY --confirm UUID/NAME
       resources settle-grant --aggregate A --namespace NS --id UUID --resource NAME AUTHORITY --confirm UUID/NAME
       resources reconcile
       resources reconcile (--bind | --trust | --reset-trust) AUTHORITY

TARGET is --aggregate A --namespace NS --id UUID --resource NAME --incarnation UUID --attempt N, as list shows the attempt.
OUTSIDE is the attempt's outside name, and confirms the target. On a quarantined store release also takes
UUID/NAME there, since a backup may not hold the attempt.
AUTHORITY is --installation UUID [--host ID] --binding-incarnation UUID --actor WHO --reason WHY --evidence REF.
Take the installation and host from a record kept apart from the service, and the binding incarnation from reconcile.
--bind needs no binding incarnation, and --reset-trust no evidence.

next="operator_release" in list means that no loop will release the attempt: its loop has ended, or this build has
none of that aggregate. Release it, unless another build still has the loop.

After a restore: reconcile --reset-trust, then release everything revoked since the backup and settle-grant every
grant used since, both from the exported audit, and only then reconcile --trust. With a backup from before the
first binding, or without any backup, do the same between reconcile --bind and --trust.

reconcile alone reports how the drivers' inventories differ from the store, and changes nothing. While a driver
refuses its inventory it still prints bound, trusted and incarnation, and the difference for the drivers under
compared, and fails with refused_inventory.
--trust ends the quarantine by driver. If some are refused it prints the others under trusted_drivers, and fails:
correct what the error names, and trust again. A store that an older Loom trusted needs it once, without a reset.
--trust lists as superseded the attempts that an adopted later one proves to have been released.
On SQLite, while a controller in another process holds the lock in ResourceStateDir, list and reconcile
alone say so, and the others are refused with refused_controller_running.
Only list --url works without the application's client. The other commands belong in its operator binary.
`

const maxListBytes = 32 << 20

var httpClient = &http.Client{Timeout: 45 * time.Second}

type command struct {
	client *loom.Client
	out    io.Writer
	name   string
	flags  *flag.FlagSet

	owner        loom.ResourceOwner
	id           string
	incarnation  string
	attempt      int
	confirm      string
	auth         loom.ResourceAuthority
	installation string
	binding      string
}

// Run handles the arguments following "resources". A nil client allows only
// list --url. An error names what was refused, and why, but never repeats an
// argument, a driver's text or a store's.
func Run(ctx context.Context, client *loom.Client, args []string, out io.Writer) error {
	if len(args) == 1 && (args[0] == "--help" || args[0] == "-h" || args[0] == "help") {
		_, err := io.WriteString(out, usage)
		return err
	}
	run := map[string]func(*command, context.Context, []string) error{
		"list": (*command).list, "release": (*command).release, "resolve": (*command).resolve,
		"reauthorize": (*command).reauthorize, "settle-grant": (*command).settleGrant, "reconcile": (*command).reconcile,
	}
	if len(args) == 0 || run[args[0]] == nil {
		return errors.New("resources requires list, release, reconcile, resolve, reauthorize or settle-grant. See resources --help")
	}
	c := &command{client: client, out: out, name: args[0], flags: flag.NewFlagSet("resources "+args[0], flag.ContinueOnError)}
	c.flags.SetOutput(io.Discard)
	err := run[args[0]](c, ctx, args[1:])
	if errors.Is(err, flag.ErrHelp) {
		_, err = io.WriteString(out, usage)
	}
	return err
}

func (c *command) errorf(format string, args ...any) error {
	return fmt.Errorf("resources "+c.name+": "+format, args...)
}

// failed words an error of the client's. Only a refusal's text is known to be
// safe, and only a refusal is known to have changed nothing.
func (c *command) failed(err error) error {
	if code := loom.ResourceRefusal(err); code != "" {
		return c.errorf("%s: %w", code, err)
	}
	if c.name == "list" {
		return c.errorf("the store could not be read. Check its access and migration")
	}
	return c.errorf("no answer from the store or the drivers, so the outcome is unknown. Read the resource again before repeating it")
}

// parse also checks that every flag in required was given a value.
func (c *command) parse(args []string, required ...string) error {
	if err := c.flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return err
		}
		return c.errorf("invalid arguments. See resources --help")
	}
	if c.flags.NArg() != 0 {
		return c.errorf("unexpected arguments. See resources --help")
	}
	if err := c.require(required...); err != nil {
		return err
	}
	for _, id := range []struct {
		name, text string
		dst        *uuid.UUID
	}{{"id", c.id, &c.owner.InstanceID}, {"installation", c.installation, &c.auth.InstallationID}, {"binding-incarnation", c.binding, &c.auth.Incarnation}} {
		if id.text == "" {
			continue
		}
		var err error
		if *id.dst, err = uuid.Parse(id.text); err != nil || *id.dst == uuid.Nil {
			return c.errorf("--%s must be a UUID", id.name)
		}
	}
	return nil
}

func (c *command) require(names ...string) error {
	given := c.given()
	var missing []string
	for _, name := range names {
		if !given[name] || strings.TrimSpace(c.flags.Lookup(name).Value.String()) == "" {
			missing = append(missing, "--"+name)
		}
	}
	if len(missing) > 0 {
		return c.errorf("requires %s", strings.Join(missing, ", "))
	}
	return nil
}

func (c *command) given() map[string]bool {
	given := map[string]bool{}
	c.flags.Visit(func(f *flag.Flag) { given[f.Name] = true })
	return given
}

func (c *command) needsClient() error {
	if c.client == nil {
		return c.errorf("this needs the application's client. Run it from the service's operator binary, which links cli/resources")
	}
	return nil
}

func (c *command) ownerFlags() {
	c.flags.StringVar(&c.owner.Aggregate, "aggregate", "", "exact aggregate")
	c.flags.StringVar(&c.owner.Namespace, "namespace", "", "exact namespace")
	c.flags.StringVar(&c.id, "id", "", "instance UUID")
	c.flags.StringVar(&c.owner.Resource, "resource", "", "resource name")
}

func (c *command) targetFlags() []string {
	c.ownerFlags()
	c.flags.StringVar(&c.incarnation, "incarnation", "", "the attempt's incarnation")
	c.flags.IntVar(&c.attempt, "attempt", 0, "attempt number")
	c.flags.StringVar(&c.confirm, "confirm", "", "what the command is about to act on")
	return []string{"aggregate", "namespace", "id", "resource", "incarnation", "attempt", "confirm"}
}

func (c *command) actorFlags() []string {
	c.flags.StringVar(&c.auth.Actor, "actor", "", "who decides")
	c.flags.StringVar(&c.auth.Reason, "reason", "", "why, for the audit")
	return []string{"actor", "reason"}
}

func (c *command) authorityFlags() []string {
	c.flags.StringVar(&c.installation, "installation", "", "installation UUID, from an independent record")
	c.flags.StringVar(&c.auth.HostID, "host", "", "host, from an independent record")
	c.flags.StringVar(&c.binding, "binding-incarnation", "", "the binding's incarnation")
	c.flags.StringVar(&c.auth.Evidence, "evidence", "", "reference to the evidence")
	return append(c.actorFlags(), "installation")
}

// target reads the attempt the flags name and checks the confirmation. An
// attempt that is not there is left for the client to refuse, on record. A
// release on a quarantined store may be of one that the backup does not hold:
// then the resource confirms it.
func (c *command) target(ctx context.Context) (loom.ResourceTarget, error) {
	t := loom.ResourceTarget{ResourceOwner: c.owner, Attempt: c.attempt}
	var err error
	if t.Incarnation, err = uuid.Parse(c.incarnation); err != nil {
		return t, c.errorf("--incarnation must be a UUID")
	}
	if c.attempt < 1 {
		return t, c.errorf("--attempt must be positive")
	}
	forgotten := false
	if c.name == "release" {
		binding, bound, err := c.client.ResourceBinding(ctx)
		if err != nil {
			return t, c.errorf("the binding could not be read, so nothing was changed")
		}
		if forgotten = bound && !binding.Trusted; forgotten && c.confirm == c.resource() {
			return t, nil
		}
	}
	all, err := c.client.Resources(ctx, c.owner.Aggregate, c.owner.Namespace, c.owner.InstanceID)
	if err != nil {
		return t, c.errorf("the target could not be read, so nothing was changed")
	}
	for _, r := range all {
		if r.Name == c.owner.Resource && r.Attempt == t.Attempt && r.Incarnation == t.Incarnation.String() {
			if r.Outside != c.confirm {
				return t, c.errorf("--confirm is not the outside name of this attempt, so nothing was changed")
			}
			forgotten = false
		}
	}
	if forgotten {
		return t, c.errorf("the store does not hold this attempt, so --confirm must be the UUID/NAME of the resource. Nothing was changed")
	}
	return t, nil
}

// resource is what confirms a decision about a resource as a whole.
func (c *command) resource() string { return c.owner.InstanceID.String() + "/" + c.owner.Resource }

func (c *command) print(v any) error {
	enc := json.NewEncoder(c.out)
	enc.SetIndent("", "  ")
	return enc.Encode(v)
}

type applied struct {
	Action            string `json:"action"`
	Outcome           string `json:"outcome"`
	BarrierGeneration uint64 `json:"barrier_generation,omitempty"`
}

func (c *command) release(ctx context.Context, args []string) error {
	if err := c.parse(args, append(c.targetFlags(), c.actorFlags()...)...); err != nil {
		return err
	}
	if err := c.needsClient(); err != nil {
		return err
	}
	target, err := c.target(ctx)
	if err != nil {
		return err
	}
	generation, err := c.client.ReleaseResource(ctx, target, c.auth.Actor, c.auth.Reason)
	if err != nil {
		return c.failed(err)
	}
	return c.print(applied{c.name, "applied", generation})
}

func (c *command) resolve(ctx context.Context, args []string) error {
	required := append(c.targetFlags(), c.authorityFlags()...)
	var r loom.ResourceResolution
	c.flags.Uint64Var(&r.ClaimEpoch, "epoch", 0, "the attempt's claim epoch")
	c.flags.BoolVar(&r.Terminated, "terminated", false, "whatever the start created has ended")
	c.flags.BoolVar(&r.NoPendingLaunch, "no-pending-launch", false, "the start can no longer take effect")
	if err := c.parse(args, append(required, "binding-incarnation", "epoch")...); err != nil {
		return err
	}
	if err := c.needsClient(); err != nil {
		return err
	}
	var err error
	if r.ResourceTarget, err = c.target(ctx); err != nil {
		return err
	}
	// Missing evidence or proof is refused by the client, which records that.
	if err := c.client.ResolveResource(ctx, r, c.auth); err != nil {
		return c.failed(err)
	}
	return c.print(applied{Action: c.name, Outcome: "applied"})
}

func (c *command) reauthorize(ctx context.Context, args []string) error {
	c.ownerFlags()
	generation := c.flags.Uint64("generation", 0, "the barrier's current generation")
	c.flags.StringVar(&c.confirm, "confirm", "", "UUID/NAME of the resource")
	required := append(c.authorityFlags(), "aggregate", "namespace", "id", "resource", "binding-incarnation", "generation", "confirm")
	if err := c.parse(args, required...); err != nil {
		return err
	}
	if err := c.needsClient(); err != nil {
		return err
	}
	if c.confirm != c.resource() {
		return c.errorf("--confirm is not the UUID/NAME of this resource, so nothing was changed")
	}
	cleared, err := c.client.ReauthorizeResource(ctx, c.owner, *generation, c.auth)
	if err != nil {
		return c.failed(err)
	}
	return c.print(applied{c.name, "applied", cleared})
}

// settleGrant records a grant that was used before the store was restored.
func (c *command) settleGrant(ctx context.Context, args []string) error {
	c.ownerFlags()
	c.flags.StringVar(&c.confirm, "confirm", "", "UUID/NAME of the resource")
	required := append(c.authorityFlags(), "aggregate", "namespace", "id", "resource", "binding-incarnation", "evidence", "confirm")
	if err := c.parse(args, required...); err != nil {
		return err
	}
	if err := c.needsClient(); err != nil {
		return err
	}
	if c.confirm != c.resource() {
		return c.errorf("--confirm is not the UUID/NAME of this resource, so nothing was changed")
	}
	if err := c.client.SettleResourceGrant(ctx, c.owner, c.auth); err != nil {
		return c.failed(err)
	}
	return c.print(applied{Action: "settle_grant", Outcome: "applied"})
}

// beforeTrust is what the store cannot know that it needs. The guide says it in
// the same words, for the first binding and for a restore.
const beforeTrust = "before --trust: if this store replaces one that was lost, restored from a backup (also one from before its first binding) " +
	"or begun without any backup, release everything that the exported audit shows as revoked since that backup, or ever if there is none, " +
	"and settle-grant every grant used since. The store cannot tell what it has forgotten. " +
	"See 'Backup restore and trust reset' in docs/notes/held-resources.md"

type reconciled struct {
	Action      string   `json:"action"`
	Outcome     string   `json:"outcome"`
	Incarnation string   `json:"incarnation,omitempty"`
	Trusted     bool     `json:"trusted"`                   // every driver
	Drivers     []string `json:"trusted_drivers,omitempty"` // that this trusted, if others were refused
	Adopted     []string `json:"adopted,omitempty"`
	Missing     []string `json:"missing,omitempty"`
	Superseded  []string `json:"superseded,omitempty"` // proven released by a later attempt that was adopted
	Unaccounted []string `json:"unaccounted,omitempty"`
	Next        string   `json:"next,omitempty"` // what the operator has to do now
}

func (c *command) reconcile(ctx context.Context, args []string) error {
	required := c.authorityFlags()
	bind := c.flags.Bool("bind", false, "provision the store for this installation and host")
	trust := c.flags.Bool("trust", false, "end the quarantine of each driver whose inventory the store accounts for")
	reset := c.flags.Bool("reset-trust", false, "quarantine the store, after a restore")
	if err := c.parse(args); err != nil {
		return err
	}
	if err := c.needsClient(); err != nil {
		return err
	}
	modes := 0
	for _, mode := range []bool{*bind, *trust, *reset} {
		if mode {
			modes++
		}
	}
	if modes == 0 {
		if len(c.given()) > 0 {
			return c.errorf("without --bind, --trust or --reset-trust it only reports, and takes no other flag")
		}
		report, err := c.client.InspectResourceInventory(ctx)
		if refusal := loom.ResourceRefusal(err); refusal == "refused_inventory" {
			if len(report.Compared) > 0 {
				return errors.Join(c.failed(err), c.print(struct {
					Outcome string `json:"outcome"`
					loom.ResourceInventory
					Controller string `json:"controller,omitempty"`
				}{refusal, report, c.controller()}))
			}
			// Nothing was compared, but --reset-trust and reauthorize need the
			// incarnation, and no other command shows it.
			unprinted := c.print(struct {
				Outcome     string `json:"outcome"`
				Bound       bool   `json:"bound"`
				Trusted     bool   `json:"trusted"`
				Incarnation string `json:"incarnation,omitempty"`
				Controller  string `json:"controller,omitempty"`
			}{refusal, report.Bound, report.Trusted, report.Incarnation, c.controller()})
			if unprinted != nil {
				return errors.Join(c.failed(err), unprinted)
			}
			return c.failed(err)
		}
		if err != nil {
			return c.failed(err)
		}
		return c.print(struct {
			loom.ResourceInventory
			Controller string `json:"controller,omitempty"`
		}{report, c.controller()})
	}
	if modes > 1 {
		return c.errorf("takes one of --bind, --trust and --reset-trust")
	}
	if !*bind {
		required = append(required, "binding-incarnation")
	}
	if !*reset {
		required = append(required, "evidence")
	}
	if err := c.require(required...); err != nil {
		return err
	}
	if *trust {
		found, err := c.client.TrustResources(ctx, c.auth)
		result := reconciled{Action: "trust", Outcome: "applied", Incarnation: c.auth.Incarnation.String(), Trusted: true,
			Adopted: found.Adopted, Missing: found.Missing, Superseded: found.Superseded, Unaccounted: found.Unaccounted}
		if err != nil {
			result.Outcome, result.Trusted, result.Drivers = loom.ResourceRefusal(err), false, found.Trusted
			err = c.failed(err)
			if result.Outcome == "" || len(found.Trusted)+len(found.Unaccounted) == 0 {
				return err
			}
		}
		return errors.Join(err, c.print(result))
	}
	action, operate := "bind", c.client.BindResources
	if *reset {
		action, operate = "reset_trust", c.client.ResetResourceTrust
	}
	binding, err := operate(ctx, c.auth)
	if err != nil {
		return c.failed(err)
	}
	next := ""
	if !binding.Trusted { // binding again leaves a trusted store as it is
		next = beforeTrust
	}
	return c.print(reconciled{Action: action, Outcome: "applied", Incarnation: binding.Incarnation.String(), Trusted: binding.Trusted, Next: next})
}

type listed struct {
	loom.ResourceList
	Barrier    *barrier `json:"barrier,omitempty"`
	Controller string   `json:"controller,omitempty"`
}

// controller is "running" while another process holds the controller lock of a
// SQLite store, "unknown" if that cannot be told, and empty if nobody does or
// there is no lock to ask.
func (c *command) controller() string {
	if c.client == nil {
		return ""
	}
	switch running, err := c.client.ResourceControllerElsewhere(); {
	case err != nil:
		return "unknown"
	case running:
		return "running"
	}
	return ""
}

type barrier struct {
	Barred      bool   `json:"barred"`
	Generation  uint64 `json:"generation"`
	LastAttempt int    `json:"last_attempt"`
}

func (c *command) list(ctx context.Context, args []string) error {
	c.ownerFlags()
	var filter loom.ResourceFilter
	c.flags.StringVar(&filter.Driver, "driver", "", "driver registration key")
	c.flags.StringVar(&filter.Status, "status", "", "attempt status")
	c.flags.IntVar(&filter.Limit, "limit", 0, "the most attempts to list")
	asJSON := c.flags.Bool("json", false, "print JSON")
	endpoint := c.flags.String("url", "", "full URL of a running service's resources endpoint")
	if err := c.parse(args); err != nil {
		return err
	}
	filter.Namespace = c.owner.Namespace
	given := c.given()
	instance := given["aggregate"] || given["id"] || given["resource"]
	var list listed
	var err error
	switch {
	case c.client == nil && *endpoint == "":
		return c.errorf("requires --url, or the application's client")
	case *endpoint != "" && (c.client != nil || instance):
		return c.errorf("--url lists what a running service holds, and takes no instance")
	case *endpoint != "":
		list.ResourceList, err = c.fetch(ctx, *endpoint, filter)
	case instance:
		if given["limit"] {
			return c.errorf("--limit does not apply to one instance")
		}
		if err := c.require("aggregate", "namespace", "id"); err != nil {
			return err
		}
		list, err = c.instance(ctx, filter)
	default:
		if list.ResourceList, err = c.client.ListResources(ctx, filter); err != nil {
			err = c.failed(err)
		}
	}
	if err != nil {
		return err
	}
	list.Controller = c.controller()
	if *asJSON {
		return c.print(list)
	}
	return c.table(list)
}

// instance lists every retained attempt of one instance, released ones too.
func (c *command) instance(ctx context.Context, f loom.ResourceFilter) (listed, error) {
	list := listed{ResourceList: loom.ResourceList{Service: c.client.Registry().Service, Items: []loom.ResourceInspection{}}}
	all, err := c.client.Resources(ctx, c.owner.Aggregate, c.owner.Namespace, c.owner.InstanceID)
	if err != nil {
		return list, c.failed(err)
	}
	for _, r := range all {
		if (c.owner.Resource == "" || r.Name == c.owner.Resource) && (f.Driver == "" || r.Scope.Driver == f.Driver) && (f.Status == "" || r.Status == f.Status) {
			list.Items = append(list.Items, r)
		}
	}
	list.Total = len(list.Items)
	if c.owner.Resource != "" {
		b, err := c.client.ResourceBarrier(ctx, c.owner)
		if err != nil {
			return list, c.failed(err)
		}
		list.Barrier = &barrier{b.Barred, b.Generation, b.LastAttempt}
	}
	return list, nil
}

func (c *command) fetch(ctx context.Context, endpoint string, f loom.ResourceFilter) (list loom.ResourceList, err error) {
	u, err := url.Parse(endpoint)
	if err != nil || u.Host == "" || u.Scheme != "http" && u.Scheme != "https" {
		return list, c.errorf("--url must be an HTTP(S) URL")
	}
	q := u.Query()
	for name, value := range map[string]string{"driver": f.Driver, "status": f.Status, "namespace": f.Namespace} {
		if value != "" {
			q.Set(name, value)
		}
	}
	if f.Limit != 0 {
		q.Set("limit", fmt.Sprint(f.Limit))
	}
	u.RawQuery = q.Encode()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return list, c.errorf("--url must be an HTTP(S) URL")
	}
	resp, err := httpClient.Do(req)
	if err != nil { // its text repeats the URL, which can hold credentials
		return list, c.errorf("the endpoint could not be reached")
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return list, c.errorf("the endpoint answered HTTP %d", resp.StatusCode)
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, maxListBytes)).Decode(&list); err != nil || list.Service == "" || list.Items == nil {
		return list, c.errorf("the endpoint did not answer a resource list")
	}
	return list, nil
}

func (c *command) table(list listed) error {
	var b strings.Builder
	fmt.Fprintf(&b, "service=%q resources=%d of %d\n", list.Service, len(list.Items), list.Total)
	switch list.Controller {
	case "running":
		b.WriteString("controller=running in another process: nothing can be changed from here\n")
	case "unknown":
		b.WriteString("controller=unknown: its lock could not be read\n")
	}
	at := func(name string, t *time.Time) {
		if t != nil {
			fmt.Fprintf(&b, " %s=%s", name, t.UTC().Format(time.RFC3339))
		}
	}
	for _, r := range list.Items {
		next := r.NextAction
		if next == "" {
			next = "none"
		}
		// Quoted, so that no text can pass for another field or line.
		fmt.Fprintf(&b, "%q attempt=%d status=%q next=%q driver=%q", r.Name, r.Attempt, r.Status, next, r.Scope.Driver)
		if r.Error != "" {
			fmt.Fprintf(&b, " error=%q", r.Error)
		}
		if r.ErrorDetail != "" {
			fmt.Fprintf(&b, " detail=%q", r.ErrorDetail)
		}
		if r.Queued {
			b.WriteString(" queued")
		}
		if r.Blocked {
			b.WriteString(" barred")
		}
		fmt.Fprintf(&b, "\n  aggregate=%q namespace=%q id=%q incarnation=%q epoch=%d barrier=%d\n  outside=%q\n  opened=%s",
			r.Aggregate, r.Namespace, r.InstanceID, r.Incarnation, r.ClaimEpoch, r.BarrierGeneration, r.Outside, r.OpenedAt.UTC().Format(time.RFC3339))
		at("confirmed", r.LastConfirmedAt)
		if r.Last != nil {
			fmt.Fprintf(&b, " last=%q", r.Last.State)
			if r.Last.ExitCode != nil {
				fmt.Fprintf(&b, " exit_code=%d", *r.Last.ExitCode)
			}
		}
		at("deadline", r.Deadline)
		at("ending_deadline", r.EndingDeadline)
		if r.WaitsFor != "" {
			fmt.Fprintf(&b, " waits_for=%q", r.WaitsFor)
		}
		b.WriteByte('\n')
		for _, n := range r.Notes {
			fmt.Fprintf(&b, "  note %q at=%s", n.What, n.At.UTC().Format(time.RFC3339))
			if n.ExitCode != nil {
				fmt.Fprintf(&b, " exit_code=%d", *n.ExitCode)
			}
			if n.Error != "" {
				fmt.Fprintf(&b, " error=%q", n.Error)
			}
			b.WriteByte('\n')
		}
	}
	if list.Barrier != nil {
		fmt.Fprintf(&b, "barrier barred=%t generation=%d last_attempt=%d\n", list.Barrier.Barred, list.Barrier.Generation, list.Barrier.LastAttempt)
	}
	_, err := io.WriteString(c.out, b.String())
	return err
}
