package loom

import (
	"cmp"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel/metric"
)

type Config struct {
	// StorageHealth controls on-demand logical event storage measurements.
	StorageHealth StorageHealthConfig

	// DB is the Postgres pool to store against. Exactly one of DB and
	// SQLitePath is required.
	DB *pgxpool.Pool

	// SQLitePath stores the service in a single SQLite file instead of
	// Postgres: no server, no pool, the right deployment for one process.
	// Exactly one of DB and SQLitePath is required.
	SQLitePath string

	// SQLiteListIndexes adds newest-first document list indexes for entities
	// and records during Migrate. Improves paging at the cost of extra writes.
	// Off by default; switching off does not drop installed indexes.
	SQLiteListIndexes bool

	// Cache enables revision-validated reads for selected public aggregates and entities.
	Cache CacheConfig

	// Retention archives the stored payloads of ended @loop instances
	// once their last event is this old, on PostgreSQL and SQLite. Zero
	// disables the fallback; @archive on an aggregate takes precedence.
	// History and the effects journal are preserved, not deleted.
	Retention time.Duration

	// RetentionDryRun disables automatic and manual archiving. Use
	// PreviewRetention to inspect a rollout before allowing any moves.
	RetentionDryRun bool

	// ArchiveStore enables reading remote archives. Use a dedicated private
	// gcs.Store. Set this on every reader before enabling ArchiveOffload.
	ArchiveStore ArchiveStore
	// ArchiveOffload moves local archives to ArchiveStore after each policy
	// sweep. False still allows manual OffloadArchives and remote reads.
	ArchiveOffload bool
	// ArchiveCacheBytes bounds the per-client ciphertext LRU. Zero uses 32 MiB;
	// a negative value disables the cache. Concurrent reads still coalesce.
	ArchiveCacheBytes int64
	// ArchiveCacheTTL limits reuse to five minutes by default.
	ArchiveCacheTTL time.Duration

	Bus      Bus
	Registry *Registry
	Logger   *slog.Logger

	// Keys wraps per-stream data keys for @pii fields. Required when the
	// schema declares any @pii field; see LocalKeys, and MultiKeys to move
	// from one master key to another, in the steps that Rewrap has.
	Keys KeyWrapper

	// Blobs stores uploaded files. Required when the schema declares any
	// upload; see gcs.New and NewDirBlobStore.
	Blobs BlobStore

	// ConflictRetries re-runs a Dispatch that lost an optimistic-concurrency
	// race, or that PostgreSQL aborted to break a deadlock (SQLSTATE 40P01),
	// against fresh state. Both draw on the one budget. Default 3.
	ConflictRetries int

	// LoopFailureLimit is how many looks in a row of a @loop instance
	// may fail before it is parked with a wait on its operators
	// (LoopState.ParkPast). Zero takes LoopFailureLimit (10). A negative
	// value disables parking for unclassified errors. Classified failures
	// still park, using the default limit when they request retries.
	LoopFailureLimit int

	// StepConcurrency caps how many projection/process runner steps may
	// run at once. A NOTIFY wakes every runner simultaneously (one per
	// read model + process — dozens on a wide schema), and unbounded
	// they saturate small connection pools and starve Dispatch of a
	// connection. Default: half the pool's MaxConns, floor 2.
	//
	// A process step that reacts may hold a connection and wait for another, as
	// a timer may (docs/cloud-run.md). If this is set above 1, Start refuses a pool without room
	// for that many beside one timer.
	// Only as many count as there are processes of the service's own events.
	StepConcurrency int

	// TimerConcurrency is how many due timers one client fires at a time.
	//
	// Whatever it is, also for one timer at a time: a handler, a reaction or any
	// other code must not wait, inside an open transaction, for something that a
	// timer or a process has to do first. The store cannot see such a wait, and it
	// can last for ever. Two examples: the transaction holds the row of a timer
	// that another timer cancels too, which then takes the only slot; or it cancels
	// more than 500 earlier timers of one instance and waits for a later one.
	// v0.223.0 got through both, so look for such code before you upgrade. Commit
	// first, then wait (docs/cloud-run.md, "Waits inside a transaction").
	//
	// Timers are commands from At and After, schedules, Every functions and @retry
	// reactions together. Zero (the default) is one, on every pool and on both
	// stores: each waits until the one before it has ended, so one that hangs
	// delays all the rest.
	//
	// Set it above 1 to fire them side by side. One that hangs then takes one of
	// these and delays none of the others while another is free. Functions and
	// reactions that run at once must guard what they share. Commands to the same aggregate
	// instance keep their due order, and so do an instance's events that one
	// process retries. On SQLite, which has one writer, commands take turns
	// whatever this says.
	//
	// As many processes react at once as Config.StepConcurrency says, whatever
	// this is. If more than one timer fires, each of them and each reaction may
	// hold two connections. What does not fit beside one connection to work with,
	// and those the client keeps for as long as it runs, is lowered, to 1 at the
	// least: Start logs a warning that says to what, and which MaxConns would do
	// (docs/cloud-run.md). Reactions to events of another service, redrives of
	// RedriveLadder and the looks of loops come on top: add 2 to MaxConns for each
	// that can run at once. On SQLite Loom opens the connections, and any number fits.
	TimerConcurrency int

	// RunnerIdlePoll is how long a projection or process runner with
	// nothing to do may sleep before it steps unwoken. New events wake a
	// runner at once through the log fan-out (NOTIFY), so the unwoken
	// step is only a safety net for a wake it missed. A runner that had
	// work or an error steps again after Start's poll; each idle round
	// doubles that, up to RunnerIdlePoll. Zero (the default) keeps every
	// runner on Start's poll, as before.
	RunnerIdlePoll time.Duration

	// CheckpointEvery is how often the client writes the positions its
	// projection and process runners have reached by passing events they
	// do not subscribe to, all in one statement (runner_checkpoint_flush.go). A runner
	// keeps that position in memory: its checkpoint row moves with every
	// event it applies, and otherwise within CheckpointEvery of the
	// runner passing an event, idle or not. A crash in between re-passes,
	// never re-applies. Zero (the default) is one second.
	CheckpointEvery time.Duration

	// Reconcile maps a declared effect name (the part of a Once key before
	// any "/suffix") to a hook Once consults before declaring that effect
	// in doubt. Optional; an effect with no hook (and not @idempotent)
	// still parks for an operator. See ReconcileFunc.
	Reconcile map[string]ReconcileFunc

	// OnDeadLetter is called once for each dead letter, on the instance
	// holding the process lease, when no redrive is left to heal it: its
	// RedriveLadder is spent, it was parked with a Persistent error, or
	// it has no redrive (a skipped projection event). ctx carries the
	// span that parked it. Optional. See hooks.go.
	OnDeadLetter func(ctx context.Context, letter DeadLetter)

	// RedriveLadder is the delays, from the park and then from each failed
	// redrive, at which a process or timer dead letter is redriven before
	// OnDeadLetter is called: []time.Duration{time.Minute, 10 *
	// time.Minute} redrives a letter a minute after it parks and ten
	// minutes after that, then reports it. A reaction that panicked in its
	// last @retry attempt is reported at once. Empty (the default) redrives
	// nothing on its own.
	RedriveLadder []time.Duration

	// OnRunnerLag is called once, on the instance holding the process
	// lease, when a projection or local-event process runner falls behind
	// by more than RunnerLagThreshold: the oldest event of a type it
	// subscribes to that it has not handled was appended longer ago than
	// that. It is called again only after the runner has caught up to
	// within the threshold. ctx carries the span of the step that stands at
	// that event, or failed on it, and of the lag check when none is known.
	// Optional.
	OnRunnerLag func(ctx context.Context, lag RunnerLag)

	// RunnerLagThreshold is OnRunnerLag's threshold. Default 1m.
	RunnerLagThreshold time.Duration

	// OnLoopActing is called once when the looks of an instance of a
	// @loop aggregate keep acting without progress: the second look in a
	// row has sent the same commands (types and payloads) and nothing
	// loom records about the instance (its waits and their owners and
	// deadlines, its outcome) changed between them. From then its looks
	// are backed off (2s, doubling to LoopEvery) until one sends something
	// else or nothing, changes what is recorded, or an event arrives that
	// its own looks did not cause; it is called again
	// only for a new spell after that. It runs on the instance that made
	// the look, and ctx carries the look's span. Optional; the spell is
	// logged at WARN either way.
	OnLoopActing func(ctx context.Context, acting LoopActing)

	// OnEffectInDoubt is called once, on the instance holding the process
	// lease, for each Once effect a reaction found claimed and never
	// settled (the call may or may not have happened) that neither
	// @idempotent nor its Reconcile hook could settle. The effect stays in
	// doubt for ResolveEffect. ctx carries the span of the call that is in
	// doubt. Optional.
	OnEffectInDoubt func(ctx context.Context, effect EffectRecord)

	// SeriesPartitionAhead is how many days of @retain series partitions
	// maintenance keeps created in advance on plain Postgres. Default 7.
	SeriesPartitionAhead int

	// SeriesRetention overrides how long a series keeps its rows, by series
	// name, in whole seconds. A series it does not name keeps the schema's
	// @retain, or every row without one. Migrate puts the retention in
	// force where the database holds it (the TimescaleDB policy, the
	// partition functions), so give it the same map as the serving process
	// and run it after a change. See MaintainSeries.
	SeriesRetention map[string]time.Duration

	// LogLockWait bounds how long an append waits for the service's log
	// lock, which one unit of work holds from its first append to its
	// commit. A unit holds it for milliseconds; one that holds it for
	// longer is stuck on something outside its transaction, and every
	// dispatch behind it would otherwise wait with it, a pooled
	// connection apiece, until the pool and the service hang. Past the
	// wait the dispatch fails with a *LogLockError naming the holder, and
	// gives its connection back. Default 15s.
	LogLockWait time.Duration

	// Generation orders this instance's build against the service's
	// other instances for the process lease: a follower of a strictly
	// newer generation takes the lease from an older leader, so the
	// processes run the newest deploy's code soon after it starts rather
	// than whenever the previous revision's last instance goes away
	// (election.go, generation.go, ADR 0010). It must grow with every
	// deploy and be the same on every instance of one revision; by
	// convention, the deploy's Unix time in seconds. Zero (the default)
	// takes LOOM_GENERATION, which a deploy sets (gcloud run deploy
	// --update-env-vars LOOM_GENERATION=$(date +%s)), and failing that,
	// on Cloud Run, the revision's createTime from the Cloud Run Admin API
	// (needs run.revisions.get). A negative Generation turns generations
	// off. With none, the election is as it always was: whoever takes the
	// lease keeps it until its session ends. Not the sequence in a Cloud
	// Run revision's name: Cloud Run does not number revisions in deploy
	// order.
	Generation int64

	// Revision names this instance's build on its lease session and in
	// the election's logs. Default: K_REVISION, which Cloud Run sets.
	Revision string

	// Release numbers this build among the service's releases, for the
	// event floor (floor.go): the store remembers the release that first
	// wrote each event type, and a Client of an older Release refuses to
	// Start against it, since it could not decode what is stored. It
	// belongs to the code, not the deploy: the same number every time
	// one build is deployed, a rollback included, and a larger one for
	// every later build — a build number, a commit count. That is what
	// Generation is not: a rollback deploys an old Release under a new
	// Generation. Zero (the default) takes LOOM_RELEASE; with neither,
	// the build writes floors of zero and is never refused.
	Release int64

	// Mesh offers the jobs a @loop aggregate's declared agents are asked
	// as (agent.go): mesh.HTTPClient against Mesh, mesh.Fake in tests.
	// Required to ask an agent. MeshTenant is the tenant a job runs for
	// when the ask names none, and MeshHookSecret the secret Mesh signs
	// its job hooks with, which Client.MeshHook verifies.
	Mesh           Mesh
	MeshTenant     string
	MeshHookSecret []byte

	// ResourcesDisabled opts this client out of managing held resources, on a
	// registry it shares with clients that do. New then asks for neither a
	// driver nor a ResourceInstallationID, and ignores the other Resource
	// fields, but for ResourceRunner, which it refuses. The client never
	// starts, probes, stops or sweeps a resource, nor reports those that
	// others hold.
	//
	// Everything else works as usual, looks included. In a look Hold, Restart
	// and Release fail with ErrResourcesDisabled, and LookDone still ends the
	// loop: what others hold for it is released by them first. The operator
	// methods that change resources, bind or trust are refused.
	ResourcesDisabled bool
	// OperationMigrations registers the moves of an operation's policy between
	// revisions that Client.MigrateOperation can make. None runs by itself.
	OperationMigrations []OperationMigration

	// ResourceDrivers registers the drivers named by the schema's resources.
	// Keep one registered for as long as the store holds attempts of it, also
	// when no resource names it any more: they are probed, and released when
	// their loop ends. A client with ResourceRunner refuses to start without it.
	//
	// One added to a store that is trusted already is quarantined until
	// TrustResources accounts for its inventory. The others go on. A store
	// that only a build from before trust went by driver has trusted is
	// quarantined for all of them.
	ResourceDrivers map[string]ResourceDriver
	// ResourceInstallationID is a stable, nonzero UUID shared by controllers
	// in one installation. Required when the service declares resources, unless
	// ResourcesDisabled is set, and for any driver to be called: New refuses a client with ResourceRunner
	// and a driver, but without it, also when no resource is declared.
	ResourceInstallationID uuid.UUID
	// ResourceStateDir is the trusted, persistent host-local directory shared
	// by every controller for this installation and service on this host.
	// Required for local drivers. Use an absolute path and keep the directory
	// and its lock files in place while any controller is using them.
	// With SQLite, operator methods that change resources are refused while
	// another process holds the lock (Client.ResourceControllerElsewhere).
	ResourceStateDir string
	// ResourceHostID is reserved for one host, is stable across its restarts,
	// and must differ on every other host. Required with local drivers on
	// PostgreSQL. It is compared with the provisioned service binding.
	ResourceHostID string
	// ResourceSecretRefs lists the secret aliases that this service permits in
	// resource specs. Drivers resolve these aliases at launch.
	ResourceSecretRefs []string
	// ResourceRunner lets this client call the drivers: it starts what looks
	// hold, reconciles starts whose outcome is unknown, observes what runs and
	// stops what is released. Off by default. Without a client that sets it, a
	// loop that holds a started resource cannot end. Nor can one whose start
	// stays unknown, until an operator calls ResolveResource.
	//
	// It need not be set on every replica. On PostgreSQL with remote drivers
	// the clients that set it elect one of themselves to do the work,
	// apart from the process lease, and the newest Generation among them has
	// it. Clients without it do not count, whatever they lead and however
	// new they are. Set it on at least two for a hand-over. While nobody does
	// the work, a client without it logs a warning (resource_unworked.go). One
	// that lacks the driver of a held attempt offers the lead to the others now
	// and then.
	//
	// The leader keeps a connection of DB for it, and Start counts it: the
	// smallest pool is then 4, and 5 if the client also has a process of local
	// events, or OnDeadLetter, OnRunnerLag or OnEffectInDoubt (TimerConcurrency).
	//
	// The runner also compares each driver's inventory with the store every
	// LoopEvery, and reports instances no attempt accounts for: orphans. A
	// driver that cannot list everything is reported and left out, and the
	// others are compared all the same.
	ResourceRunner bool
	// ResourceSweepCleanup lets the runner stop orphans. Off by default: they
	// are only logged and audited. Enable it once the reports have been
	// reviewed, on a store whose inventory TrustResources accepted, and turn
	// it off before restoring the store. A restored store does not know that
	// it was: without ResetResourceTrust, everything started since the backup
	// looks orphaned.
	ResourceSweepCleanup bool
	// ResourceOrphanGrace is how long every sweep must find an instance
	// orphaned before it may be stopped, and never less than two sweeps.
	// Default 2*LoopEvery.
	ResourceOrphanGrace time.Duration
	// ResourceSweepMax is the most orphans of one driver that the runner still
	// stops any of. Above it, it stops none of that driver's and logs an error
	// until an operator has dealt with them. Default 50.
	ResourceSweepMax int
	// ResourceFreshness is how old the last observation of a running resource
	// may be when its loop is looked at. An older one is refreshed first.
	// Default LoopSoon.
	ResourceFreshness time.Duration
}

type Client struct {
	storageHealth   storageHealthSampler
	stateCache      byteCache
	cacheAggregates map[string]bool
	entityCache     byteCache
	cacheEntities   map[string]*entityReuse
	wideLanes       sync.Map // by timerOwner: whether its timers share a lane (timer_lane.go)
	ownedOnce       sync.Once
	owned           map[timerOwner][]*CommandDef // the commands of each owner (ownedCommands)
	widened         atomic.Int64                 // how often an owner was added to those that share a lane (widen)
	spelled         atomic.Pointer[[]string]     // the commands that say otherwise than CommandBase where they go; nil until asked (askedCommands)
	timerSizes      timerSizes                   // of a test; zero for those in timer_backlog.go
	stopGrace       time.Duration                // timerStopGrace, but in a test
	leaseDrain      time.Duration                // handoverDrain, but in a test
	db              Storage
	// pool is the raw pool db wraps, kept for the one piece of Postgres
	// session machinery (migrateLock) that must key and operate on the
	// pool's own identity, shared as it is by every Client wrapping it.
	pool *pgxpool.Pool
	// sqlite is the database New opened, for Close; nil with Config.DB.
	sqlite *sql.DB
	// timerHolds is how SQLite tells who fires a timer (timer_hold.go).
	timerHolds timerHolds
	work       clientWork // what runs in the background, for Close (close.go)
	// seriesTimescale records what migrateSeries found: with the extension,
	// retention is a hypertable policy and partition upkeep is a no-op.
	seriesTimescale  bool
	bus              Bus
	reg              *Registry
	log              *slog.Logger
	readerNudge      chan struct{} // log advanced: wake the fan-out reader (runReader)
	fan              *logFanout    // shared log tail + typed runner wake-ups
	relayNudge       chan struct{} // outbox rows written: wake the relay
	batchNudge       chan struct{} // batch enqueued: wake the batch runner
	stepSem          chan struct{} // bounds concurrent runner steps (see Config.StepConcurrency)
	stepsAsked       bool          // Config.StepConcurrency was set, and not taken from the pool
	shares           *poolShares   // what timers and reactions may take of the pool; nil until Start (pool_shares.go)
	timerConcurrency int           // Config.TimerConcurrency; 0 for one
	runnerIdlePoll   time.Duration // Config.RunnerIdlePoll
	checkpointEvery  time.Duration // Config.CheckpointEvery
	posMu            sync.Mutex    // guards positions
	positions        []*runnerPos  // every runner's position, for the checkpoint flusher
	notifyMu         sync.Mutex    // guards the burst-scoped notifier
	notifying        bool
	notifyPending    bool
	started          atomic.Bool                   // Start is called at most once successfully
	stepped          bool                          // loomtest's stepper polls this client, on its own clock (stepped_client.go)
	owner            storeOwner                    // of a stepped client: the label of the goroutines that its Close waits for
	loopFails        int                           // Config.LoopFailureLimit
	loopWorker       string                        // identifies this client in every claim it makes (claims.go)
	mayClaim         atomic.Bool                   // this client may have claimed something, so the store has the tables
	gauges           []metric.Registration         // unregistered by Close
	clock            runnerClock                   // real time, except in this module's own tests and replays (clock.go)
	isolated         *isolation                    // refuses live calls in a replay; nil otherwise (replay_isolation.go)
	leader           leaderFlag                    // this instance holds the service's process lease (election.go)
	gen              generation                    // Config.Generation, Config.Revision as the election orders them
	release          int64                         // Config.Release, or LOOM_RELEASE
	floors           floors                        // what is known of loom_event_floors (floor.go)
	genOnce          sync.Once                     // the generation is resolved once, by whichever runner needs it first
	resourceLeader   leaderFlag                    // this instance leads the service's resource work (election.go)
	superseded       atomic.Bool                   // a newer generation is alive: this instance leaves the service's work to it (instances.go)
	beaten           atomic.Pointer[chan struct{}] // closed after the instance's first beat; nil until Start
	beatNudge        chan struct{}                 // another instance announced itself: beat now (instances.go)
	beatAt           atomic.Pointer[time.Time]     // last successful instance beat
	beatStale        atomic.Bool                   // a stale episode has been reported
	beatFreshFor     time.Duration                 // initialized before beaten closes
	every            []*ScheduleDef                // recurring functions added with Every (schedules.go)
	procSteps        atomic.Int64                  // process runner steps in flight (a yielding leader drains them)

	watchMu  sync.Mutex
	watchers map[chan struct{}]bool // SSE streams awaiting log advances

	keys     KeyWrapper
	blobs    BlobStore
	dekMu    sync.Mutex
	dekEpoch uint64              // prevents invalidated in-flight reads from refilling caches
	deks     map[string]*dataKey // unwrapped per-stream data keys
	// keyHomes maps a stream to the namespace its data key lives in:
	// its own, or a fork's source's (keyHome)
	keyHomes map[string]string

	tables map[string]*tableSQL  // @table entities: precomputed SQL by entity
	series map[string]*seriesSQL // series: precomputed SQL by name
	tel    *telemetry

	retries int

	reconcile map[string]ReconcileFunc // Config.Reconcile, by effect name

	// background-work hooks (hooks.go)
	onDeadLetter    func(context.Context, DeadLetter)
	redriveLease    time.Duration
	attemptLease    time.Duration
	attemptsSwept   atomic.Int64 // when, in Unix nanoseconds (sweepAttemptsDue)
	onRunnerLag     func(context.Context, RunnerLag)
	onEffectInDoubt func(context.Context, EffectRecord)
	onLoopActing    func(context.Context, LoopActing)
	atWork          sync.Map // eventAt → trace.SpanContext (Client.handling)
	lagWaits        sync.Map // runner → time.Time, since when its report waits (Client.claimLag)
	ladder          []time.Duration
	lagThreshold    time.Duration

	seriesAhead       int                      // Config.SeriesPartitionAhead
	seriesRetention   map[string]time.Duration // Config.SeriesRetention
	logLockWait       time.Duration            // Config.LogLockWait
	seriesFuncs       atomic.Bool              // the series partition functions exist (seriesfuncs.go)
	sqlitePath        string
	sqliteListIndexes bool
	retention         time.Duration // Config.Retention
	retentionDryRun   bool
	lastArchivePage   atomic.Pointer[DiagnosticArchivePage]
	archiveStore      ArchiveStore
	archiveOffload    bool
	maxPackedBytes    int
	archiveCache      blockCache
	archiveDisk       *archiveDisk

	mesh       Mesh   // Config.Mesh
	meshTenant string // Config.MeshTenant
	meshSecret []byte // Config.MeshHookSecret

	resourcesDisabled      bool                      // Config.ResourcesDisabled: there are no drivers then
	resourceDrivers        map[string]ResourceDriver // every registered one, declared in the registry or not
	resourceInstallationID uuid.UUID
	resourceStateDir       string
	resourceHostID         string
	resourceSecretRefs     map[string]struct{}
	resourceRunner         bool                         // Config.ResourceRunner, with a driver to call
	resourceRunnerAsked    bool                         // Config.ResourceRunner
	resourcesStored        atomic.Pointer[uuid.UUID]    // the installation the store was found bound to (resource_undeclared.go)
	resourcesLeft          atomic.Pointer[heldByDriver] // what the store held at Start
	startResourcesLate     atomic.Pointer[func()]
	resourceTables         atomic.Bool                          // the store was seen to have the resource tables
	resourcesBarred        bool                                 // it runs without the lock its local driver needs (resource_late.go)
	resourceSwept          atomic.Pointer[resourceSweepOutcome] // outcome of this client's last sweep, over its terms as leader
	resourceNudge          chan struct{}                        // there may be due work: wake the resource runner
	resourceFreshness      time.Duration
	resourceProbe          chan struct{} // holds one value per probe under way
	resourceMisses         resourceMisses
	resourceHints          resourceHints
	resourceRefreshes      sync.WaitGroup // probes made for looks
	resourceLate           lateStarts
	resourceSweepCleanup   bool
	resourceOrphanGrace    time.Duration
	resourceSweepMax       int
	askHolds               atomic.Bool // look for held workflows now (workflow_hold.go)
	deliveries             openDeliveries
	operationMigrations    []OperationMigration // Config.OperationMigrations
}

func New(cfg Config) (*Client, error) {
	if (cfg.DB == nil) == (cfg.SQLitePath == "") {
		return nil, fmt.Errorf("loom: exactly one of Config.DB and Config.SQLitePath is required")
	}
	if cfg.Registry == nil {
		return nil, fmt.Errorf("loom: Config.Registry is required")
	}
	if err := checkOperationMigrations(cfg.Registry, cfg.OperationMigrations); err != nil {
		return nil, err
	}
	resourceDrivers, err := registeredResourceDrivers(cfg)
	if err != nil {
		return nil, err
	}
	if cfg.ResourceOrphanGrace < 0 || cfg.ResourceSweepMax < 0 {
		return nil, errors.New("loom: Config.ResourceOrphanGrace and Config.ResourceSweepMax cannot be negative")
	}
	var resourceSecretRefs map[string]struct{}
	if len(resourceDrivers) != 0 {
		resourceSecretRefs, err = resourceReferenceSet(cfg.ResourceSecretRefs)
		if err != nil && slices.ContainsFunc(cfg.Registry.Aggregates, func(a *AggregateDef) bool { return len(a.Resources) > 0 }) {
			return nil, err
		}
	}
	for _, a := range cfg.Registry.Aggregates {
		if a.ArchiveDays < 0 || a.ArchiveDays > int((1<<63-1)/(24*time.Hour)) {
			return nil, fmt.Errorf("loom: invalid ArchiveDays for %s", a.Name)
		}
		if err := cfg.Registry.checkFormerRecord(a); err != nil {
			return nil, err
		}
	}
	for _, s := range cfg.Registry.Series {
		if len(s.Keys) > 0 && s.CompressDays > 0 {
			return nil, fmt.Errorf("loom: series %s: @compress cannot be used with @key", s.Name)
		}
		if len(s.Keys) > 0 && len(s.Rollups) > 0 {
			return nil, fmt.Errorf("loom: series %s: @rollup cannot be used with @key", s.Name)
		}
	}
	if err := cfg.Registry.validateSeriesRetention(cfg.SeriesRetention); err != nil {
		return nil, err
	}
	healthConfig, err := cfg.StorageHealth.validate(cfg.Registry)
	if err != nil {
		return nil, err
	}
	selected, err := cfg.Cache.validate(cfg.Registry)
	if err != nil {
		return nil, err
	}
	entities, err := selectCacheEntities(cfg.Registry, cfg.Cache.Entities, cfg.DB == nil)
	if err != nil {
		return nil, err
	}
	if cfg.ArchiveOffload && cfg.ArchiveStore == nil {
		return nil, fmt.Errorf("loom: ArchiveOffload requires Config.ArchiveStore")
	}
	if cfg.ArchiveCacheTTL < 0 {
		return nil, fmt.Errorf("loom: negative ArchiveCacheTTL")
	}
	if cfg.Bus == nil {
		cfg.Bus = NewMemoryBus()
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	if cfg.LoopFailureLimit == 0 {
		cfg.LoopFailureLimit = LoopFailureLimit
	}
	if cfg.ConflictRetries == 0 {
		cfg.ConflictRetries = 3
	}
	if cfg.CheckpointEvery <= 0 {
		cfg.CheckpointEvery = checkpointEvery
	}
	stepsAsked := cfg.StepConcurrency > 0
	if !stepsAsked {
		cfg.StepConcurrency = 2
		if cfg.DB != nil {
			cfg.StepConcurrency = int(cfg.DB.Config().MaxConns) / 2
			if cfg.StepConcurrency < 2 {
				cfg.StepConcurrency = 2
			}
		}
	}
	if cfg.TimerConcurrency < 0 {
		return nil, errors.New("loom: Config.TimerConcurrency cannot be negative")
	}
	if cfg.Registry.hasPII() && cfg.Keys == nil {
		return nil, fmt.Errorf("loom: the schema declares @pii fields — Config.Keys is required (see loom.LocalKeys)")
	}
	if len(cfg.Registry.Uploads) > 0 && cfg.Blobs == nil {
		return nil, fmt.Errorf("loom: the schema declares uploads — Config.Blobs is required (see gcs.New, loom.NewDirBlobStore)")
	}
	for name := range cfg.Reconcile {
		if !cfg.Registry.declaresEffect(name) {
			return nil, fmt.Errorf("loom: Config.Reconcile names effect %q, which no process declares", name)
		}
	}
	disk, err := openArchiveDisk(cfg.Cache.ArchiveDisk, cfg.ArchiveStore)
	if err != nil {
		return nil, err
	}
	var db Storage
	var sdb *sql.DB
	if cfg.DB != nil {
		db = &pgPool{pool: cfg.DB}
	} else {
		if sdb, err = openSQLite(cfg.SQLitePath); err != nil {
			return nil, fmt.Errorf("loom: open sqlite: %w", err)
		}
		// room for what was asked for, the process lease and one to work with
		steps := min(cfg.StepConcurrency, len(cfg.Registry.Processes))
		sdb.SetMaxOpenConns(max(sdb.Stats().MaxOpenConnections, max(1, cfg.TimerConcurrency)+steps+2))
		db = &sqliteStorage{db: sdb}
	}
	c := &Client{
		storageHealth:     storageHealthSampler{config: healthConfig},
		archiveDisk:       disk,
		db:                db,
		pool:              cfg.DB,
		sqlite:            sdb,
		bus:               cfg.Bus,
		reg:               cfg.Registry,
		log:               slog.New(serviceLog{cfg.Logger.Handler()}).With("service", cfg.Registry.Service),
		readerNudge:       make(chan struct{}, 1),
		fan:               &logFanout{},
		relayNudge:        make(chan struct{}, 1),
		batchNudge:        make(chan struct{}, 1),
		stepSem:           make(chan struct{}, cfg.StepConcurrency),
		stepsAsked:        stepsAsked,
		mesh:              cfg.Mesh,
		meshTenant:        cfg.MeshTenant,
		meshSecret:        cfg.MeshHookSecret,
		timerConcurrency:  cfg.TimerConcurrency,
		stopGrace:         timerStopGrace,
		leaseDrain:        handoverDrain,
		runnerIdlePoll:    cfg.RunnerIdlePoll,
		checkpointEvery:   cfg.CheckpointEvery,
		watchers:          map[chan struct{}]bool{},
		keys:              cfg.Keys,
		blobs:             cfg.Blobs,
		deks:              map[string]*dataKey{},
		keyHomes:          map[string]string{},
		tables:            buildTables(cfg.Registry, cfg.DB == nil),
		series:            buildSeries(cfg.Registry),
		tel:               newTelemetry(cfg.Registry.Service),
		retries:           cfg.ConflictRetries,
		loopFails:         cfg.LoopFailureLimit,
		loopWorker:        uuid.NewString(),
		reconcile:         cfg.Reconcile,
		onDeadLetter:      cfg.OnDeadLetter,
		onRunnerLag:       cfg.OnRunnerLag,
		onEffectInDoubt:   cfg.OnEffectInDoubt,
		onLoopActing:      cfg.OnLoopActing,
		ladder:            cfg.RedriveLadder,
		redriveLease:      redriveLease,
		attemptLease:      attemptLease,
		lagThreshold:      cfg.RunnerLagThreshold,
		seriesAhead:       cfg.SeriesPartitionAhead,
		seriesRetention:   maps.Clone(cfg.SeriesRetention),
		gen:               generationFrom(cfg.Generation, cfg.Revision),
		release:           releaseFrom(cfg.Release),
		retention:         cfg.Retention,
		retentionDryRun:   cfg.RetentionDryRun,
		archiveStore:      cfg.ArchiveStore,
		archiveOffload:    cfg.ArchiveOffload,
		maxPackedBytes:    maxBlock - archiveSealOverhead,
		sqliteListIndexes: cfg.SQLiteListIndexes,
		sqlitePath:        cfg.SQLitePath,

		resourcesDisabled:      cfg.ResourcesDisabled,
		operationMigrations:    slices.Clone(cfg.OperationMigrations),
		resourceDrivers:        resourceDrivers,
		resourceInstallationID: cfg.ResourceInstallationID,
		resourceStateDir:       cfg.ResourceStateDir,
		resourceHostID:         cfg.ResourceHostID,
		resourceSecretRefs:     resourceSecretRefs,
		resourceRunner:         cfg.ResourceRunner && len(resourceDrivers) != 0,
		resourceRunnerAsked:    cfg.ResourceRunner,
		resourceNudge:          make(chan struct{}, 1),
		resourceFreshness:      cfg.ResourceFreshness,
		resourceProbe:          make(chan struct{}, resourceProbes),
		resourceSweepCleanup:   cfg.ResourceSweepCleanup,
		resourceOrphanGrace:    cmp.Or(cfg.ResourceOrphanGrace, defaultResourceOrphanGrace),
		resourceSweepMax:       cmp.Or(cfg.ResourceSweepMax, defaultResourceSweepMax),
	}
	if c.resourceFreshness <= 0 {
		c.resourceFreshness = LoopSoon
	}
	if c.lagThreshold <= 0 {
		c.lagThreshold = defaultRunnerLagThreshold
	}
	if c.seriesAhead <= 0 {
		c.seriesAhead = defaultSeriesPartitionAhead
	}
	if len(entities) > 0 {
		c.cacheEntities = entities
		c.entityCache.init(cfg.Cache.MaxBytes, cfg.Cache.TTL)
	}
	if len(selected) > 0 {
		c.cacheAggregates = selected
		c.stateCache.init(cfg.Cache.MaxBytes, cfg.Cache.TTL)
	}
	c.logLockWait = cfg.LogLockWait
	if c.logLockWait <= 0 {
		c.logLockWait = defaultLogLockWait
	}
	c.registerGauges()
	c.registerResourceGauge()
	if cfg.ArchiveStore != nil {
		c.archiveCache.init(cfg.ArchiveCacheBytes, cfg.ArchiveCacheTTL)
	}
	// the dev store signals finalized uploads in-process; production
	// stores are wired to FinalizeUpload in the deployment (gcs.Watch)
	if n, ok := cfg.Blobs.(UploadNotifier); ok {
		n.NotifyUploads(c.FinalizeUpload)
	}
	if !c.resourcesDisabled {
		c.warnUnusedResourceDrivers(cfg.ResourceDrivers)
	}
	return c, nil
}

func (c *Client) Registry() *Registry { return c.reg }
