package postgres

// LedgerDDL is what a service with a ledger stores beside its log (ADR 0023).
// Migrate adds it only for such a service.
//
// loom_ledgers and loom_ledger_accounts are the declaration that every transfer
// obeys, whatever its own build declares. release is the newest Config.Release
// that wrote it, and totals is set once a total was declared. has_id is false for an account that is declared without an id. loom_ledger_transfers has a row for each
// form in which a transfer was ever declared, by which verify and rebuild judge its steps. loom_ledger_entries has one row for each account and step,
// and is only ever added to: what the step adds to each counter of the
// account. Its key is the order of a statement. replaces is the transfer that this one is posted in place of, in each of its
// entries, so that its live replacement is found (Client.refuseSecond). loom_ledger_balances has the
// sums, and held is set while loom ledger rebuild has not put a row right that was not the sum:
// it is the id of the rebuild that will. account_id is all zeros for an account that is declared without an id.
// loom_ledger_pending has one row for each transfer that is pending, and only for as long.
// loom_ledger_batch_refusals has the code of each batch item that a ledger refused.
const LedgerDDL = `
CREATE TABLE IF NOT EXISTS loom_ledgers (
	service text NOT NULL,
	name    text NOT NULL,
	unit    text NOT NULL,
	scale   int NOT NULL,
	release bigint NOT NULL,
	totals  boolean NOT NULL DEFAULT false,
	PRIMARY KEY (service, name)
);

CREATE TABLE IF NOT EXISTS loom_ledger_accounts (
	service text NOT NULL,
	ledger  text NOT NULL,
	account text NOT NULL,
	has_id  boolean NOT NULL,
	minimum bigint,
	PRIMARY KEY (service, ledger, account)
);

CREATE TABLE IF NOT EXISTS loom_ledger_transfers (
	service  text NOT NULL,
	ledger   text NOT NULL,
	transfer text NOT NULL,
	form     text NOT NULL,
	PRIMARY KEY (service, ledger, transfer, form)
);

CREATE TABLE IF NOT EXISTS loom_ledger_entries (
	service     text NOT NULL,
	namespace   text NOT NULL,
	ledger      text NOT NULL,
	account     text NOT NULL,
	account_id  uuid NOT NULL,
	unit        text NOT NULL,
	global_seq  bigint NOT NULL,
	transfer_id uuid NOT NULL,
	transfer    text NOT NULL,
	version     int NOT NULL,
	step        text NOT NULL,
	available   bigint NOT NULL,
	balance     bigint NOT NULL,
	pending_in  bigint NOT NULL,
	pending_out bigint NOT NULL,
	moved_in    bigint NOT NULL,
	moved_out   bigint NOT NULL,
	at          timestamptz NOT NULL,
	counts_from timestamptz NOT NULL,
	recorded_at timestamptz NOT NULL,
	replaces    uuid,
	PRIMARY KEY (service, namespace, ledger, account, account_id, global_seq)
);

CREATE UNIQUE INDEX IF NOT EXISTS loom_ledger_entries_transfer ON loom_ledger_entries (service, namespace, ledger, transfer_id, version, account, account_id);

CREATE INDEX IF NOT EXISTS loom_ledger_entries_replaces ON loom_ledger_entries (service, namespace, ledger, replaces) WHERE replaces IS NOT NULL;

CREATE TABLE IF NOT EXISTS loom_ledger_balances (
	service     text NOT NULL,
	namespace   text NOT NULL,
	ledger      text NOT NULL,
	account     text NOT NULL,
	account_id  uuid NOT NULL,
	unit        text NOT NULL,
	available   bigint NOT NULL DEFAULT 0,
	balance     bigint NOT NULL DEFAULT 0,
	pending_in  bigint NOT NULL DEFAULT 0,
	pending_out bigint NOT NULL DEFAULT 0,
	moved_in    bigint NOT NULL DEFAULT 0,
	moved_out   bigint NOT NULL DEFAULT 0,
	held        uuid,
	PRIMARY KEY (service, namespace, ledger, account, account_id, unit)
);

CREATE INDEX IF NOT EXISTS loom_ledger_balances_held ON loom_ledger_balances (service, held, namespace, ledger, account, account_id, unit) WHERE held IS NOT NULL;

CREATE TABLE IF NOT EXISTS loom_ledger_pending (
	service     text NOT NULL,
	namespace   text NOT NULL,
	ledger      text NOT NULL,
	transfer_id uuid NOT NULL,
	transfer    text NOT NULL,
	global_seq  bigint NOT NULL,
	recorded_at timestamptz NOT NULL,
	PRIMARY KEY (service, namespace, ledger, transfer_id)
);

CREATE INDEX IF NOT EXISTS loom_ledger_pending_seq ON loom_ledger_pending (service, global_seq);

CREATE TABLE IF NOT EXISTS loom_ledger_batch_refusals (
	service  text NOT NULL,
	batch_id uuid NOT NULL,
	seq      int NOT NULL,
	refusal  text NOT NULL,
	PRIMARY KEY (service, batch_id, seq)
);
`

// LedgerTotalDDL is what a service with a yearly total stores as well. Migrate adds it
// only for such a service, and sets loom_ledgers.totals, by which every build knows of it.
//
// loom_ledger_total_rules is the declaration of each total, which every transfer obeys.
// transfers is a JSON list of names. A total that is not filled is not read: filled_namespace
// and filled_account are how far loom ledger rebuild has come. loom_ledger_total_steps has
// one row for each step that changed a total, with the year that it changed: a step that takes off
// changes the year of the one that was counted. loom_ledger_totals has the sums.
const LedgerTotalDDL = `
CREATE TABLE IF NOT EXISTS loom_ledger_total_rules (
	service          text NOT NULL,
	ledger           text NOT NULL,
	total            text NOT NULL,
	account          text NOT NULL,
	step             text NOT NULL,
	zone             text NOT NULL,
	transfers        text NOT NULL,
	filled           boolean NOT NULL,
	filled_namespace text NOT NULL DEFAULT '',
	filled_account   uuid NOT NULL DEFAULT '00000000-0000-0000-0000-000000000000',
	PRIMARY KEY (service, ledger, total)
);

CREATE TABLE IF NOT EXISTS loom_ledger_total_steps (
	service     text NOT NULL,
	namespace   text NOT NULL,
	ledger      text NOT NULL,
	total       text NOT NULL,
	year        int NOT NULL,
	global_seq  bigint NOT NULL,
	account_id  uuid NOT NULL,
	unit        text NOT NULL,
	transfer_id uuid NOT NULL,
	version     int NOT NULL,
	step        text NOT NULL,
	counted     bigint NOT NULL,
	taken_off   bigint NOT NULL,
	at          timestamptz NOT NULL,
	counts_from timestamptz NOT NULL,
	recorded_at timestamptz NOT NULL,
	PRIMARY KEY (service, namespace, ledger, total, year, global_seq)
);

CREATE INDEX IF NOT EXISTS loom_ledger_total_steps_account ON loom_ledger_total_steps (service, namespace, ledger, total, account_id, year, unit, global_seq);

CREATE TABLE IF NOT EXISTS loom_ledger_totals (
	service    text NOT NULL,
	namespace  text NOT NULL,
	ledger     text NOT NULL,
	total      text NOT NULL,
	account_id uuid NOT NULL,
	unit       text NOT NULL,
	year       int NOT NULL,
	counted    bigint NOT NULL DEFAULT 0,
	taken_off  bigint NOT NULL DEFAULT 0,
	PRIMARY KEY (service, namespace, ledger, total, account_id, unit, year)
);
`
