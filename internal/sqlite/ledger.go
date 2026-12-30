package sqlite

// LedgerDDL — see the PostgreSQL schema.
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
	account_id  text NOT NULL,
	unit        text NOT NULL,
	global_seq  bigint NOT NULL,
	transfer_id text NOT NULL,
	transfer    text NOT NULL,
	version     int NOT NULL,
	step        text NOT NULL,
	available   bigint NOT NULL,
	balance     bigint NOT NULL,
	pending_in  bigint NOT NULL,
	pending_out bigint NOT NULL,
	moved_in    bigint NOT NULL,
	moved_out   bigint NOT NULL,
	at          timestamp NOT NULL,
	counts_from timestamp NOT NULL,
	recorded_at timestamp NOT NULL,
	replaces    text,
	PRIMARY KEY (service, namespace, ledger, account, account_id, global_seq)
);

CREATE UNIQUE INDEX IF NOT EXISTS loom_ledger_entries_transfer ON loom_ledger_entries (service, namespace, ledger, transfer_id, version, account, account_id);

CREATE INDEX IF NOT EXISTS loom_ledger_entries_replaces ON loom_ledger_entries (service, namespace, ledger, replaces) WHERE replaces IS NOT NULL;

CREATE TABLE IF NOT EXISTS loom_ledger_balances (
	service     text NOT NULL,
	namespace   text NOT NULL,
	ledger      text NOT NULL,
	account     text NOT NULL,
	account_id  text NOT NULL,
	unit        text NOT NULL,
	available   bigint NOT NULL DEFAULT 0,
	balance     bigint NOT NULL DEFAULT 0,
	pending_in  bigint NOT NULL DEFAULT 0,
	pending_out bigint NOT NULL DEFAULT 0,
	moved_in    bigint NOT NULL DEFAULT 0,
	moved_out   bigint NOT NULL DEFAULT 0,
	held        text,
	PRIMARY KEY (service, namespace, ledger, account, account_id, unit)
);

CREATE INDEX IF NOT EXISTS loom_ledger_balances_held ON loom_ledger_balances (service, held, namespace, ledger, account, account_id, unit) WHERE held IS NOT NULL;

CREATE TABLE IF NOT EXISTS loom_ledger_pending (
	service     text NOT NULL,
	namespace   text NOT NULL,
	ledger      text NOT NULL,
	transfer_id text NOT NULL,
	transfer    text NOT NULL,
	global_seq  bigint NOT NULL,
	recorded_at timestamp NOT NULL,
	PRIMARY KEY (service, namespace, ledger, transfer_id)
);

CREATE INDEX IF NOT EXISTS loom_ledger_pending_seq ON loom_ledger_pending (service, global_seq);

CREATE TABLE IF NOT EXISTS loom_ledger_batch_refusals (
	service  text NOT NULL,
	batch_id text NOT NULL,
	seq      int NOT NULL,
	refusal  text NOT NULL,
	PRIMARY KEY (service, batch_id, seq)
);
`

// LedgerTotalDDL — see the PostgreSQL schema.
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
	filled_account   text NOT NULL DEFAULT '00000000-0000-0000-0000-000000000000',
	PRIMARY KEY (service, ledger, total)
);

CREATE TABLE IF NOT EXISTS loom_ledger_total_steps (
	service     text NOT NULL,
	namespace   text NOT NULL,
	ledger      text NOT NULL,
	total       text NOT NULL,
	year        int NOT NULL,
	global_seq  bigint NOT NULL,
	account_id  text NOT NULL,
	unit        text NOT NULL,
	transfer_id text NOT NULL,
	version     int NOT NULL,
	step        text NOT NULL,
	counted     bigint NOT NULL,
	taken_off   bigint NOT NULL,
	at          timestamp NOT NULL,
	counts_from timestamp NOT NULL,
	recorded_at timestamp NOT NULL,
	PRIMARY KEY (service, namespace, ledger, total, year, global_seq)
);

CREATE INDEX IF NOT EXISTS loom_ledger_total_steps_account ON loom_ledger_total_steps (service, namespace, ledger, total, account_id, year, unit, global_seq);

CREATE TABLE IF NOT EXISTS loom_ledger_totals (
	service    text NOT NULL,
	namespace  text NOT NULL,
	ledger     text NOT NULL,
	total      text NOT NULL,
	account_id text NOT NULL,
	unit       text NOT NULL,
	year       int NOT NULL,
	counted    bigint NOT NULL DEFAULT 0,
	taken_off  bigint NOT NULL DEFAULT 0,
	PRIMARY KEY (service, namespace, ledger, total, account_id, unit, year)
);
`
