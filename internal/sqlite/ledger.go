package sqlite

// LedgerDDL — see the PostgreSQL schema.
const LedgerDDL = `
CREATE TABLE IF NOT EXISTS loom_ledgers (
	service text NOT NULL,
	name    text NOT NULL,
	unit    text NOT NULL,
	scale   int NOT NULL,
	release bigint NOT NULL,
	PRIMARY KEY (service, name)
);

CREATE TABLE IF NOT EXISTS loom_ledger_accounts (
	service text NOT NULL,
	ledger  text NOT NULL,
	account text NOT NULL,
	minimum bigint,
	PRIMARY KEY (service, ledger, account)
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
	PRIMARY KEY (service, namespace, ledger, account, account_id, unit, global_seq)
);

CREATE UNIQUE INDEX IF NOT EXISTS loom_ledger_entries_transfer ON loom_ledger_entries (service, namespace, ledger, transfer_id, version, account, account_id);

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
	PRIMARY KEY (service, namespace, ledger, account, account_id, unit)
);
`
