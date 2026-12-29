package postgres

// LedgerDDL is what a service with a ledger stores beside its log (ADR 0023).
// Migrate adds it only for such a service.
//
// loom_ledgers and loom_ledger_accounts are the declaration that every transfer
// obeys, whatever its own build declares. release is the newest Config.Release
// that wrote it. loom_ledger_entries has one row for each account and step,
// and is only ever added to: what the step adds to each counter of the
// account. Its key is the order of a statement. loom_ledger_balances has the
// sums. account_id is all zeros for an account that is declared without an id.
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
	account_id  uuid NOT NULL,
	unit        text NOT NULL,
	global_seq  bigint NOT NULL,
	transfer_id uuid NOT NULL,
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
	PRIMARY KEY (service, namespace, ledger, account, account_id, global_seq)
);

CREATE UNIQUE INDEX IF NOT EXISTS loom_ledger_entries_transfer ON loom_ledger_entries (service, namespace, ledger, transfer_id, version, account, account_id);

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
	PRIMARY KEY (service, namespace, ledger, account, account_id, unit)
);
`
