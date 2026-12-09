ALTER TABLE repos ADD COLUMN approvers TEXT NOT NULL DEFAULT '';
ALTER TABLE repos ADD COLUMN require TEXT NOT NULL DEFAULT '';
ALTER TABLE repos ADD COLUMN queue_depth BIGINT NOT NULL DEFAULT 1;
ALTER TABLE pulls ADD COLUMN armed TEXT NOT NULL DEFAULT '';
ALTER TABLE pulls ADD COLUMN armed_by TEXT NOT NULL DEFAULT '';
ALTER TABLE pulls ADD COLUMN gate_failure TEXT NOT NULL DEFAULT '';
ALTER TABLE pulls ADD COLUMN gate_conflict TEXT NOT NULL DEFAULT '';
ALTER TABLE pulls ADD COLUMN gate_ready BIGINT NOT NULL DEFAULT 0;

CREATE TABLE queue (
    id TEXT NOT NULL PRIMARY KEY,
    repo_id TEXT NOT NULL REFERENCES repos (id),
    pull_id TEXT NOT NULL UNIQUE REFERENCES pulls (id),
    joined_at BIGINT NOT NULL,
    state TEXT NOT NULL,
    sha TEXT NOT NULL DEFAULT '',
    base TEXT NOT NULL DEFAULT '',
    skipped TEXT NOT NULL DEFAULT '',
    missing TEXT NOT NULL DEFAULT '',
    priority BIGINT NOT NULL DEFAULT 0
);
CREATE INDEX queue_order ON queue (repo_id, joined_at, id);

CREATE TABLE gate_checks (
    entry_id TEXT NOT NULL REFERENCES queue (id) ON DELETE CASCADE,
    check_id TEXT NOT NULL REFERENCES checks (id),
    PRIMARY KEY (entry_id, check_id)
);
CREATE INDEX gate_checks_waiters ON gate_checks (check_id, entry_id);
