-- One schema for SQLite and PostgreSQL: only TEXT and BIGINT, nothing NULL ('' or 0 stands for "none"), keys made by
-- anthub, times in Unix milliseconds. `anthub move-database` relies on it.
CREATE TABLE repos (
    id TEXT NOT NULL PRIMARY KEY,
    name TEXT NOT NULL UNIQUE,
    owner TEXT NOT NULL,
    default_branch TEXT NOT NULL,
    approvals BIGINT NOT NULL,
    last_pull BIGINT NOT NULL,
    created_at BIGINT NOT NULL,
    ci_head TEXT NOT NULL DEFAULT '',
    approvers TEXT NOT NULL DEFAULT '',
    require TEXT NOT NULL DEFAULT '',
    queue_depth BIGINT NOT NULL DEFAULT 1
);

CREATE TABLE pulls (
    id TEXT NOT NULL PRIMARY KEY,
    repo_id TEXT NOT NULL REFERENCES repos (id),
    number BIGINT NOT NULL,
    title TEXT NOT NULL,
    body TEXT NOT NULL,
    author TEXT NOT NULL,
    reviewers TEXT NOT NULL,
    head TEXT NOT NULL,
    base TEXT NOT NULL,
    head_sha TEXT NOT NULL,
    pusher TEXT NOT NULL,
    state TEXT NOT NULL,
    merge_sha TEXT NOT NULL,
    created_at BIGINT NOT NULL,
    trial_sha TEXT NOT NULL DEFAULT '',
    trial_base TEXT NOT NULL DEFAULT '',
    trial_tree TEXT NOT NULL DEFAULT '',
    trial_skips TEXT NOT NULL DEFAULT '',
    armed TEXT NOT NULL DEFAULT '',
    armed_by TEXT NOT NULL DEFAULT '',
    gate_failure TEXT NOT NULL DEFAULT '',
    gate_conflict TEXT NOT NULL DEFAULT '',
    gate_ready BIGINT NOT NULL DEFAULT 0,
    UNIQUE (repo_id, number)
);
CREATE UNIQUE INDEX pulls_open ON pulls (repo_id, head) WHERE state = 'open';

CREATE TABLE comments (
    id TEXT NOT NULL PRIMARY KEY,
    pull_id TEXT NOT NULL REFERENCES pulls (id),
    author TEXT NOT NULL,
    body TEXT NOT NULL,
    path TEXT NOT NULL,
    line BIGINT NOT NULL,
    verdict TEXT NOT NULL,
    sha TEXT NOT NULL,
    created_at BIGINT NOT NULL
);
CREATE INDEX comments_pull ON comments (pull_id, id);

CREATE TABLE checks (
    id TEXT NOT NULL PRIMARY KEY,
    repo_id TEXT NOT NULL REFERENCES repos (id),
    scope TEXT NOT NULL,
    key TEXT NOT NULL,
    sha TEXT NOT NULL,
    base TEXT NOT NULL,
    pull BIGINT NOT NULL,
    name TEXT NOT NULL,
    command TEXT NOT NULL,
    label TEXT NOT NULL,
    shards BIGINT NOT NULL,
    timeout_ms BIGINT NOT NULL,
    secrets TEXT NOT NULL,
    state TEXT NOT NULL,
    summary TEXT NOT NULL,
    created_at BIGINT NOT NULL,
    ended_at BIGINT NOT NULL,
    UNIQUE (repo_id, pull, scope, key, name)
);
CREATE UNIQUE INDEX checks_revision ON checks (repo_id, scope, key, name) WHERE scope <> 'pull';
CREATE INDEX checks_live_tree ON checks (repo_id, sha) WHERE scope = 'tree' AND ended_at = 0;

CREATE TABLE jobs (
    id TEXT NOT NULL PRIMARY KEY,
    check_id TEXT NOT NULL REFERENCES checks (id),
    shard BIGINT NOT NULL,
    label TEXT NOT NULL,
    state TEXT NOT NULL,
    claim TEXT NOT NULL,
    beat_at BIGINT NOT NULL,
    attempts BIGINT NOT NULL,
    started_at BIGINT NOT NULL,
    ended_at BIGINT NOT NULL,
    log_start BIGINT NOT NULL,
    summary TEXT NOT NULL,
    UNIQUE (check_id, shard)
);
CREATE INDEX jobs_ready ON jobs (state, label, id);
CREATE INDEX jobs_beat ON jobs (state, beat_at);

CREATE TABLE trial_checks (
    pull_id TEXT NOT NULL REFERENCES pulls (id),
    check_id TEXT NOT NULL REFERENCES checks (id),
    PRIMARY KEY (pull_id, check_id)
);
CREATE INDEX trial_checks_waiters ON trial_checks (check_id, pull_id);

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

CREATE TABLE deliveries (
    id TEXT NOT NULL PRIMARY KEY,
    target TEXT NOT NULL,
    payload TEXT NOT NULL,
    attempts BIGINT NOT NULL,
    next_at BIGINT NOT NULL,
    state TEXT NOT NULL
);
CREATE INDEX deliveries_due ON deliveries (state, next_at);
