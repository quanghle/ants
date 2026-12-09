DROP TABLE jobs;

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
