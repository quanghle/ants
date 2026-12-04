-- One schema for SQLite and PostgreSQL: only TEXT and BIGINT, nothing NULL ('' or 0 stands for "none"), keys made by
-- anthub, times in Unix milliseconds. `anthub db copy` relies on it.
CREATE TABLE repos (
    id TEXT NOT NULL PRIMARY KEY,
    name TEXT NOT NULL UNIQUE,
    owner TEXT NOT NULL,
    default_branch TEXT NOT NULL,
    approvals BIGINT NOT NULL,
    last_pull BIGINT NOT NULL,
    created_at BIGINT NOT NULL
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

CREATE TABLE jobs (
    id TEXT NOT NULL PRIMARY KEY,
    repo_id TEXT NOT NULL REFERENCES repos (id),
    sha TEXT NOT NULL,
    branch TEXT NOT NULL,
    state TEXT NOT NULL,
    claim TEXT NOT NULL,
    lease_until BIGINT NOT NULL,
    log TEXT NOT NULL,
    created_at BIGINT NOT NULL,
    UNIQUE (repo_id, sha)
);
CREATE INDEX jobs_state ON jobs (state, id);

CREATE TABLE deliveries (
    id TEXT NOT NULL PRIMARY KEY,
    target TEXT NOT NULL,
    payload TEXT NOT NULL,
    attempts BIGINT NOT NULL,
    next_at BIGINT NOT NULL,
    state TEXT NOT NULL
);
CREATE INDEX deliveries_due ON deliveries (state, next_at);
