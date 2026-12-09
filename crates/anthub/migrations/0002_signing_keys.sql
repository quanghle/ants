CREATE TABLE signing_keys (
    id TEXT NOT NULL PRIMARY KEY,
    member TEXT NOT NULL,
    format TEXT NOT NULL,
    key TEXT NOT NULL,
    fingerprint TEXT NOT NULL UNIQUE,
    added_at BIGINT NOT NULL,
    removed_at BIGINT NOT NULL,
    revoked BIGINT NOT NULL
);
