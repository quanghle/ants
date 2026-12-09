ALTER TABLE repos ADD COLUMN ci_head TEXT NOT NULL DEFAULT '';
ALTER TABLE pulls ADD COLUMN trial_sha TEXT NOT NULL DEFAULT '';
ALTER TABLE pulls ADD COLUMN trial_base TEXT NOT NULL DEFAULT '';
ALTER TABLE pulls ADD COLUMN trial_tree TEXT NOT NULL DEFAULT '';
ALTER TABLE pulls ADD COLUMN trial_skips TEXT NOT NULL DEFAULT '';

CREATE UNIQUE INDEX checks_revision ON checks (repo_id, scope, key, name) WHERE scope <> 'pull';
CREATE INDEX checks_live_tree ON checks (repo_id, sha) WHERE scope = 'tree' AND ended_at = 0;
CREATE TABLE trial_checks (
    pull_id TEXT NOT NULL REFERENCES pulls (id),
    check_id TEXT NOT NULL REFERENCES checks (id),
    PRIMARY KEY (pull_id, check_id)
);
CREATE INDEX trial_checks_waiters ON trial_checks (check_id, pull_id);

UPDATE jobs SET state = 'cancelled', ended_at = beat_at + 1 WHERE ended_at = 0;
UPDATE checks SET state = 'cancelled', ended_at = created_at WHERE ended_at = 0;
