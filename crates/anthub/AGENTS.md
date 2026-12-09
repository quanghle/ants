# Agent guide

anthub is a small git forge for an ants colony: one binary, server and client. `README.md` says what it does.

- Before v1.0, any breaking change is OK.
- `ants-proto` comes from the same workspace by path. The release, lockfile and toolchain are shared with ants.
- anthub keeps no accounts: who someone is comes from the credentials `ants auth` issued (`src/auth.rs`).
- One set of SQL serves SQLite and PostgreSQL. A migration uses only `TEXT` and `BIGINT`, nothing `NULL`, and a new
  table goes into `TABLES` of `src/db.rs`, which `anthub move-database` copies.
- SQLite has a single connection: inside a transaction, query only through it.
- The branches in git are the truth. What the database says of them is brought in step by `pulls::refresh`, which has
  to stand being cut short and run twice.
- A notification is queued in the transaction of the change it tells of.
- Comment only code that needs clarification.

Before finishing, run `scripts/check.sh` from the workspace root. Update this crate's `README.md` and the workspace
skill `contrib/skills/anthub/SKILL.md` with any change to commands or the config file. User-facing text avoids pronouns.
