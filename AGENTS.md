# Agent guide

anthub is a small git forge for an ants colony: one binary, server and client. `README.md` says what it does.

- Before v1.0, any breaking change is OK.
- `ants-proto` comes from a release tag of the ants repository on GitHub; nothing else of ants is used.
  `rust-toolchain.toml` moves with that of ants.
- anthub keeps no accounts: who someone is comes from the credentials `ants auth` issued (`src/auth.rs`).
- One set of SQL serves SQLite and PostgreSQL. A migration uses only `TEXT` and `BIGINT`, nothing `NULL`, and a new
  table goes into `TABLES` of `src/db.rs`, which `anthub move-database` copies.
- SQLite has a single connection: inside a transaction, query only through it.
- The branches in git are the truth. What the database says of them is brought in step by `pulls::refresh`, which has
  to stand being cut short and run twice.
- A notification is queued in the transaction of the change it tells of.
- Comment only code that needs clarification.

Before finishing, run `scripts/check.sh`. Update `README.md` and `contrib/skills/anthub/SKILL.md` with any change to the
commands or the config file. User-facing text avoids pronouns.
