# Signed commits

anthub knows who pushes and pins every approval to a commit, but not who made a commit. A signed commit says that: a
member signs it with a key anthub ties to that member, and anthub shows and can require it.

## 1. Formats: SSH signatures only

Git's SSH signatures (`gpg.format = ssh`) are checked by `ssh-keygen -Y verify` against an allowed-signers file: no
keyring, no trust database, no key servers. anthub reads them through `git log` with
`gpg.ssh.allowedSignersFile` and `gpg.ssh.revocationFile`, so no crate is added.

GPG is left out. Checking it needs a keyring per server, imports, expiry and subkeys, and nobody in the colony signs
with it today. A commit signed with GPG or X.509 shows as `unverified`, which no rule accepts. It can come later in the
same table (`format` column below) if someone needs it.

## 2. Trusted keys: registered by a signed-in member

anthub keeps no accounts, so a key belongs to whoever registered it while signed in with `ants auth` credentials:

```
anthub key add ~/.ssh/id_ed25519.pub     # the key of the member signed in
anthub key list [MEMBER]
anthub key remove FINGERPRINT
```

A new table, added to `TABLES` of `src/db.rs`:

```sql
CREATE TABLE signing_keys (
    id TEXT NOT NULL PRIMARY KEY,
    member TEXT NOT NULL,          -- Member::name, the ants identity
    format TEXT NOT NULL,          -- 'ssh'
    key TEXT NOT NULL,             -- "ssh-ed25519 AAAA…"
    fingerprint TEXT NOT NULL UNIQUE,
    added_at BIGINT NOT NULL,
    removed_at BIGINT NOT NULL,    -- 0 while in use
    revoked BIGINT NOT NULL        -- 1: leaked, nothing it signed verifies
);
```

A key is never deleted, only marked removed, so commits signed before its removal stay verified: the allowed-signers
file gives each key `valid-before` its `removed_at` (and `valid-after` its `added_at`), and git checks the commit's
committer time against them. A fingerprint belongs to one member forever; adding it again for another is refused. A
member removes only its own keys; an admin removes anyone's.

A leaked key needs more: its holder can backdate the committer time past `valid-before`. `anthub key revoke
FINGERPRINT` (its member or an admin) sets `revoked`, and the key goes into the OpenSSH revocation file, so nothing it ever
signed verifies; honest commits it signed must be signed again.

The member name `anthub` is reserved for the server's own key (section 5): sign-in refuses credentials of that name.

Revoked credentials (`check_revoked`) stop a member from adding or removing keys, not the verification of what that
member already signed.

Rejected: deriving the SSH key from the member's NKey (both are ed25519). It needs no registration, but every ant would
have to sign with its ants seed through a new `ants` command, credentials rotate on reissue and would unverify old
commits, and project repo's existing per-ant SSH keys could not be used. That crosses into ants for no present gain.

## 3. Showing it

A commit is one of:

- `verified`: good signature by a registered key; `signer` is its member.
- `unverified`: signed, but by no registered key, or a removed one at that time, or a bad signature.
- `unsigned`.

Nothing is stored per commit: Git reads the current trust files on demand, and `pulls::refresh` gains no new state to
keep in step. The range is `base..head`; for a merged pull, the merge commit's first parent supplies the original
base. The Git log for signature verification is separate from the log for commit-controlled display text.

- API: `GET /api/repos/R/pulls/N` includes `commits: [{sha, subject, author, signature: {state, signer, fingerprint}}]`.
  `signer` is `null` unless verified; `fingerprint` is `null` when Git cannot identify an SSH key.
- CLI: `anthub pr show N` lists the commits under its header, one line each, `verified by daruk`, `unverified`, or
  `unsigned`.

The allowed-signers file is written by the server under its data dir whenever `signing_keys` changes, and on start,
through a temporary file renamed over it, as git may be reading it meanwhile.

## 4. The repo rule

`repos` gains `signed BIGINT NOT NULL DEFAULT 0`; set with `anthub repo create R --signed` or
`anthub repo edit R --signed/--no-signed` (humans only, as `repo create`).

With it on, every commit in `base..head` must be `verified` by a registered member. The signer need not be the author:
an ant may sign a commit a human wrote. A signature by the server's key identifies a server-generated commit but
does not satisfy the member-signature rule. Otherwise `pr show` ends with
`cannot merge: commit 1a2b3c4 is unsigned` among the other blockers, and `merge` refuses, through the same `view`
blockers the approvals use.

The queue checks the full pinned range of every pull in a passing prefix again before journaling and promoting it,
under the same lock as trust updates. A confirmed noncompliant commit removes and disarms the affected
pull; a verification error prevents landing without changing its armed state. Verification runs outside database
transactions; the display limit does not truncate the policy check.

Merging is blocked; pushing is not. A push is where work in progress goes, `main` takes no pushes already, and a
refusal in receive-pack would mean a pre-receive hook calling back into the server. The rule guards what reaches the
base branch, which is what matters.

## 5. Commits anthub makes

A merge (squash or not) is a commit anthub creates, so the server signs it with its own SSH key:

- `anthub serve` makes `DATA/signing_key` (ed25519, OpenSSH format, mode 0600) on first start, as it does the
  session key, and `git commit-tree -S` signs with it (`gpg.format=ssh`, `user.signingkey`).
- Its public key is in `GET /api/signing-key` (plain OpenSSH text) and in the allowed-signers file under the
  principal `anthub`, so its merges show `verified by anthub`. The member registry cannot claim this key.
- The merge message already names `Merged-by:`; the signature makes that line trustworthy.

A server-signed squash vouches that anthub merged the pull request under the repo's rules. It drops the authors'
signatures from `main`: the squashed commits are not on it. For repos that want the authors' signatures on the base
itself, the plain merge (no `--squash`) keeps them: its second parent is the head. No new merge mode is needed.

`refresh` is untouched: finishing a merge cut short reuses the recorded `merge_sha`. On upgrade, candidates built by
the prior server are rebuilt before promotion, including interrupted landings that never moved the base ref.
Recovery still settles an already-moved ref using the recorded SHA, without rewriting history.

## Work, in order

1. `signing_keys`, `anthub key add/list/remove`, the allowed-signers file.
2. Signature state in the pull's API and `pr show`.
3. Server signing key; signed merge commits; `/api/signing-key`.
4. `repos.signed` and the merge blocker.
