# A local device signer for native clients

Proposed for ants-m3h. [Identity](../spec/accounts.md#identity) and
[Devices and terminals](../spec/accounts.md#devices-and-terminals) govern. The first consumer is
Anthub CLI and Git (hub-f6r.5.5, Anthub access spec and sessions design).

**Managed selection can omit an explicit path but still requires a reference file.** `ants login --store-key` leaves a user JWT
and public references in a credentials file. Login preserves an existing `[cli].creds` setting.
Use the configured selection even when another login is newer. The OS store maps
a public key to a seed. It has neither a current JWT nor an authoritative default device. Losing
the file requires restoring the matching current reference or enrolling again. Never enumerate
store entries, guess from a human name, scan the auth directory or recommend `keys unstore`.

## Native boundary

Ship a Rust library `ants-device` from the Ants workspace, pinnable at the same revision as
`ants-proto`. Keep native file and store I/O out of the portable client and protocol crates.
Factor the credential block reader, store lookup conventions and CLI profile selection into shared
native code below the daemon. Keep raw store operations used by Ants writers separate from the
consumer API. No dependency on Anthub, daemon, NATS transport, runtime, installed Ants executable,
network or provider. Anthub owns the exchange. The library performs no renewal or mutation.

```rust
enum Source {
    File(PathBuf),
    Managed { config: PathBuf, colony: Option<String> },
}
fn select(source: Source) -> Result<Selection, Error>
fn sign_in(selection: &Selection, origin: &str, protocol: Option<u32>) -> Result<Proof, Error>
```

`Selection` pins source, resolved profile and path, configured forge if present, issuer account
(`iss`), member name and device ID (optional for manual nonhuman credentials). Expose these
read-only for local profile matching before store access. Exclude the rotating subject, JWT and
expiry from stable device identity. For a manual credential without a device ID also pin the
subject. Selection reads public metadata only for decision making, never opens the store and
retains no credential text. Claims are hints until verified by the forge. Compare any previously
bound issuer and device before signing. Never infer the issuing colony from a repository owner.

`Proof` carries only the current JWT, Unix seconds (`u64`), selected protocol and raw NKey
signature bytes. Anthub encodes the signature as unpadded base64url. No seed, key handle, arbitrary
message signer, store accessor or callback receiving key material. Treat the proof as sensitive
in process. Omit or redact Debug and Display for proof and selection. No automatic serialization.

## One selection per attempt

1. Anthub chooses the first specified manual file in order, `--creds`, `ANTHUB_CREDS`, `ANTS_CREDS`,
   then Anthub's configured default. Pass exactly that file, including a stored reference, without
   consulting Ants profiles. An empty value is invalid. Any failure ends the attempt, including
   rejection by the forge. Keep manual seed files and existing manual ant sign-in working.
2. Only when all four are absent may Anthub request Managed. Supply the Ants config path
   (nonempty `ANTS_CONFIG`, else `~/.ants/config.toml`) and explicit local colony name if selected,
   else `ANTS_COLONY` if set. Resolve as in `CliDefaults::load_in`. An explicit name wins over
   `[cli].colony`. Use only that named profile's `creds` and `forge`. Without either name use
   `[cli].creds` and `[cli].forge`. Expand home and config-relative paths as Ants does. Missing
   selection, unknown name or ambiguous configuration fails even with one usable file elsewhere.
   Require a human terminal device with a device ID and stored signing reference. Reject inline
   seeds in managed mode. No implicit promotion of a manual file to a managed login.
3. Anthub supplies the trusted configured CLI origin or exact Git remote origin under Anthub's
   origin policy. Require an exact match to any selected Ants forge. Without a profile forge,
   require the consumer to establish trust in the target independently before managed signing.
   Never derive authority from a redirect. Reject malformed origins, userinfo, whitespace, paths,
   trailing slash, query and fragment. Do not rewrite signed bytes.

## One proof per exchange

Re-resolve the same source on every call. Refuse profile, path, forge or stable identity changes
as `SelectionChanged`. Require fresh deliberate selection after a switch. Read one complete file
snapshot with one user JWT and exactly one signing block, `USER NKEY SEED` (manual only) or
`ANTS STORED NKEY`. Reject duplicate or conflicting blocks. Ignore encryption blocks and never
fetch the XKey. Check JWT structure, issuer, subject, time validity and device metadata. For a
reference require equality to the JWT subject before lookup. Read only service `ants` at that
public key using the existing platform mapping. Require the loaded user key's public key to equal
the subject in both modes.

Sample the local clock at signing. Sign UTF-8 bytes with decimal numbers, LF separators and no
final newline, matching Anthub's `sign_in_statement_for_protocol` at `8e06c8c`.

```text
None     anthub-sign-in\n{origin}\n{at}
Some(p)  anthub-sign-in\n{origin}\n{at}\nprotocol={p}
```

Recheck selection and credential snapshot before returning. If changed during lookup or signing,
discard the proof and fail as changed. A later call reads the new JWT and matching key even in
the same process. Cache neither. Never retry an old key. The last local read cannot guarantee
remote freshness. Anthub verifies issuer trust, signature, protocol, clock window, expiry,
membership and revocation in the issuing colony on exchange. Ants owns credential renewal.
Anthub owns session lifetime, durable sign-out across rotation, stale reply suppression and Git
helper termination. Forge sign-out leaves Ants credentials and store untouched.

## Failure and delivery

Use closed errors for absent, ambiguous, invalid, unreadable, changed, expired, clock, missing
key, locked, denied, unavailable, unsupported noninteractive access, key mismatch and signing
failure. Preserve distinctions the backend can prove. Return unavailable for ambiguous backend
failures. Never print, prompt, launch login, forward backend text or fall through. No stdin,
GUI unlock or consent dialog. Use a no-interaction Keychain lookup on macOS, a Secret Service
read that never unlocks or invokes Prompt on Linux and a noninteractive Credential Manager read
on Windows. A backend unable to guarantee that behavior must fail before lookup. The existing
interactive helper alone is insufficient. Bound blocking store calls and map timeouts to
unavailable. Safe remedies include unlocking separately, granting access outside Git, renewing
with Ants or selecting a valid file. No raw OS diagnostics, config excerpts or credential data.

Delivery requires a standalone consumer fixture built without daemon dependencies and tests with
isolated homes, deterministic clocks and injected stores.

- Compare both statement vectors with Anthub, verify signatures and reject changed origin, time
  or protocol. Test manual inline and stored credentials, named and default managed profiles,
  two identities, missing file, no selection, mismatched forge, malformed blocks and expired JWT.
- Rotate JWT and key at one path, race replacement during lookup, then switch device or issuer
  under the same name. Require a consistent new pair or an error. Assert exact store reads.
- Exercise missing, locked, denied, unavailable, timeout, unsupported and wrong-key outcomes.
  Test platform adapters for prompt suppression and successful stored reads. Capture stdout,
  stderr, formatted errors and debug output with sentinel JWT, seed, signature and backend text.
  Require silence or redaction. Anthub tests real Git, precedence, no fallback and session behavior.
- Ship import and recovery examples in [authentication](../auth.md) with implementation and give
  Anthub the tested pin and platform results. Existing CLI login, renewal, keys and doctor keep
  their roles. No new CLI command, chat action, Web binding, MCP tool, admin order, doctor probe
  or skill. Signing is an in-process operation of an already selected native client. Web keeps
  its browser key and remote callers receive no local signing capability.
