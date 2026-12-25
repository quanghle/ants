# Catch-up summaries

`ants thread tldr THREAD` and `ants digest` ask the ant named by `[cli]` `summary_ant` (default: the messenger) for a
summary: a message on a new thread owned by the CLI's human, carrying a `summary` request (`thread` and `upto` for a
TL;DR, `since` and `upto` for a digest) and, as text, the newest stored entries within 16 KiB, each cut to 1 KiB. The
daemon prompts the ant to answer in at most 120 words of plain text without tools, and its reply carries the request
back with the tokens the turn spent (`tokens`). The CLI waits for that reply, marks it read and prints it:

- **TL;DR:** stored for every human at `summary.<thread>` in KV `ants_threads` (`{thread_id, text, by, for, at, upto,
  tokens}`) and printed again without asking while no entry came after entry `upto` (`--new` asks anyway; `--json`
  prints the stored object). The independent CLI uses the public thread history and summary routes; it prints that
  object even without `--json`, asks on a fresh thread owned by its human, and refuses an empty thread or a reply from
  the requested ant that carries no summary. A reply on another ant's inbox subject that claims to be the requested ant
  is ignored, even if it carries a matching summary. Forged channel posts (another channel, sender or webhook flag),
  notes (another sender or thread), and messages published under another subject family never enter the summary prompt.
  A missing stored summary is generated; a stale one
  is replaced only by a matching reply. Without `--new`, if another writer stores a current summary while the ant is
  replying, that summary wins; the initial creation is guarded even after a delete. The history uses the service's
  storage time, not the sender's timestamp. Approval decisions are not summary entries and do not make a summary
  stale. The configured ant defaults to `system-messenger`.
- **Digest:** of the threads with entries within `--since` (default `24h`, `0` all), stored nowhere.

Threads opened by summary requests are left out of `ants thread list`, `last`, `ants dash`, digests and the inbox
(`ants inbox` marks their replies read), and `ants webhook serve` pushes no completion for those replies. Each verb
then notes on stderr the tokens the human's summaries spent this UTC day, as the replies to its requests carry them.
`ants chat` asks the same way: `S` and `/tldr` for a TL;DR, `s` on home and `/digest [SINCE]` for a digest, shown in
an overlay. With `summaries = "ahead"` (and `summary_daily_tokens` above 0), `ants chat` also asks for the TL;DR of
each thread its work view lists whose TL;DR is missing or older than its last entry, one request at a time, and stops
for the UTC day once the human's summaries spent `summary_daily_tokens` that day; a config with `ahead` and no daily
tokens fails to load. A summary ant whose harness or a fallback reports no tokens (by its definition's `reports`, as
for [spending caps](limits.md#prompt-limits-and-spending-caps)) never reaches `summary_daily_tokens`, so `ants chat` asks ahead
without bound: where the config file serves the summary ant, `ants doctor` warns of it as `cli summaries`, naming the
harness. No service generates summaries on its own.
