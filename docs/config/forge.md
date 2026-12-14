# The colony's forge in `ants chat`

A colony running a forge (anthub) shows its pull requests and merge queue in `ants chat`, as text in the pager. The views are optional: they exist while `forge` names the forge's origin, and ants works fully without one. They only read, when asked, never in the background, and say why when the forge is out of reach.

```toml
[cli]
forge = "https://anthub.example"           # the forge of the CLI's colony; default: none, and `/pr` and `/queue` are dimmed

[colonies.work]
forge = "https://anthub.work.example"      # the forge of this colony, in place of [cli]'s when the colony is selected
```

- `forge` is an origin: `https://HOST` or `http://HOST`, a port allowed, no path and no trailing slash, and not GitHub's. Anything else fails loading the file, as it does in `[colonies.NAME]`. The selected colony's `forge` replaces `[cli]`'s, never inherits it: another colony's forge is never asked with this colony's credentials.
- There is no key for a token. The forge is signed in to with the credentials of the CLI's human (`creds` of the profile), as anthub's own client signs in: a statement naming the origin, signed with the credentials' key, sent once with their user JWT, answered by a session token that lasts the one view. The credentials and the token go to the configured origin alone, over https (http only for `localhost` and `127.0.0.1`).
- For `forge = "http://localhost:3000"`, use `/pr http://localhost:3000/ACCOUNT/REPO#N`, `/pr ACCOUNT/REPO#N` or `/pr REPO#N`. A URL must match the configured scheme, host and port.
- Everything the forge says is untrusted text: control characters and the characters reordering text are dropped before it is shown, so an escape sequence in a title or a comment never reaches the terminal.

## Commands

| Command | Shows |
|---|---|
| `/pr [PULL]` | A pull request: title, state and author, what blocks its merge, its queue entry, its checks by shard with the runner, its conversation (the comments, with each verdict at its commit) and its commits with their signatures. `PULL` is its URL (`ORIGIN/ACCOUNT/REPO#N`), `ACCOUNT/REPO#N` or `REPO#N` (the signed-in account's repository). Without it, the latest pull request of the forge linked to the task of the thread open or selected, as the boards in Work know it. |
| `/queue REPO` | The merge queue of `ACCOUNT/REPO` or `REPO`, front first: each pull request's position, state, candidate commit and checks. |

A URL of any other host, GitHub's included, is refused before anything is sent. Both commands ask the forge each time they run; running one again reads again.

Where `ants` offers nothing else: the forge's own CLI (`anthub pr show`, `anthub queue`) is its command line, ants never calls the forge from its daemons or tools, and a task's waits on its pull requests read what the forge keeps on the bus ([tasks](../tasks.md)).
