# The identity check

The identity check says who signed in with Google, Apple or GitHub, and nothing more. The module in
`crates/ants-operator/src/oidc/` serves both `ants host accounts` and the self-hosted `ants signer`. Each caller supplies
configuration, routes and storage. Requirements: [Accounts](../spec/accounts.md#the-host-and-its-parts); design:
[the identity check](../design/accounts.md#generic-identity-check-option-a-ants-7yv).

## Flow

1. The caller makes a `State` (random id, provider, purpose, optional colony bus key, expiry) and signs it with its
   `StateKey` (HMAC-SHA256, at least 32 bytes), a `Pkce` pair (S256) and, for Google and Apple, a random nonce, and
   redirects the browser to `authorization_url`.
2. The provider answers the callback by `GET` (query string) or, for Apple with the `email` scope, by `POST`
   (`response_mode=form_post`). `Callback::parse` reads either; a refusal at the provider fails with its error code.
3. The caller verifies the `state` (`StateKey::verify`: signature, provider, expiry), then calls `identity` with the
   code, the PKCE verifier and the nonce.

`identity` returns an `Identity`: the provider and its stable id for the user (OIDC `sub`; GitHub's numeric `id`, never
the login), plus an email and Workspace `hd` only where the `email` scope was asked for and the provider marks the
address verified. Authorization code, access token and ID token live inside that one call.

## Providers

| Provider | Module | Notes |
|---|---|---|
| Google | `openid` | `openid` scope; `openid email` for `email_domains` or `hd`. Both issuers (`https://accounts.google.com`, `accounts.google.com`) accepted. |
| Apple | `openid`, `apple` | Client secret is a five-minute ES256 JWT signed with the `.p8` key. `form_post` when the `email` scope is asked for. |
| GitHub | `github` | No scope; `GET /user` with the one-shot token. Endpoints configurable for GitHub Enterprise Server. |

Each provider request has a 15-second timeout. Concurrent misses share a single JWKS refresh. An unknown
`kid` triggers at most one refresh per minute. A cache older than six hours triggers a refresh even for a known
key. A failed refresh leaves the previous keys available.

ID tokens require an RS256 or ES256 signature with a signing key selected by `kid`. The verifier checks issuer,
audience, expiry, time claims (60 seconds of skew) and nonce. Multiple audiences require `azp`. Any supplied
`azp` must match the client ID. Only Google can supply a Workspace domain, with email requested and verified.

## Apple notifications

`apple::verify_notification` checks the body Apple posts to `POST /v1/webhooks/apple` (`{"payload": "<jwt>"}`) against
Apple's keys (issuer `https://appleid.apple.com`, audience the client id) and returns the event: `AccountDelete`,
`ConsentRevoked` or `Other`. Apple's notification carries no `exp`, so a replay verifies again; acting on it is
idempotent, and `Notification::id` (the `jti`) lets the caller recognise a retry.

## Tests

`crates/ants-operator/src/oidc/tests/` runs the flows against stub providers on loopback (`test_support::github::fake`) with
ES256 keys made per test and one fixed RS256 key that guards nothing.
