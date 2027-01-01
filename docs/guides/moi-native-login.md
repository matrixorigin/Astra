# MOI native login

This integration authenticates the **user's local Astra binary** to an explicitly
trusted MOI deployment. It does not replace MOI's restricted server-to-runtime
grants, and it does not require users to deploy astra-server locally.

## Client behavior

Select the deployment with the global `--api-url` option or `ASTRA_API_URL`, then
run `astra login`. The server's `/auth/methods` advertises its UC integration;
setting an API URL alone does not turn an arbitrary server into a UC provider.
Use HTTPS in deployments. HTTP is permitted only for explicit loopback development.

You may also start `astra` in your own working directory and enter `/login`.
The workbench discovers the same provider and opens the UC browser flow rather
than asking for a local username/password. `/register` uses that same website,
where new users can register. After success, identity, capabilities and the
server's default model are refreshed without restarting Astra. Workspace
selection is deferred to `astra auth workspace`; no terminal prompt competes
with the workbench for input. Escape cancels browser waiting; after credential
exchange starts, wait for its result. Changing authentication ends the previous
local conversation without deleting its saved history.

The CLI opens UC in a browser. GitHub, Google, and Email login are provided by UC,
not implemented independently in Astra. Authorization uses a public `astra-cli`
client, PKCE S256, state, nonce, and an ephemeral loopback callback. There is no
embedded client secret. Both Astra and MOI bootstraps must succeed before a new
local session replaces the previous session. MOI bootstrap runs first so that
the product account mapping exists before Astra reads the shared model policy;
this does not wait for workspace provisioning or selection.

- `astra auth status` shows a readable sign-in and workspace summary;
  `astra auth status --json` emits the versioned non-secret session state for tools.
- `astra auth workspace` chooses a workspace; `--clear` removes the local choice.
  Without an interactive terminal, pass the ID: `astra auth workspace <ID>`.
  Omitting it there lists the available workspaces and exits with an error.
- `astra model list` lists the server-governed model offerings.
- `astra logout` removes the local credentials and asks UC to revoke this device’s session. If UC cannot confirm revocation, or the device is lost, ask your deployment administrator to revoke the device’s Astra CLI offline session. Running logout again after the local credentials have been removed cannot retry that request.

In the workbench, select a Genesis model with `/model`. When Genesis declares
Chat Completions effort control, the picker offers the model default and the
declared depths supported by Astra (low, medium, high, max). Default leaves
the provider setting unchanged. Models without a recognized declaration
continue to use their ordinary default.

Workspace provisioning runs asynchronously. A user can finish login without a
workspace choice; workspace-scoped MOI operations still require an explicit
selection and the normal server-side IAM decision. Login does not perform a paid
model request or require a positive balance. Invalid default-model configuration
does reject login preparation, without replacing an existing local session.

## How long sign-in lasts

When your MOI deployment enables offline access for Astra CLI, both browser
and device-code sign-in request it automatically. Device-code sign-in still
requires approving the device in your browser. Under the 7-day idle and
30-day maximum policy, a successful refresh restarts the idle timer. The
30-day limit runs from sign-in. Closing Astra or putting the computer to sleep
does not by itself end the session. Run `astra login` again if the session
expires or is revoked. Updating Astra keeps the existing credentials and
deadlines. To obtain offline access for a previous online sign-in, log in again.

If browser sign-in is cancelled or times out while exchanging the authorization
code, Astra briefly waits for that exchange and attempts to revoke a grant it
receives. If the outcome cannot be confirmed, the existing local sign-in is
preserved. Contact your administrator to check for an unused Astra CLI
authorization before signing in again. If the CLI could not connect to UC at
all, restore connectivity and sign in again. After a successful replacement,
a revocation warning lists the previous issuer, subject and session ID so an
administrator can identify that specific session.

## Sign in from a headless terminal

On a server, container, remote shell or other machine without a browser, select
the trusted MOI deployment and run:

```sh
astra login --device-code
```

This opt-in command requires device authorization to be enabled by that UC
deployment. It prints a verification URL and a short code. Open the URL in a
browser on another device, enter the code, check the account and permissions,
and explicitly approve or deny access. Only approve a request that you started.
The terminal polls UC; it does not expose a callback port or launch a browser.
There is no automatic fallback from ordinary browser login or `--manual`.

Device login uses a fresh nonce and S256 PKCE and validates the same issuer,
ID token and MOI/Astra bootstraps as browser login. The grant secret is held only
in memory. Pending, denial, expiry and failures before publication preserve the
previous local sign-in. Ctrl+C stops authorization waiting. An already-sent token
request is settled for up to 15 seconds after cancellation or the local deadline;
if cancellation wins, Astra attempts to revoke a received token without publishing.
If the response is lost or contains no usable refresh token, ask your administrator to check for an unused Astra CLI authorization before signing in again. Astra keeps the existing local credentials.

Product preparation has a 60-second timeout and can be cancelled. Credential
publication waits at most 10 seconds for the local lock and checks cancellation
again immediately before admitting the atomic rename. Cancellation is joined,
not detached: it cannot cause a later background credential replacement. Once
commit is admitted, the operation settles rather than claiming it was cancelled.
These budgets do not guarantee a wall-clock bound for a stalled filesystem call.
If directory sync fails after rename, the new sign-in is already visible: Astra
warns that crash durability is unconfirmed and still attempts to revoke the old
session. It never treats that outcome as a failed, uncommitted login or revokes
the newly saved session. Revocation attempts have a separate two-second timeout.
If UC cannot confirm revocation of the previous authorization, Astra reports a
warning in the terminal or workbench. The new sign-in remains active.

The CLI waits at most 600 seconds, or the server's shorter device-code lifetime.
A longer server lifetime is accepted, but reaching the local limit reports a
waiting timeout, not a claim that the server grant has expired. Polling intervals
and retry delays are never shortened to fit one last request before the deadline.
Ambiguous token-request failures, including 429 and 5xx, are not automatically
retried because they may follow consumption of the grant. If device-code
creation is rate limited, wait before retrying; a temporarily unavailable UC
service is reported separately from a rejected request.

UC binds the browser identity to the original device session; Keycloak owns the
single final approval/denial and the resulting grant. Existing browser SSO does
not approve a device automatically. Each approved terminal gets an independent
native session and then uses the existing refresh, logout and moi-cli credential
helper. Browser and device sign-in follow the same [deployment policy](#how-long-sign-in-lasts).

## Credential ownership

The canonical store is `~/.moi/auth.json`; `MOI_AUTH_DIR` selects an isolated
development directory. The directory and file are private (0700/0600). Do not
print, copy into bug reports, or commit this file. It contains native user access
and refresh credentials, not Genesis/model-provider keys.

Astra owns token refresh, locking, atomic publication, and logout. moi-cli uses a
short-lived Astra credential helper over a private inherited file descriptor,
not a second refresh implementation. Put the matching Astra binary on PATH or
set `MOI_ASTRA_BINARY` to its absolute path. Commands freeze account, environment,
and login generation; an account switch cannot silently redirect an in-flight
operation. An open Astra terminal can follow a replacement login when
the issuer, endpoints, user mappings, workspace and role match and there
has been no intervening logout or account switch. Upgrade all active
terminals. Older writers cannot establish login continuity.

Startup binds the saved identity independently of token availability. When a
refresh is already in progress, credential acquisition waits on the existing
per-environment lock and re-reads the saved session after acquiring it. It does
not submit a second rotation. Interactive startup shows `Refreshing your
sign-in…` after one second of waiting. The progress timer does not cancel the
refresh. The existing 20-second lock wait and per-request HTTP timeouts still
apply; 20 seconds is not an end-to-end startup deadline. A lock-wait timeout
asks the user to retry starting Astra, not to sign in again. If credential
acquisition fails, interactive Astra still opens with a warning and skips
native cloud initialization for that startup. MOI requests still require a
valid credential; this does not bypass authentication. The startup card
distinguishes a refresh still owned by another process from a rotation that
needs a new login; neither is shown as a logout merely because its unsettled
access token is withheld.

`astra auth status` shows the short-lived access token's expiry in local time
with its UTC offset. Astra refreshes that token as needed. The `--json` output
reports `expires_at` as Unix seconds for scripts. `last_refresh_at` reports
the last recorded refresh and `offline_access` reports the negotiated grant.
Unknown values are null. Neither timestamp is an offline expiry date.

`astra auth status` never refreshes tokens. While a pending refresh still owns
the lock, its JSON state is `refresh_in_progress`. If the lock can be acquired
and an exchange was interrupted, the state is `refresh_outcome_unknown`.
The next credential request checks with UC before attempting recovery.
If UC cannot confirm the policy, no token is resent. Retry later. If this
persists, check that UC supports the policy lookup and can read the realm.
Rejected grants and older unresolved intents without recovery markers
report `reauthentication_required`. Follow the guidance from `astra doctor`.
Account identity and local resume metadata remain readable while pending;
ordinary token snapshots do not expose that session's access token.

When the access token needs renewal, `astra doctor` uses the normal refresh
path before checking sign-in. If renewal is already in progress, wait and
retry the diagnostic. If the sign-in service cannot be reached before a
refresh starts, the saved session is preserved. Sign in again when the
diagnostic says the session needs renewal.
When an environment bearer or explicit legacy profile is selected,
`astra doctor` uses the same source precedence as CLI chat and session
requests, and its recovery guidance applies to the selected source.
For legacy profiles, a rejected access token may still be renewable; the
suggested refresh or login command keeps the selected endpoint and profile.
If refresh is rejected, check the sign-in again before logging in, in case
another process has already renewed it. The displayed Server URL and suggested
commands omit URL credentials, query parameters, and fragments; if they are
needed to reach the current Server, set `ASTRA_API_URL` to the full URL before
running the suggested command.
Replace an unusable `ASTRA_ACCESS_TOKEN` to keep using it, or unset it before
native login.
The server-reported user ID must match a saved native or legacy account; an
environment bearer is checked independently.

Refresh attempts record bounded diagnostics by default in
`~/.moi/auth-refresh.jsonl` (or the selected `MOI_AUTH_DIR`). The file is private
(0600), limited to 64 KiB, and restarts from empty when the next record would
exceed that limit. Records contain a local operation ID, process ID, environment
digest, login generation, timestamp, elapsed time, stage, error classification,
HTTP status and a bounded request ID when supplied. They never include tokens
or response bodies. Diagnostic write failures do not change refresh outcomes;
the file is evidence only and is never used to authorize recovery. A killed
process may leave an incomplete attempt or lose a queued diagnostic record;
diagnostic file writes do not delay token settlement, and records from the same
attempt may arrive out of order. Recovery does not extend the issuer's
session lifetime.

Cloud preference, outbox and resume traffic use the same selected native
endpoint and owner-bound refreshing credential as chat. An open terminal can
follow a new browser or device-code login in another terminal if the same
account, environment, workspace and role remain selected. Signing out or
switching accounts breaks this continuity. An edge registration interrupted
by a new login must be started again. Credential helpers that specify a
generation still require that exact generation. A conflicting
`ASTRA_API_URL` cannot redirect that credential, and omitting the environment
variable does not disable native cloud synchronization. Legacy profiles retain
their existing endpoint selection.

The browser callback renders a self-contained result page rather than raw JSON.
Login preparation has a five-minute deadline; after credentials are durably
published, browser delivery or bounded revocation of the superseded session
cannot turn the successful login into a timeout. Astra warns the user if UC cannot confirm revocation of the previous session.

Astra checks the issuer's signing keys before sending a refresh token. If the
key service is unavailable, retry the command once the service recovers. The
saved sign-in is unchanged. A failed connection before sending the refresh
request is also retryable. After a dropped connection, HTTP 429 or server
failure, Astra may retry the exchange once if live UC discovery explicitly
confirms that the issuer allows reuse. A Retry-After header suppresses that
immediate retry. All terminals using the same saved sign-in respect the
server's retry deadline, including after restarting Astra. A later operation
checks the live policy again before recovering an interrupted exchange.
If UC explicitly disallows reuse, Astra asks you to sign in again. If UC
cannot confirm the policy, the refresh remains unconfirmed. No replay is
permitted on legacy UC, after explicit rejection or after a failed identity
check. Fresh-token requests only read shared state. Expired, rejected or
pending credentials use the rotation lock. Blocking
credential lock waits run off the async runtime. `MOI_AUTH_DIR` must come
from the launching shell, not a workspace `.env`. Normal commands stop before
using credentials if loading `.env` changes that selection.

Deleting a session through the CLI also removes that session's local journal
and causal-state cache in the active profile, after the server confirms deletion
and while holding the session execution lease. This is irreversible local
history removal, not logout or archive. A rejected remote deletion leaves the
local history intact; a local cleanup failure is reported rather than claiming
both sides were removed. Other profiles' sessions are not removed.

Native logout remains selected locally and must not fall back to an old PAT.
That saved selection also applies to `astra login`, even after logout: if the
server stops advertising UC or returns discovery 404, login fails instead of
switching to Memoria/password authentication. A normal `~/.moi` directory without
`auth.json` does not select MOI or block legacy login merely because its permissions
are not 0700; existing credential stores still require private permissions, and
linked roots, unreadable or corrupt state are errors rather than legacy fallbacks.
UC's browser session and other native sessions are not logged out. Explicit
legacy `--profile` selection retains the existing Memoria/password/Docker path.
This also applies to `astra --profile personal login`: it bypasses UC discovery
and signs in through the legacy provider into that profile, even when the server
also advertises UC. Omit `--profile` to use MOI native login.
Existing identities and history are not merged with UC identities. Built-in MOI
memory is a server-managed capability, not another end-user login.

## Server configuration

`ASTRA_UC_MEMORY_ENABLED`, when present, accepts only `0` or `1`. Other values
(including `true` or an empty string) are configuration errors, not silent
disablement.

All configuration below belongs to the deployed Astra Server, **not the user's
local CLI**. Setting `ASTRA_UC_ISSUER` enables UC integration and requires
the adapter URL, client secret, MOI API URL, and Genesis URL listed below.

| Setting | Meaning |
| --- | --- |
| `ASTRA_UC_ISSUER` | Canonical UC OIDC issuer |
| `ASTRA_UC_ADAPTER_URL` | Trusted UC backend origin |
| `ASTRA_UC_CLIENT_SECRET` | Confidential `astra-api-rs` resource-service credential |
| `ASTRA_MOI_API_URL` | Product API base advertised to native clients |
| `ASTRA_GENESIS_URL` | Genesis service origin |
| `ASTRA_GENESIS_USAGE_SIGNING_KEY` | Optional dedicated server-only key (at least 32 bytes) for Genesis runtime usage provenance; enable after the TaaS verifier is deployed. Never ship it to CLI profiles or reuse the UC client secret. |
| `ASTRA_UC_MEMORY_ENABLED=1` | Optional opt-in to MOI built-in memory for UC users |
| `ASTRA_GENESIS_CATALOG_REQUEST_TIMEOUT_SECS` | Optional per-request timeout for retrieving the runtime PAT from UC and fetching MOI's model policy. Default: 10 seconds. |
| `ASTRA_GENESIS_CATALOG_TIMEOUT_SECS` | Optional overall budget for Genesis model catalog resolution, including preparation and all Offerings pages. Default: 20 seconds. |

The two catalog values are positive integer seconds. Set the overall budget
at least as high as the per-request timeout, and leave time for the remaining
stages when raising a request limit. The general UC client timeout still
applies to login, token refresh, and service bearer acquisition. The CLI gives
model catalog requests 30 seconds, including other request work and transit.
Check ingress and client deadlines before raising the Server budget.

### Built-in memory

When enabled, also configure `MEMORIA_BASE_URL` and `MEMORIA_MASTER_KEY` on the
Server, without a Memoria login website. Do not enable
`MEMORIA_SELF_HOSTED_MASTER_ACCESS` as a workaround for UC accounts: that is a
separate, unchanged local-password policy.

The existing memory credential resolver checks the persisted mapping to the
configured UC issuer and the active local account, then checks UC account status
online. Missing/ambiguous mappings, retained disconnected Memoria identities,
disabled/deleted accounts and authority-service errors fail closed. Existing
scoped Memoria consent takes precedence. The memory namespace is `uc_` followed
by the base64url SHA-256 of issuer, a NUL separator and subject; it fits Memoria's
64-byte owner contract without truncation or cross-issuer account merging.

Recall, explicit tools and HTTP memory routes use that same resolver. Requests use `Authorization: Memoria-Owner ...` and the resolved owner,
never an unrestricted Bearer master credential. The deployment key remains on
the Server; clients do not receive or configure it. Memoria must support this
owner-scoped scheme (0.5.2 or a verified compatible image). Old images fail
closed; do not silently retry with the Bearer master scheme.
This Astra build also requires fresh schema contract `2026-10-14-v102` for its
recovery journal. The repository rejects older schema markers instead of
automatically migrating them; coordinate the database rollout before replacing
an existing deployment image.

Models recall or save memory through the explicit tool when appropriate.
Failures and pending writes are reported without claiming that storage succeeded.
The UC extension does not authorize MOI-managed runtime grants as native users.

The UC deployment must register the native public client, resource audiences,
scopes, and separate server-side introspection client. This is not an arbitrary
OAuth issuer adapter. Native credentials are checked online by UC, including
session revocation and account status. No positive authorization cache bypasses
these checks. Local model/provider proxy settings do not redirect UC credential
or internal service requests.

Server-side Genesis access uses the canonical UC identity and a server-only
runtime PAT. The model catalog comes from
`/api/v1/taas/llm/model-offerings`, preserving Genesis visibility and entitlements.
Astra intersects those candidates with MOI's existing `agent_chat` service-slot
policy, read from `GET {ASTRA_MOI_API_URL}/aistudio/model-policy` using the
server-owned runtime PAT in `X-API-Key`. This authenticated, read-only product
configuration endpoint requires neither a workspace nor an administrator role;
it is not a grant to workspace resources or model inference.

The allowed names and explicit default are managed only through MOI's existing
AI Studio model-selection administration. `ASTRA_GENESIS_DEFAULT_MODEL` has been
removed; there is no Astra-specific model allowlist or default override. The
Catalog TOML convention defaults only seed never-configured slots; changing that
file does not overwrite an existing administrator selection.

Every catalog lookup and inference admission reads the current policy. Filtering
out models outside this policy happens before runtime metadata validation: an
unselected Genesis model with an invalid context size cannot block the product
catalog. Selected models still require valid metadata; missing values are not
replaced with defaults. Pagination and response decoding remain strict.

The PAT, product policy, and all Genesis pages share one catalog deadline,
which defaults to 20 seconds. Time spent in preparation reduces the time left
for the remaining pages. Genesis page requests can use the remaining catalog
budget. The CLI catalog limit is 30 seconds, and native Astra bootstrap has a
40-second limit. Expiry of the shared deadline returns HTTP 504 with
`genesis_timeout`. The same code applies when the PAT, policy, or Offerings
request times out while waiting for response headers. If a request deadline
expires while reading the response body, the PAT and Offerings paths report
`genesis_not_ready`, and the policy path reports `moi_model_policy_unavailable`.
Inference revalidation preserves the server error code in the model-resolution error.
Genesis HTTP 408/504 maps to `genesis_timeout`; 403 to `genesis_access_denied`;
401 to 503 / `genesis_credential_rejected` because it concerns the server-held
PAT, not the user's UC session. Other upstream failures remain `genesis_not_ready`.
Upstream response bodies never become public error messages.

Native UC login validates or creates its private credential directory before
opening the browser. Existing insecure directories are rejected without changing
their permissions or contents; use the MOI installer to prepare an owned
directory. Legacy Memoria and local login paths do not run this UC preflight.

Removing a model blocks its next admission, including an old session's saved Offering;
changing the default affects subsequent default resolution, not an explicitly
selected model. An unavailable, cleared or malformed policy never falls back to
the entire Genesis catalog. An unavailable default is not silently replaced by
another model. Account entitlements may narrow the list further. No model key is
returned in the catalog or stored on the user's machine. Legacy Memoria/password
and Docker/self-hosted model selection is unchanged.

An HTTP 402 inference failure is `payment_required`, not an expired login or a
retryable outage. Known billing-owner reasons (`insufficient_credit` and
`monthly_spend_limit_exceeded`) are retained without echoing arbitrary provider
response text. Streaming and non-streaming adapters do not retry 402.

## Validation boundaries

Unit tests cover native credentials, browser callbacks, online identity checks,
per-request bearer resolution, and billing errors. Matrixflow's isolated
`scripts/uc-sso-v2/native-cli-local.sh` profile and protocol/binary test scripts
exercise real UC/Keycloak, Astra, MOI, Genesis, and Billing, with a synthetic model
upstream. Existing MOI GitHub/Google/email services are platform prerequisites,
not independently reimplemented or reaccepted here. Paid-model behavior and
target-platform browser acceptance remain separate integration checks.
