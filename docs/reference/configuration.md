# Configuration Reference

## Source of Truth

Use these files as the canonical configuration references:

- `.env.example` (development)
- `.env.production.example` (production)
- `deployment/all-in-one/.env.example`
- `crates/core/src/config.rs` — `AppSettings`, all struct loaders

## Core Variables

### Database: MatrixOne

- `MATRIXONE_HOST`, `MATRIXONE_PORT`, `MATRIXONE_USER`, `MATRIXONE_PASSWORD`
- `ASTRA_MYSQL_TLS_MODE` (optional) — endpoint TLS policy used by `scripts/dev/mysql-client.sh`: `auto` (default; local endpoints may probe then fall back to plaintext, remote endpoints require TLS), `required`, or `disabled`. The adapter selects the supported MySQL/MariaDB client flag; callers should not pass client-specific `--ssl-mode`/`--skip-ssl` values through configuration.
- `ASTRA_DATABASE` — logical database name
- `ASTRA_DATABASE_PREFIX` (optional) — effective name = `{PREFIX}{ASTRA_DATABASE}`
- `ASTRA_AUTO_CREATE_DATABASE` — `1` to auto-create database at startup
- `ASTRA_DATABASE_BOOTSTRAP_CATALOG` — catalog used for the auto-create step (default `mysql`)

### Application

- `ASTRA_ALLOW_INSECURE_DEFAULTS` — dev-only opt-in for bundled defaults on required keys
- `RUST_LOG` — standard tracing filter (e.g. `warn,astra_runtime=info`)
- `NO_COLOR` — when present (including an empty value), disables styles in CLI tool progress and streaming Markdown, including status icons, descriptions, durations, summaries, spinner text, code blocks and tables. Cursor movement and row-clearing commands retain their existing behavior. `astra chat --no-color` also enables this behavior. Without it, Markdown bold, italic, and headings inherit the terminal foreground and use emphasis attributes so they remain readable on light and dark backgrounds.

### API server

- `ASTRA_API_HOST`, `ASTRA_API_PORT`, `ASTRA_CORS_ORIGINS`
- `ASTRA_POD_ID` — unique durable execution identity for this Server instance. Set a stable identity when its managed workspace directory survives restarts; never share one identity between concurrently running instances. Without it, the process uses a fresh UUID and cannot adopt a previous instance's local workspace.
- `ASTRA_SERVER_WORKSPACES` — base directory for the selected Server sandbox provider, captured when the lifecycle is constructed; defaults to the system temporary directory's `astra-workspaces` child. A persisted Server sandbox belongs to its recorded executor and exact session directory, not to any instance that can read the same database row.


`ASTRA_API_HOST` defaults to `127.0.0.1`. Container deployments set
`0.0.0.0` explicitly inside the container and control external exposure at the
Compose, Kubernetes Service, or ingress boundary.

`ASTRA_API_PORT` defaults to `17001` across source, Docker API, and all-in-one
stack modes. In the all-in-one compose stack, this value controls the
host-facing published port; the API container listens on port `17001`.

Server-hosted optional capacity is declared structurally in `server.toml`, not
with one environment variable per tool. Public-network tools are unavailable
on the server unless its provider explicitly declares outbound network capacity:

```toml
[deployment.provider_capabilities]
server-builtin = ["public_network"]
```

Credential-backed connectors additionally require the generic
`credential_broker` provider capability. This declares a usable credential
resolution boundary; it still does not enable any connector for a user turn:

```toml
[deployment.provider_capabilities]
server-builtin = ["public_network", "credential_broker"]
```

Without this declaration, `web_search` and `web_fetch` can still become
available through a ready bound Edge provider. Capability availability does
not enable either tool for a user turn; Web and SDK clients must explicitly
select optional tools separately.

### ChatGPT subscription connections

Personal ChatGPT connections are available by default. Users sign in to Astra
and choose **Continue with ChatGPT**; no administrator command or feature-enabling
step is required. The existing owner policy still excludes UC/MOI-managed
accounts from personal model configuration.

Astra derives its stable installation UUID from the existing
`ASTRA_TOKEN_ENCRYPTION_KEY`, with a separate cryptographic purpose. It does not
store another identity or write configuration at startup. Retain this key across
restarts and replicas; changing it already makes stored credentials unreadable
and also changes the derived identity. A key belongs to one installation; do not
reuse it across independent deployments. If `ASTRA_CHATGPT_HOST_ID=urn:uuid:<UUID>`
is explicitly configured, it remains authoritative and must be retained.

An operator can explicitly disable ChatGPT with
`ASTRA_CHATGPT_SUBSCRIPTION_ENABLED=0` (or `false`) and restart the Server.
`1`/`true` and an unset value allow the feature. Invalid configuration fails
closed. TUI and Web discover availability through the existing model-connection
list; disabling ChatGPT leaves personal API-key configuration and connection
cleanup available. No OAuth or inference request is sent merely by starting the
Server or reading availability.

This initial integration targets personal self-hosted installations. Hosted
commercial offerings, multi-host installations and device-side inference are
outside this version. It uses OpenAI's public Sign in with ChatGPT dynamic
registration and direct Responses API, with fixed trusted origins. No provider
client secret or Codex authentication file is configured.

Upgrade every Server replica to this source, then follow
[TUI, CLI and local Web setup](cli-commands.md#chatgpt-subscription-models). Startup adds two
owner-scoped tables and a nullable connection reference to personal models;
existing API-key model rows remain valid. Do not run older and newer binaries
with subscription models in the same database. Disable the flag on every
replica and restart to stop subscription execution. Disconnect and remove
subscription model rows before rolling back to an older binary, which expects
an API key on every personal model. Retain session history and the encryption
key. Disabling the flag alone is a behavior rollback for the new binary, not
an older-binary schema compatibility guarantee.

### CLI native collaborator capacity

Ordinary CLI and TUI turns use the selected Astra model and the existing local
workspace tools. They do not automatically discover or attach an external native
agent runtime merely because its executable is installed.

Set `ASTRA_NATIVE_COLLABORATORS=true` (or `1`) in the CLI process to explicitly
select native collaborator capacity. It must become ready before the turn is
admitted; unavailable or timed-out preparation is an error, rather than silently
submitting a turn against a withdrawn Edge registration. Default is `false`;
`false`, `0`, or an empty value disable it. Other values are rejected.
This does not enable native tool execution or bypass its invocation-time
permission, sandbox, account, or Session attachment checks.

### Outbound HTTPS trust

Astra HTTP clients using the workspace reqwest transport trust both bundled
public CA roots and the process platform trust store. This supports managed
private CAs, including certificates used by an HTTPS inspection proxy, while
retaining certificate-chain and hostname verification and existing proxy routing.

For a process-specific CA configuration, set `SSL_CERT_FILE` to a PEM CA bundle
and/or `SSL_CERT_DIR` to a directory of PEM CA files before starting Astra. These
variables select the native-root source instead of platform discovery; bundled
public roots remain available. Configure them only in the selected CLI, User
Runner, or Server process environment. They do not transfer a user machine’s
trust store to the Server. Restart the process after changing its trust settings.

Model probes and inference use the Server's system DNS and its `HTTPS_PROXY`,
`ALL_PROXY` and `NO_PROXY` settings. User-configured `openai-compatible`
endpoints require public DNS answers, which are pinned even through a proxy.
If DNS returns Fake-IP or private addresses, configure the Server's DNS or
proxy exclusions to return public addresses. Configure the Server process,
not the CLI, and do not include proxy credentials in diagnostic reports.

### Auth secrets (REQUIRED in production)

- `ASTRA_JWT_SECRET`
- `ASTRA_JWT_ALGORITHM` (default `HS256`)
- `ASTRA_JWT_ACCESS_TTL_MINUTES` (default `10080` in code; production should override)
- `ASTRA_JWT_REFRESH_TTL_DAYS` (code default `30`; `.env.example` selects `7`)
- `ASTRA_TOKEN_ENCRYPTION_KEY` (shared high-entropy secret for stored provider and browser session credentials, private Responses continuation state, and request-signed Session scope bindings; changing it makes existing encrypted credentials and continuations unreadable, requires browser sign-in again, and invalidates existing Session scope bindings)
- `ASTRA_RUNTIME_ROOT_SECRET`

### Provider Request Auth

Replicas sharing request-signed provider Sessions must use the same
`ASTRA_TOKEN_ENCRYPTION_KEY`. New Sessions authenticate their provider/workspace
binding with this key. Key rotation does not turn an unverifiable binding into
an old unbound Session; access is rejected rather than adopting the new request's
workspace.

Provider-originated service requests are authenticated under `auth.provider_request_auth` in
`server.toml`. Astra validates these request tokens locally; it does not call a provider callback
endpoint during request admission.

```toml
[[auth.provider_request_auth]]
provider = "moi"
type = "hmac"
key = "${ASTRA_PROVIDER_HMAC_KEY}"
```

For MOI, `ASTRA_PROVIDER_HMAC_KEY` is an unpadded base64url text secret derived
by MOI deployment tooling. Astra uses the configured string's UTF-8 bytes
directly as the provider request HMAC key; it does not base64url-decode the
string before verifying request tokens.

### Edge Token Auth

MOI edge-registration tokens (`moi-user-token-v1.*`) presented by sandbox/runner
edge agents are verified locally under `auth.edge_token_auth` in `server.toml`
using a shared HMAC key (the MOI `jwt_secret`). Whenever `key` is configured,
`check_endpoint` is **required** — config validation rejects a key without one so
revocation can never be silently skipped. Astra then performs a jti revocation
check against moi-core on **every surface that
accepts an edge token** — the edge WebSocket connect and every HTTP request —
with a 30-second positive-only cache per jti (denials and check-endpoint
outages are never cached; both fail closed). Worst-case revocation propagation
on astra surfaces is therefore ≤ 30 seconds.

```toml
[auth.edge_token_auth]
key = "${ASTRA_EDGE_TOKEN_HMAC_KEY}"
check_endpoint = "http://moi-catalog:8081/api/v1/astra/edge-tokens/check"
```

### LLM

LLM models are **not** configured via env vars. Use the admin CLI:

```bash
astra admin model add <name> <provider> --api-key ... --context-window 128000 --base-url ...
astra admin model check <name>                    # probe + activate
astra admin model list                            # drains the authoritative paginated catalog
astra admin config set reasoning_offering_id <id> # optional: pin the judge/summary Offering
```

If `reasoning_offering_id` is not set, the server applies its governed default and currently selects the cheapest active Offering by `pricing.completion`. `astra admin model list` follows the server's seek-paginated catalog until completion; model names do not select execution routes, and clients must use the exact Offering ID from that complete projection.

### Memory mode

- `ASTRA_MEMORY_MODE` — `memoria` (default) uses the Memoria service configured below. `inline-memory` keeps memory in Astra's own database through its existing connection pool. Inline recall matches keywords and uses no embedding endpoint. Any other value stops startup. The modes do not share or migrate records. See [memory](../design/memory.md#backend-boundary).

### Memoria

- `MEMORIA_BASE_URL`, `MEMORIA_MASTER_KEY` — Memoria endpoint and deployment master secret. Configuring the secret alone does not grant end-user memory access. Model-directed memory operations require current user authority.
- `MEMORIA_SELF_HOSTED_MASTER_ACCESS` — exact value `1` explicitly allows active local password accounts with no scoped binding or retained Memoria identity to use owner-scoped master authentication when `MEMORIA_WEB_URL` is unset. Existing scoped owner/consent always wins; disconnect, inactive/deleted accounts and lookup errors never fall back. Requires a Memoria release containing `matrixorigin/Memoria#250` (available in 0.5.2, not 0.5.1). The Server default remains disabled; the self-hosted all-in-one example explicitly enables it with a compatible pinned image. Existing env files are not automatically upgraded.
- `MEMORIA_ISSUER` — stable identity issuer URL; defaults to normalized `MEMORIA_BASE_URL`. Changing the issuer creates a different identity namespace. Keep it stable when changing only the service transport address.
- `MEMORIA_WEB_URL` — Server-owned browser sign-in website, advertised through `GET /auth/methods`. Unset preserves password login. Requires HTTPS except for explicit loopback development URLs. The CLI does not read this environment variable.
- `MEMORIA_EMBEDDING_PROVIDER`, `MEMORIA_EMBEDDING_MODEL`, `MEMORIA_EMBEDDING_DIM`, `MEMORIA_EMBEDDING_API_KEY`, `MEMORIA_EMBEDDING_BASE_URL`

Scoped credentials drive login, refresh, the memory proxy, explicit tools and recall. Self-hosted master access is an explicit per-user fallback on those same paths, never a replacement for a scoped binding or failed lookup. Runtime builders receive this policy from composition rather than independently reading environment variables. See [authentication](../design/authentication.md).

### Runtime tuning (optional)

`tool_policy` owns workflow guard limits and model profiles for root runs,
children, skill runs and automatic model changes. The duplicate `tool_selection`
configuration section is retired. The default per-round tool limit is 100;
built-in Opus, Sonnet-4, Haiku and GPT-5 profiles use 128, 100, 48 and 128.
Explicit `tool_policy.model_profiles` take precedence over built-in profiles.
Each execution selects its tool policy once. Subsequent rounds and automatic
model changes use that selected policy; edits apply to newly admitted executions.
The execution circuit breaker uses the same admitted policy, including its
resolved default thresholds and absolute round limit. Reassembling an active
execution preserves its existing breaker observations.
Child and skill executions select their own policy. This does not change the
process-level selection of their Server execution-round ceilings.


Runtime configuration exposes controls consumed by execution: compression,
retrieval, tool policy and tracing. The retired `verification`,
`memory_pressure`, `context_window`, `token_budget` and `budget_policy` sections
are not supported. Execution capacity uses the admitted limits and canonical
adaptive renewal; the retired outcome-streak policy never controlled it.
Execution input budgets belong to RuntimeLimits (`ASTRA_MAX_TURN_INPUT_TOKENS`)
and the admitted model context window; self budget views report observed budget
state instead of an inactive configuration cap. Model context
window metadata and tool verification contracts retain their existing owners.

Unknown top-level runtime fields are rejected by the configuration parser.
User and project files, environment values and CLI settings apply in that order.
Local cache and credential-directory overrides do not relocate the canonical
physical-device identity. Local CLI/Edge execution requires
`~/.astra/edge-materializations/device.id` and its canonical checkout identity
files under the default home state root. Initialize Astra on the same device
with that directory writable before running in a restricted home environment;
retain the canonical identity files alongside any isolated cache. A writable
`ASTRA_LOCAL_STATE_ROOT` or credential directory alone is insufficient. The
existing identity preflight reports this prerequisite before turn admission;
do not delete identity files or login credentials as a repair step.

For `workspace_identity_unavailable`, check the reported path and restore
the current user's access to the identity directory. Retry in the same
process after repair. Concurrent callers share the initial executor lookup.
The CLI runs filesystem work and bounded retries off async workers and
caches only a successful executor identity. Checkout binding conflicts keep
their separate `workspace_checkout_binding_mismatch` diagnostic.

`ASTRA_LOCAL_STATE_ROOT` relocates user-level state, including the user
configuration, permissions and workspace trust, so it must be set in the
launching shell. The CLI exits with an error when a workspace `.env` supplies it,
as it does for `MOI_AUTH_DIR`. The same applies to `HOME`, the fallback root for
all of these state locations, when the launching environment does not set it.

The configuration editor saves user defaults under `ASTRA_LOCAL_STATE_ROOT/config/runtime.toml`
when that root is set, otherwise under `~/.astra/config/runtime.toml`; local versions
live in the adjacent `versions` directory. Saving defaults retains invocation CLI settings
and any complete configuration snapshot belonging to the current session. The current
session version identifies its effective configuration, not the saved defaults file.
Server execution-round limits are configured on the Server; the CLI `/config`
editor does not expose controls for the remote Server’s `runtime_limits`.
File and JSON layers retain only explicitly supplied fields: missing fields preserve
lower layers, while defaults, `false`, zero and empty arrays replace them. JSON `null`
clears optional values and is rejected for non-optional fields. When a layer supplies a model-routing policy, it must declare it completely. CLI trace flags take precedence
over `--settings`; level/category flags preserve unspecified trace fields, while
production/dev profile flags select their complete presets. Compression presets and
trace normalization still run after configuration selection. Non-finite environment
compression thresholds are rejected with a warning and preserve the configured value;
an invalid environment value cannot discard explicit CLI settings.
`--settings` reports the parse error. A saved session configuration is a complete snapshot, not an overlay: restoring
it replaces the execution configuration before deriving context budgets and the observability projection,
including values equal to built-in defaults. The configuration version identifies the effective
snapshot; an explicit `/explain --format` choice for the current CLI session retains precedence.
Starting a new conversation with `/clear` selects the current process configuration,
rather than inheriting a restored session snapshot. Explicit CLI Explain preferences and the
selected model remain in effect; budgets, configuration version and observability are derived again.
Cold startup, new conversations, no-snapshot recovery and telemetry select profile identity from the
account identity installed at entry, not ingestion metadata. An account without stored
preferences uses its own default profile; only a CLI without an installed account identity uses
anonymous preferences.
`astra self mutate preview/apply` uses the process configuration when no complete
session snapshot exists. Applying one setting preserves the other snapshot values.
A snapshot is cleared only when the complete result equals the process baseline.
Profile identity, preferences and statistics do not override runtime configuration.
Preview reports failed configuration checks without writing. Apply rejects an
invalid candidate before changing the snapshot, revision or journal. A valid
candidate may repair an existing invalid configuration.
Authentication changes select preferences for the verified target account after credentials are saved;
re-authenticating the same account without resetting its conversation retains that session configuration.
A saved snapshot must parse and satisfy the current invariants before resume changes the active session; invalid
snapshots remain unchanged and are not migrated or filtered. This also rejects
full snapshots that contain the retired sections, even if their values were defaults.
The existing disk
configuration loader reports a warning and skips an invalid user/project layer.


- `ASTRA_MAX_TURNS` — optional positive execution-round ceiling. Unset adds no request round limit. Task-profile and persona round counts size renewable internal slices. Explicit caller limits and this ceiling intersect once at admission; recovery, verification and final synthesis consume that fixed limit, and slice renewal never expands it. The separate infrastructure circuit breaker retains its absolute round ceiling (1000 by default). These bound primary model boundaries rather than every auxiliary model call or monetary cost. Cancellation, execution-health checks and operation timeouts remain independent.
- `ASTRA_PLAN_SUBTASK_MAX_TURNS` — optional positive plan-subtask cap; unset inherits `ASTRA_MAX_TURNS`. Explicit zero or malformed round caps are rejected, not treated as unlimited.
- `ASTRA_TURN_TIMEOUT_S` — optional positive integer seconds for a new agent Run that omits an explicit time budget. Server admission resolves the loaded `[runtime] turn_timeout_s` with this environment override; when both are absent, no total time deadline is imposed. A configured allowance is frozen once; child execution and recovery retain the same absolute deadline. Explicit caller budgets, including zero, and already admitted deadlines are preserved. Invalid values reject admission. This does not configure the separate `/v1/chat/completions` passthrough.
- `ASTRA_GLOBAL_OUTPUT_LIMIT`, `ASTRA_TOOL_OUTPUT_LIMIT`
- `ASTRA_MAX_TOOL_RETRIES`, `ASTRA_RETRY_BASE_MS`
- `ASTRA_MAX_RETRIEVED`, `ASTRA_MAX_HISTORY_TOKENS`, `ASTRA_COMPRESSION_THRESHOLD`
- `ASTRA_RETRIEVAL_TOP_K`, `ASTRA_MAX_TURN_INPUT_TOKENS`
- `ASTRA_LLM_CONNECT_TIMEOUT_S`, `ASTRA_LLM_NONSTREAM_TIMEOUT_S` — connection and non-stream request timeouts. Non-stream and auxiliary calls remain bounded.
- `ASTRA_LLM_SEMANTIC_PROGRESS_TIMEOUT_S` — rolling stream progress timeout, default `300s`. Non-whitespace text, reasoning, and advancing authorized tool arguments refresh it; SSE heartbeats and empty deltas do not. Independent per-read idle and response-size limits remain active.
- `ASTRA_LLM_TOTAL_BUDGET_S` — optional total budget per logical streaming call, including retries. Unset, empty, or whitespace-only means no deployment cap; nonempty values must be positive integer seconds within the supported deadline range, otherwise streaming calls fail with an actionable `InvalidRequest` before attempt admission. This LLM-client setting adds no default elapsed-time cap of its own. Agent Runs inherit an admitted execution deadline when one is configured or requested. A valid deployment override or explicit caller budget enables the hard cap and its durable-terminalization reserve (up to 10s). Without a total cap, request startup/retries and each ledger operation remain bounded by 300s; response-start configuration can impose a shorter header timeout without capping the streaming body. User cancellation and explicit run/resource deadlines still apply. Interactive resource policy is 30s for a single tool execution, while long-session profiles explicitly allow 300s.
- `ASTRA_AUX_LLM_POLICY` — policy for bounded auxiliary LLM calls. Unset, empty or unknown values use `boundary_only`: Work admission is evaluated at an existing typed effect/topology boundary, where the result has an immediate admission consumer. Ordinary chat skips optional user observation, skill auto-routing and proactive pre-turn LLM compaction; explicit skill execution, inherited restrictions and reactive context-pressure handling remain available. An unavailable auxiliary decision is recorded as typed degradation and does not discard a primary response that already passed the canonical tool/lifecycle boundary; an explicitly `disabled` policy under Auto still fails closed before action or completion, and a client that deliberately omits classification must explicitly request `FixedDefault`. Set `always` only when a deployment deliberately wants speculative Work admission on ordinary turns and all eligible auxiliary calls.
- `ASTRA_CAPTURE_TRACES`
- `ASTRA_RUN_CONCURRENCY_LIMIT` — running agent loops per server process (default 1000). Each user can occupy up to 80% of the configured slots, rounded down with a minimum of one and a maximum of 100 per process. Idle connections take no run slots. Memory and context limits also apply.
- `ASTRA_MAX_CONCURRENT_TOOL_EXECUTIONS` — shared parallel tool dispatch slots per process (default 10). Server batches issue up to four concurrent calls each.
- `ASTRA_MAX_CONCURRENT_AGENTS` — active dynamic children per agent tree (default 10). Reserved fanout slots count toward this limit.
- `ASTRA_CAPACITY_POD_COUNT` — server process count for [capacity planning](../design/multi-session-scale.md). Admission limits are enforced independently by each process.

### Terminal presentation

Open `/config` and search for the setting. Save to user or project defaults.
The same settings are available under `[tui]` in `runtime.toml`.

| Setting | Values | Applies |
| --- | --- | --- |
| Show terminal tips | `show_tips = true` (default) or `false` | Immediately, including in restored sessions |
| Terminal theme | `theme = "auto"` (default), `dark`, `light`, `dark-ansi`, `light-ansi`, or `plain` | Next launch |
| Terminal glyphs | `glyphs = "unicode"` (default) or `ascii` | Next launch |
| Terminal background hint | `background` accepts `"#RRGGBB"` or `"auto"` (default) | Next launch |

Open `/config` during a run to filter settings, inspect their current values and
preview changes. Esc opens the save choices if you edited a setting. Choose
user or project scope to write the defaults. Saving does not change the
configuration of work already running. The current session picks up eligible
defaults when the turn settles. Saved session settings and invocation
overrides retain priority.

Editing the compression threshold or the number of recent turns to preserve
selects the `custom` compression strategy so the saved values survive reload.
Confirming an unchanged value keeps its preset. Reverting both limits before
saving restores the original strategy.

Astra uses your terminal's font. On macOS or Linux, choose a monospace font
with a CJK fallback for Chinese text. Use ASCII glyphs if the prompt or
selection markers render as missing characters. The empty composer shows a
single optional Tip when it fits. Typing hides it. Turning off tips leaves
command usage, required arguments and approval controls available. The status
line below the input shows the model, thinking effort, permission mode,
working directory and Git branch when available. On narrow terminals use
`/info` for details and `/context` for the full budget.

With the auto theme, Astra uses configured colors first, then the terminal's
OSC 10/11 response, then `COLORFGBG`. A manual background or explicit theme
skips color queries. The hint helps select the theme and blend its surfaces.
The existing startup capability query shares a 300 ms budget with
color detection on macOS and Linux. Redirected I/O and `TERM=dumb` skip the
query. `NO_COLOR` selects the plain profile. Stderr uses its own color
capability when stdout is redirected.

### Explain Analyze presentation

The TUI shows one Explain Analyze tree when a turn settles. Choose the local
report format in `~/.astra/config/runtime.toml` or its project override:

```toml
[explain]
report_format = "html" # html, markdown, or text; default html
```

The same setting is available in `/config` as **Explain Analyze report
format**. `/explain --format markdown` and `/explain --format text` select a
different derived report for the next capture.

Server harness snapshot persistence, history/stream routes, the `harness_snapshots` trace category and its setting overlay are removed. The harness kernel keeps the same configured verifiers and limits with its existing bounded in-memory sink; CLI `/inspect` remains local. Configurations naming the retired category are unsupported. Persisted prompt hash-diffs and Context manifests are retired, together with the `prompt_assembly`/`context_assembly` categories and overlays. Configurations naming those categories are unsupported. Live Context traces, actual provider request evidence and explicitly enabled full LLM captures retain their independent controls.

With `memory.enabled` on (the user default), interactive chats can use up to
five preference excerpts and three notes from the current Git project,
plus short topic hints from the same pages within the same budget. Each
new user message requires a current read grant. The server checks the age of
the bounded index only when an eligible user message arrives. It reuses
entries younger than five minutes and invalidates them on local writes.
Idle clients and tool rounds never poll for updates. Chat continues if the
check is slow or unavailable. The model
can request details on demand. Turn off **Use memory in conversations** in
`/config` to skip automatic hints, conversational tools and compaction reads.
Explicit `/memory` management stays available. Sessions do not schedule
automatic extraction or session-end memory maintenance.

### Local `web_fetch` behind fake-IP DNS

Local VPNs such as Clash/mihomo, Surge and sing-box can return synthetic
addresses in `198.18.0.0/15` for public websites. The VPN chooses the real
destination. Astra cannot verify it and the VPN may route to private services.

**Local CLI in [DangerFullAccess](cli-commands.md#approval-and-sandbox-flags).**
If you already run the CLI in this mode, `web_fetch` and `web_search` use the
local VPN for eligible answers automatically. No resolver or additional option
is required. This trusts the network even if a VPN is absent. Use this mode
only with trusted routing and a trusted workspace. It also disables local
file and command restrictions.

The exception requires a multi-label hostname, HTTPS on port 443 and exclusively
synthetic IPv4 answers in the allowed range. IP literals receive no exception.
Astra rechecks redirects and skips the shared web response cache for these
invocations. Other modes, including ordinary approval bypass, read-only
execution and standalone Edge, continue to block synthetic addresses by default.

**User overrides.** Set `fake_ip = "block"` under `[web_fetch]` in
`~/.astra/config/runtime.toml` to block these addresses even in DangerFullAccess.
Existing saved values of `block` remain effective. To require DNS-over-HTTPS
screening across local modes, use the following configuration. A failed screen
always blocks the request, including in DangerFullAccess.

```toml
[web_fetch]
fake_ip = "allow_doh_screened"                   # optional screening for CLI and Edge
doh_resolvers = ["https://1.12.12.12/dns-query"] # required, tried in order
# fake_ip_ranges = ["198.18.0.0/16"]             # optional, within 198.18.0.0/15
```

This is a relaxation, not a verification. When every address from the local
DNS lies in an IPv4 fake range, the fetch goes to the fake address and the VPN
resolves the hostname and picks the real destination; Astra cannot see or
check it. Before allowing the fetch, Astra screens the hostname by asking the
resolvers (RFC 8484) for A and AAAA records and blocks it if any falls in
Astra's blocked address ranges. The list is not an exhaustive registry of all
special-purpose addresses; broader classification is tracked in #1140.
Resolvers are tried in order when one is unreachable, gives
an unusable response, or returns no address. Literal fake addresses and hosts
with no usable resolver answer stay blocked, and a private address reported for either
record type blocks the fetch even if the other query failed. There is no
built-in resolver: pick one your network does not block, because many networks
that use fake-IP DNS also block well-known DoH endpoints. Resolver URLs must
not contain userinfo; paths and query parameters may contain sensitive values,
and errors name a resolver only by its position and host.
The `0.0.0.0/8` this-network range is also blocked, including when embedded in
IPv4-mapped or NAT64 IPv6 addresses.

Only IPv4 fake answers are supported. IPv6 fake-IP ranges (for example
`2001:2::/48`, used in sing-box's documented configuration) and answers that mix
fake addresses with real ones, such as an IPv4 fake address next to a public
IPv6 address, are rejected with an "unsupported" error whether or not the option
is enabled. Configure the VPN to answer with IPv4 fake addresses only if you
need this option.

Only the user-level file and an explicit `--settings` overlay can set this
section. A project `.astra/config/runtime.toml` cannot; the section is ignored
with a warning, and the config editor omits it when saving project defaults.
If the project and user file are the same file, save as user defaults instead.
User defaults and local config-version blobs are written with private file
permissions on Unix. There is intentionally no environment variable, because the CLI
loads `.env` from the working directory. For the same reason a workspace `.env`
cannot set `ASTRA_LOCAL_STATE_ROOT` or a missing `HOME`, which locate the
user-level file. Server
`web_fetch` never reads the section. An invalid resolver or fake-IP range
keeps the default block and reports the configuration error when a fake-IP
host is fetched. An invalid or unreadable user file keeps synthetic
answers blocked. Use `--diagnostic-log` to see the configuration warning.
If you specify `doh_resolvers`, also select `allow_doh_screened`.

Screening does not bind the VPN's destination. A hostname that answers the
resolver with a public address and the VPN's DNS with a private one (DNS
rebinding by an attacker-controlled domain, or split-horizon DNS) passes the
screen, and the VPN then connects to the private address. With this option on,
Edge/CLI `web_fetch` therefore no longer guarantees that requests stay off
private networks for hosts answered with fake addresses; it relies on the VPN's
routing instead. Keep it at `block` unless fake-IP DNS blocks web access. Like other Astra
configuration, the file is protected from agent writes only by the permission
mode: Bypass, or Auto with `allow_sensitive_path_writes`, lets the agent edit it.

### Observability

- `ASTRA_LOG_FORMAT`, `ASTRA_SERVICE_NAME`

Trace export stays off unless the binary is built with the `otel` feature
(`astra-runtime/otel` on the server image) and both `OTEL_TRACES_ENABLED=1`
and an unpadded `OTEL_EXPORTER_OTLP_ENDPOINT` are set. The endpoint includes
its scheme, for example `http://127.0.0.1:4317`.
`OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` alone, or `ASTRA_OTEL_ENABLED`, does not
enable export. A failure to initialize or flush the exporter does not change
the HTTP result, command result, or process exit code.

Tool execution spans appear as `tool.exec <tool name>` in Jaeger. They carry
`tool.name`, the resolved `tool.route` (such as `edge_bound` or
`request_scoped_mcp`), and `tool.call.id` when available, so an individual
call can be matched to runtime logs. Tool arguments, shell commands and result
bodies are not included. This metadata does not change execution timeouts.

LLM spans retain the `llm.call` operation name and existing `error.code`.
Failures also carry `error.phase` (`preparation`, `admission`, `request`, `response_body`,
`response_status`, `response_decode`, or `settlement`) and a fixed
`error.reason`. Typed transport causes can identify `connection_refused`,
`connection_reset`, `connection_aborted`, `broken_pipe`, `unexpected_eof`, or
`timeout`; otherwise the reason remains a safe category such as `connect_error`
or the existing error code. DNS/TLS details are not guessed from error text.
The OpenAI-compatible and Anthropic SSE collectors retain a fixed diagnostic
before erasing typed body-read errors. A clean EOF without the protocol terminal
records `eof_before_terminal`; an already recognized Anthropic error event records
`provider_error_event`; invalid UTF-8 or JSON records `invalid_sse`, while a
frame rejected by the existing size cap records `stream_size_limit`.
Other collectors retain their existing category when no safe cause is available.
These observations do not identify which upstream service closed a connection.
Connection preparation failures are included before HTTP dispatch,
without inventing an HTTP response or a durable provider attempt.
`http.response.status_code` is recorded only after a response arrives. If
settlement fails after a provider failure, the phase/reason describe settlement
while preserving the observed HTTP status.
Registered-endpoint concurrency admission, credential acquisition and durable
admission failures record their actual classified error without an HTTP status.
Outcomes are scoped to each call future, so joined concurrent calls on the same
Run task remain independent.
`retry.attempt` is the zero-based client retry-loop index; non-streaming calls
use zero. These fields do not export raw error messages, provider URLs, prompts
or response bodies, and do not change retry, timeout or request-result behavior.
The exported attempt interval ends when the attempt guard is released, including
response-body consumption and settlement, rather than stopping at response
headers. Cancellation also closes the interval without waiting for export.

### CLI overrides (optional)

- `ASTRA_CLI_SESSION_ID`, `ASTRA_CLI_SESSION_NAME`
- `ASTRA_CLI_AUTO_APPROVE`
- `ASTRA_CLI_ALLOWED_TOOLS`, `ASTRA_CLI_DISALLOWED_TOOLS`, `ASTRA_CLI_ADD_DIRS`
- `ASTRA_CLI_CREDENTIALS_DIR`

### Edge / multi-agent (optional)

- `ASTRA_EDGE_REGISTRY`, `ASTRA_EDGE_HEARTBEAT_SECS`, `ASTRA_EDGE_EXECUTOR_ID`, `ASTRA_EDGE_AGENT_ID`
- `ASTRA_EDGE_FOREGROUND` (`1`, `true`, or `yes` keeps an interactive MOI user-runner command in the foreground)

### Testing

- `ASTRA_TEST_DB_IT`, `ASTRA_TEST_DB_IT_TEST_THREADS`, `ASTRA_TEST_E2E_SECRET`
- `ASTRA_TEST_PROMPT_CACHE_DISABLED`, `ASTRA_TEST_DB_URL`
- `ASTRA_TEST_SDK_E2E`, `ASTRA_TEST_SDK_ONLINE_E2E`, `ASTRA_TEST_SDK_BASE_URL`

## Validation

```bash
make dev-init
make check
```

Saved configuration versions are inspected locally with `astra config version`
(`list`, `show`, `diff`, and `current`). There is no configuration cloud-pull
command. Configuration changes retain their version IDs in the canonical
journal; full configuration bodies remain in the local version store. The old
cloud body mirror and its dedicated ingestion protocol are retired.

The local version index uses one JSON record per nonempty line. Inspection
reports a corrupt row instead of returning a partially decoded index.
