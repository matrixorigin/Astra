# Model access and inference

> Status: target design contract.
> Last updated: 2026-09-10.

## Implemented scope: generation-policy stages 1 and 2

The full route/admission design below is a target, not a claim that every type
and invariant is implemented by these stages.

- Implemented: conservative Server summary temperature resolution, endpoint-bound
  canonical defaults, propagation of fixed temperature and thinking protocol to
  main/auxiliary execution, configuration-bound persisted thinking observations,
  and a bounded introspection budget. Unknown/custom endpoints (regardless of
  their provider label), custom completion URLs and Bedrock gateways use the
  provider default unless an explicit temperature is configured.
- Implemented: numeric override validation at summary resolution and the main
  streaming/nonstreaming entrypoints. The main call's explicit temperature still
  takes precedence over a route override unless fixed_temperature is declared.
- Not implemented: removing temperature from the generic override map at model
  admission, making it runtime-owned in all routes, or replacing all request
  types with the target ResolvedGenerationPolicy below. Overrides are still
  merged and reconciled by the existing payload builder. Admission-time rejection
  and one universal generation-policy owner remain target work.
- Stage 2 adds typed maintained endpoint/model thinking contracts and administrator
  declarations. Stage-1-only statements about adding no new provider matchers do
  not describe the complete stage-2 adapter set. User Runner purpose authorization
  is unchanged; these changes do not enable Runner Work admission.

The Harness starts its disposable Server with
`ASTRA_MODEL_CONNECTIVITY_TIMEOUT_SECONDS=60` for model registration. The
standard connectivity check defaults to 15 seconds and accepts 1–60 seconds.
Invalid values use the default. The separate compatible BYOK chat budget
and thinking checks remain unchanged.

Thinking checks use a 30-second total budget, including client setup and both
legs, with at most 15 seconds per HTTP request and a 1 MiB response limit.
The separate connectivity check can add its own time; 30 seconds is not an
end-to-end model-check API deadline. EnableThinking probes use streamed SSE in
both legs to cover streaming-only deployments. Missing finish metadata is
accepted with valid output; truncation cannot prove absence of reasoning.
Connection/DNS/TLS, timeout, body and HTTP failures remain distinguishable
without exposing upstream response bodies or credentials.

Model access and inference defines how Astra presents model capability as a product, binds cloud accounts, resolves an eligible model to a trusted execution path, and records inference usage consistently across Web, CLI, Server, and Edge.

## Provider rejection contract

The shared ordinary-provider HTTP boundary distinguishes authentication (`auth`), an
explicit provider balance/quota denial (`provider_quota_exhausted`), and a
provider denial without a proven cause (`provider_forbidden`). HTTP 401 is
authentication failure. HTTP 403 alone, including `upstream_forbidden`, is not
evidence of expired credentials or exhausted credit. Only the bounded machine
codes `invalid_api_key`, `invalid_token`, `authentication_error`,
`insufficient_quota`, and `insufficient_balance` refine that classification;
provider message text never does. A quota-coded 429 is terminal, unlike a
transient rate limit. These access rejections do not trigger automatic retry,
credential refresh, provider fallback, or a waiting run.

Automatic context-window recovery uses an explicit typed protocol cause such
as `context_length_exceeded` (including its normalized protocol aliases) as the
authoritative signal. The shared `StructuredLlmError` boundary also normalizes
the documented input-overflow semantics of supported generic
`invalid_request`, `invalid_request_error`, and `BadRequestError` envelopes:
only an absent/generic or numeric-400 code, an input or absent parameter, and
a recognized input-overflow message qualify. A specific contrary code or an
output parameter such as `max_tokens` never does. This inferred generic
semantics is limited to HTTP 400 and status-less SSE; an inferred generic
HTTP 413 failure remains a request-size rejection, never model context
overflow. Unknown or unstructured
HTTP 400/413 failures remain `invalid_request`; an untyped SSE failure without
a recognized or supported normalized cause remains `unknown`. Chat streaming,
Chat non-streaming, Responses, and untyped SSE ingest consume this same
recovery projection. Structured non-stream failures use the same bounded
status/cause/request-ID diagnostics as streaming failures, never the raw
provider body.

If the HTTP connection closes before response headers arrive, Astra reports
`eof_before_headers`. The provider may have received and billed the request.
The transport records unknown delivery and does not resend the POST. For a
direct primary Responses request with only local functions, the agent can use
its existing single recovery round after a cancellable three-second delay.
This requires a complete tool ledger with no unknown outcomes and sufficient
work time. The new attempt retains prior tool results. Subscription and MOI
gateway requests are excluded. No HTTP status or provider ID is inferred.

A direct Responses HTTP 200 stream can end before a response ID or any output
arrives. If the decoder confirms EOF before delivery, the turn can use its
existing single recovery round with the retained conversation and tool results.
The interrupted physical attempt retains its unknown delivery status. An early
`[DONE]` marker is reported as `done_before_terminal` and does not qualify as
clean EOF. When a transport, idle, deadline or server failure stops the run,
the interruption reason and the failed terminal's `recovery_block` report why recovery stopped.
The original error kind stays authoritative on both live and replayed terminals.
A deadline before response headers carries no provider response evidence.
An earlier transport timeout is not evidence that the provider budget expired.
The streaming client records `timeout_before_headers` if delivery is uncertain.
That observation alone never authorizes replay. Connection failures that prove
the request was not sent retain the existing bounded retry policy.
The CLI explains the recovery decision for all four failures. Without a complete
run ledger it labels tool counts as observations and request counts as lower
bounds. Partial tool arguments never grant execution authority.

Failed Responses stream steps reuse the serialized request's byte and item
counts. They record recognized, filtered upstream error labels when available.
Raw error prose, unknown labels, request contents and credentials stay out of
these diagnostics. A diagnostic label never authorizes another attempt.

Current-run introspection includes the same validated stream delivery and
provider diagnostic in its errors facet. For a previous run use the durable
run projection. Neither path includes private log details.

For a stopped request, search the server's `astra::provider_recovery` warning
by session or run ID. It links the round and filtered provider request ID to
the recovery decision and available delivery evidence. A successful HTTP
handshake can precede a stream error. The event status is recorded separately
when numeric statuses agree. Each code and error type is either a recognized
label or marked missing, malformed, unrecognized or filtered. The envelope
type `error` is never a diagnosis. Recognized cybersecurity and content policy
labels give the CLI and run inspection a specific reason for the refusal.
The decoder records an unambiguous classification in the optional
`provider_diagnostic.policy` field (`cybersecurity` or `content`) before
filtering the labels. Conflicting policy categories across top-level and
nested codes, error types or the incomplete reason suppress this explanation.
Live errors and terminal replay use the field for display only. Credential
filtering can hide a label without changing the recovery decision or the
fixed refusal explanation. Provider prose never determines that
classification or triggers a retry.

A direct HTTP 200 Responses `error` with an explicit `cyber_policy` code and
no conflicting details may use the existing single recovery allowance after
a cancellable three-second delay. This requires a verified empty delivery,
clean EOF and remaining work budget. Keep the original model, reasoning
settings and conversation without adding a retry prompt. Repeated refusals
stop with the policy diagnosis. Other policy labels do not qualify.

Responses startup frames can include configuration and zero-valued tool
usage counters before any output. These fields do not obscure subsequent
text or tool selection. When supplied, tool usage must include both image
generation and web search. Output token details and cache counters are optional.
Nonzero or malformed tool usage, unknown response
fields and contradictory lifecycle data still prevent automatic recovery.

The CLI and run record show the first evidence that prevents proving an
empty response, including answer text, a tool selection, an unverifiable
event or an unconfirmed stream close. The typed `stream_delivery` field
survives a reset or early EOF even without a provider error event. Runner
deadlines and failed attempt settlement retain the same bounded evidence.
The Runner transport owns the terminal status even when the local decoder
reaches the end of its saved events. SDK consumers can read the optional
`stream_delivery` field on both `run_error` and `run_finished`. Argument
fragments alone leave selection unverified. A tool selection alone cannot
establish execution. For bounded unknown machine labels, the CLI reference matches
`provider_error_fingerprint` in Server logs. It is a keyed digest of the
unknown fields only, scoped to one process lifetime. Use the provider request
ID for escalation. Neither the digest nor the event description grants retry
permission.

For direct Responses requests the existing Server warning on
`astra_runtime::llm_client` includes credential-filtered upstream code, type
(128 bytes each) and message (512 bytes) when available. Both streaming and non-success
HTTP warnings omit fields that overlap known credential fragments, even in
the middle of a sentence. This can also suppress ordinary words shared with
credentials. Correlate the warning with
`astra::provider_recovery` by request ID or fingerprint. Treat logs as sensitive
because providers may echo business data. Subscription, gateway-contract and
Runner replay paths retain structured diagnostics only. Provider prose never
enters the run record, model context or recovery decision.

When available, the failed inference step records the pre-dispatch
`request_budget` separately from measured `qualified_usage`. Missing usage
stays unknown. A large estimate alone cannot establish context overflow.
If the upstream diagnosis is unavailable, use the request ID for provider
investigation rather than guessing a cause from the request size.
When finalizing a turn after tool calls, an assistant item already in the
current turn is not appended again, even if later tool-only items followed it.
Different model item IDs can carry identical text.

Responses stream rejections settle the physical attempt without replaying it.
For direct Responses streams, a typed temporary server failure in an `error`
event can use the existing single logical recovery round when the decoder
confirms that no text or tool selection has been delivered. When no error
code or type is provided, an explicit numeric 502, 503 or 504 on the error
event also qualifies if all supplied statuses agree. The outer HTTP 200 and
provider prose alone never establish a temporary failure. An eligible error
can occur in the first frame or after empty assistant-message metadata if the
stream reaches EOF without more data. Only eligible errors wait for EOF, for at
most 200 ms within the remaining provider budget. Expiry blocks recovery and
preserves the provider rejection, trace reason and failed attempt. Response
status and completion metadata must agree with the enclosing event. Conflicting
item IDs, a change in response ID, or any non-5xx status on the error event or
its nested error rule out recovery. Property names in echoed tool and output
schemas do not count as delivered content. Unknown, conflicting or malformed
events, missing EOF, incomplete responses and partial tool arguments do not
qualify.
The recovery round preserves any existing
text-only tool boundary. Subscription and MOI gateway routes retain their own
rejection contracts. SSE failures do not mutate a global model-name cooldown. A provider
request ID is retained for logs, traces, or client errors only after shape
validation and credential-aware filtering; exact matches and shared credential
fragments of four or more bytes are withheld (the public `req_` prefix alone
is not a credential fragment). This covers encoded Basic authorization and
both decoded fields. Malformed Basic credentials suppress untrusted diagnostics.
Responses SSE rejection logs contain only
recognized, normalized machine codes and types; unrecognized values, stream
error prose and output are withheld.
For direct provider rate-limit events, an explicitly reported token or request
dimension may be described without forwarding provider prose or shared usage.
An unknown reset time is not presented as a fixed retry delay. Run errors do
not invent `retry_after_ms` for provider rate limits or overloads.

Both streaming and nonstreaming calls preserve these classifications through
the shared agent loop and failed Run outcome. The negotiated MOI gateway can
carry the same provider facts using `provider_authentication_failed`,
`provider_forbidden`, and `provider_quota_exhausted`. Its billing-owner reasons
(for example `insufficient_credit`) keep their separate versioned contract.
Provider-supplied prose, balances, and echoed credentials never enter public
error messages. Clients must not infer an end-user billing remedy from a
provider-account failure. Real input/authorization waits retain their existing
lifecycle semantics.

For an HTTP error response, the server log records bounded upstream error
code, type, and message when available, or a bounded plain-text diagnostic.
Fields containing known route credentials are withheld and recognized secret
patterns are redacted before logging. Oversized, HTML, and unprojectable
responses are marked unavailable. Details are also withheld if the credential
context cannot be safely bounded, such as a provider URL containing userinfo.
These are untrusted provider diagnostics, not request bodies or public error
fields. Providers can echo unknown sensitive content, so server logs require
appropriate access controls even after best-effort redaction.

## Implemented ChatGPT subscription connection boundary

This section describes the Server-owned personal subscription source. The
native MOI device source below has different credential and network placement;
the two sources never import each other's tokens.

The personal self-hosted ChatGPT adapter uses the same Offering admission, agent
backbone, invocation/provider-attempt ledger, tool execution, cancellation,
canonical history and checkpoint paths as API-key models. `chatgpt` selects
the shared Responses codec; it does not create another session state machine.
Administrator-managed and personal API-key Offerings can explicitly select the same Responses
wire protocol. Protocol selection is independent of credential ownership: API
keys use their admitted endpoint and headers, while subscriptions retain their
connection fencing and refresh rules. API-key continuation state is scoped to
the Offering, provider route, request headers, and credential generation;
header names are case-insensitive, and invalid or duplicate configured headers
are rejected at configuration and execution admission. Probe-only and unrelated
capability changes do not invalidate it. Model checks use
the selected wire protocol; the ordinary provider default remains unchanged.
Personal and administrator model creation validates connectivity before storing
the model. Credential updates are also checked before committing. A failed
check returns a coded error and leaves existing model configuration and
activation unchanged; a successful administrator check can activate it.
Authentication/access, rejected requests, rate limits, upstream failures,
timeouts and network failures have distinct error codes across both wire
protocols. Probes do not automatically repeat potentially billable requests
after uncertain delivery. A Chat Completions 2xx response must be bounded JSON
without an error; an HTML page or embedded error is not a successful check.
Personal model configuration stores the protocol separately from the optional
thinking observation. Credential rotation and concurrent checks are fenced by
the existing model row. A Responses tool group retains its scoped provider
evidence across canonical projection; incomplete or inconsistent evidence
stops the current continuation before provider dispatch. A later human turn can
continue with the completed canonical tool pairs. No separate continuation
table or per-request database lookup is introduced.
An effort accepted by one probe is an observation, not a complete provider
inventory. Personal Responses models can try an unverified effort; a provider
rejection is reported without silently changing the requested setting. The
model default sends no effort override. Subscription catalogs retain their
declared effort lists; administrator routes without a declaration continue to
limit explicit controls to observed values.
Explicit request temperatures are not silently discarded. Internal memory
judgments express a deterministic sampling preference; when Responses sampling
support is not established they use the provider default and the admitted
reasoning policy instead of inventing an unsupported control.
The completion proxy retains whether temperature was supplied: omission keeps
the historical `0.1` default for Chat Completions and uses the provider default
for API-key Responses; an explicitly supplied unsupported value is rejected.
Subscription completions retain their existing behavior of using provider sampling
defaults. Older clients that always send a temperature must be upgraded before
using an API-key Responses Offering.
The supported deployment and CLI/API contracts are documented in
[configuration](../reference/configuration.md#chatgpt-subscription-connections),
[CLI commands](../reference/cli-commands.md#chatgpt-subscription-models), and
[API reference](../reference/api-reference.md#personal-subscription-connections).

`user_llm_connections` owns one encrypted renewable credential per Astra owner,
issued client registration and provider subject. Multiple personal model rows
reference it. A row has exactly one source: API-key ciphertext or connection ID;
admission rejects malformed combinations. `user_llm_authorizations` owns
short-lived, owner-bound OAuth attempts, encrypted PKCE verifiers and keyed
state/nonce digests. Starting an attempt locks the existing Astra account row
and atomically checks and inserts against an eight-unexpired-pending limit
shared across service instances; cancellation and expiry release capacity. ID tokens are verified and discarded; only renewable
credentials are stored encrypted. Credentials never enter serializable routes, catalogs,
checkpoints or public errors. The CLI relays only the browser callback and uses
a loopback listener; Server never reads local CLI/Codex credentials.

Valid-token cache hits run concurrently without cold-path admission. At most 64
cold credential producers pin connection-local rejection and invalidation
evidence through row reads and refresh settlement; other cold callers wait
within their existing caller deadlines. Cache and guard storage remain bounded.
Unpinned eviction cannot invalidate another connection or drop an active
producer's evidence. A detached refresh retains its producer pin after waiter
cancellation. Database generation fences remain authoritative across replicas.
Refresh rotation shares one connection-owned
task per generation and a database compare-and-set lease plus the rejected
credential version. Cancelling an inference or its last waiter does not cancel
the bounded rotation or its credential commit. Discovery/JWKS metadata is cached
and prepared before taking the lease; the full rotation operation has a
25-second budget within its 30-second lease: up to 20 seconds for the claim/exchange/persistence and five seconds reserved for fenced failure settlement. Interrupted SQL uses the shared cancellation-safe checkout or transaction owner. Pre-dispatch failures and rejected
rate-limited refreshes release the lease and preserve credentials. A lost/expired refresh
outcome requires reauthentication instead of reusing a potentially consumed
refresh token. A delayed 401 for an older version reuses a committed winner. Connection generations fence reauthorization
and disconnect against old execution bindings. Disconnect clears ciphertext,
disables dependent models and cancels local requests; each connection-service instance batches active owner/connection keys in one
monitor: up to 256 keys per query and four concurrent batches on a two-second
cadence, with one two-second cycle deadline including queued work. Failed or
missing observations cancel only the matching entry identities; idle monitors
stop. Monitor identity reservation and normal handoff use the existing registry;
task launch happens after unlocking, and destructor cleanup only fails closed.
Model admission deduplicates connection IDs into one bounded lookup.
Each request performs a
fresh fence before accepting completion. The monitor stops with its last request.
Interrupted delivered requests settle as delivery-unknown through the existing
attempt owner. A disabled selected default cannot silently choose deployment
credentials. OAuth identity is never Astra identity or login-session authority.

Model creation, activation and default selection lock and revalidate the probed
connection generation within their database transaction, before changing model
rows. Disconnect and reauthorization lock the connection before its authorization
attempts and dependent models. A stale successful probe cannot re-enable models after disconnect.
Retry backoff uses the shared provider deadline/cancellation owner and consumes
the original inference budget.
Catalog reads and connectivity probes share version-aware 401 recovery. Failed
and incomplete Responses retain provider identity and usage for settlement.
Streaming protocols share the physical-attempt runner for sending, retries,
deadlines, error-body reads and settlement. The Responses adapter owns wire
decoding and its connection fences, including cancellation during a stream.

Responses uses the [shared runtime role projection](context-and-prompt.md#dynamic-blocks)
before wire encoding, including direct auxiliary calls. Requests send full
history with `store:false` and `stream:true`.
Personal API-key models using the native OpenAI Responses endpoint select the
existing append-only runtime-context layout at admission. This preserves reusable
conversation prefixes without dropping optional or required context. Custom
OpenAI-compatible gateways retain their existing provider defaults because their
message and caching semantics are not established by the API format alone.
Functions use the standard flat Responses tool format. Completed provider output items,
including reasoning and message phase, live in private canonical assistant-message
metadata before tool execution/final checkpoint. Stateless OpenAI Responses
returns encrypted reasoning without an `include` override; compatible endpoints
can instead return replayable `reasoning_text` content. A tool round containing
a reasoning item without replayable content stops before executing its calls.
Provider reasoning, including provider-supplied opaque state, is sealed by the
Server before canonical storage. The capsule is authenticated against the owner,
session lineage, admitted route, model, item and tool calls; its encoded bytes
survive credential sanitization. It can contain credential-shaped provider
reasoning in encrypted form so replay preserves the provider's exact state;
plaintext remains excluded from public history and diagnostic captures. The inference owner opens it only for an
authorized continuation. Raw reasoning is omitted from user-visible streams,
observers and diagnostic artifacts; resume and segment APIs retain only the
sealed capsule. Function arguments come from the canonical
assistant tool calls; private metadata retains no second raw argument copy. Resume
replays them only for the same connection and model; other protocols remove
that metadata at the existing internal-marker projection boundary. No
`previous_response_id` thread store or parallel history projection exists.
Subscription reasoning controls come from `supported_reasoning_levels` in the
connection's upstream catalog, intersected with the Responses wire protocol's
supported controls. Creation and explicit checks retain the declared
effort inventory in the existing configuration-bound model capability snapshot;
model discovery, exact admission and delegation consume that same inventory.
Inference performs no catalog fetch. The shared `responses_reasoning` adapter
emits `reasoning.effort`; Model default omits the field. Unsupported effort,
binary suppression and token-budget requests fail before provider dispatch.

For a personal API-key model using Responses, the model create/update API also
accepts `responses_reasoning_history`: `current_turn` only for an endpoint whose
contract has been verified to need reasoning within the active human turn, or
`all_turns` to retain it across turns. Omission is conservative. This is a route
capability, not a setting inferred from the provider's name; changing it adds no
per-turn database query.

Only completed responses authorize tool dispatch and replayable provider state.
A typed `max_output_tokens` truncation retains partial text, response identity,
usage and `length` even without output items. Empty-terminal text fallback
merges completed parts and partial deltas by output/content index, retaining
streamed tails without duplicating done text. Ambiguous unindexed mixed text
fails with streamed deltas, response identity and usage retained rather than
guessing ownership; done-only text is not recovered on that error path. It creates neither executable
calls nor continuation metadata, including when individual function items look
complete. The existing output-cap owner handles continuation or interruption;
other incomplete reasons remain failures. Explicitly unfinished saved items
cannot be replayed. Summary acceptance rejects truncated results even when
partial text is present. A connectivity probe only checks that the configured
route produced valid output; a typed output-limit response can establish that
fact without authorizing a complete answer, tool call, or capability.
When a completed subscription response has an empty output array, the shared
codec uses its fully received `response.output_item.done` items. Text deltas
alone cannot establish a replayable response or authorize tools.

## Native MOI device ChatGPT implementation

This implementation is an opt-in Linux/macOS path for native MOI users. It
reuses the Runner inference transport from the pinned #712 integration base
(`48b64605`), adapted to current main's canonical Run. It does not enable the
old PR's independent logical invocation lifecycle. Provider eligibility for
the remote-Server/local-executor token-sharing topology is a **production
launch gate**; deterministic mock tests do not establish that eligibility or
real-account compatibility. No real OpenAI login is required for offline CI.

### Boundaries and admission

- Existing MOI/UC login and `NativeStore` remain the platform identity owner.
  `/model` can open a device ChatGPT browser authorization without creating a
  standalone Astra account. An explicit legacy profile retains its existing
  Server-owned credential behavior.
- MOI's workspace source-admission API uses the ordinary generated Core
  membership/Effective Role boundary. The deployment configuration
  `moi.knowledge.devicesources` defaults to `{"chatgpt_workspaces":[]}`.
  Both the CLI and Server require a successful response for the requested
  workspace and source, with a policy revision of `sha256:` followed by
  64 lowercase hexadecimal digits. A malformed response cannot authorize use.
  Operators may explicitly enable canonical workspace UUIDs. This is a source
  policy observation, not a portable capability and not tool/data access.
- Before minting each new physical grant, Astra asks UC's service-only
  `POST /api/v1/uc/internal/native-sessions/validate` to verify the binding's
  original subject/session against the identity provider. The service bearer
  and runtime PAT are not substitutes for that human-session authority. No
  positive session result is cached. Revocation returns an authentication
  failure; an unavailable, older or malformed UC dependency fails this source
  closed. This requires the companion UC endpoint before device activation;
  ordinary MOI login and existing Server model sources do not depend on it.
- Astra's existing effective model catalog/admission service joins the
  authenticated user's registered device bindings. It rechecks current MOI
  source policy for every physical dispatch. The inventory check has a separate
  five-second budget: an unconfirmed device source stays explicitly inactive
  with a repair hint, while independently admitted organizational models remain
  in the catalog. A policy denial hides that source; neither case authorizes
  execution or selects an alternative model. The immutable Run authentication
  must match the native session in the selected binding. A different login,
  Role/workspace, registration, policy or model revision requires admission;
  failures never select an organization model or Server ChatGPT instead.
  Before a start grant is issued, a transient admission failure releases the
  reservation with a one-second retry delay. A definitive rejection preserves
  the admission owner's error separately from the Edge's physical cancellation
  receipt. For a known device Offering omitted from the bounded catalog,
  `GET /model-access/device-offerings/{offering_id}` returns its catalog row
  after exact owner, session and workspace admission.
- MOI source-policy changes follow each replica's normal configuration refresh
  interval plus reload time. Each admission observes that replica's published
  snapshot, not a globally instantaneous revocation. An already issued finite
  grant is not retroactively cancelled by a later policy/session check. Operator
  confirmation across replicas is required before declaring policy rollout
  complete. The complete-snapshot `policy_revision` is recorded in structured
  admission diagnostics; it is not a reusable capability or a reason to stop
  an unrelated workspace's Run. Known MOI owner error codes preserve explicit
  denial; unstructured gateway/WAF 403 responses remain unavailable admission,
  never permission or a fabricated policy decision.
- Native account-level organization-model policy remains separate. This first
  version adds no source-governance UI, Windows host, Auto device routing,
  unattended service, arbitrary provider URL or generic HTTP proxy.

Workspace opt-in also requires organizational approval of sending eligible
prompt/result data to a member's personal provider. Existing data IAM remains
necessary but does not approve that outbound destination by itself. This PR
does not enable any workspace or establish provider distribution eligibility.

### Local owner and process lifetime

CLI/TUI connects to or starts a shared `astra-edge --inference-only` process
through owner-protected Unix IPC. Each terminal retains a lease. The process
has its own inference registration and never constructs a tool executor;
tool Runner registration is unchanged. Host identity includes the platform
environment and canonical account. Network-policy mismatch rejects sharing.
No platform or OpenAI token is passed through process arguments or environment.

The last terminal detaches publication and new scheduling. Already-fenced
requests drain within their original deadlines; retained terminals remain
recoverable. With no clients and no active work the host exits after the
existing idle grace. Detached refresh owners count as active work through
local settlement, even after their callers time out. Graceful termination
stops admitting new clients and waits for these owners. Persistent storage
failures can delay shutdown. Forced process exit can still lose an uncommitted
result. One terminal logging out cannot revoke another
independent, still-valid session. Reconnect chooses a current native attachment
rather than keeping the launching terminal as permanent credential owner,
including retries before the first successful Server authentication. The host
authenticates with a control-only Edge capability advertisement. A successful
local IPC attachment does not imply Server publication: both model setup and
single-turn CLI commands observe the selected device Offering over a 20-second
publication window, with at most five full catalog reads. The final observation
starts at the end of that window and uses the standard 30-second catalog
request deadline for pagination and exact device admission together. This
bounds the readiness check to 50 seconds. Cancelling an interactive turn during
this check restores the unsent input and ends the wait, including a pending
catalog request. An organization Offering with the same name cannot confirm
device readiness.
Resume starts discovery in the background when no device model is explicitly
selected.

Local model definitions and ChatGPT connections share an account/environment
namespace. Native scheduling consent is separate and includes the current
login generation, UC session, workspace and Role candidate. Re-login or
workspace/Role change does not inherit this consent: explicitly enable the
saved model again from `/model`. Platform logout preserves provider credentials
but removes that login's scheduling authority. Explicit ChatGPT disconnect
clears the local renewable credential first and reports whether remote
revocation was confirmed. It remains possible when source policy is denied.
The local store holds at most 16 registrations. New authorization may reclaim a
disconnected, token-free record when full; stale refresh and reauthorization CAS
operations cannot recreate that identity. Native consent drops stale connection
revisions before recording a new explicit choice. Invalid configured device
proxies fail client construction instead of silently sending provider traffic
directly; absent proxy configuration permits direct access.

### OAuth and physical execution

The device performs authorization-code exchange, signed identity/JWKS checks,
catalog/probe, refresh, Responses and revocation against fixed official
endpoints. Only pure OAuth checks, Responses/catalog codecs and token-usage
normalization are shared with the Server adapter. Tokens stay in private
0700/0600 storage; these files are **not** claimed to be encrypted at rest.
IPC, Server WS/DB, history and diagnostics do not carry renewable credentials.

Cross-process refresh uses one durable intent and revision/token-version CAS.
A possibly consumed refresh token is never automatically replayed after an
ambiguous outcome. If a replacement identity needs new signing keys, the
device can retry unavailable metadata reads twice within the original exchange
deadline. It withholds the replacement until identity verification succeeds.
Invalid identities and exhausted lookups leave the outcome unconfirmed.
The refresh task owns the claim before taking the credential
lock and continues if its waiter closes. While the device process is alive,
the owner retains the result through lock contention, local storage I/O
failures and a full credential file. It retries only local settlement with
backoff until space is available or the operation is superseded. If the
intent is visible but directory sync failed, the owner sends no request and
retires that operation as not sent. If sync failed after publishing a result,
the writer can confirm and persist the identical replacement or failure
without advancing the version again or reversing suspension. After intent
expiry only the same operation can settle a known outcome.
Otherwise refresh-unknown requires reauthorization.
Disconnect or a newer authorization still fences that write. If disconnect
overlaps a rotation, the CLI reports remote revocation as unconfirmed even
when the old token was revoked. A late successful rotation attempts to revoke
the replacement when the same local store confirms retirement, including after
it reclaims the disconnected slot.
Reauthorization excludes remote cleanup during exchange and publication.
The local socket accepts attachments during bootstrap. The host reports
inference readiness only after Server accepts the inference protocol.
One-use code settlement similarly continues after the view stops waiting;
publication revalidates the initiating native login. Definitively abandoned
grants report cleanup confirmation. Ambiguous file publication is never treated
as proof that the credential did not commit.

Server owns the only Agent loop, canonical Run, tools, history and checkpoint.
Request/result content still passes through Server. The device receives an
exact, bounded request and physical grant; it verifies the model/output budget,
current native session and explicit local consent before a durable local
execution fence. No configurable URL or Server credential can change its
OpenAI target. Normal token rotation and socket/terminal changes preserve the
ChatGPT connection key; explicit reauthorization changes its authorization
revision. Responses retains all-turn reasoning through the existing canonical
codec; Runner custody receipts are separate identities.

Physical attempt and request artifact enter the queue together under current
Run authority. There is no competing logical `inference_invocations` row for
this path. Local fence, bounded terminal custody, hash ACK, reconciliation and
Server continuation reuse that exact attempt. Lost connections and restart
never resend a possibly executed provider request. Unknown usage remains
unknown. Required primary/subagent/compaction purposes are allowed; other
purposes fail on this source without fallback.
Once the Run is settled and its complete request diagnostics are compacted or
expired, their existing retention transaction releases the exact request and
response custody references. The ordinary artifact retention deadline and any
independent citations still apply. Retention requires an unambiguous terminal or
no-start fact, a decodable grant matching the persisted attempt and scope, and
the same artifact identities derived by the request and terminal writers. The
stored grant remains on the physical attempt. Incomplete or inconsistent custody
evidence remains pinned without blocking later reclaimable diagnostics.

An authenticated terminal ACK follows Server's durable custody commit, so the
Runner removes the acknowledged local record. It keeps a small in-memory receipt
only while that process could still start the immutable grant. Once the lower
bound of Server time passes its start window, an older missing grant stays
unknown even if a later clock observation moves backward. A replacement process
has a new boot identity and never executes the old grant. Unacknowledged
fences and terminal payloads remain durable; a rejected start retains explicit
no-start evidence when local capacity is available.

Server scheduling and queue capacity are isolated by the enrolled journal.
A replacement journal never receives old-journal dispatch, reconciliation or
cancellation. Old attempt evidence remains unresolved; journal loss does not
prove no execution, completion or zero usage. A same-journal restart retains
its existing reconciliation contract. Queue residence consumes the caller's
absolute deadline. Database time is checked as the physical attempt is inserted,
without a separate clock query; a new expired attempt leaves no request custody.
The delivery claim reserves capacity only when both the
Runner and its Session have room and the socket can buffer the request.
The reservation carries no start authority. Before the first wire dispatch,
the socket owner checks the original UC session and MOI source policy again.
It then rechecks the reservation, Run and binding under lock and issues a start
window of at most 15 seconds, capped by the overall deadline. Replaying an
issued grant cannot extend that window.
Same-pod work wakes the owning socket immediately. During hello the Server records its own socket-pool
identifier on the current registry entry. Each Server with enrolled sockets
checks for outstanding work on its pool every two seconds. Idle sockets consume
no page slots; the discovery query examines the local pool's registry entries.
Pending
owners are read in pages of 256 without sleeping between pages. A new socket
enrollment transfers recovery to its current Server. An authenticated
`ExecutionActive` report suppresses dispatch recovery on that socket for 60
seconds while the attempt still occupies capacity. Cancellation, a replacement
socket or an expired observation makes the attempt eligible again. Full Runners and busy Sessions
remain eligible for cancellation and reconciliation. Fresh requests wait for
capacity before entering the claim transaction.
Abandoned device attempts retain their existing bounded reservation while
cancellation recovery waits for database capacity. Per-user and process-wide
limits isolate slow cancellation writes; ordinary inference adds no queries.
The process-wide 65 MiB transfer budget keeps a maximum-size terminal and a
small-response reserve available before admitting request buffers. A terminal
that cannot reserve space is rejected before database validation; its Runner
retains custody and can replay it after capacity is released.
Local configuration and credential lock contention is bounded and reported as
temporary unavailability; it does not revoke an otherwise valid publication.

Grant clocks use suspend-inclusive monotonic time on Linux/macOS, including
the negotiation round trip. Sleep cannot renew the start window. While provider
work is active, a bounded 250ms timer rechecks that absolute authority and
requests cancellation after an expired deadline on wake; transport settlement
still owns delivery uncertainty and observed partial usage. Wall-clock changes
do not extend grants, and a failed clock read authorizes neither start nor
retirement evidence.

Before dispatch, streamed Responses calls requesting live preview try to reserve
a bounded progress subscription on the enrolled socket owner. Separate Servers use the
operator-configured per-instance `ASTRA_EDGE_CAPACITY_RELAY_ORIGIN` and
`ASTRA_BACKEND_SERVICE_KEY`. The short-lived subscription proof covers the
exact attempt and socket incarnation. Each physical call opens at most one
stream and sends no provider credentials. A missing route, relay timeout or
exhausted subscription capacity disables preview and emits a warning without
rejecting the provider attempt. A subsequent stream loss, socket replacement,
or gap stops preview and emits a warning. Durable custody supplies the
undisplayed suffix and remains the authority for tools, usage and completion.
Only events that fit in the retained prefix are eligible for preview. An Edge
that omits an oversized event sends an empty progress batch for that attempt.
A validated terminal transfer header also closes its preview stream before
credit is issued, so a lost final batch can be detected while custody is pending.
If terminal custody is observed but its exact result cannot be verified or read,
the error reports result-recovery failure and that the provider may have run;
it does not present the failure as a model-admission rejection.

The Runner and direct Responses decoder use the last SSE `event` field.
An absent name, an empty value and explicit `message` all select the default
event. Other names must match the JSON type. A conflict prevents automatic
recovery on the direct path. The Runner ends the stream as a protocol error
without delivering the conflicting item. Custody retains decoded events and
omits original SSE fields and any buffered partial frame. On failure,
replay preserves observed text and tool selection, but a reasoning-only prefix
or EOF cannot establish that no output was attempted. The Server reports
`unverified_frame` when it lacks stronger evidence and skips automatic
recovery. Observed response bytes or a completed event stream preserve this
diagnosis in terminal metadata without implying an HTTP status. Headers alone
establish that the provider responded, but do not imply a body frame or an
HTTP status code. Live HTTP streams retain their original framing checks.

Runner protocol 6 carries the optional rolling stream timeout and the current
host's execution evidence. On HTTP rejection, the Edge sends the status, validated
provider request ID and recognized machine code/type. Free-text error bodies and
arbitrary headers stay off the device wire. The Server applies its ordinary
provider classification, including forbidden access and quota exhaustion.
An explicit Run or deployment deadline bounds the
whole attempt. Without a total cap,
startup and queuing are bounded and meaningful provider progress renews the
Edge's response timeout. The immutable start grant cannot be renewed.
The Run extends its observation window only on a fresh report from the exact
host that owns the fenced provider task. The report expires in at most 60
seconds. Socket heartbeats and terminal persistence do not renew it. If the
same host reports that the fenced task has ended without a retained terminal,
the Server retires execution capacity and reports uncertain delivery.
Successful local custody wakes the exact waiter immediately. While an
authenticated remote progress stream is alive, it is also a liveness hint;
its closure triggers a batched durable read and never proves a result itself.
A recovery pass is scheduled roughly every ten seconds for a silently failed
relay; completion still depends on storage availability. A disconnected
socket, an ended task, or the approach of the evidence expiry or fixed caller
deadline also restores batched database recovery. When a remote relay is
unavailable, a healthy observed execution falls back to a three-second batched
poll. Its pool query uses an
indexed generated Runner identity on the attempt: settled attempts have no
key, so recovery selects the owning pool without scanning completed history.
Only rolling attempts extend their observation window.

The Responses transport ends at a protocol terminal event. It retains that
event without inventing HTTP EOF. The shared Responses accumulator validates
the result and retains the usage and tools. Closing the body before a valid
terminal leaves provider delivery uncertain.

The host rejects attachments that exceed its binding capacity. If later
local configuration growth crosses that limit, it preserves already published
bindings before projecting new ones. The server bounds device inventory
presentation separately across runners, prioritizing live bindings. A failed
device inventory leaves the organization catalog available and emits a
device-source diagnostic. Exact Offering admission uses its durable identity
and does not depend on the bounded presentation inventory. Each model
publication uses the journal-wide increasing revision, so an identity is never
reused after its binding is removed. The Runner persists one pending operation
before transmission and retries it until acknowledged. The Server retains one
current row per binding, including the pending operation's receipt; superseded
operations cannot change newer bindings. Every 128 publications, acknowledged
disabled rows are removed in the existing publication transaction. Enrolling a
replacement journal retains only its last old receipt without a definition as
a fence against re-enrollment.

This adds fresh-schema contract `2026-12-11-v140`. An older deployment database
cannot be upgraded by replacing only its image. Deployment/schema migration
and real-account QA verification require separate preparation; this feature
change performs neither automatically.

CLI/Edge/Server compatibility is checked at the interaction API major, Runner
inference Hello/Ack version and local IPC protocol boundaries. These checks do
not migrate the database. The included #712 integration base is already part
of this branch; #712 must not be merged unchanged as another copy of it.
Maintainers must assign the shared base to one PR and rebase/drop duplicate
changes in the other, rather than treating #712 as an automatic merge prerequisite.

Acceptance still requires real-account end-to-end and provider eligibility,
plus deployment-representative concurrency/latency evidence. A 20-second
execution admission budget and shared five-second inventory budget are failure
bounds, not latency or throughput claims. Each new execution includes online
UC session verification, runtime PAT lookup and MOI source admission, followed
by the device's own native-session check before provider I/O. Required capacity
evidence must include those hops, slow/failing dependencies, distinct workspace/
Role contexts and concurrent primary/subagent/compaction requests.

## Ownership

Opt-in Auto chat routing uses the existing authenticated Offering admission
for its baseline and selected model. It cannot authorize a new access source,
change billing ownership, or replace a provider-bound model with a Server
credential. The currently implemented scope and selection policy are described
in [model routing](model-routing.md#deterministic-auto-selection-stage-3).

This document owns:

- the user-facing Model Access product model;
- TaaS instance and account-binding semantics;
- model catalog, Offering, connection, and credential boundaries;
- Server versus Edge inference placement;
- inference resolution, invocation, provider-attempt, and usage facts;
- billing-owner and data-boundary invariants;
- model-access failure and recovery behavior.

It does not own:

- quality/cost-based selection among eligible Offerings, owned by [model-routing.md](model-routing.md);
- session, run, cancel, pause, and resume semantics, owned by [runtime-lifecycle.md](runtime-lifecycle.md);
- generic Edge capability composition, owned by [edge-cloud-execution.md](edge-cloud-execution.md);
- general permission and sandbox semantics, owned by [safety-and-permissions.md](safety-and-permissions.md);
- durable state layering and retention, owned by [data-and-storage.md](data-and-storage.md);
- client-specific layout details, owned by the applicable client design.

## Goals

- A new Astra Cloud user can use an administrator-approved model without understanding provider wiring.
- Astra can link a user or organization to TaaS without making TaaS a special agent runtime.
- A user can explicitly choose Cloud BYOK, where Astra Server encrypts the provider credential and executes inference, or This device, where the secret is never uploaded.
- Web, CLI, Server Only, and Edge + Server expose the same model and run semantics.
- Every inference has an immutable execution placement, credential owner, billing owner, policy decision and causal owner. Agent calls reuse the durable Run; standalone accounting retains durable invocation identities.
- Account, entitlement, credential, endpoint, and billing failures are visible and recoverable without corrupting run state.
- Protocol compatibility and optional generation-parameter capability remain
  separate facts; an OpenAI-compatible route is never assumed to accept every
  OpenAI request field.
- The design supports multi-tenant SaaS operation, hundreds of concurrent clients, and horizontal Server scaling.

## Non-goals

- A generic provider plugin marketplace or routing DSL.
- Ungoverned or request-scoped inference URLs on Astra Cloud Server. Personal
  BYOK configuration may register public HTTPS endpoints under the policy below.
- Separate agent loops for TaaS, direct providers, or Edge models.
- Silent fallback across billing or data boundaries.
- Treating cached balance, health, or entitlement data as authoritative without freshness.
- Preserving obsolete request shapes such as client-selected gateways or request-scoped inference URLs.
- Hostname- or model-name-specific request shaping in runtime hot paths.

## Product contract

Astra exposes three concepts to a normal user:

1. **Model Access** — where model capability comes from.
2. **Model** — what the user can select now.
3. **Run** — what was actually used, where it ran, and who paid.

TaaS bindings, endpoints, credentials, adapters, and resolved routes are implementation facts behind Model Access. They are not all independent product concepts.

The user contract is:

> Select an available model. Astra states where it runs and who pays, and it does not cross permission, data, or billing boundaries silently.

### Catalog transport contract

`GET /models` and `GET /model-access` return the same seek-paginated catalog
shape, not a first-page array. Each response contains `items`/`offerings`, a
stable `(provider, model_name, model_id)` `next_cursor`, the global `total`,
and a catalog-wide `catalog_revision`. Clients must follow the cursor until it
is absent, reject a repeated cursor or changing revision, and treat a missing
Offering after the complete drain as a definitive admission failure.

Model Access readiness and `available_model_count` are calculated from the
complete effective catalog, not from the current page. Only the first page
may carry `default_offering_id`; continuation pages carry `null` and clients
must preserve the first-page server decision.

Catalog entries expose `pricing` only when the deployment configuration has
explicit `currency=USD`, `unit=per_token`, and valid input and output rates.
An explicit zero is a rate; unannotated legacy prices, missing or malformed
rates, other currencies, personal BYOK, Genesis, and device Offerings
report `null`, not a fabricated free price. Optional cache rates stay nullable.
Administrators must explicitly reconfigure legacy prices before they can be
shown or used by future cost routing; the system never infers their currency.
`configuration_updated_at` dates the whole model configuration, not a provider
price verification or a bill. This projection uses the existing catalog query
and does not replace execution-time admission or physical-usage accounting.

Both endpoints accept `purpose=chat|typed_judgment`, defaulting to `chat`.
Only `/models` additionally accepts `purpose=all` for registry inspection;
`/model-access?purpose=all` returns `400 model_catalog_purpose_invalid`, since
Model Access describes usable inference products rather than inactive registry rows.
The shared protocol-purpose capability policy filters the complete authorized
catalog before pagination, revision, totals, defaults and access counts are
computed. Chat catalogs contain active chat-capable Offerings; TypeSafe's
typed-only protocol is not selectable there. Typed-judgment catalogs retain
TypeSafe and ordinary LLMs that implement the canonical discrete judgment
contract. Registry inspection (`all`) preserves existing visibility rules,
including inactive administrator entries; it does not grant inference authority.
Administrative CLI registry lists request `all`; CLI session judgment and judgment
comparison request `typed_judgment`. Guided setup bootstraps chat and requests
`chat`, like ordinary Web/CLI selection: a judgment-only registry must not count
as an existing chat-ready model configuration.
Continuation cursors are scoped to the requested purpose: clients must retain
the same purpose throughout a drain, as well as checking revision and total.

#### Catalog response compatibility

The two HTTP catalog endpoints retain the complete response field set as the
frozen format version 2, including `thinking_protocol` and `pricing`. This is a
catalog API contract, not a promise that older CLI or Edge binaries support the
current interaction protocol. Deploy matching current clients with the Server. A
missing `x-astra-model-catalog-version` header and explicit `2` select the
same frozen format; current thin-client and TypeScript SDK requests negotiate
the current format `3` on every page. Within v3, clients that offer both
Model default and exact Genesis reasoning levels send
`x-astra-model-catalog-features: genesis-reasoning-efforts` on both endpoints.
Without that opt-in, Genesis offerings retain their default-only projection.
Older servers ignore the optional request header.
Unknown, repeated, or malformed versions (including `1`) return
`400 model_catalog_version_unsupported`. The response identifies its format
in the same header and is not cached.

The Server must not infer a catalog version from identity or strip protocol
metadata needed by consumers of the frozen catalog contract. This response
shape alone does not grant older clients an execution or interaction guarantee.

Version validation does not authorize access. The response uses the existing
service-owned authorized catalog, Offering identity, capabilities, access
policy, pagination, revision, defaults, and execution admission. Unsupported
explicit reasoning controls are rejected with protocol-specific errors; they are
never silently translated to a default, toggle, effort, or budget.

Current `ModelListItemResponse`, `ModelListPageResponse`, and
`ModelAccessProjectionResponse` readers tolerate additive metadata at those
object boundaries. This is defensive reader behavior for non-authoritative
metadata, independent of the producer's frozen response obligations; it does
not replace the historical decoder tests. After an explicitly reviewed support
baseline change establishes that every supported consumer safely ignores a
particular class of optional metadata, v2 may be extended within that class.
The corresponding frozen-consumer coverage must change with that decision;
current reader tolerance alone is insufficient. Their nested access/status,
default-resolution, cursor,
required-field, and typed enum contracts remain strict. This reader tolerance
is not permission to extend v2 responses: the published 0.2.12 decoder is
strict, and an independent frozen fixture protects its complete response
shape. New response fields, type changes, or enum/state values require a new
explicitly negotiated format while unversioned responses retain the 0.2.12
contract. Format version 3 is the current production projection: it adds
`supported_reasoning_efforts` and newer `thinking_protocol` values such as
`responses_reasoning`. Version 2 remains frozen. An Offering whose thinking
protocol the frozen 0.2.12 enum cannot name stays listed in v2 — Model
Access and selection keep working — but its thinking controls are
conservatively hidden: `thinking_protocol` and `thinking_capability` are
`null` (unknown/unexpressed), never disguised as a differently meaning
published protocol, and `supported_reasoning_efforts` is absent. For v2
clients such an Offering therefore runs only the provider default thinking
mode; the complete thinking options require explicitly negotiated v3. Every
other model's existing v2 metadata is unchanged. Future clients may continue
requesting v2 when its semantics suffice;
requesting a newer format from an older Server is an explicit compatibility
failure. A generic HTTP 400 must not trigger automatic downgrade. Any future
negotiation strategy must recognize the version-specific machine code and
verify that the selected format can represent the required semantics.
Authentication, execution requests, approvals, and Edge advertisements are not
made permissive.

See [current client integration tests](../guides/testing.md#candidate-cli-and-edge-integration)
for the tested client and Server journeys.

Explicit Offering IDs cannot bypass this policy. Primary chat admission and
provider-boundary revalidation reject incompatible protocol-purpose pairs before
provider dispatch, using `model_purpose_unsupported` at HTTP admission. Typed
internal judgments and `judgment_model` resolution remain available independently
of chat selection; no automatic model substitution is introduced.

## Model Access sources

| Product source | Credential owner | Billing owner | Execution | Availability |
| --- | --- | --- | --- | --- |
| Astra Cloud | User-linked TaaS account | User TaaS account | Server | All clients |
| Cloud BYOK | User | User external account | Server | All clients |
| Workspace | Organization | Organization account | Server | Authorized workspace clients |
| This device | User/device | User external account or local compute | Edge | While the bound Edge is available |
| Self-hosted | Deployment administrator | Deployment administrator | Server | Self-hosted deployment |

The Server projects these sources through one client contract:

```rust
struct ModelAccessView {
    id: ModelAccessId,
    kind: ModelAccessKind,
    label: String,
    owner: AccessOwnerView,
    execution: ExecutionPlacementView,
    billing: BillingSummaryView,
    status: ModelAccessStatus,
    reason: Option<ModelAccessReason>,
    usable: bool,
    retry_after_seconds: Option<u32>,
    available_model_count: u32,
    actions: Vec<ModelAccessAction>,
    observed_at: Timestamp,
}

enum ModelAccessKind {
    AstraCloud,
    CloudByok,
    Workspace,
    ThisDevice,
    SelfHosted,
}
```

`ModelAccessView` is a projection, not a new independently writable source-of-truth table. Its fields are derived from bindings, entitlement, policy, connection health, and Edge presence.

### Astra Cloud

Astra Cloud is the default personal model-access product. It is backed by a TaaS account associated with the Astra user.

- When manual binding mode is enabled, an administrator or the user may establish the binding directly.
- In the target flow, Astra provisions a TaaS account idempotently after signup or links an existing account through OAuth.
- TaaS owns its account, entitlement, credential, and financial billing facts.
- Astra owns the agent runtime, policy intersection, run budget, transcript, tool loop, memory, orchestration, and product experience.
- TaaS entitlement supplies candidates; Astra administrators remain authoritative for which Offerings are published and visible in Astra.

The model picker must not show both `Astra Cloud` and `My TaaS` for the same personal account. TaaS appears where the account or billing relationship matters, not as a duplicate model source.

### Cloud BYOK

Cloud BYOK is an explicit personal access source for users who want Astra
Server to remain available without a connected Edge while billing inference to
their own provider account.

- `POST /me/models` accepts a provider credential once over an authenticated
  TLS connection. Owner identity is derived from the Astra access token; the
  request cannot select another owner. Failures known to precede the creation
  transaction include `metadata.model_saved: false`; clients may retain the
  form for correction. An ambiguous response requires checking the model list
  before retrying.
- Astra Server encrypts the credential with the configured secret backend and
  stores only ciphertext in `user_llm_models`.
- `GET /me/models`, `GET /me/models/{model_id}`, catalog, trace, error, and
  audit projections never return credential material or a reversible prefix.
- `PUT /me/models/{model_id}` rotates the credential or changes activation and
  default state. `DELETE /me/models/{model_id}` removes only the authenticated
  user's row. Cross-owner access returns `404` so resource existence is not
  disclosed.
- User configuration presents OpenAI, Anthropic, DeepSeek, and
  OpenAI-compatible. The first three use fixed official endpoints. The
  `openai-compatible` provider requires an HTTPS `base_url` and a model ID;
  public HTTPS endpoints do not require administrator registration by default.
  `ASTRA_BYOK_ENDPOINT_POLICY=trusted-domains` opts a deployment into the
  existing administrator registry; a host-only entry admits port 443 only.
  The default is `public-https`; invalid configuration fails closed.
- Custom endpoint policy is rechecked at create, credential rotation, probe,
  activation, and inference admission. Each outbound attempt resolves with the
  Server's system DNS, validates every address as public, pins the result, and
  forbids redirects. `HTTPS_PROXY`, `ALL_PROXY`, and `NO_PROXY` select the same
  Server egress configuration as other providers. For proxied requests, a
  shared tunnel listener authenticates each request's short-lived route and
  sends only its validated IP targets to the proxy while retaining the origin
  hostname for TLS, SNI and Host. Dropping the client revokes its route and
  cancels its connections. Proxy failure never falls back to direct access. If system
  DNS returns private or Fake-IP addresses, the operator must configure it to
  return public addresses; proxy DNS cannot bypass validation.
- Authenticated `POST /me/models/validate-endpoint` accepts only `base_url` and
  returns `204` after URL, policy, and DNS checks, without provider HTTP traffic,
  credentials, or stored model state. CLI runs it immediately after custom URL
  input, before asking for the key. This preflight is advisory: every later
  operation still enforces policy and every outbound attempt revalidates DNS.
  Server DNS/egress configuration failures return `502` with code
  `model_endpoint_network`; malformed or forbidden URLs remain `400`.
- `astra model add` prompts for provider, model ID, alias, context window,
  default selection and a hidden key. Explicit flags and `--api-key-stdin`
  support non-interactive configuration. Custom endpoints reuse the existing
  OpenAI transport; adding user ownership does not create another agent loop.
- Inference admission validates `(user_id, offering_id, is_active)` and
  materializes the route and credential. Server agent Runs reuse that exact
  admission for at most 30 seconds from its original admission timestamp;
  configuration-cache hits do not extend it. At the next provider boundary
  after expiry, owner-scoped revalidation refreshes or rejects the material.
  Recovery and explicit selection changes require a new admission.
  Server child fanout admits a bounded set of distinct Offerings with batched
  owner-scoped and deployment reads, preserving per-Offering freshness without
  one database round trip per child. The all-or-nothing batch is validated
  before any child is launched; inherited parent admission adds no read.
  Strict compatible-endpoint policy checks distinct child endpoints in one
  trusted-domain query; the default public-HTTPS policy uses no domain read.
- Create, credential rotation and explicit probe validate connectivity with a
  small output budget using the same provider-specific wire-field rule as
  inference: OpenAI (including o-series) and the generic OpenAI-compatible
  adapter use `max_completion_tokens`; native DeepSeek Chat Completions and
  Anthropic Messages use `max_tokens`. Sharing the Chat Completions message
  format does not imply identical optional parameters. Provider credential/model
  errors remain failures; failed checks do not persist a new or rotated credential.
- Memoria-authenticated identities can only use their own BYOK Offerings;
  deployment Offerings are excluded from both their catalog and execution.
  `ASTRA_DEPLOYMENT_MODE=cloud-byok` applies the same restriction to all
  Server-authenticated users. `self-hosted` (the default) retains deployment
  models for non-Memoria users. Admin registry management is separate from
  end-user inference eligibility. Unknown mode values do not grant access.
- Background memory selectors obey the same owner eligibility and fresh
  admission checks. A memory read/write grant never authorizes spending a
  deployment model credential. Without an explicitly eligible background model
  route, personal Cloud BYOK uses the existing deterministic/degraded path;
  it does not silently select the deployment registry or a personal default.
- Missing a personal default in Cloud BYOK requires model configuration or
  selection; it never falls back to a deployment reasoning model. The same
  owner gate applies when resuming runs and executing child runs.
- Cloud BYOK never silently imports an existing This device credential. Moving
  a credential between those access sources requires an explicit user action.

### Workspace

Workspace access is owned and paid for by an organization. Personal Cloud and Workspace remain distinguishable even when they expose the same upstream model.

Routing between them is allowed only when policy explicitly permits crossing the billing owner and data boundary. A generic fallback flag is insufficient authority.

### This device

Non-TaaS provider credentials, private endpoints, Ollama, LM Studio, and other user-local models belong to This device.

This device remains distinct from Cloud BYOK. Selecting it is the explicit
choice that keeps a personal provider credential outside Astra Server.

- Secrets remain in the device vault.
- Edge advertises a typed, leased capability and non-secret model metadata.
- Server remains authoritative for the canonical run, transcript, task, route summary, and usage projection.
- Edge is an inference executor, not a second conversation implementation.

### Self-hosted

A deployment administrator may register Server-local or organization-trusted inference endpoints. Ordinary users remain subject to the public-network Cloud BYOK policy; administrator access does not implicitly authorize their private-network endpoints.

## Product surfaces

### Chat

The chat surface remains restrained. It shows the current model, thinking mode, placement, and only status that affects the current action.

```text
Claude Sonnet · Thinking High · Cloud
```

Provider endpoint, binding ID, secret ID, gateway ID, and capability JSON do not appear in the normal message flow.

If the selected model becomes unavailable, it remains visible with a typed reason and a primary recovery action. It must not silently disappear or be replaced.

### Model Access settings

Settings presents task-oriented source cards:

```text
Astra Cloud    Ready · personal billing               Manage billing
Workspace      8 models · managed by MatrixOrigin     View policy
This device    Xupeng's Mac · online · 3 models       Manage device
```

Authentication, reauthorization, billing action, reconnect, and diagnostics expand only when needed.

If a deployment has one trusted TaaS instance, the user never selects or enters its URL. With multiple instances, the user chooses only an administrator-published instance.

### Usage and billing

Usage is attributable by run, agent, inference purpose, Model Access, and billing owner.
The final physical provider request may report an inclusive input total without
reporting every cache billing lane or output count. That validated input total
drives context occupancy and the measured per-turn input budget; unknown billing
lanes remain unknown. Logical retry and run aggregates never replace the final
physical request's context measurement. Server stream usage carries this
measurement separately as `last_request_input_tokens` or nested
`last_request_usage.input_total_tokens`. CLI context observers forward that
validated measurement independently of complete billing lanes, including
updates that arrive while those lanes remain unknown.
Run input totals include each settled attempt fact’s validated inclusive input
once, including auxiliary calls and failed attempts. The portion not assigned to known
billing lanes is retained separately through continuation; it never becomes fresh
input or proves a zero cache-hit rate. Missing measurements remain incomplete
evidence, while known lane subtotals still count toward the run budget. Older
handoffs without this observed subtotal remain readable, without claiming complete
measurement. Handoffs written by a newer binary are not a downgrade format:
upgrade execution workers before assigning them runs written by the new version.

```text
Primary agent       120k tokens   Personal Cloud
3 subagents          84k tokens   Personal Cloud
Compaction            8k tokens   Personal Cloud
Reflection            3k tokens   Workspace
```

TaaS financial data includes its source and observation time and links to the authoritative TaaS billing surface. Astra estimates must not be presented as the final TaaS ledger.

#### Genesis runtime usage provenance

Native Genesis admission may attach a non-serializable usage-attestation
capability to the exact admitted model, endpoint and server-held credential.
The shared streaming/nonstream transport signs each physical HTTP attempt after
awaited admission, binding its fresh timestamp, admission identity, POST path,
upstream model, credential digest and exact wire-body digest. Cloning does not
create another admission; new BYOK/device/MOI-gateway material does not inherit
the capability. A mismatched route or credential is rejected before dispatch.

The key is the optional server-only `ASTRA_GENESIS_USAGE_SIGNING_KEY`, independent
of UC authentication and MOI nonbillable signing. TaaS verifies it with its
dedicated verifier key and records `astra_runtime`, which includes CLI-initiated
server execution but does not attest the physical client binary. Console and
MOI retain their own verified origins. Plain PAT use, older deployments and an
unconfigured signer remain unknown. No client-provided source label is trusted.

This provenance never changes inference admission, prices or settlement and
does not add a second Token counter or ledger in Astra. TaaS's committed usage
fact remains authoritative. TaaS projects committed records into the safe
physical table `token_usage_operational_facts`, published read-only to the MOI
operations workspace for SQL analysis and NL2SQL. That projection contains no
prompts, responses or customer credentials; it is not a second ledger. Column
comments define token units, unknown values and aggregation rules. No Grafana
dashboard or additional source-token Prometheus counter is required. BYOK and
other backends outside TaaS remain outside this dataset's coverage.

This signature proves the admitted runtime request, not a CLI product entry,
MOI business purpose or commercial eligibility. Root business dimensions stay
unknown until an independently verified producer contract supplies them. In
particular, `astra_runtime` must never grant a CLI discount by itself.

Deploy TaaS verification and the database migration before enabling the signer,
and drain old signers before retiring a rotation key. Protocol vectors and the
paired verifier are tracked in matrixorigin/taas#522; the Astra tracking issue
is matrixorigin/Astra#1253 and its implementation PR is matrixorigin/Astra#1254.

### Administration

The administration experience is organized by operator task, not by exposing every database entity:

- **Access** — trusted TaaS instances, user/organization bindings, Edge policy, and accounts requiring action;
- **Models** — catalog, effective Offerings, defaults, purpose policy, and workspace visibility;
- **Usage & Budgets** — billing sources, budgets, rate limits, concurrency, and reconciliation;
- **Health & Audit** — control/model endpoint health, credential lifecycle, route decisions, and changes.

Disabling an Offering must preview the effect on new inference, active streams, long-running agents, and existing sessions.

## Product invariants

1. One inference has exactly one Model Access, billing owner, credential owner, and execution placement.
2. Those facts do not change after provider execution begins.
3. Personal Cloud and Workspace remain distinguishable choices even when they resolve to the same model family.
4. Auto or fallback cannot cross a billing or data boundary unless policy explicitly permits it.
5. One owner and TaaS instance have at most one active binding.
6. A TaaS external account cannot be linked to unrelated Astra owners.
7. Create, link, reauthorize, and unlink operations are idempotent at the storage boundary.
8. Disabling access never deletes historical routes, transcript, usage, or billing attribution.
9. All clients render Server-projected typed state; clients do not infer behavior from error text.
10. Repairing access resumes from a durable inference boundary and does not restart completed agents.

## TaaS account binding

### Trusted instances

A TaaS URL is instance-level configuration, not a user identity or credential.

```rust
struct TaasInstance {
    id: TaasInstanceId,
    base_url: TrustedServiceEndpoint,
    auth_methods: BTreeSet<TaasAuthMethod>,
    status: TaasInstanceStatus,
    revision: u64,
}
```

Only administrators register instances. Registration canonicalizes and validates the origin, rejects unsafe redirects and private/metadata targets unless explicitly part of a trusted self-hosted deployment, and records capability/version evidence.

Normal binding APIs accept `instance_id`, not an arbitrary URL. This prevents Model Access from becoming a general Server-side SSRF surface.

### Bindings

```rust
struct TaasAccountBinding {
    id: TaasAccountBindingId,
    owner: OwnershipScope,
    instance_id: TaasInstanceId,
    external_account_id: Option<String>,
    link_method: TaasLinkMethod,
    auth_ref: Option<SecretRef>,
    requested_by: PrincipalId,
    status: TaasBindingStatus,
    catalog_revision: Option<String>,
    billing_revision: Option<String>,
    revision: u64,
    created_at: Timestamp,
    linked_at: Option<Timestamp>,
    updated_at: Timestamp,
}

enum TaasLinkMethod {
    ManualKeyImport,
    OAuth,
    AutoProvisioned,
}

enum TaasBindingStatus {
    Provisioning,
    Active,
    ReauthRequired,
    FailedRetryable,
    Revoked,
}
```

`owner`, `requested_by`, and `link_method` answer different questions: who owns the account, who initiated the operation, and how authentication was established. They must not be collapsed into values such as `AdminConfigured` and `UserConfigured`.

Pending bindings may lack an external account ID or auth reference. Active bindings require a stable external account identity and a valid auth reference. Entitlement and billing remain separate facts: a correctly linked account may still require payment.

The binding relation is durable truth. A user-profile API may project a non-sensitive Model Access summary, but the profile does not duplicate the binding as an independently writable field.

### Binding transitions

```text
Provisioning ── verified ─────────▶ Active
Provisioning ── auth needed ──────▶ ReauthRequired
Provisioning ── transient error ──▶ FailedRetryable
FailedRetryable ── retry ─────────▶ Provisioning
Active ── credential invalid ─────▶ ReauthRequired
ReauthRequired ── reauthenticated ▶ Active
any nonterminal ── unlink/revoke ─▶ Revoked
```

`Revoked` is a historical terminal state. Relinking creates a new binding generation instead of reviving old credential material.

Signup and account linking are separate durable operations. Astra signup succeeds independently, then an idempotent outbox job provisions or links TaaS. A TaaS outage leaves Model Access in `SettingUp`; it does not roll back Astra identity creation.

## Product status projection

Binding, billing, connection health, and Edge presence are independent facts:

```text
Binding:    provisioning / active / reauth_required / failed_retryable / revoked
Billing:    unknown / active / action_required / suspended
Connection: unknown / healthy / degraded / unavailable
Edge:       unpaired / online / offline / stale
```

They project deterministically to:

```rust
enum ModelAccessStatus {
    SettingUp,
    Ready,
    Degraded,
    ActionRequired,
    Unavailable,
    Disabled,
}

enum ModelAccessReason {
    Provisioning,
    NoEligibleOfferings,
    ReauthenticationRequired,
    BillingActionRequired,
    ConnectionDegraded,
    ConnectionUnavailable,
    DeviceOffline,
    PolicyDisabled,
}
```

Projection rules include:

- provisioning or no completed binding → `SettingUp`;
- reauthorization, payment, or administrator action → `ActionRequired`;
- valid binding and billing with temporary endpoint failure → `Degraded` or `Unavailable`;
- administrator policy denial → `Disabled`;
- `Ready` requires usable entitlement, credential materialization, and at least one effective Offering.

The wire projection keeps `status`, optional typed `reason`, `usable`, optional
`retry_after_seconds`, and allowed actions as separate fields. This avoids a
client-specific tagged-union encoding while preserving the same state
semantics. A source declared `Ready` with no effective Offering projects to
`ActionRequired / NoEligibleOfferings`; a non-usable source that still exposes
an effective Offering is a contract error. Error-message matching is not a
state machine. The projection revision and observation timestamp provide
freshness for the complete snapshot.

## Model and access data model

### Model identity

`ModelSpec` describes provider-independent identity and static capability. It contains no secret, endpoint, account-specific availability, or customer price.

```rust
struct ModelSpec {
    id: ModelSpecId,
    provider_family: ProviderFamily,
    canonical_name: String,
    display_name: String,
    context_window: u32,
    max_output_tokens: Option<u32>,
    modalities: ModelModalities,
    declared_capabilities: ModelCapabilities,
    lifecycle_status: ModelLifecycleStatus,
}
```

### Inference connection

`InferenceConnection` describes a governed endpoint/protocol path and the credential category it requires. A shared TaaS connection does not embed one user's account credential.

```rust
struct InferenceConnection {
    id: ConnectionId,
    owner: OwnershipScope,
    kind: ConnectionKind,
    execution: ExecutionPlacement,
    protocol: InferenceProtocol,
    endpoint_ref: EndpointRef,
    credential_requirement: CredentialRequirement,
    data_boundary: DataBoundary,
    region: Option<String>,
    status: ConnectionStatus,
    revision: u64,
}

enum CredentialRequirement {
    TaasOwnerBinding { instance_id: TaasInstanceId },
    ServerVault(SecretRef),
    WorkloadIdentity(WorkloadIdentityRef),
    EdgeVault { edge_id: EdgeId, credential_ref: EdgeCredentialRef },
    None,
}
```

The resolver selects the exact personal, Workspace, or deployment binding for an invocation and records it in the route.

There is no independently writable `Model Gateway` registry. Server-owned
endpoints are governed `InferenceConnection` facts. Provider- or Edge-owned
endpoints arrive as authenticated, leased runtime capabilities and become
route inputs only after admission. They are neither durable global gateway
rows nor client-selectable routing identities. This keeps endpoint authority
with its actual owner and prevents an administrative resource that appears
configurable but has no effect on inference.

### Offering definition and effective Offering

A shared catalog definition and a user's currently selectable product are different facts.

```rust
struct ModelOfferingDefinition {
    id: OfferingDefinitionId,
    model_spec_id: ModelSpecId,
    connection_id: ConnectionId,
    upstream_model_name: String,
    audience: AudienceScope,
    display: OfferingDisplay,
    capabilities: ModelCapabilities,
    route_quirks: RouteQuirks,
    base_pricing: OfferingPricing,
    allowed_purposes: BTreeSet<InferencePurpose>,
    revision: u64,
}

struct EffectiveModelOffering {
    id: EffectiveOfferingId,
    definition_id: OfferingDefinitionId,
    access_id: ModelAccessId,
    display: OfferingDisplay,
    effective_capabilities: ModelCapabilities,
    effective_pricing: OfferingPricing,
    availability: OfferingAvailability,
    definition_revision: u64,
    access_revision: u64,
    policy_version: PolicyVersion,
}
```

Offering definitions are stored once. Effective Offerings are computed from definition, Model Access, entitlement, policy, and reachability; they need not be persisted once per user.

The client wire field remains `offering_id`, whose semantic type is `EffectiveOfferingId`. The opaque value is bound to the principal, access source, definition, and revisions and is revalidated by Server.

## Policy and eligibility

Effective Offerings are the intersection of independently authoritative facts:

```text
catalog definition
  ∩ TaaS or organization entitlement
  ∩ platform policy
  ∩ organization/workspace policy
  ∩ user policy
  ∩ session data boundary
  ∩ inference-purpose requirements
  ∩ current reachability
= effective Offerings
```

Lower scopes may narrow but cannot expand higher-scope authorization.

Administrator allowlists, entitlement, budget, credential availability, and data-region policy are real execution boundaries. They may block an inference and must return typed recovery options. Quality advice, reflection, and guardrail evidence do not become hidden retry/abort commands.

## Inference purposes

Every model call declares its purpose:

```rust
enum InferencePurpose {
    PrimaryAgent,
    SubAgent,
    RequiredCompaction,
    MemoryExtraction,
    MemoryRetrievalRerank,
    Reflection,
    Introspection,
    VerificationJudge,
    Embedding,
}
```

- The primary agent uses the user selection or an explicit Auto policy.
- Subagents inherit the parent's policy snapshot and data boundary.
- Required compaction remains within the same data boundary or reports that no valid route exists.
- Optional memory, reflection, and introspection degrade with structured evidence when no eligible route exists.
- Background purposes cannot consume personal Cloud or Device billing silently.

The usage tree exposes the actual route and cost of background and delegated inference.

## Resolved route

Before provider execution, Server stores the immutable admitted route on the invocation row.
The diagnostic route ID is derived from the invocation ID.

```rust
struct ResolvedInferenceRoute {
    id: RouteId,
    effective_offering_id: EffectiveOfferingId,
    offering_definition_id: OfferingDefinitionId,
    offering_revision: u64,
    access_id: ModelAccessId,
    access_revision: u64,
    model_spec_id: ModelSpecId,
    connection_id: ConnectionId,
    connection_revision: u64,
    upstream_model_name: String,
    protocol: InferenceProtocol,
    execution: ExecutionPlacement,
    credential_binding: ResolvedCredentialBinding,
    credential_owner: OwnershipScope,
    billing_owner: BillingOwner,
    data_boundary: DataBoundary,
    purpose: InferencePurpose,
    generation_policy: ResolvedGenerationPolicy,
    policy_version: PolicyVersion,
    fallback_policy: ResolvedFallbackPolicy,
}

enum ResolvedCredentialBinding {
    TaasAccount {
        binding_id: TaasAccountBindingId,
        binding_revision: u64,
    },
    ServerSecret {
        secret_ref: SecretRef,
        secret_revision: u64,
    },
    WorkloadIdentity {
        identity_ref: WorkloadIdentityRef,
        identity_revision: u64,
    },
    Edge {
        edge_id: EdgeId,
        connection_id: ConnectionId,
        lease_epoch: u64,
    },
    None,
}
```

The route contains references and revisions, never a bearer token, API key, signed URL, or serializable secret material.

A trusted materializer creates short-lived `InvocationMaterial` in the execution process. The material is not `Debug`, not serializable, and never written to run state, journal, transcript, SSE, or ordinary logs.

## Invocation and provider attempts

A logical inference and a physical provider request are distinct:

- `InferenceInvocation` is the budget, lifecycle, and aggregate-usage unit.
- `ProviderAttempt` is one actual request, including provider request ID and delivery certainty.

Every request has exactly one causal owner scope. A scope is attribution,
not an additional lease or state machine:

```rust
enum InferenceOwnerScope {
    Run {
        session_id: SessionId,
        run_id: RunId,
        turn: u32,
        round: u32,
        operation_id: OperationId,
        logical_attempt: u32,
    },
    Session {
        session_id: SessionId,
        turn: u32,
        round: u32,
        operation_id: OperationId,
        logical_attempt: u32,
    },
}
```

Primary agent, subagent, summary and classification calls within a Run reuse
that Run's execution authority. Work outside an active Run, including standalone
completion calls, retains its session-owned accounting
boundary. Offering admission and authenticated ownership precede provider I/O. Producers must never invent a run ID to
make auxiliary work billable, and consumers must never infer ownership from an
operation label or prompt text.

A forked skill retains its parent run/session and execution authority. Physical
requests have request-local identities; they are observations, not durable
execution grants. Tool invocation identity and custody remain durable.

Standalone accounting persists invocation and provider-attempt identity before
contacting the provider. Agent requests do not persist a second invocation,
provider-attempt lease, request-context pair, canonical transition WAL or recovery
debt. Their observations feed the existing trace and usage projection.

Retries reuse the logical invocation but create a new provider attempt. The invocation ID is sent upstream as an idempotency key only when the final provider explicitly supports that contract. If delivery may have occurred and the provider cannot answer idempotently, the result is `DeliveryUnknown`; Astra does not blindly retry or claim zero usage.

### Agent request execution boundary

The canonical transport prepares immutable provider bytes once. The existing
Run authority fences physical attempts using its shared cancellation, pause,
lease-loss and deadline controls. Main responses and auxiliary summaries use
the same transport observer; auxiliary calls do not allocate durable attempt
pairs or retry database identity collisions. Offering revalidation and provider
capacity policy remain at their existing owners.

Physical attempts retain exact wire identity, dispatch, terminal and qualified
usage observations in process. Missing usage remains unknown. Trace persistence
must not become a prerequisite for consuming a model response. A process crash
may lose in-flight model output and diagnostics; users may need to resend or
continue. There is no per-model-request replay or recovery promise. Explicit
handoff checkpoints carry their complete checked continuation without loading a
provider-attempt WAL. Run/Context commits and tool side-effect admission and
deduplication keep their independent contracts.

### DSML tool-call decoding

The OpenAI-compatible response boundary uses the existing turn-core tool-call
decoder for explicit DeepSeek DSML emitted in the text channel. Call recovery
and streaming/final visible-text projection share one markup lexer. It recognizes
`tool_calls`, `function_calls`, and V4.1 `calls` wrappers with the published
single-delimiter format and the observed doubled-delimiter spelling. Markdown
code spans, quote/list-contained fences, and indented code remain literal data.
HTML elements, comments, CDATA, declarations and processing instructions also
own literal content. CommonMark determines block ownership at the start of a
line, including block names recognized before the tag closes. A terminator ends
its block after the closing line; other HTML blocks end at a blank line.
Matching inline elements and quote/list exits release their literal context.
Container prefixes and reserved tags use resumable cursors, with completed
prefix bytes checkpointed across chunks. One exact incremental grammar owns
both complete and partial tag recognition; suffixed DSML names such as
`invoke-example` are ordinary text. A fence consumes only its opening containers;
blank lines may omit list indentation without ending that fence.
CommonMark also validates the fence opening line and info string. Block
interruption and fence entry share the same checkpointed backtick lookahead:
a later backtick in the info string can invalidate the candidate fence.
Backticks in a tilde fence's info string do not affect ownership.
Tabs retain physical columns and virtual padding. Indentation within established
containers can be streamed once its meaning is settled. Indentation after a new
marker remains provisional until the new block is known. Indented paragraph
continuations retain inline delimiter state; actual code blocks remain literal.
DSML, bare `invoke`/`parameter`, and legacy `tool_call` tags share one indexed
scope stack. Parameter bodies are not independent tool-call sources. Every
invocation owns its full subtree before name/argument validation, including
malformed unnamed openers and nested wrappers from another syntax family;
nested content cannot escape as another call. Only DSML invocations can be
recovered independently inside a DSML calls wrapper.
When an invocation body or a typed DSML parameter starts with a JSON object,
array or string, matching delimiters, quotes and escapes determine where the
value ends. Protocol spellings inside JSON strings remain argument data even
when they match an enclosing close tag. An invocation still requires an
argument object; a typed parameter is decoded as a JSON value.
Invocation and parameter attributes come only from their own lexical opening
tags; descendants and quoted values of other attributes cannot supply a name.
Both invocation families use the shared bounded argument decoder, retaining
invalid named bodies for existing pre-execution feedback.
Complete-input scans use a cursor and compact once per batch; long indentation,
delimiter runs, closing-fence whitespace, and unfinished tags do not rescan their
accumulated prefix on each delta. Candidate decoding walks the ordered tokens
instead of rescanning earlier families' owned ranges for each candidate.
DSML projection precedes legacy bare-XML cleanup, and carries literal ranges
through that cleanup so argument markup cannot consume answer text and examples
remain unchanged. Escaped tag openers and their
matching markup are literal scopes within their CommonMark block, never
executable invocations. An unmatched escaped opener cannot absorb a real call in
a later block. Per-kind scope
indexes make unmatched closers constant-time and matching pops amortized linear.
Physical line-prefix state follows every byte consumed, including newlines inside
tags. LF and CRLF use the same line and blank facts; a CRLF pair split across
deltas keeps its container context while awaiting the LF. Raw text and parameter bytes
remain unchanged. A new empty item can take its first block on the next line;
a blank separator before that block ends the empty item. The block probe
retains the first unmatched container's shape so CommonMark can distinguish a
sibling item from a setext underline without reparsing the deeper nesting for
each lazy continuation. After a possible
inline code opener, the stream publishes prose before potential markup and
releases the prefix when there is no competing delimiter to reconsider.
Matching runs make any remaining tail literal; at a block boundary or EOF the
lexer replays an unmatched tail once with indexed delimiter runs, including
when indentation consumes the last bytes of the response. This allows
real calls outside matched spans to be recovered. The existing CommonMark parser
determines paragraph continuation, heading boundaries and new container facts.
When it rejects a provisional container, that marker is scanned as content,
so a marker-only paragraph line cannot be mistaken for a blank line.
Structural prefixes are classified through their
first inline payload character: ordinary list, heading and punctuation-led
prose streams before newline or EOF. Ambiguous marker-only prefixes remain
pending until their structure can be determined. This does not change tool
dispatch or admission.

Native structured calls take precedence. Recovered calls remain subject to the
exact request tool surface and the ordinary argument, capability, policy and
approval boundaries; decoding grants no execution authority. String parameters
retain their bytes and `string="false"` values require valid JSON. Incomplete or
undecodable named invocations retain invalid argument evidence for the existing
pre-execution rejection/model-feedback path, rather than becoming empty calls.
Orphan protocol closers are removed from visible text without inventing a tool
call or triggering a model retry. The normalized completion feeds the existing
canonical history and transcript paths; raw provider diagnostics are unchanged.

### Provider timeout ownership

Ordinary agent streaming calls use rolling transport-idle and semantic-progress
watchdogs, not a default whole-response wall-clock limit. Text, reasoning, and
authorized tool argument progress refresh semantic liveness; heartbeats alone
do not. The shared OpenAI-compatible, Anthropic and Bedrock collectors retain
cancellation, response-size limits, and bounded terminal draining.
Terminal draining has a fixed deadline, at most 500ms after the first terminal
signal. Empty events and duplicate terminal signals cannot extend that window.
Bedrock returns as soon as both `messageStop` and usage metadata are present;
missing metadata at the deadline remains a partial transport failure.
Anthropic completes immediately on `message_stop` and does not enter a tail wait.
A stop reason closes content delivery. Usage-only updates may follow, but
new content, another message start or contradictory reasons fail the stream.
Private replay requires closed blocks, string thinking content (including
an explicit empty string) and well-formed signature fragments after the text.
An omitted signature may arrive in later deltas. Both transports discard
the entire private replay on a malformed thinking or signature field or
missing, empty or non-string redacted data. An unknown content block or
an unrecognized or malformed block delta also invalidates replay. Signature
fragments must never be joined across a gap.
Public output and valid tools remain available.
A missing tool name stays invalid in both streaming and non-streaming responses.

Anthropic stream collection applies one 16 MiB response budget to text,
thinking, signatures, redacted blocks, response ID, stop reason, tool IDs,
names and arguments. Both transports allow at most 128 calls per response
and limit each tool ID and name to 512 bytes.
Initial arguments and JSON deltas consume the same budget before delivery.
Tool fragments require both a content-block delta event and an input JSON
delta. A misplaced fragment stops the batch before any tool callback.
Heartbeats and unrelated extension events remain ignorable.
Fragments update progress without copying the argument prefix. The stream
callback receives each assembled call once, in order, after `message_stop`.
On both transports, a tool batch requires `tool_use` or the existing
`max_tokens` truncation path. A `tool_use` stop without calls is a protocol
failure even if the response contains text. Missing or conflicting stop reasons, including
`refusal` and `end_turn` with tools, fail before tool delivery.
An unclosed tool, including one with complete initial arguments, stops
collection before batch admission. A late delta on a closed thinking
block invalidates optional replay. A flat signature is retained only
when the entire flat reasoning matches its single signed block.
The raw `max_tokens` reason remains available for diagnostics and drives
the same lifecycle handling as `length`. A complete signed or redacted
block is replayable for a retry even without visible text. Plain unfinished
reasoning alone is insufficient.
Both transports require a JSON object for native tool input. In a stream,
only an explicit empty object opens an argument buffer. Empty string deltas
carry no data or progress. Missing or non-string fragments stop collection
before execution. A matching block stop finalizes an untouched buffer as
`{}`. Missing and truncated arguments remain invalid.

Anthropic tool continuations preserve ordered signed and redacted thinking
blocks on the same model route. The collector discards the entire optional replay sequence
on duplicate or decreasing block starts, conflicting text or thinking deltas,
or overflow. Whenever no valid replay remains, including unsigned thinking,
tool continuations drop the associated flat reasoning and signature.
Terminal answers still report the observed reasoning.
Index and size violations produce a warning.
The next request uses the complete canonical text and tool calls. If the
host changes public text, the original replay text cannot override it.
Host-generated calls discard private reasoning before budget checks.
A conflicting tool index, an argument delta outside its tool block or a
batch over the call limit stops the response before execution. Already
observed calls remain diagnostic evidence only. A partial
block sequence must never replace the assistant message. If durable redaction
changes signed reasoning, discard the entire signed sequence and flat fallback
together. Keep the sanitized public text, tool calls and their results.
Tool admission reserves result space before execution. If only the extra
Anthropic replay data exceeds the available segment or batch budget, omit
it as a unit and log the loss. Output-limit and Work retries apply the same
segment and batch limits as terminal answers before attesting history. When
only optional replay was present, dropping it leaves no assistant message.
If an output-limited answer still cannot fit after optional replay is removed,
preserve the visible response as interrupted and skip automatic continuation.
A complete terminal answer still counts as
successful when only optional replay was omitted. Reject calls when the canonical group alone
cannot fit.


The HTTP transport must not add a hidden total body timeout, including for
user-owned compatible endpoints. An explicit caller budget or positive
`ASTRA_LLM_TOTAL_BUDGET_S` override still limits the logical call across retries
and leaves its existing terminalization reserve. Without such a limit, setup
and retries are bounded until a response starts, and ledger operations have
independent bounded waits; they do not consume a progressing stream's lifetime.
Non-stream, auxiliary inference, model checks, and run/resource deadlines retain
their own limits. Unknown provider delivery is still not blindly retried.
An unset, empty, or whitespace-only total-budget variable leaves ordinary
streaming uncapped. Invalid nonempty values produce an actionable
`InvalidRequest` before streaming attempt admission, rather than selecting a
default cap.

## Control plane and data plane

```text
Client / Web / CLI
        │ offering_id
        ▼
┌──────────────── Astra control plane ────────────────┐
│ principal · effective catalog · policy · resolver   │
│ budget admission · Run execution authority         │
└──────────────────────┬──────────────────────────────┘
                       │ canonical inference request
              ┌────────┴────────┐
              ▼                 ▼
      Server executor       Edge executor
      provider adapters     device secret vault
      secret materializer   local/provider adapter
              │                 │
              ▼                 ▼
        model endpoint      local/provider model

Astra Server ── account/link/entitlement/billing/credential ──▶ TaaS control API
```

TaaS account, OAuth, billing, and credential APIs remain on the control/materialization path. Prompt, tool schema, and inference stream go only to the resolved model endpoint. If TaaS itself serves the model endpoint, it is handled by a normal provider adapter.

The agent loop does not branch on whether a credential originated from TaaS, a Server vault, workload identity, or an Edge vault.

## Canonical inference contract

Server and Edge share one request and stream contract:

```rust
struct InferenceRequest {
    invocation_id: InferenceInvocationId,
    provider_attempt_id: ProviderAttemptId,
    owner: InferenceOwnerScope,
    route: ResolvedInferenceRoute,
    messages: Vec<CanonicalMessage>,
    tools: Vec<CanonicalToolSchema>,
    response_contract: ResponseContract,
    output_limit: u32,
    cache: CacheIntent,
    deadline: Timestamp,
}

enum InferenceStreamEvent {
    Accepted,
    ThinkingDelta(String),
    TextDelta(String),
    ToolCallDelta(ToolCallDelta),
    Usage(Usage),
    Completed(CompletionMetadata),
    Failed(StructuredInferenceError),
}
```

Provider adapters translate the canonical contract to OpenAI, Anthropic, Bedrock, local, or other supported protocols. Adapter differences do not leak into agent state-machine behavior.

The OpenAI-compatible usage normalizer also accepts the documented
[OpenCode usage extension](https://dev.opencode.ai/v2/docs/console/api/inference#cost).
`opencode.tokens.input`, `cache_read`, and `output` are disjoint fresh input,
cached input, and output evidence. Output already includes reasoning. The checked
sum of `cache_write_5m` and `cache_write_1h` is cache-creation evidence only when
both counts are reported; a missing lifetime is unknown, not zero. Mirrored
generic and OpenCode fields must agree, and a complete input partition must
match an inclusive prompt total. A reported write lifetime contributes to the
input lower bound even when the full write count is unknown. If that bound
exceeds the inclusive prompt total in one raw sample, later stream updates
cannot qualify that attempt's input usage. The generic fields retain their
existing inclusive or disjoint semantics; Anthropic-shaped OpenAI-compatible
responses reconcile the extension through the same OpenAI usage normalizer.
Aliases are decoded independently: null fields carry no evidence, and reported
`input_tokens`/`output_tokens` remain subject to reconciliation even when
`prompt_tokens`/`completion_tokens` are also present.
The existing streaming collector retains
partial cumulative samples and rejects invalid or contradictory raw evidence.
This extends usage normalization, not the model invocation protocol or billing
authority; it does not introduce another run lifecycle.

OpenAI-compatible response decoding accepts string `reasoning_content` and
`reasoning` fields in both streamed deltas and non-streaming assistant messages.
The first nonempty string in that order is used once; mirrored fields are not
concatenated. Both feed the existing reasoning result and stream event contract.
Meaningful reasoning refreshes semantic activity but is not an actionable
answer. Empty/whitespace reasoning does not refresh that deadline; idle,
provider-work, cancellation and response-size limits remain authoritative.

Primary attempts preserve Model default through Work establishment, recovery,
and text-only settlement. The outbound request continues to omit the reasoning
control. Primary recovery also preserves explicit token budgets and thinking
modes marked for preservation. For modes that permit substitution, it prefers
supported suppression, then supported low effort, using the same capability
check as auxiliary selection. If the capability is unknown, it retains the
requested mode. Low effort does not prove a fast response. An omitted or
unsupported control does not prove thinking is disabled; therefore a short
suppressed-response budget cannot be inferred from the fact
that recovery was scheduled. Requested/effective controls and the actual work
slice are diagnostic facts; the ordinary client and absolute execution budgets
remain authoritative. Lifecycle reservation and exhaustion belong to
[runtime lifecycle](runtime-lifecycle.md).

### Captured reasoning replay

The canonical reasoning capability owner distinguishes required field backfill
(DeepSeek and Kimi) from exact captured replay (the GLM 4.5, 4.6, 4.7 and 5
interleaved-thinking families). Exact replay is selected by the admitted upstream model identity,
including maintained vendor namespaces, rather than an offering display alias.
Both shared wire assembly and its final send-time guard preserve every captured
reasoning string, including empty and whitespace strings, along with signatures,
tool identifiers and result order. They do not replace earlier blocks with a
placeholder or invent missing historical reasoning. Current thinking controls
and historical replay requirements are independent. The same contract applies
to streaming, non-streaming and recovery calls; append-only cache projections
retain their existing exact-prefix protection.

This preserves originals that remain available. It cannot reconstruct history
already discarded by earlier projections. Signed Anthropic and Bedrock replay
continues to require its existing protocol and model authority. The upstream
[GLM thinking contract](https://docs.z.ai/guides/capabilities/thinking-mode)
requires complete original interleaved reasoning; this is not evidence that
replay stripping caused a particular provider's latency or deadline.

## Provider request capability contract

### Problem and invariant

An inference protocol describes the transport envelope. It does not prove that
every optional field, value, or interaction accepted by one provider is
accepted by another provider implementing the same envelope. In particular,
`openai-compatible` does not by itself prove support for:

- an explicit `temperature`, including `0.0`;
- one provider's thinking-control field;
- `stream_options` or usage-in-stream behavior;
- a particular tool-choice representation;
- one completion-token-limit field;
- structured-output or system-role extensions.

The invariant is:

> Astra emits an optional provider field only when the resolved route proves
> that the field/value is supported, or when the user or administrator has
> supplied an explicit typed Offering capability. Unknown capability means
> omission, not OpenAI-default behavior.

This rule applies to primary, delegated, compaction, memory, reflection,
verification, and introspection calls. Auxiliary paths must not create their
own provider heuristics.

Model catalogs expose the resolved, non-secret thinking protocol alongside the
probed capability. Model pickers and execution admission share the exact control
support policy: a binary protocol supports `On`/`Off`, not an invented effort or
token budget. Explicit effort and budget requests are rejected when unsupported,
never silently converted to a toggle. An unsuffixed model preserves its default;
`(thinking:on)` and `(thinking:off)` retain explicit intent across surfaces.

An authenticated provider using `capability_descriptors.model_gateway` can
supply an exact gateway-wire declaration in `metadata.reasoning_control`:

```json
{"protocol":"reasoning_effort","supported_efforts":["low","high","max"]}
```

The provider must derive this declaration from the selected model's catalog,
not from the turn's requested effort. Astra accepts it only at the existing
provider-authorized gateway admission boundary. The protocol must be
`reasoning_effort`, and efforts must be a nonempty, unique subset of
`low`, `medium`, `high`, and `max`. Malformed declarations fail admission.
Omission leaves gateway reasoning capability unknown; it does not enable an
explicit effort. The admitted execution retains the exact inventory through
primary and auxiliary routes, delegation validation, and final provider calls.
An explicit adaptive effort must be a member and is emitted unchanged. The
bounded auxiliary policy may select low only if low is declared. This contract
is additive inside the existing metadata map and does not alter ordinary
catalog Offering admission or require a reasoning declaration for default chat.

The unconnected per-turn complexity dampener (`TurnComplexitySignals`,
`scale_for_turn`, and `capped_at`) is retired from the source API; requested
thinking controls, Offering admission and provider emission keep their existing
contracts.

### Resolved generation policy

Model admission resolves the call-level generation behavior before provider
payload construction:

```rust
struct ResolvedGenerationPolicy {
    thinking: ResolvedThinkingPolicy,
    temperature: TemperatureEmission,
    provenance: GenerationPolicyProvenance,
}

enum ThinkingConfig {
    ModelDefault,
    Off,
    On,
    Enabled { budget_tokens: u32 },
    Adaptive { effort: ThinkingEffort },
}

struct ResolvedThinkingPolicy {
    requested: ThinkingConfig,
    emission: ThinkingEmission,
    provenance: GenerationPolicyProvenance,
}

enum ThinkingEmission {
    // Emit no control field and allow the endpoint to select its default.
    ProviderDefault,
    // Emit the adapter's typed disable control.
    Disabled,
    // Emit the adapter's typed enable/effort/budget control.
    Enabled {
        effort: Option<ThinkingEffort>,
        budget_tokens: Option<u32>,
    },
}

enum TemperatureEmission {
    // The final payload must not contain temperature; use endpoint default.
    ProviderDefault,
    // The final payload must not contain temperature because the selected
    // thinking/provider protocol rejects it.
    Forbidden,
    Explicit(f64),
}

enum GenerationPolicyProvenance {
    OfferingCapability,
    CanonicalProviderContract,
    ConservativeProtocolDefault,
}
```

`ThinkingConfig` is the requested product behavior. `ResolvedThinkingPolicy`
is the admitted wire behavior. `ProviderDefault` is not equivalent to
`ThinkingConfig::Off`: it makes no claim that provider-side reasoning is
disabled. `Disabled` is legal only when a typed adapter capability can encode
the disable control; otherwise the resolver must choose `ProviderDefault` or
reject a request that strictly requires disabled reasoning.

`TemperatureEmission` is deliberately a final wire decision, not a guessed
model attribute. Both `ProviderDefault` and `Forbidden` assert that the field
is absent after all overrides; they differ so trace and replay can distinguish
endpoint-default behavior from a protocol prohibition. Its non-secret value
and provenance are persisted with the resolved route and provider attempt.

`ResolvedInferenceRoute.generation_policy` is the single owner. An
`InferenceRequest` carries the route and does not duplicate the policy.
Provider payload builders read only `request.route.generation_policy`.

Resolution uses the following precedence:

1. Resolve requested `ThinkingConfig` against the admitted thinking
   capability. An unclassified OpenAI-compatible route uses
   `ThinkingEmission::ProviderDefault`; it must not pretend that thinking is
   disabled.
2. A selected thinking protocol that forbids temperature resolves to
   `TemperatureEmission::Forbidden`.
3. A validated per-Offering temperature capability for the selected thinking
   mode resolves to `Explicit(value)`, `ProviderDefault`, or `Forbidden`.
4. A canonical provider/model contract may resolve bounded low-variance
   introspection to `Explicit(0.0)` only when that exact contract is maintained
   and tested by Astra.
5. An unclassified OpenAI-compatible route resolves to `ProviderDefault`.
6. All non-introspection purposes retain their existing product policy; they
   do not inherit the auxiliary classifier's low-variance preference.

Contradictory capabilities fail model admission before provider I/O. Provider
payload assembly consumes this resolved value after applying provider-specific
thinking rules.

Before resolution, a numeric legacy `request_body_overrides.temperature` is
validated, normalized into an Offering-scoped `Explicit(value)` capability,
and removed from the generic override map. An invalid value fails admission.
After that extraction, `temperature` is runtime-owned: generic overrides cannot
reintroduce it, and the final payload must exactly match
`TemperatureEmission`. This preserves the administrator's existing explicit
temperature control while removing the current behavior where an
introspection-level `0.0` silently overwrites it.

Mode-dependent models require a mode-dependent capability shape:

```rust
struct TemperatureCapabilities {
    provider_default: TemperatureConstraint,
    thinking_disabled: Option<TemperatureConstraint>,
    thinking_enabled: Option<TemperatureConstraint>,
}

enum TemperatureConstraint {
    ProviderDefault,
    Forbidden,
    Fixed(f64),
    ExplicitZeroSupported,
}
```

The existing scalar `QuirksData.fixed_temperature` is a backward-compatible
declaration for a temperature that is fixed across every admitted mode of that
Offering. It cannot describe a model whose fixed value changes with thinking
mode. Such a model uses `ProviderDefault` in the first implementation stage;
a later typed `TemperatureCapabilities` declaration may select the exact value
per mode without a new runtime heuristic.

### Persisted thinking protocol (stage 2)

OpenAI-chat probes and Server inference share `astra_core::model_wire::thinking`.
`QuirksData.thinking_protocol` is an optional administrator declaration with
`unknown`, `enable_thinking`, `thinking_object`, `reasoning_effort`, or
`moonshot` values. Absence selects the maintained canonical adapter; explicit
`unknown` opts out of the new adapter, retaining established request assembly
and explicit overrides. Endpoint authority and upstream model, not a local alias or
an arbitrary URL substring, select the Moonshot adapter. It covers the official
`/v1` endpoints and the maintained `kimi-k2.5`, `kimi-k2.6`, and
`kimi-k3` IDs. K2.5/K2.6 follow the
[official toggle documentation](https://platform.kimi.com/docs/guide/kimi-k2-6-quickstart);
K3 is covered by the optional real-provider toggle contract. Other model IDs or
gateways remain unknown unless explicitly configured. This is a maintained
adapter registry, not a Work-admission-specific model matcher.

The protocol reaches admitted execution, normal streaming/nonstreaming calls,
memory inference, and bounded summaries. Final OpenAI-chat emission removes
controls belonging to other protocols after generic body overrides when a
protocol is known. Unknown adds and removes nothing: existing thinking-off
sanitization and provider behavior remain authoritative. Anthropic Messages and Bedrock retain
their existing native envelope adapters; this stage does not redefine those
providers' probing semantics or authorize Runner introspection.

Moonshot introspection defaults sampling to the provider rather than injecting
the classifier's zero temperature. The toggle adapter does not impose sampling
limits or remove explicit temperature, top_p or penalty settings. A verified
toggle is not evidence of a fixed-temperature contract for every model version.
The mode-independent Offering `fixed_temperature` uses the same configuration
resolver in main and auxiliary requests; conflicting explicit overrides are
reported. Existing native adapter restrictions remain authoritative. Generic
OpenAI-compatible routes retain their pre-existing effort and override behavior;
Cloud BYOK does not require a protocol configuration UI to keep working.

Explicit model checks perform the probe; model creation and normal inference do
not. A supported binary protocol is tested in both enabled and disabled modes
with a bounded 1024-token request. Both responses must have completed visible
content; the enabled response must expose reasoning and the disabled response
must not. This establishes observed toggle behavior, not proof of zero internal
reasoning tokens. Truncated/malformed output, ignored controls, transport errors,
or unknown protocols cannot become a successful `both` observation. Unknown
protocols use a baseline request without guessed controls and can establish only
observed native reasoning (`native_only`), not suppression support. Declared
effort protocols send high effort within the same bounded probe budget and require observable reasoning (including
reported reasoning token usage) before reporting `effort_only`. This confirms
reasoning under the declared protocol, not a measurement of effort effectiveness.
Bounded summaries and governed completions share one capability-based preference:
supported suppression, otherwise supported low effort, otherwise the model default.
Low effort can legitimately produce zero reasoning tokens; it is not an output-budget guarantee.
BYOK probing retains the
same pinned public-endpoint transport and owner authorization as inference.

Both `infra_llm_models` and `user_llm_models` have nullable
`thinking_probe_json` observations containing adapter revision, configuration
fingerprint, protocol, capability/error, and observation time. The fingerprint
binds provider, endpoint, upstream model, encrypted credential generation and
administrator configuration. It contains no plaintext credential. Results are
published using configuration- and previous-observation-matching conditional updates, so a concurrent
rotation cannot publish a result for the replacement configuration. Resolution
reuses only matching observations, without network probing; explicit checks
refresh them. Credential/configuration changes invalidate observations. Old
rows remain usable without a reasoning-control capability. Only a snapshot bound
to the current configuration, protocol and adapter revision supplies capability
or probe diagnostics. Explicit
model checks refresh missing or stale observations without probing during resolution.
A failed/inconclusive check retains a prior capability only for the same bound
configuration and protocol while recording the latest error separately. Stale
or malformed snapshots provide no capability or diagnostics.

User model responses optionally include `thinking_probe`; a missing or stale
observation is absent, while an inconclusive check has an error. A thinking
probe failure does not disable a model whose connectivity check succeeded.
Connectivity status is also committed only to the checked row and configuration;
rotation or replacement during either probe returns a conflict requiring a fresh check.
Administrator credential updates validate the effective replacement configuration
before a short transaction commits all PATCH fields and observation invalidation together.
Concurrent row or configuration edits return 409 and require an explicit refresh
and retry; no partial update or automatic replay is performed. Empty PATCHes
preserve configuration versions and observations, and supplied quirks replace
the complete quirks object.

`ASTRA_INTROSPECTION_TOTAL_BUDGET_S` defaults to 8 seconds, capped by the global
LLM budget, for no-tool introspection provider execution. It uses the existing
shared transport budget and the existing Run cancellation/deadline authority.
Primary and other purposes retain their budgets. This is **not** an eight-second
end-to-end TTFT guarantee: Offering authorization and context assembly precede
provider execution. Existing auxiliary failure handling remains responsible for
degraded Work admission.
The provider work allowance leaves a tail reserve for durable terminalization.
That reserve is not a separate maximum for database settlement: an early provider
response leaves its unused time available for settlement until the same logical
deadline. Cancellation and the logical deadline still bound foreground delivery;
late durable success does not reauthorize a cancelled or expired caller.
Auxiliary summary calls preserve typed inference errors across the runtime
boundary, including database and contract failures. A returned failure's
observed provider usage is accounting evidence, not successful execution:
Work admission consumes that usage once before propagating the failure.
Missing usage remains unknown rather than being reconstructed from error text.
The default is a latency policy, not a provider-success guarantee: K3 samples
have exceeded the approximately 7.2-second provider work allowance. Rollout must
measure Work-admission success/degradation rate and end-to-end TTFT together;
compatibility tests with a larger budget do not establish the default-budget SLO.

### Immediate compatibility decision

The first implementation stage applies to Server-executed Cloud BYOK and
changes only bounded introspection request construction:

| Route | Introspection temperature behavior |
| --- | --- |
| Exact canonical provider/model Offering with a tested zero-temperature contract | Send `0.0` only when the resolved thinking policy permits it. |
| Offering with a validated mode-independent `fixed_temperature` | Send the configured value. |
| Offering with an explicit numeric legacy `request_body_overrides.temperature` | Normalize it to `Explicit(value)` and preserve that value unless thinking forbids temperature. |
| Generic `openai-compatible` route without an explicit capability | Use provider default: remove `temperature` from the final payload. |
| Route whose enabled thinking protocol forbids temperature | Use `Forbidden`: remove `temperature` from the final payload. |
| Primary agent and other inference purposes | Preserve their existing policy. |

The immediate Cloud BYOK fix requires no new user setting, public API field, or
database migration. Existing `openai-compatible` rows acquire the conservative
behavior on Server upgrade. The CLI continues to ask only for provider, base
URL, upstream model ID, alias, context window, default selection, and key.

For an unclassified OpenAI-compatible route, stage 1 also resolves thinking to
`ThinkingEmission::ProviderDefault`. It guarantees that Astra does not send the
known-invalid zero-temperature combination; it does **not** guarantee that
provider-side thinking is disabled or that latency decreases. A provider may
still return malformed or empty classifier output, which remains a separate
semantic failure class. The originating issue is complete only after a strict
Kimi-like contract test and a hosted Kimi end-to-end check both produce a
parsed Work-admission decision, or after Astra rejects that auxiliary purpose
before provider I/O with an explicit typed policy.

The target implementation uses one shared resolver for every execution
placement that authorizes the purpose. It must not introduce a matcher for
`api.moonshot.cn`, `kimi-*`, or any other new hostname/model string. Existing
Offering metadata such as `fixed_temperature` may feed the typed resolver, but
it must be carried through the canonical admitted route rather than read
directly inside a provider adapter.

The initial implementation follows the existing execution-material path:

```text
Offering/provider capability
  -> ResolvedActiveLlmModel
  -> AdmittedModelExecution
  -> ResolvedTurnLlmConfig
  -> OwnedLlmExecutionRoute
  -> RuntimeSummaryClient
  -> provider payload reconciliation
```

The stage-1 policy resolver is a pure function at the Server summary-call
boundary. `RuntimeSummaryClient` supplies the inference purpose and desired
thinking mode; the route supplies admitted capabilities. Its result shape is
kept independent of Server state so it can move to the shared model-call
boundary before another execution placement authorizes `Introspection`. The
provider payload builder remains the final enforcement point and removes
temperature whenever the resolved thinking protocol forbids it.

The current `openai_thinking_control(provider, base_url)` helper is a
grandfathered transition mechanism, not a second product-policy owner. During
stage 1 the Server summary resolver may consult it to select the bounded
thinking policy, while final payload assembly invokes the same helper only to
serialize an admitted `Off` policy into the maintained DeepSeek or DashScope
wire control. Contract tests must keep those two uses consistent. No Kimi,
Moonshot, new hostname, or model-name branch is added. In the target state,
the helper's facts belong to the admitted Offering/connection and payload
assembly consumes the resolved typed control without inspecting endpoint text.
The non-goal on hostname/model matching applies to this target state and
prohibits adding new runtime matchers during the transition.

User Runner authorization is a separate gate. PR #712 currently allows only
`PrimaryAgent`, `SubAgent`, and `RequiredCompaction`; it rejects
`Introspection` before provider I/O even though its proposed summary client
uses no temperature. Stage 1 therefore fixes Server Cloud BYOK only. It must
not add a vacuous Server/Runner parity test. If Runner later authorizes
`Introspection`, that authorization change requires its own design and tests
and must consume this same resolver before Work admission is enabled.

### Rejected alternatives

- **Match Kimi, Moonshot, or a hostname.** The same model may be exposed by a
  gateway or proxy, and another model can have the same constraint.
- **Treat every OpenAI-compatible endpoint as OpenAI.** This is the faulty
  assumption the contract removes.
- **Ask every Cloud BYOK user for temperature/thinking internals.** Safe default
  behavior must not require provider expertise; advanced capability declaration
  can remain an administrator or future probe concern.
- **Retry a 400 after deleting optional fields.** A generic 400 does not identify
  the incompatible field, and retry can add latency and bill twice.
- **Omit temperature for all providers and purposes.** That is safe at the wire
  level but unnecessarily changes maintained canonical-provider behavior and
  established low-variance classifier behavior where an exact contract is
  known.
- **Implement a separate Work-admission HTTP client.** It would duplicate route,
  credential, usage, error, and policy semantics instead of fixing the shared
  inference boundary.

### Auxiliary inference and latency

Work admission is a bounded introspection call. It starts concurrently with the
primary model request and settles before a plain-text completion or provider
tool batch crosses its execution boundary. Therefore its latency is not added
unconditionally to primary latency; the pre-output critical path is:

```text
request preparation
  + max(primary provider path, Work-admission provider path)
  + required reconciliation and client delivery
```

If Work admission finishes first, the primary path determines the remaining
time. If the primary response finishes first, the remaining Work-admission
deadline can delay the first executable completion boundary. Provider cache
hits, endpoint load, network variance, and scheduler delay can change the
winner between otherwise identical turns.

The compatibility fix must not add a second provider attempt after a generic
HTTP 400. Retrying after stripping fields would increase latency and may double
billing without proving which field was rejected. Astra instead sends the
conservative payload on the first attempt. An unavailable optional judge keeps
the existing typed Primary degradation; a required primary inference does not
silently switch Offering, credential owner, billing owner, or data boundary.

Latency optimization after correctness requires phase telemetry, not inference
from end-to-end TTFT. Every primary and auxiliary attempt records:

- queue/admission, provider-request-start, provider-first-byte, and completion
  timestamps;
- resolved temperature emission and provenance, without request-body or secret
  values;
- cache read/write token facts when the provider reports them;
- Work-admission reconciliation wait after the primary result;
- first durable output and first client-delivery timestamps;
- typed failure class and whether semantic Primary degradation occurred.

### Compatibility and rollout

- Historical administrator `quirks.fixed_temperature` values were previously
  persisted without affecting inference. They now become active for primary and
  auxiliary requests, take precedence over a call-level temperature, and reject
  conflicting route overrides. This can change sampling or cause a local
  configuration error after upgrade; it is not a behavior-neutral migration.
  Before rollout, audit configured values without printing credentials:

  ```sql
  SELECT model_id, model_name, JSON_EXTRACT(quirks, '$.fixed_temperature') AS fixed_temperature
  FROM infra_llm_models
  WHERE JSON_EXTRACT(quirks, '$.fixed_temperature') IS NOT NULL;
  ```

  Review non-null values and their compatibility with every enabled thinking
  mode. Change unintended values through the existing administrator model API;
  schema migration must not silently delete or rewrite them.
- Existing Cloud BYOK rows remain readable and require no backfill.
- Existing canonical provider behavior remains unchanged unless its adapter no
  longer has a tested zero-temperature contract.
- All routes without a maintained endpoint-bound zero-temperature contract or
  explicit temperature become less prescriptive, not just routes literally
  labelled `openai-compatible` (e.g. DashScope, OpenRouter and custom gateways);
  omission lets the endpoint apply its own valid default.
- A numeric `request_body_overrides.temperature` is an intentional typed
  declaration after admission. Today bounded introspection silently replaces
  that value with `0.0`; after this change the declared value remains
  authoritative unless the selected thinking protocol forbids temperature.
  This is a deliberate user-visible correction, not a no-op refactor.
- The scalar `fixed_temperature` field keeps its persisted shape and requires
  no backfill, but stage 1 treats it as mode-independent. A model whose fixed
  temperature varies with thinking mode stays on `ProviderDefault` until a
  richer typed capability is admitted.
- No provider response body is exposed merely to diagnose compatibility; raw
  non-authentication 4xx bodies remain protected by the existing secret
  reflection boundary.
- The change is rolled back by restoring the previous Server binary; no stored
  state must be reverted.
- A later richer capability probe or user-visible advanced setting is a
  separate contract change. It must not be required to make default Cloud BYOK
  safe.

Rollout observes per-purpose provider 400 rates, Work-admission availability,
TTFT, provider-first-byte latency, and reconciliation wait. A rise in malformed
judge responses is evaluated separately from transport compatibility: omitting
temperature may change sampling, but it must not be treated as a transport
failure.

## Client and SDK contract

Clients obtain one Server projection containing Model Access, effective Offerings, default selection, typed statuses/actions, and a catalog revision.

Normal chat clients submit only the user selection:

```json
{
  "message": "...",
  "model_selection": {
    "offering_id": "offer_01...",
    "thinking": "high"
  }
}
```

A locally orchestrated CLI child run may also send `expected_model_name` after
batch preflight. It is only an expected-value assertion: Server freshly admits
the selected Offering and returns `model_identity_changed` if its resolved name
drifted. The field never authorizes a route or replaces Offering admission.
Ordinary clients omit it.

Normal run requests never contain:

- base URL;
- API key or authorization header;
- connection or gateway ID;
- TaaS account/OAuth payload;
- request-scoped model-service URL;
- claimed Server/Edge placement.

The SDK exposes the same semantics to Web, CLI, and integrations:

```text
get_model_access(principal, workspace, purpose)
create_run(model_selection, data_boundary_profile, budget, idempotency_key)
submit_turn(run_id, message, optional_model_selection, idempotency_key)
stream_run_events(run_id, cursor)
get_inference_usage(run_id)
get_session_inference_usage(session_id, cursor)
```

Refresh or reconnect resumes from a durable event cursor. The SDK does not invent client-specific provider fields.

`ModelSelection`, `InferencePurpose`, and `InferenceInvocationScope` are shared
wire types, not parallel Web/CLI/Server structs. Non-streaming SDK calls use a
typed `CompletionRequest` and `CompletionResponse`; callers do not construct a
free-form JSON envelope or index into an unvalidated response. A completion
scope is an authenticated agent run or a real session-owned operation. Memory
and compaction require session ownership; neither fabricates a run or session
identity.

Version-2 typed judgment responses carry execution-owned `judgment_provenance`
alongside text and the adapter's model identity. TypeSafe System One supplies
native Noul/Choice/Score values and distributions; ordinary model execution
supplies explicit discrete Noul/Choice/Score answers with unknown represented
directly, never as a fabricated probability. Both streaming and non-streaming
adapters preserve this distinction through summary, memory and Server completion
boundaries. Ordinary prose responses omit the field. Judgment consumers reject
missing provenance, mismatched answer formats and missing execution identity:
answer JSON and model-name strings do not select the decoder or establish native
probability capability. Raw TypeSafe response JSON is checked for duplicate
object keys before conversion into a map. The model identity is the existing
adapter's execution identity, not a guarantee that every upstream provider
exposes a resolved model version.

Choice questions declare their local `optional` answer policy explicitly.
Required answers retain strict identity, distribution and execution-provenance
validation. Missing or invalid optional observations are omitted by the shared
codec, without invented probabilities; unknown IDs, duplicate JSON and invalid
response envelopes still fail. TypeSafe requests strip this local policy and
send the provider's existing Choice schema. Its adapter retains only the local
question contract across I/O, rather than copying user evidence for validation.

These response facts do not add a ledger, query or persistence projection.
Malformed required judgments use the consumer's existing failure/baseline
behavior; they do not authorize another clarification request.

This contract intentionally replaces the former `selected_model` and raw
model/provider/gateway request shapes. There is no dual interpretation or
legacy fallback: clients upgrade by selecting an `offering_id` obtained from
the current Model Access projection.

## Resolution lifecycle

Each inference boundary performs:

1. Authenticate the principal and determine organization, workspace, user, and device context.
2. Load the selected effective Offering or governed default.
3. Revalidate principal binding, definition/access revisions, policy, purpose, capabilities, data boundary, and reachability.
4. Resolve the exact connection, credential owner, billing owner, and execution placement.
5. Reserve budget and concurrency capacity.
6. Persist the invocation with its admitted route and the provider-attempt identity.
7. Materialize short-lived credential data inside the selected executor.
8. Execute and stream typed events with bounded backpressure.
9. Persist provider request identity, usage, cost, and terminal state.
10. Settle the reservation and publish durable UI/SDK projection updates.

A selected Offering is not a trusted route. Client selection never bypasses Server-side resolution.

## Credential lifecycle

TaaS credentials are normalized as leases even when the underlying service returns a static API key:

```rust
struct CredentialLease {
    lease_id: CredentialLeaseId,
    secret: SecretString,
    token_type: CredentialTokenType,
    audience: CredentialAudience,
    scopes: BTreeSet<String>,
    generation: String,
    issued_at: Timestamp,
    expires_at: Option<Timestamp>,
}
```

Rules:

- validate audience and scope against the resolved connection;
- keep usable leases only in bounded, short-lived process memory;
- key cache by binding, audience, scope, and credential generation;
- use singleflight for concurrent refresh and jitter before expiry;
- invalidate on revoke or generation change;
- never persist lease secret in normal platform tables;
- do not use indefinitely stale credential when validity cannot be proven.

A reliable encrypted secret backend may store a manually imported key. Public APIs and runtime resolution still operate on first-class account bindings, not generic token-type/provider string conventions.

## Deployment semantics

### Server Only and Web Agent

Available sources are Astra Cloud, Workspace, and administrator-trusted Server-local access. Device Offerings are absent unless a real Edge is bound and online.

The existence of a browser does not imply local inference capability.

### CLI + Server

CLI is a client of the same Server catalog and submits the same Offering selection. Local inference appears only through a typed Edge capability, whether implemented by a separate Edge process or a deliberately embedded Edge runtime.

CLI configuration cannot create a parallel model-selection or billing truth.

### Edge + Server

Edge adds This device Offerings. Server remains authoritative for canonical run and invocation state; Edge owns the local secret and execution. Disconnect is a recoverable transport state, not a second session.

An extreme mode where prompt and agent state never reach Astra Server requires an Edge-owned backbone and is a separate architecture, not a `local=true` flag.

## Long-running and multi-agent behavior

- A run stores the user selection and immutable route facts for each inference.
- UI model changes affect only a later inference boundary, never an active provider request.
- Subagents may use purpose-specific Offerings only within inherited data and billing policy.
- If access expires, only branches needing another inference pause; completed transcript and task state remain readable.
- Repair uses Run checkpoints and durable tool custody; an in-flight model request
  is not recoverable. Completed children are not relaunched.
- Agent Workbench shows actual model, Model Access, state, and usage for each branch.

### Execution-authority boundaries

The following boundaries are normative for every inference surface:

1. **Offering admission owns route material.** A Server agent Run may reuse
   the exact admitted Offering, route and credential for at most 30 seconds from
   the original admission. Every provider boundary checks that admission clock;
   resolving a cached configuration or reconstructing a host cannot renew it.
   After expiry, the next provider boundary performs owner-scoped revalidation:
   a disabled Offering is rejected, and credential or endpoint rotation refreshes
   the route without restarting the Run. Recovery and explicit selection changes
   require new admission. Standalone inference surfaces retain their own fresh
   request admission; neither a selection-cache hit nor an Offering ID alone
   authorizes provider execution.
2. **The existing execution owner controls inference.** Agent calls borrow the
   Run's cancellation, pause, lease-loss and original deadline. They add no
   persistent inference owner or settlement debt. Standalone accounting retains
   its cancellation-safe invocation supervisor and truthful delivery uncertainty.
   Dropped agent requests retain only observations already published; persistence
   and exact request recovery are not a second execution authority.
3. **Each API surface owns its producer identity.** Public completion proxy calls
   are session-owned auxiliary inference, not arbitrary internal run or harness
   work. Server derives their producer namespace, purpose, and durable scope from a
   typed operation. A client cannot claim an internal producer identity, attach an
   inference to a run, or pre-create an identity later needed by runtime work.
4. **Only product policy selects an Offering.** Skills declare capabilities and
   instructions; they do not pin a provider model or deployment-specific Offering.
   An agent profile may carry an opaque `ModelSelection`. A child with no explicit
   selection inherits its parent's Offering. A child with an explicit selection is
   independently admitted under the same principal, data, billing, and purpose
   policy before its run starts. Bare model-name overrides do not cross an
   execution boundary.

These rules deliberately keep caches, skill metadata, client requests, and caller
futures as consumers of lifecycle truth rather than additional lifecycle
producers.

For a live run paused before provider delivery, admission retains the original
logical plan and physical request identity. Resume does not replay the Host or
reset its deadline, retry budget, or one-shot controls. Waiting uses the existing
run control signal outside the single admission-I/O timeout; it adds no database
polling. Cancellation, execution-lease loss, and the original total deadline still
bound the wait. New guidance fences the frozen request and returns control to the
ordinary input boundary before provider delivery.

Uncertain admission must first recover an authoritative commit/settlement fact.
A paused scope permits reuse only when recovery proves that the original plan
is absent. An already-settled identity cannot be revived; it follows the existing
bounded replacement path. A pause signal alone is not proof of either outcome.

### Causal verification gates

Offline contract tests cover typed request rejection, inheritance versus explicit
child selection, single deadline ownership, and terminal-state transitions. Online
tests use MatrixOne plus a controllable mock provider and prove observable causes:

- disable an Offering between two requests and assert that the second request
  never reaches the provider;
- rotate route or credential generation and assert that the next request uses the
  new material;
- abort a non-streaming call after the provider accepts it and assert durable
  provider-attempt and logical-invocation terminals;
- retry an agent auxiliary request concurrently and assert distinct observed
  physical identities under the same Run authority, without an inference DB owner;
- reject public attempts to claim run, harness, or internal producer ownership;
- independently admit an explicitly selected child Offering, while an unselected
  child inherits the parent's Offering.

Tests must inspect typed responses and durable rows. Source-text matching, sleeps
as correctness assertions, and tests that only prove rendering or lack of panic do
not satisfy these gates.

## Failure semantics

| Condition | Required behavior |
| --- | --- |
| TaaS unavailable during signup/link | Keep Astra identity; leave access in `SettingUp`; retry through durable work. |
| OAuth or key requires user action | Project `ActionRequired` with one primary repair action. |
| Account linked but payment required | Keep binding active; billing projects `ActionRequired`; do not report auth failure. |
| Entitlement revoked | Reject new inference and return eligible alternatives. |
| Credential receives 401 | Refresh or request reauthorization for that binding; do not disable the global model identity. |
| Provider returns 429/overload | Use bounded exponential backoff with jitter within deadline and budget. |
| Optional field capability is unknown | Resolve it to the typed provider-default policy and enforce absence from the final payload; do not infer support from protocol compatibility. |
| Auxiliary provider request is rejected as incompatible | Record typed degradation and preserve the Primary path; do not retry by stripping guessed fields. |
| Provider delivery is uncertain | Enter `DeliveryUnknown`; reconcile when possible; do not blind retry. |
| Edge offline before start | Mark Offering offline and offer wait, choose model, or cancel. |
| Edge disconnects during stream | Preserve durable partial state and query by invocation ID after reconnect. |
| Fixed Offering unavailable | Do not silently replace it. |
| Optional memory/reflection route unavailable | Record structured degraded evidence and continue the primary task. |
| Required primary route unavailable | Block that inference with typed reason and recovery choices, not the whole session history. |
| Administrator emergency revoke | Prevent new inference immediately; handle active streams according to explicit revoke policy; audit the action. |
| Server crashes after upstream accept | Recover from durable route/attempt facts and provider identity; never invent terminal usage. |

Retry is coordinated at one layer. Server, gateway, and provider adapters cannot independently multiply retries.

## Security and privacy

- TaaS instance registration validates origin, redirects, DNS results, and network policy.
- Normal users cannot turn a binding request into arbitrary Server egress.
- Secret material never appears in profile responses, route records, transcript, journal, SSE, traces, errors, or snapshots.
- Cloud BYOK ciphertext is owner-scoped at every query and mutation boundary;
  plaintext exists only in bounded process memory while checking or executing
  the selected provider request.
- Effective Offering IDs are principal-bound and revalidated.
- Tenant/organization/user/device ownership is enforced at query and mutation boundaries.
- Cache namespaces include trust, connection, credential generation, and tenant scope where content may be sensitive.
- Control-plane TaaS requests do not include prompt, messages, tool schema, or model stream.
- Edge claims require authenticated device identity and leases; client-declared placement is not trusted.
- Revocation affects new inference immediately through revision invalidation.

## Durability, concurrency, and scale

Shared durable state contains binding revisions, Offering definitions, policy revisions, routes, invocations, provider attempts, usage, and terminal outcomes. In-process caches are disposable accelerators.

Storage-enforced invariants include:

- unique idempotency keys for binding and inference creation;
- at most one active binding per owner/instance;
- no external-account link across unrelated owners;
- CAS or transactional binding transitions;
- idempotent usage settlement;
- immutable historical route ownership.

Server instances remain horizontally replaceable:

- no permission, billing, or terminal inference truth exists only in a process `HashMap`;
- resolver caches are revision-keyed and invalidated on revoke/update;
- credential refresh uses binding-scoped singleflight;
- request queues and stream channels are bounded;
- slow TaaS accounts, providers, Edge devices, or clients are isolated by connection/tenant admission;
- no database query occurs per token or stream chunk;
- hundreds of simultaneous sessions do not serialize on one global lock.

Deployment-model selection currently uses a disposable 30-second cache, capped
at 256 entries, 4 MiB of conservative retained-allocation accounting and 128 KiB
per entry. Accounting includes keys, string/vector capacities and JSON container
allowances; it is not a whole-process RSS limit. Larger configurations remain
usable without being cached. Expired entries may supply the existing database-error
fallback until eviction; inactive, missing or unauthorized selections do not gain
that fallback. Model-name and Offering-ID namespaces remain distinct.

Sixty-four fixed process-local mutexes coalesce selection misses without retaining
per-key locks after cancellation. Hash collisions can serialize unrelated cold
fills; cache hits do not wait for a fill lock. Existing caller deadlines and
admission budgets still apply. Invalidation clears values without replacing locks
or cancelling in-flight fills, and is not a cross-Server revocation protocol.
The selection cache is not execution authority. Provider execution requires an
admitted execution; Server agent Runs reuse it only within the original
30-second admission window, then perform owner-scoped database revalidation.

Prompt-cache identity includes actual provider, upstream model, connection, trust scope, and cache protocol. Per-turn runtime feedback remains outside the stable prompt prefix.

## Observability and audit

Inference spans and durable facts include non-secret identifiers for:

- invocation, provider attempt, run, turn, and purpose;
- effective Offering, definition, connection, model, and Model Access;
- execution placement and billing owner;
- policy and relevant revisions;
- admitted, queued, first-token, and complete latency;
- resolved generation-parameter emission/provenance and post-primary
  reconciliation wait;
- token usage, cache status, retry count, and typed outcome.

Metrics include resolution latency/errors, active/queued inference, provider 401/429/5xx, TaaS link/billing/credential health, Edge disconnect/recovery, per-purpose usage, fallback, and optional-inference degradation.

Audit covers instance registration, binding/link/revoke, Offering publication, policy change, emergency revoke, route/fallback reason, and billing-owner changes. It references secret IDs but never secret values.

SSE decoders join an event's `data` fields before JSON decoding. At clean EOF,
a final valid payload is processed through the same validation as a framed
event; a provider response still requires its semantic terminal. The Astra
control stream also uses terminal evidence to settle already-running Edge work.

## Test obligations

Tests validate behavior, persisted facts, wire payloads, streams, and product projections. Source-text matching and assertions that a helper was called are not substitutes for behavior tests.

### Domain

- Policy intersection only narrows access.
- Personal and Workspace billing remain distinct.
- Binding, billing, and health project deterministically to product status.
- Invalid state transitions and stale revisions are rejected.
- Fixed Offerings do not silently fallback.
- Optional inference degrades without blocking required work.
- Serialized routes never contain secret material.

### MatrixOne online integration

- Binding/idempotency uniqueness under concurrent requests.
- External-account and cross-tenant isolation.
- CAS transition and revoke races.
- Route/invocation/attempt persistence before provider execution.
- Run-owned and session-owned admission, including cross-user rejection and no
  fabricated run/session identity for memory, compaction, or reflection work.
- Idempotent usage settlement and crash recovery.
- Revision invalidation across multiple Server instances.

### TaaS online contract

- Manual binding, OAuth, and automatic provisioning where supported.
- Duplicate submit, timeout, retry, revoke, reauthorization, and unlink.
- Catalog/entitlement/billing revision and stale-data behavior.
- Credential expiry, audience/scope validation, refresh, rotation, and singleflight.
- 401, 429, timeout, and 5xx isolation to the affected binding/connection.
- Control requests contain no inference payload.
- Model streaming and usage reconcile to the correct billing owner.

### Provider and Edge end-to-end

- Canonical message/tool/thinking payload and stream translation.
- Generic OpenAI-compatible introspection omits unproven optional sampling
  fields on its first and only attempt.
- Strict mock endpoints that reject `temperature: 0.0` accept the conservative
  Work-admission payload and return a parsed structured decision.
- A Kimi-like default-thinking mock rejects `temperature: 0.0`, accepts the
  provider-default request, returns separate reasoning plus structured final
  content within the classifier token cap, and produces a parsed Work decision.
- A numeric legacy `request_body_overrides.temperature` is normalized to a
  typed `Explicit(value)` capability and is not silently replaced with `0.0`;
  invalid values fail admission, while `ProviderDefault` and `Forbidden`
  remove the field from the final payload.
- Canonical OpenAI, Anthropic, and DeepSeek adapter fixtures preserve their
  tested request behavior; primary, compaction, memory, and reflection calls do
  not inherit the introspection-only temperature rule.
- Server Cloud BYOK resolves generation policy from the admitted route without
  adding a Kimi, Moonshot, hostname, or model-name matcher.
- Until User Runner authorizes `Introspection`, it returns a typed error before
  provider I/O. If that purpose is authorized later, its contract test must
  prove that it consumes the shared resolver rather than a Runner-local policy.
- An opt-in hosted Kimi check, kept outside required CI because it needs a real
  credential, produces a parsed Work-admission decision. Failure keeps the
  originating compatibility issue open even if the strict mock passes.
- Incompatible auxiliary inference records typed Primary degradation without
  leaking provider response bodies or creating a second billed attempt.
- Cancellation, deadline, context overflow, and typed provider error.
- Edge secret never reaches Server storage or logs.
- Offline-before-start, mid-stream disconnect, completion-ack loss, and reconnect.
- A device Offering cannot be selected by another user.

### Product journeys

Cover Web, CLI + Server, Server Only, and Edge + Server:

- zero-configuration Cloud first use;
- manual Cloud activation mode;
- TaaS reauthorization, payment action, suspend, revoke, and recovery;
- administrator model disable and impact on existing sessions;
- Edge offline/recovery and explicit boundary-changing fallback;
- subagent, memory, reflection, and compaction route/usage display;
- page refresh and stream reconnect with complete durable history.

### Security and load

- SSRF, DNS rebinding, redirect, metadata-address, forged Offering, and forged Edge identity cases.
- Secret-negative scans across serde, Debug, trace, SSE, journal, error, and snapshots.
- 100, 500, and 1,000 concurrent sessions across multiple Server instances.
- Bounded memory with slow providers, TaaS, Edge, and clients.
- Binding-scoped singleflight and absence of global resolver lock contention.

## Acceptance criteria

- A normal user can understand available models without provider configuration knowledge.
- The UI always states execution placement and billing owner when it affects a decision.
- TaaS account handling never becomes a special branch in the agent loop.
- Non-TaaS personal credentials remain on Edge when the user selects This
  device; Cloud BYOK credentials are explicitly uploaded and encrypted on
  Astra Server.
- All inference purposes use one resolver and invocation contract.
- OpenAI-compatible protocol selection alone never authorizes an optional
  provider request field or value.
- Every upstream request has exact physical-attempt observations under its causal
  owner. Agent observations may be lost on process failure; standalone accounting
  retains durable provider attempts.
- No client can select an endpoint, credential, or placement directly.
- Refresh and reconnect preserve committed Run state. Process failure does not
  manufacture model delivery, usage or output that was not committed.
- Online tests validate multi-tenant isolation and actual TaaS/MatrixOne contracts.

Cache-break diagnosis consumes dispatched provider-attempt receipts with exact
request and attempt identity. Missing cache evidence remains unknown; planned
prompt snapshots and normalized zero cache-read counts cannot substitute for
physical-attempt evidence. Runtime feedback still owns section accounting,
truncation recovery and turn statistics. The unused source-only cache compression
hint and warm-cache rollout diagnostic APIs are retired; compression and rollout
policy remain at their active owners.
Cache checkpoints persist structural and usage-bearing baselines independently.
Restoration does not seed a missing usage baseline from structural-only evidence.

The source-only `record_turn` and default-source shortcuts are retired. Callers
submit explicit physical request/attempt identities to the receipt API. Planned
system, tool, and cache-marker hashes remain diagnostic metadata; they never
substitute for provider-final identities in structural break classification.
Protocol changes are attributed separately; protocol-native marker changes are
represented by the exact component identity that contains those markers.

### Typed judgment generation allowance

Typed completion callers distinguish the minimum serialized answer budget from
total generation allowance. The shared judgment request provides a bounded
8,192-token total allowance for ordinary judgments, covering reasoning and the
answer together. Larger answer envelopes retain their explicit minimum and remain
subject to the transport and model limits. Model admission
still checks the complete answer minimum, and Server dispatch caps total generation
at the admitted model limit. Non-normal finishes remain unscorable; increasing the
allowance never turns a truncated response into a judgment.
