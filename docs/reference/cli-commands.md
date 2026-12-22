# CLI Commands Reference

Current Rust CLI reference for the single `astra` CLI, including `astra admin`.

## Clipboard images

With an image-capable model selected, press Ctrl+V in the idle composer to attach
a PNG, JPEG, WebP, or GIF from the clipboard. A terminal that forwards Cmd+V as
a key event supports that shortcut as well. Astra checks image support
automatically using the current sign-in. If the check is temporarily
unavailable, retry the paste once the sign-in service is reachable.

When the terminal delivers a bracketed paste, Astra also accepts a single
absolute image path such as `/tmp/my screenshot.png` or a local file URI such
as `file:///tmp/my%20screenshot.png`. The file must be readable on the machine
running Astra. Quoted paths and common terminal escapes such as a backslash
before a space work too. When both the literal and shell-decoded paths exist,
Astra attaches neither file. If the path is ambiguous or the image cannot be
loaded, the original paste stays in the draft as editable text. Remove that
text before retrying with a single-quoted path or local file URI.
A quoted filename can include a space followed
by a hash symbol. A trailing comment outside the quotes keeps the paste as text.
When the draft starts with a shell or slash command, the path is pasted as an
argument. Paste any description separately.
If a turn or another image read is in progress, or another draft holds images,
Astra keeps the pasted path as text and explains when to retry. Remove the path
before pasting again. If loading fails while you edit, the original text
returns at the paste position, before anything you typed there afterward.
Starting history search or browsing another history entry during a path read
keeps the path as text in the draft where it was pasted.

In iTerm2 versions that offer a paste options dialog, use Cmd+V and choose
**Save to Temp File and Paste Path** for a clipboard screenshot, or **Paste Path**
for an existing image file.

Each message accepts up to four images totaling 2 MiB before Base64 encoding.
You can edit your draft while the image is read.
While a paste is pending, Enter and Ctrl+Q leave the draft in place. Wait for
the attachment confirmation before sending or pasting another image. The
composer shows the attachment count separately from the editable text.
Ctrl+X removes all attached images and cancels a pending paste, keeping your text.
Esc closes an open completion menu first. When the draft has focus, Esc or
Ctrl+C discards it and cancels any pending clipboard read.

On Linux, Astra uses `wl-paste` in a Wayland session and `xclip` on X11.
If the selected clipboard has an invalid or oversized image, Astra reports
the problem and leaves the draft unchanged.

Browsing history keeps your unsent images with the draft. Press Down to return
to it. Adding an image to a recalled message creates a new draft. Any earlier
unfinished draft returns after you send or discard the new one. Sent messages
recall only their text. Paste images again to resend them. The message heading
shows the image count, including for image-only messages. The transcript
records the count. The timeline and journal digest label image-only messages
so you can distinguish them from background activity.

When local conversation history is saved, it includes the submitted images
for session resume. Images stay separate from editable text and previews.

You can send an image without text. If the session is busy, it waits like any
other message. If the server confirms it rejected the upload before execution,
the composer restores the draft with its images. During a running turn, Enter
and Ctrl+Q keep image drafts in place. Send them once the turn finishes.

A text-only model can continue the conversation using its text history and a
marker where an earlier image appeared. Select an image-capable model to use the
saved images again while they remain in the conversation context.

## Stdio app server

Launch `astra serve stdio --caller-profile reviewer` from a trusted host.
Upgrade the CLI and parent together. Unversioned calls and numeric IDs are
rejected. The host controls the binary, environment, login and profile files.
A caller with unrestricted access to the same OS account can modify those
files. Use OS isolation for untrusted launchers.

Create `~/.astra/callers/reviewer.json` under the launcher account. Replace the
example values with the Server, bound login, account ID and exact Offering ID
from the active model catalog. Keep credentials in the login store.

```json
{
  "apiUrl": "https://astra.example.org",
  "login": "reviewer",
  "accountId": "account-id",
  "revision": "1",
  "offeringId": "offering-id",
  "timeoutSeconds": 120,
  "hardTurnLimit": 8,
  "interrupt": true
}
```

This profile permits model-only execution. For scoped tools supply a canonical
absolute `workspace`, an explicit `tools` array and optionally `approvals: true`.
The workspace root is the basis for supported file-tool path checks, which can
race with filesystem changes; it is not an OS filesystem jail. Approved `bash`
or `run_script` processes can access anything available to the launcher account,
including paths outside the workspace. Do not grant these tools unless the host
provides suitable OS isolation. Approval covers the whole process invocation,
not each file operation it performs.
Budget for tool execution and settlement. A tool whose execution window
cannot fit will be rejected. Enable `images` or `guide` separately.
For observation alone use `readOnly: true`, omit workspace and controls, and
launch with `--bound-thread <session-id>`.

Use UTF-8 JSON-RPC 2.0 with one LF-terminated object per line and an 8 MiB
limit. First send the following request.

```json
{"jsonrpc":"2.0","id":"init","method":"initialize","params":{"protocolVersion":"1","approvals":false}}
```

Verify `protocolVersion`, `actionScope` and `capabilities.methods` before sending
content. Include the returned scope on each following call. Use `thread/start`
once, or `thread/resume` for a thread pinned at launch. Save the scope, returned
`threadId`, a new lowercase UUIDv4 `actionId` and request before `turn/start`.
One process follows one action at a time. Use separate processes for parallel
sessions. A sample request follows.

```json
{"jsonrpc":"2.0","id":"task","method":"turn/start","params":{"actionScope":"<scope>","threadId":"<session-id>","actionId":"03f291d9-8c6f-4e09-a570-944b93c4e60c","input":[{"type":"text","text":"Summarize our discussion."}],"budget":{"hardTurnLimit":4}}}
```

Supply one nonblank text part followed by optional images, or images alone.
Images require negotiated support and fields `type: "image"`, `mediaType`
and `dataBase64`. Unknown parts reject the whole input with `data.partIndex`.
Enable `artifactRefs: true` in the launch profile to accept up to four trailing
`{"type":"artifactRef","handle":"artifact://session/explain-analyze/…"}` parts.
The CLI reads only active, unexpired reports owned by the same account and
Session. It verifies each handle, payload, size and checksum before including
the report as untrusted message data. The limit is 256 KiB per report. A path
or external URL fails before model dispatch.

When `outputSchema` is advertised, pass an object such as
`{"type":"integer"}` as `turn/start.params.outputSchema`. The `astra-bounded-v1`
profile requires a single type at each node and supports object properties,
required keys, boolean additionalProperties, array items and length bounds,
string length bounds, enum, title and description. Schemas are limited to
16 KiB and 12 levels below the root. Unsupported keywords and references
are rejected. The CLI includes the schema in the model message and checks
one complete recorded JSON value. A match yields `{"type":"json","value":42}`.
Numbers must round-trip through the wire representation without changing
their decimal value. Equivalent integer spellings such as `1` and `1.0` match
the same enum value. A lossy schema is rejected before dispatch.
A mismatch or a lossy answer preserves the recorded text and Run status and sets
`outputError.code` to `output_schema_mismatch`. Supply the same saved schema
on observation or recovered interrupt for the same projection. The SDKs do
this automatically.
Requests may narrow `allowTools`, `budget.timeoutSeconds` (minimum 2) and
`budget.hardTurnLimit`. Permission mode defaults to `deny`. Use `prompt` only
after both sides enable approvals. Respond to `approval/requested` with
`approval/respond`, the original scope, thread and action, `approvalId` and
`decision` of `allow_once` or `deny`. Remove a prompt on `approval/closed`.
An `approval_unconfirmed` error requires checking the Run before acting again.

Correlate notifications by `requestId`, `threadId` and `actionId`. Read the
recorded answer from `turn/completed.params.output`. Null indicates missing
evidence. Tool completions expose status, a typed summary and available
Server integrity metadata. Raw tool output is omitted. After `turn/deferred`
or transport loss, relaunch with the original bound thread, verify the same
scope and call `turn/observe` with that key. Never replay `turn/start` after an
ambiguous send. Only `turn/interrupt` asks for Stop. See the
[wire schemas](../../packages/sdk/stdio-v1.schema.json) and
[recovery design](../design/external-agent-stdio.md).

### Scoped stdio permissions

Stdio v1 derives its authority only from the trusted caller profile. It supports
`deny` and, when both sides enable approvals, `prompt`; it does not accept
`danger_full_access`, `auto` or `bypass`. CLI permission flags, user defaults
and project settings cannot expand the caller's scope. Use an interactive or
chat session, rather than scoped stdio, when Danger Full Access is required.

### Send guidance while a turn is running

When `capabilities.methods` includes `turn/guide`, send
`turn/guide` with `actionScope`, `threadId`, `actionId`, a client-generated UUID `intentId`,
and the user's `text`. The CLI uses the same Server Run and login that were
bound to that turn. It does not start another turn. New guidance may supersede
an earlier approval when that action no longer reflects the user's direction.
The existing Server Run binding is exposed as `turn/runBound` with `threadId`,
`actionId`, and `runId`, including when an active action is observed again.
Guidance requests are submitted in stdin order, while interrupt and approval
handling remain independent. If an earlier request is unconfirmed, new
guidance for that turn is rejected until the earlier intent is reconciled;
this prevents later instructions from overtaking it. A successful RPC means
the Server durably accepted the intent. The existing `turn/userIntentApplied`
and `turn/userIntentReturned` events report the eventual decision and resolve
the corresponding unconfirmed request. Buffered events are drained before turn
completion; if output cannot be drained and the transport permits, a warning
reports that live output or guidance outcomes may be unavailable.

`turn/observe` restores that same Run and owner binding after process recovery,
so a recovered active turn can accept `turn/guide`. The observation stream also
forwards `turn/userIntentApplied` and `turn/userIntentReturned` events.

A `guidance_unconfirmed` error means the intent may have reached the Server.
Its data includes `intentId` and, when known, `runId`. If `attemptNotAdmitted` is
true, this particular RPC was not admitted; an earlier attempt may still have
been. A client that knows this was its first attempt can return or queue the
input. Otherwise preserve the original identity and text and retry them exactly.
When another unresolved intent prevents sending, `blockingIntentId` identifies
the earlier input to reconcile first. `guidance_not_sent` identifies a rejected
RPC; it does not by itself settle an earlier attempt. The Server's
`guidance_intent_not_admitted` response confirms that no matching intent was
accepted before the Run ended, so its text may be submitted as a new turn.
`guidance_identity_conflict` rejects an input that does not match a locally
confirmed intent; retain the original identity and text for correlation.

The CLI keeps at most 64 local bindings without retaining guidance text. During
the turn, a Server receipt or disposition can answer an exact retry without
another POST. Successfully written facts are released at turn settlement;
unwritten or unconfirmed facts remain available for exact retry. At capacity,
confirmed facts and then older turns may be evicted; eviction does not establish
an outcome. A successful stdout write does not prove client consumption. If the
binding was released after the turn ended, the result remains unconfirmed. The
client can inspect the existing
`GET /chat/runs/{runId}/intents/{intentId}?expected_session_id={threadId}`
status or the Run's disposition events before resending. The status is for the
intent identity; the client must preserve and correlate the original text. If
the Run identity was not received, preserve the unconfirmed message and observe
the original action when possible; its outcome may remain unavailable.

The FIFO admits at most 32 queued requests and includes queue time in the
12-second admission deadline. An excess or expired attempt is not sent, but an
earlier attempt may still be queued or admitted. A receipt's `duplicate` is null
when local Server evidence proves acceptance without a new acknowledgement.
A new intent still requires an active Run. Use `turn/interrupt` for an explicit
stop.

Use unique nonempty string IDs of at most 512 UTF-8 bytes. Invalid
or oversized IDs are rejected without echoing the supplied value.

## Turn summary

The completion line shows elapsed time, time to first token (`ttft`), primary
model tokens, and cache usage when reported. Complete input accounting shows
the cached-input percentage in both CLI and TUI, even when output usage is
unreported. The denominator is fresh input + cache reads + cache creation;
output and auxiliary calls are excluded. Incomplete input accounting shows lower bounds such as
`≥19.9k tokens · ≥17.9k cached`. Missing cache measurements are omitted, not
reported as zero. The `≥` counts are reported lower bounds; no cache
percentage is shown without a complete input total. Session totals remain
separate in parentheses.

## Memory commands

A healthy API or a successful sign-in does not establish account-level
memory access. `astra doctor` warns when the Server explicitly reports
Memoria as disabled or unavailable. It does not submit a model request or
test your account's memory permissions. To check read access without
writing a memory, run `astra memory list --limit 1`. A successful empty
list is different from a permission error. Do not share the returned records.

If a hosted request returns HTTP 403 with `memory_access_disabled`, confirm
that you are signed in to the intended account and ask the operator to check
the account connection and the deployment's [built-in memory configuration](../guides/moi-native-login.md#built-in-memory).
The CLI cannot grant memory access. For `memory_consent_denied`, review the
account's memory-sharing permissions instead. A self-hosted fallback is not
a remedy for a hosted account; see the [memory access rules](../design/authentication.md#one-composition-boundary).

`astra memory list` shows up to 20 recent records, newest first, with their
full IDs. Use `--type` to select a memory type and `--limit` to request
1–500 records. When a next cursor is shown, pass it with `--cursor` and the same
filters to view the next page. The TUI `/memory list` uses the same options and
results; select **Next page**, then submit the prepared command.

Each list response is limited to 4 MiB. If a page is too large, retry with a
smaller `--limit`; if `--limit 1` still fails, one record exceeds the limit.
Listing uses the authenticated Astra Server's `/memory/list` endpoint. Upgrade
the Server when installing the CLI version with this endpoint.

`astra memory search [--type <type>] <query>` finds relevant memories. A successful
search may have zero matches. A failed search exits with a nonzero status.
List and search results keep full IDs and mark shortened previews with `…`.
Use `astra memory show <id>` to read the full record and
`astra memory forget <id> --reason <text>` to permanently delete that exact
record. An absent record or an unconfirmed deletion returns a nonzero exit
status.

## Session audit

`astra audit show <session>`, `astra audit turns <session>`, and
`astra audit tools [session]` return server observations; `astra audit list`
lists sessions. Tool summaries and reports declare partial coverage, including
when empty. Tool outcome markers can include unknowns and must not be read as
verified execution counts. See [Session Audit](../design/observation-plane.md)
for the scope and token-column semantics.

## Personal BYOK model setup

Run `astra model add` after logging in to configure a personal model interactively.

- **Model ID from your provider** is the exact identifier documented by the
  provider. Astra sends it unchanged to the provider API.
- **Configuration alias in Astra** is the account-local name used to select that
  configuration. Press Enter to use the model ID, or enter a unique alias to
  distinguish different credentials/endpoints for the same model.

For example, an alias `work-model` for provider model ID `deepseek-v4-flash`
is selected with `astra chat --model work-model`. Commands such as
`astra model show work-model` and `astra model probe work-model` use the alias.
The alias is not an account username or a provider model ID.

Scripts can still supply both explicitly:

```bash
astra model add work-model --provider deepseek --model deepseek-v4-flash --api-key-stdin
```

When the provider requires the Responses API, select **Responses** in model
settings or pass `--api-format responses` to `astra model add`. The default for
OpenAI-compatible API-key models is Chat Completions. Use the API format
documented by your provider; credential or network failures do not cause Astra
to guess a different format.
For a personal Responses model, `/model` offers reasoning settings even when
the provider has not published a complete list. Such settings are marked as
unverified; if the provider rejects one, choose another or **Model default**.
The default leaves the provider's reasoning setting unchanged.

With `--api-key-stdin`, the alias and required provider/model arguments remain
mandatory; only the interactive wizard offers a default alias. Keys should be
entered at the hidden prompt or supplied via stdin, never as command arguments.

For OpenAI-compatible services, enter the provider's public HTTPS base URL
(including `/v1` if required). The CLI checks URL policy and DNS with the Server
before requesting the API key. This does not send a request to the provider or
prove that the key/model is valid; adding the model performs that check next.
The key prompt hides typed input; press Enter to submit it.

Public HTTPS endpoints do not require individual administrator registration by
default. Operators can opt into strict host/port approval by setting
`ASTRA_BYOK_ENDPOINT_POLICY=trusted-domains` on every Server replica and using
`PUT /admin/llm/trusted-domains`. Both modes block private/metadata addresses,
validate and pin DNS results, and disable redirects. The Server uses its normal
system DNS and HTTPS proxy settings; proxies connect to validated public IPs
while retaining origin TLS verification. A Server using Fake-IP DNS must be
configured to return public addresses for model providers. These are Server
settings, not options ordinary CLI users need to fill in.
The default policy is `public-https`; invalid values fail closed. Upgrade the
Server together with the CLI to provide `/me/models/validate-endpoint`.

## ChatGPT subscription models

For personal/non-MOI deployments, start `astra` and use `/register` or `/login`.
Registration signs in the normal local user. A confirmed empty model catalog
opens personal setup; `/model add` opens it again. Both `add` and `manage` appear
in `/model ` completion and command help. Choose **Use my API key** or
**Continue with ChatGPT**. API keys are masked, provider consent opens the system
browser, and model selection/checking returns to the same TUI. A provider login
without an eligible checked model is not chat-ready. No admin command is needed.

`/model` selects an exact Offering and shows its source/account. The interactive CLI remembers
the confirmed choice and thinking setting on this device for the active profile,
its bound account, and the API deployment. A gateway profile without a bound
account shares one local preference within that profile and deployment. A new interactive session starts with the last
choice. Resuming a session restores its own saved choice, even if another
terminal has since chosen a different default. An explicit `--model` at launch
takes precedence for that invocation. Use `/model clear` to clear the local
preference for new sessions and the current session. Previously recorded
effective models alone do not establish a past user preference. If the local
preference cannot be read, the CLI opens with its normal model selection. If a
save fails, the current choice still applies to chat and the CLI warns that it
may need to be selected again after restart.

`/model manage`
reconnects/disconnects personal ChatGPT accounts, restores checked models after
reconnection, explicitly sets defaults, and removes personal model configurations.
For a connected ChatGPT account, **Choose models** reads its current catalog
without another browser authorization. If that read fails, retry it from
`/model manage`; the account remains connected. Web model settings expose the
same action and retain a confirmed connection when model discovery fails.
Cancellation/failure preserves the conversation and draft. Adding a model keeps
the current usable selection and explicit default. A first sole usable model is
selected through the existing default resolver; an unpinned fallback still uses
the Server's existing ordering. Use **Make default** to persist a particular
personal choice across clients/restarts. An unavailable explicit subscription
default requires recovery or an explicit replacement; no account/billing fallback
or automatic replay of an earlier task/tool operation is introduced.

The Web model menu offers **Add or manage my models** for personal deployments,
using the same owner-scoped model and connection services. API keys work on the
selected supported deployment. Browser ChatGPT consent requires a local HTTP Web
listener on `localhost` or `127.0.0.1` with a non-default port (for example,
3536), on the browser's machine. Port 80 is not supported for browser linking. The callback uses
`http://127.0.0.1:<Web port>/auth/callback`, including when the opener is localhost.
For a remote/HTTPS Web deployment, link with the TUI on the browser machine;
an arbitrary public OAuth callback is not supported. Keys/tokens stay off browser
storage. A changed account, deployment or session requires reopening settings.

For scripts, the equivalent ordinary-user CLI commands remain available.
On a personal self-hosted Server, sign in to Astra,
then link a ChatGPT account from a terminal with a local browser:

```bash
astra model connect chatgpt --label personal
astra model connections
astra model add coding --provider chatgpt --connection <connection-uuid> --model <visible-slug> --default
astra chat --model coding
```

`astra model add` also offers a guided ChatGPT setup and lists the models
currently visible to the chosen account. Multiple aliases/model slugs can share
one connection; link another account to create a separate credential source.
Adding/checking a model sends a short inference probe against that subscription.
Linking alone does not change the default model. Existing CLI/Web model pickers
select the same configured Offering; supported local Web and TUI linking use the same connection owner.

The browser asks OpenAI for sign-in and plan-use consent. Astra Server encrypts
renewable credentials with its existing token encryption key and can continue
inference after this terminal closes. Use a Server you trust and HTTPS for a
remote Server. This flow does not import the Codex CLI credential cache or
change Astra's login identity. Native Codex collaborators remain separately
configured.

Recovery and removal:

```bash
astra model connect chatgpt --connection <connection-uuid>
astra model probe coding
astra model disconnect <connection-uuid>
```

A failed code exchange prints an authorization UUID; `astra model connect
chatgpt --retry <authorization-uuid>` retains the issued client registration.
Declined, expired or cancelled attempts require a new authorization. Reconnect
must use the same ChatGPT identity. Disconnect disables every model using that
connection and cancels its requests; recheck individual models to reactivate
them after reconnecting. The result reports whether upstream revocation was
confirmed. Inspect OpenAI's connected-app settings if it was not confirmed.
A disconnected default produces an actionable error until you recheck it or
explicitly choose another default. Quota errors never select a paid fallback.

V1 supports text and Astra function tools through the Responses HTTP API.
Images/audio, hosted tools, realtime/WebSocket sessions, custom endpoints and
custom sampling controls are not exposed. Reasoning depth uses the selected
model's declared inventory: choose Model default to preserve OpenAI's default,
or select an available effort in `/model` (including `xhigh` when declared). Run `astra model probe coding` to refresh an existing model's
capability snapshot. Availability and eligibility come from OpenAI; a ChatGPT
subscription does not imply every model or effort is available.
See [Server configuration](configuration.md#chatgpt-subscription-connections)
for deployment and rollback requirements.

## Device ChatGPT with MOI

On Linux/macOS, a native MOI login can use a personal ChatGPT connection from
the user's computer. MOI/UC login remains the platform login; ChatGPT is a
separate model source. The workspace must be explicitly enabled by its operator.
The remote-Server/local-executor provider topology still needs production
eligibility confirmation; local mock tests are not real-account acceptance.

1. Install matching Astra and astra-edge binaries, then run `astra login` and
   select a MOI workspace using the existing native login flow.
2. Start `astra`, open `/model`, and choose **Continue with ChatGPT · this
   device**. Complete authorization in the browser on this computer.
3. Select a model from the actual provider inventory and supply its context
   and maximum output limits. The device probes and saves that configuration,
   starts the shared inference host, and selects the admitted Offering.
4. Keep an Astra terminal attached while using the source. No manual Edge
   terminal or Server VPN is needed for this source. Chat requests and results
   still pass through Astra Server; OpenAI credential/network operations run
   on the device using its proxy/CA policy.

Native noninteractive connection commands use the same device owner:

```bash
astra model connect chatgpt
astra model connect chatgpt --connection <local-connection-id>
astra model connections
astra model disconnect <local-connection-id>
```

`--retry` authorization IDs belong to the existing Server source and cannot
be reused by a device connection. In this first version create/enable the
device model from `/model`; native `model add` does not upload it to Server.
An explicit standalone profile keeps the existing Server personal-model path.
An unbound `--profile` label does not silently choose a local account. For MOI,
omit `--profile` and use `astra login`; to initialize a standalone profile,
explicitly use `login --username <user>`, `register`, or Memoria `login --manual`.
Existing profiles with recorded identity keep their original account system;
no credentials are converted or merged.

Use `/login` for MOI authentication, and `/model` for ChatGPT authorization or
device model reactivation. Re-login/workspace changes require an explicit
device model choice. Ordinary terminal exit detaches its lease; platform logout
does not disconnect ChatGPT, and disconnecting ChatGPT does not log out MOI.
Revocation uncertainty is reported separately from successful local disconnect.
Private local credential files rely on OS user permissions, not file encryption.

See the [device source contract](../design/model-access-and-inference.md#native-moi-device-chatgpt-implementation)
for supported purposes, durability, and the fresh-schema deployment boundary.

## Installation

For day-to-day development builds:

```bash
make build-cli
```

For optimized release binaries:

```bash
make build-cli-release
```

Direct `cargo` equivalents:

```bash
cargo build --manifest-path Cargo.toml -p astra-cli -p astra-runtime --bins
cargo build --manifest-path Cargo.toml -p astra-cli -p astra-runtime --release --bins
```

Binary locations:

- Debug profile: `target/debug/astra`, `target/debug/astra-server`
- Release profile: `target/release/astra`, `target/release/astra-server`

`target/debug/` is the normal Cargo location for development builds; it is intentionally separate from `release/`.

## astra

Global options:

```bash
astra --api-url http://127.0.0.1:17001 --profile default <command>
```

Commands:

```bash
# Auth
astra login # Server discovery: configured browser sign-in, otherwise password prompts
astra register --username alice --email alice@example.com --password '***'
astra login --username alice --password '***'
astra interactive
astra whoami
astra refresh
astra logout

# Health
astra health

# Chat
astra chat -m "hello"
astra chat -m "继续" --session-id <session_id> --model gpt-4o
astra --dangerously-bypass-approvals-and-sandbox chat -m "hello"

# Sessions
astra session list [--agent-id AGENT] [--status open] [--limit 20] [--offset 0]
astra session status <session_id>         # read the current execution blocker
astra session status --run <run_id>       # check whether this specific run has finished
astra session show <session_id> [--execution [--transcript] [--run-events]] # bounded read-only facts; optional transcript and recent run-event tails
astra session close <session_id>
astra session delete <session_id>
astra session judge --model MODEL --message 'JudgmentRequest JSON' [--timeout-seconds 120]
# Stream a complete request without command-line argument size limits:
astra session judge --model MODEL --message - < judgment.json

# Models
astra model list                         # consumes the complete paginated catalog
astra model show <model_name>

# Skills
astra skill list [--limit 50] [--offset 0]
astra skill show <skill_id> [--version 1.0.0]
astra skill status [--per-group 50]
```

### Approval and sandbox flags

`--dangerously-bypass-approvals-and-sandbox` is an explicit opt-in for the
local CLI session. It selects `DangerFullAccess`, skipping tool approval prompts
and disabling executor sandbox restrictions, including sensitive-path guards.
Use it only when unrestricted local file and command access is intended.
In this mode, local `web_fetch` and `web_search` automatically trust the
local network to route eligible HTTPS requests with synthetic IPv4 DNS
answers. The VPN can route to private services. To retain blocking, explicitly
set `web_fetch.fake_ip = "block"`. Existing DNS-over-HTTPS checks still apply.
See [fake-IP DNS](configuration.md#local-web_fetch-behind-fake-ip-dns).

This is broader than `-y`/`--yes` (or `chat --auto-approve`), which skips ordinary
approval prompts but retains executor sandbox restrictions and hard safety
denials. The danger flag cannot be combined with an explicit
`chat --permission-mode`; Astra reports a usage error before creating or
resuming a session. Remove one option so the requested permission mode is
unambiguous.

Set a default in `~/.astra/settings.json` or in `settings.json` under an
absolute `ASTRA_LOCAL_STATE_ROOT`. The `permission_mode` key accepts `auto`,
`bypass`, `plan`, `accept_edits`, `prompt`, `deny` and `danger_full_access`.
Use `astra permissions` to inspect the effective interactive default.
A relative state root cannot supply or store `permission_mode`. If Astra
reports a relative path, set `ASTRA_LOCAL_STATE_ROOT` to an absolute path or
unset it to use the default user directory.

```bash
astra config set permission_mode deny
astra permissions
```

Explicit CLI permission options take precedence over the user setting. The
user setting takes precedence over the saved session mode. When switching
sessions with `/resume`, Astra reapplies the launch choice even if the target
session has no saved mode. With no selection, the existing defaults for each
command apply. Invalid permission settings fail before chat startup. Use
`astra config set permission_mode prompt` to repair an invalid value, or remove
the key to restore the original defaults.

**Review existing settings before upgrading.** A value saved by an older CLI
takes effect at the next launch. This example grants local chat and interactive
sessions unrestricted execution under the current OS account.

```json
{"permission_mode": "danger_full_access"}
```

Use a dedicated state root for a gateway that needs separate permissions.
The [scoped stdio protocol](#scoped-stdio-permissions) does not accept Danger
Full Access and instead enforces its trusted caller profile.

Print mode (`--print`) is text-only. It disables tools, requires no approval
channel and sends no Danger authorization, regardless of launch options,
user defaults or saved session permissions.

Project files, runtime `--settings` overlays and saved sessions cannot grant
Danger. A saved Danger session resumes as `Auto` when no launch mode is
selected. Child agents retain their own permission ceilings for both approval
and sandbox checks.

Session status, list and cancel commands use the current chat credentials, including `ASTRA_ACCESS_TOKEN`.
In the workbench, press `Alt+S` with the cursor in the composer or enter
`/session status` to check whether you can send your next message. The shortcut
keeps your draft in place. Repeated checks share the pending read for that session. If Astra
cannot confirm delivery of a tool result, `/session status details` shows the last turn’s
local delivery diagnostics even when the server is unreachable. If the turn is still running,
the workbench shows those details when it finishes.
From the shell, use `astra session status <session_id>` for the same status. It identifies outstanding
work, including a tool from a finished run that still needs reconciliation.
`astra session status --run <run_id>` reports that run's execution state,
including `waiting` and `paused`. Recovery errors identify the owning session
and give the applicable cancel and resume commands when ownership is confirmed.

`astra login --username alice` explicitly selects password login. `astra login --manual` accepts a scoped connection key when browser handoff is unavailable. Older Servers returning 404 for `/auth/methods` retain the password journey; network errors do not silently select another provider. Browser addresses come from the target Server's `MEMORIA_WEB_URL`, not the CLI environment.

`astra session judge` returns JSON from one governed, tool-free evaluation in a
separate session. It does not execute the quoted task. The response includes
text, session/completion identities, Offering, usage, and finish reason. Only a
normally completed response exits successfully; errors preserve diagnostic
identity. The provider deadline accepts 1–120 seconds. Evaluation sessions are
closed after definite results; uncertain delivery retains a session for
inspection. See [quality judgment behavior](../guides/testing.md).

## MCP configuration

Standalone MCP configuration commands run locally without connecting to a server:

```bash
astra mcp list                        # project scope, with a hint to inspect the effective view
astra mcp list -s user                # user scope
astra mcp list --effective            # the configurations selected at chat startup
astra mcp get example                 # winning definition's type, scope and source
astra mcp add -s project example /path/to/mcp-server -- --server-argument
astra mcp add-json -s user remote '{"type":"streamable_http","url":"https://example.com/mcp"}'
astra mcp remove -s user remote
```

Project configuration is `$CWD/.astra/mcp.json`; user configuration defaults to
`~/.astra/mcp.json`. When `ASTRA_LOCAL_STATE_ROOT` is set, its `mcp.json` is the
user configuration instead. Both files use a top-level `mcpServers` object:

```json
{
  "mcpServers": {
    "example": {"command": "/path/to/mcp-server", "args": ["--server-argument"]},
    "remote": {"type": "streamable_http", "url": "https://example.com/mcp"}
  }
}
```

`add-json` accepts **one server entry**, such as the `remote` object above,
without the `mcpServers` wrapper. It supports `stdio` (the default, using
`command`, `args`, and optional `env`), `sse`, `streamable_http`, and `ws`
(using `url`, optional `headers`, and optional `auth_token`). Use the exact
`streamable_http` spelling in configuration; `http`, `streamable-http`, and
`websocket` are not accepted aliases.
For `streamable_http`, a JSON response or an individual SSE event is limited to
16 MiB, and an HTTP error body to 64 KiB. Oversized JSON or error bodies fail
the response; an oversized SSE event terminates that stream, which may reconnect.
If a tool request has already been sent, its execution outcome may be unknown.
`add` writes a stdio entry. Both commands default to project scope and reject
an existing name in that file; remove the existing entry or edit the file to
replace it. Adding configuration does not install an executable or test access.

Chat discovery selects the **first enabled definition of each name**:
project config, then skill `manifest.yaml` files in the existing skill search
path priority, then user config. Manifest files within each skill root are
sorted by path. A standalone entry with `disabled: true` or a skill entry with
`enabled: false` does not reserve its name; a lower priority enabled definition
can still win. Unsupported or incomplete standalone entries are skipped with
a warning. A malformed file produces a warning and contributes no entries;
a missing optional file is normal. Configuration changes apply to the next
chat startup. Cooperating Astra configuration writers serialize each destination
through its stable sibling lockfile before reading and atomically replacing it;
different destinations remain independent. External editors do not participate
in that lock protocol.

`list` and `get` show enabled configurations eligible for discovery, including
the winning source path. They hide connection settings, including commands,
arguments, URLs, environment values, headers, and tokens. The effective view
uses the same loader as chat; it describes configuration, without proving a
connection or tool availability. In an active chat, `/mcp` shows connected
servers and tools. The standalone `astra mcp test NAME -s project|user` and
`astra mcp ping NAME -s project|user` explicitly connect to the selected server;
for stdio this launches its configured command. Each diagnostic performs one
top-level connection attempt using the existing transport deadlines. Both
commands use the chat loader for the selected file and reject disabled or
invalid definitions; they do not fall back to other scopes or skill manifests.
A malformed typed field can invalidate the whole file, just as at chat startup.
Chat connection recovery retains its own retry policy.

The CLI agent receives stable guidance to discover these existing commands and
use only its selected local executor. Configuration JSON and raw connection
errors are omitted from Astra-owned command output. `test` can still print
server-provided tool/resource data; diagnostic logs and shell history are not
secret stores. Use protected local configuration files for credentials rather
than placing them in inline shell arguments.

## astra admin

Global options:

```bash
astra admin --api-url http://127.0.0.1:17001 --profile admin <command>
```

Commands:

```bash
# Auth
astra admin login --username admin --password '***'
astra admin register --username admin --password '***' [--email admin@example.com]
astra admin setup                    # guided admin + model first run
astra admin whoami
astra admin interactive
astra admin refresh
astra admin logout

# Bootstrap
astra admin init

# Audit
astra admin audit [--user-id USER] [--since 2026-02-01] [--limit 100]

# User role management
astra admin user grant-role alice astra_admin
astra admin user revoke-role alice astra_admin

# Model management
astra admin model list                   # complete catalog; server pages are drained
astra admin model add gpt-4 openai --api-key "$OPENAI_API_KEY" --context-window 128000 [--base-url URL]
astra admin model show gpt-4
astra admin model check gpt-4
astra admin model delete gpt-4
astra admin model load .models.yaml

# Token management
astra admin token list [--token-type llm] [--scope global]
astra admin token create --type llm --provider openai --scope global [--scope-id acme] [--token-value "$OPENAI_API_KEY"]

# Skill management
astra admin skill list [--limit 50] [--offset 0]
astra admin skill show <skill_id> [--version 1.0.0]
astra admin skill versions <skill_name>

# Prompt / feedback
astra admin prompt optimize --agent-id <agent_id> [--optimization-type quality]
astra admin feedback export [--agent-id <agent_id>] [--format jsonl]
```

For a custom OpenAI-compatible deployment, transport compatibility does not prove
support for thinking controls. If the deployment has been verified to support
`reasoning_effort`, add `thinking_protocol: reasoning_effort` alongside `name`
and `provider` in its YAML model entry, then run
`astra admin model load .models.yaml --update-existing`. Keep all existing model
fields and quirks: supplying quirks replaces the complete stored object.
`astra admin model check <name>` repeats the check; `model show <name>` exposes
the observation and diagnostics. An `effort_only` result allows effort selection,
not thinking Off. An inconclusive check establishes no new capability. A matching
prior capability may remain available while diagnostics record the latest error.
An unsuccessful connectivity check returns a nonzero exit status and does not
disable an existing model. A successful administrator check activates it. Model
loading reports failed checks with a nonzero exit status while retaining any
other models already loaded. A lost response can leave a creation outcome
unknown; check the model list before retrying.

For an administrator-managed API-key model that requires the OpenAI Responses
API, set `inference_protocol: openai_responses` in its YAML entry and reload it
with `astra admin model load .models.yaml --update-existing`. Set
`thinking_protocol: responses_reasoning`, or omit `thinking_protocol` to use
that default. Replace any existing `thinking_protocol: reasoning_effort`, which
is incompatible with Responses. The Responses adapter currently accepts text inputs and does not accept fixed temperature or
arbitrary request-body overrides. Other model entries retain their existing
transport. This option applies to administrator-managed models.
For selectable reasoning levels, declare only verified values in
`supported_reasoning_efforts`, for example `[high, max]`. Without a declaration,
the model check makes only the successfully observed effort selectable.

Explicit CLI model selectors such as `'<name>(thinking:low)'`,
`'<name>(thinking:medium)'` and `'<name>(thinking:high)'` select depth. A plain
`<name>` retains the provider default. The declaration alone does not force Low
and a successful effort probe does not prove that the provider honors every
level; verify the deployment's supported values before declaring its protocol.

## Notes

- CLIs share credential storage: `~/.astra/credentials.json` (tests may set `ASTRA_CREDENTIALS_DIR`)
- `--profile` lets you isolate credentials by environment/user
- API errors are returned with HTTP status and compact response body for easier debugging
- Once a chat stream has started, `astra chat --json` and `--print --output-format json` also return a structured result on hard failure (exit code 3 for API failures). It retains the validated root run identity, partial output, observed usage and, when known, the typed failure in `error_kind`, with `success: false` and partial evidence coverage. A request rejected before Run admission has no run identity; an error does not imply successful or resumable execution.
- An unsupported local workspace coordination host fails before admission with exit code `1`, `error_kind: "tool_unavailable"`, `error_code: "workspace_host_unsupported"`, non-retryable metadata, and `server_admission_not_dispatched: true`. No model or tool ran. Interactive mode restores the draft and preserves recovery state. Human diagnostics remain on stderr in text, JSON, and stream-json modes. Repair the host prerequisite described in the diagnostic; changing workspace grants does not repair it.
- Interactive mode launches the TUI (requires a TTY; use `astra chat -m` or `--print` for non-interactive invocations). There is no separate console slash frontend.

In the interactive composer, a leading `/` selects a slash action. To send literal
slash text, escape it with another slash: `//tmp/project inspect this` sends
`/tmp/project inspect this`, and `//stop` sends `/stop` as conversation text.
The escape also applies to queued messages and guidance for an active run.
Returned conversation can merge with an existing conversation draft. Commands
and shell drafts, including multiline pasted content, stay separate. Intentional
whitespace-only drafts also remain editable. “Unsent drafts” shows retained input, which
moves into the composer after the current draft is sent or cleared. Each draft
requires a new submission gesture; restoration never sends it automatically.
Navigation also preserves the draft suspended while browsing history, including
pasted content. An unchanged recalled message remains in history; edited recall
and distinct original drafts return for editing through the same unsent list.
These editable drafts remain local to the running client.

In a draft spanning several displayed rows, Up and Down move the cursor between
rows, including when a long line wraps. At the top or bottom, they keep the draft
in the editor. With an empty composer, Up still recalls the previous input.
An unchanged recalled entry can continue browsing history at the document
boundary.

While you type ordinary text, fuzzy history matches appear below the input box
and update as you edit. Longer queries use prefix matching. In a single-row
draft, use Up and Down to select a visible match. Use Tab to put the selected
match in the input box for editing, or Esc to close the list. Enter sends the
text in the input box. Slash, skill and mention completion take priority.
Ctrl+R also finds entries beyond the inline scan budget.
Ctrl+R starts inline readline-style history search in the existing composer,
including when it already contains a draft; no popup replaces the input box.
The `(reverse-i-search)` line shows the query and current match. Type to filter,
repeat Ctrl+R to select older matches, and press Enter to recall the selected
entry for editing. Search checks the current conversation already loaded in the
TUI before recent local inputs. The original draft stays in Unsent drafts after
recall. Esc cancels search and leaves the original draft in place.
Slash escapes are preserved, so resending `/exit` text keeps it a message; the
transcript shows the original conversation text without the composer escape.
With the command menu open, Enter runs a deliberately selected command or the
first listed registered match for a command prefix, including ambiguous prefixes.
If the command needs a required argument, it stays editable instead of running.
Unregistered input, including absolute paths, is conversation text. Use Tab to
complete a fuzzy suggestion before editing, or use the arrow keys to choose
one explicitly. See the [workbench command reference](slash-commands.md).

Older clients that always send a completion temperature must be upgraded before
using an API-key Responses Offering.

## Recovering an interrupted terminal connection

If the interactive terminal loses its network connection after the Server has
accepted a turn, keep the terminal open. Astra reconnects to the same run and
checks its recorded result. Tool calls already dispatched are not resubmitted.
Automatic observation lasts up to ten minutes and backs off between failed
connections. While reconnecting, Astra continues to check for child tasks
that need input, even if the main task sends no further updates. If a task
needs approval or an answer, Astra checks its current status while continuing to
receive events from the original run. If a status check fails temporarily,
Astra checks again when the session view refreshes or the stream reconnects.
A recorded final reply stays available if a status check times out.
Reconnection restores task board updates, tool results, the confirmed tool
count, and the last request's context usage when the Server records it.
`/context` shows the recovered request's usage and includes fresh input,
cache and output counts when the Server confirms them for that request.
The reconnected terminal cannot grant approval or execute a local tool.
A missing tool card alone does not interrupt recovery.

If a recorded tool result has an unknown outcome, verify its effects before
repeating it. Astra preserves the reported token totals even when the run fails
and can still show a recovered partial reply. When Explain Analyze was enabled,
Astra also checks whether the Server published the report.

Press Ctrl+C during recovery to stop the original run. Keep the terminal open
while Astra waits for confirmation. If the connection is unavailable, Astra
retries the stop for up to ten minutes using the same account and run.
Once the Server accepts the stop, Astra checks for settlement. If the run
already finished, Astra retrieves its recorded reply when available.

If the run was paused or requires an executor that disconnected, use
`/session status` to inspect it. If the Server confirms completion but cannot
supply the matching conversation revision, Astra keeps the recovered reply
and reported tool outcomes locally. Use `/resume` to inspect the saved history
before continuing.

## Workspace recovery

If a previous command could not be stopped reliably, check that it has stopped.
The TUI can then confirm and retry in the current session. For a non-interactive
session, run `astra workspace confirm-stopped` in the indicated workspace and
resume from that workspace before retrying. Confirmation does not delete files
or worktrees.
