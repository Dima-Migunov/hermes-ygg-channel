# Yggdrasil Channel

A Hermes Agent `kind: platform` plugin that exposes the agent directly on the
public [Yggdrasil](https://yggdrasil-network.github.io/) network. The plugin
provisions and supervises its own userspace `yggstack` node, so an operator
installs the plugin with the standard Hermes plugin flow and does nothing else:
no system daemon, TUN device, root access, firewall change, or manual peer
setup.

Yggdrasil encrypts every packet end to end between nodes. Clients authenticate
with a signed challenge, so the channel does not use TLS on top of the mesh.

## Installation

The plugin declares its shared library as a floating Python dependency:
`hermes-channel-common>=0.5` in `project.dependencies` with
`[tool.uv.sources] hermes-channel-common = { git = "https://github.com/Dima-Migunov/hermes-channel-common.git" }`
and no `rev`, `tag`, or `branch`. Enabling the plugin resolves that package
into the workspace; there is no separate shared plugin install or pinned SHA.

```bash
hermes plugins install Dima-Migunov/hermes-ygg-channel
hermes plugins enable ygg-channel
hermes config set gateway.platforms.ygg.enabled true
```

Restart the gateway from a normal shell outside it (or let the host do it) and
check `/ygg_info`. The plugin downloads the pinned `yggstack` binary for the host
platform, verifies its SHA-256 digest, creates a persistent identity, and starts
the sidecar. See [after-install.md](after-install.md).

## Updating

```bash
hermes plugins check-updates
hermes plugins update ygg-channel
hermes gateway restart
```

Mutable state (`ygg.key`, `ygg.conf`, `allowlist.json`, the managed `yggstack/`
tree, and the sidecar marker) lives outside the plugin checkout in the
profile-scoped external state directory, so standard updates need no gateway
stop, `chmod`, directory cleanup, or state environment variables. Updating
re-resolves the plugin's Python dependencies, including the floating
`hermes-channel-common` default-branch source; there is no separate shared
plugin to update. The declared `hermes-channel-common>=0.5` requirement stays
unchanged, so updates do not add a new dependency-consent prompt. If Hermes does
not hot-activate new Python code automatically, a normal gateway restart loads
it; startup reports a clear diagnostic naming `hermes-channel-common` if an old
shared library without the state helpers is still loaded.

One-time legacy 0.16.x upgrade: the old release keeps its state and sidecar
binary in the plugin checkout and its unmarked `yggstack` child could still be
alive across a hot reload. Stop the gateway once before the first update and
start it normally afterward:

```bash
hermes gateway stop
hermes plugins update ygg-channel
hermes gateway start
```

The new version migrates legacy `ygg.key`, `ygg.conf`, `allowlist.json`, and
the verified `yggstack/` tree automatically on first start. After that, updates
work with the gateway running without stop/chmod/cleanup/environment steps. If
the plugin is disabled, Hermes loads no code: enable/load it once to migrate
before deleting or updating a disabled legacy copy.

## Settings

Every setting is an optional environment variable declared in `plugin.yaml`.

| Variable | Default | Meaning |
| --- | --- | --- |
| `HERMES_YGG_PORT` | `4242` | Public port on the node's Yggdrasil address. |
| `HERMES_YGG_LOCAL_PORT` | `0` (OS-assigned) | Loopback listener port; `0` binds an ephemeral port and the sidecar maps the public port to the actual bound port. Non-zero values are honored exactly; an occupied explicit port fails startup naming the setting and port. |
| `HERMES_YGG_PEERS` | bundled snapshot | Peer URIs that replace the bundled snapshot. |
| `HERMES_YGG_ALLOWLIST` | empty | Bootstrap client public keys. |
| `HERMES_YGG_BIN` | unset | Local `yggstack` executable; skips the download without disabling state migration. |
| `HERMES_YGG_STATE_DIR` | profile-scoped external dir | Override for `ygg.key`, `ygg.conf`, `allowlist.json`, and `yggstack/`; resolving inside the plugin directory is rejected. |
| `HERMES_YGG_FILES_DIR` | unset | Directory the assistant may offer through `ygg_serve_files` and expose as the `Served files` managed-files root when readable; unset disables file delivery and leaves only `Home`. Multiple profiles may share it. |
| `HERMES_YGG_MAX_CONNECTIONS` | `64` | Concurrent TCP connections, including unauthenticated ones. |
| `HERMES_YGG_MAX_PROMPTS_PER_CLIENT` | `2` | Prompts in flight per client key. |
| `HERMES_YGG_MAX_PROMPTS_PER_MINUTE` | `30` | Prompts per client key in a sliding 60-second window. |
| `HERMES_YGG_MAX_RESPONSE_BYTES` | `4194304` | Assistant bytes forwarded per turn. |
| `HERMES_YGG_TURN_TIMEOUT` | `600` | Seconds a turn may run before `timeout`. |

An invalid value stops startup with a diagnostic that names the setting and
never echoes the value.

## Sidecar and state

Mutable state lives outside the plugin checkout in a profile-scoped external
directory resolved without Hermes imports. For an installed plugin at
`<home>/plugins/ygg-channel` the default is
`<home>/plugin-state/ygg-channel`; a profile install at
`<home>/profiles/<profile>/plugins/ygg-channel` resolves to
`<home>/profiles/<profile>/plugin-state/ygg-channel`, so profiles never share
keys, allowlists, sidecar binaries, markers, or loopback ports by default. A
non-standard checkout falls back to
`<HERMES_HOME or ~/.hermes>/plugin-state/<plugin-name>`. `HERMES_YGG_STATE_DIR`
overrides the location; an override resolving inside the plugin directory is
rejected with a diagnostic naming the setting and path.

- Startup claims the state directory for the resolved plugin/profile scope
  before reading, migrating, or writing state. The owner marker
  `.hermes-state-owner.json` (mode `0600`) carries only a version and scope
  token, never key material. A directory owned by another scope — including a
  shared explicit `HERMES_YGG_STATE_DIR` — fails closed with an ownership
  conflict without reading or changing the owner's key, allowlist, sidecar, or
  marker. Symlinked, foreign-owned, unreadable, or malformed markers fail
  closed.
- Startup automatically tightens owned permissive state paths to owner-only
  permissions (`0700` directories, `0600` regular files, `0700` executables)
  without manual `chmod` or state moves. Symlinked, foreign-owned, or
  unrepairable paths fail closed with a path-naming diagnostic and no key
  exposure. The key file is private (`0600`) and never overwritten; an empty,
  unreadable, or malformed key stops the sidecar and names the path.
- The managed `yggstack/` tree, binary, stamps, trust/config files, and
  `yggstack.managed.json` marker live in the external state directory. The
  marker records pid, process start time, binary path, config path, and scope;
  it is written privately on spawn and removed on stop/child exit. A previous
  scoped child is terminated before a replacement starts (no duplicate
  listener); invalid stale markers are cleared without signalling unrelated
  processes, while a foreign-scope marker fails closed with an ownership
  conflict and is never used to kill another profile's child.
- On first start after upgrading from a legacy plugin-local layout (only when
  `HERMES_YGG_STATE_DIR` is not set), startup validates/stops a legacy owned
  `yggstack` child if its marker is present, migrates `ygg.key`, `ygg.conf`,
  `allowlist.json`, and `yggstack/` through the shared helper, and repairs
  permissions. Existing external entries win; symlinked, foreign-owned, and
  non-regular runtime entries are skipped; the operation is idempotent. Setting
  `HERMES_YGG_BIN` alone still migrates state; setting `HERMES_YGG_STATE_DIR`
  disables automatic migration. A migrated binary is still verified against
  its pinned SHA-256/stamp before execution; a mismatched or missing binary is
  re-provisioned through the verified download path and never executed as-is.
- `hermes plugins remove` deletes only the plugin checkout; external state
  stays owner-only and is reused on reinstall. Delete it explicitly per profile
  to reset identity and sidecar state, for example
  `rm -rf "${HOME}/.hermes/plugin-state/ygg-channel"` (or
  `${HOME}/.hermes/profiles/<profile>/plugin-state/ygg-channel`); other profiles'
  state is untouched.

The plugin runs the pinned `yggstack` release `1.0.8` from its own GitHub
release assets, attached to the plugin release matching its version in
`plugin.yaml`. The download is verified against the pinned SHA-256 digest
before it is stored or executed; a mismatch leaves the platform `unavailable`
and the binary is never run. `HERMES_YGG_BIN` points at a local executable for
air-gapped hosts and skips the download entirely.

By default the loopback listener binds `127.0.0.1` on an OS-assigned ephemeral
port (`HERMES_YGG_LOCAL_PORT` unset or `0`), and the sidecar's `-remote-tcp`
mapping uses the actual bound port so multiple profiles can run concurrently on
one host without local port conflicts. The public Yggdrasil port stays `4242`
(or `HERMES_YGG_PORT`); an explicit non-zero local port is honored exactly and
an occupied explicit port fails startup with an actionable diagnostic naming
`HERMES_YGG_LOCAL_PORT` and the port.

The sidecar runs as an unprivileged child process:

```bash
yggstack -useconffile <state>/ygg.conf -remote-tcp <public>:127.0.0.1:<local>
```

`ygg.conf` is composed on every start from `yggstack -genconf -json` with the
persisted `ygg.key` and the effective peer list. `-autoconf` is never used,
because it silently generates a new identity on every start.

If the sidecar exits unexpectedly, the plugin restarts it with a growing,
capped delay and keeps retrying — including after a restart attempt that
fails — for as long as the platform stays connected. The delay only resets
after the sidecar has stayed `ready` for at least one backoff step, so a
crashing binary cannot restart in a tight loop. `/ygg_info` keeps showing the
last failure reason while this happens.

The peer list comes from `HERMES_YGG_PEERS` when set; otherwise from the bundled
snapshot of [`yggdrasil-network/public-peers`](https://github.com/yggdrasil-network/public-peers).
The snapshot is a bootstrap aid only: Yggdrasil has no bootstrap nodes, and a
nearby peer gives better connectivity.

## Dialing the node

`/ygg_info` prints the node's Yggdrasil address and a dial ticket:

```
ygg://[200:1234:5678:9abc::1]:4242?key=<64-hex-public-key>
```

The ticket is stable while the key is stable. A client resolves the address on
the Yggdrasil network, connects to the public port, and uses `key` to verify the
node's identity out of band.

## Operator commands

| Command | Behavior |
| --- | --- |
| `/ygg_info` | Status, address, public port, ticket, peer count, allowlist count. |
| `/ygg_allow <public-key>` | Authorize one 64-character hexadecimal Ed25519 public key. |
| `/ygg_revoke <public-key>` | Remove a key; its next hello is rejected. |

The allowlist is the union of `allowlist.json` in the state directory and
`HERMES_YGG_ALLOWLIST`. Keys are normalized to lowercase. Invalid entries are
ignored and authorize nobody. An empty allowlist denies every client. The file
is re-read when its identity metadata changes, so manual edits apply without a
restart. Mutation commands refuse a file that is a symlink, not owned by the
current user, or group- or world-writable.

## Wire protocol (protocol 1)

The implementation lives behind the `transport.py` facade, which re-exports
every public transport name:

| Module | Contents |
| --- | --- |
| `transport.py` | Public facade; re-exports the modules below |
| `transport_core/frames.py` | Frame codec, bounded builders and validators, protocol constants |
| `transport_core/auth.py` | Allowlist, challenge and signed hello, per-client quotas |
| `transport_core/prompts.py` | Prompt, catalog-request and attachment parsing, `LineReader` |
| `transport_core/stream.py` | `chunk_text` and one `StreamSession` per exchange |
| `transport_core/config.py` | Environment loading, safe-file helpers, `ChannelConfig` |
| `transport_core/server.py` | `ChannelServer`, the loopback listener |

Each exchange uses one TCP connection. Frames are UTF-8 JSON objects, one per
line, encoded compactly and terminated by a single `\n`. A line longer than
64 KiB fails the exchange with `prompt_too_large`, except on a connection that
negotiated `ui-control`, where `tool`, `tool_wait`, `tool_result`, and
`ui_response` frames are capped at 256 KiB instead. Unknown JSON fields are
ignored.

The server speaks first with a fresh 32-byte nonce:

```json
{"type":"challenge","protocol":1,"nonce":"<64 hex chars>"}
```

The client answers with its first frame:

```json
{"type":"hello","protocol":1,"pubkey":"<64 hex>","nonce":"<same nonce>","sig":"<128 hex>","features":["models","commands","attachments","generative-ui","ui-control","session-delete","file-transfer","file-transfer-binary","managed-files"]}
```

`sig` is the client's Ed25519 signature over the ASCII bytes of
`hermes-ygg-hello/1 <nonce> <pubkey>`, with both values exactly as sent. The
server verifies the frame shape, then the protocol version, then the nonce and
signature, then the allowlist. A rejected hello closes the connection without
reading a prompt and without creating a Hermes event.

Signing a hello:

<!-- The test suite executes this block. Keep it self-contained. -->
```python
# ygg-client-example
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey


def sign_hello(private_key: Ed25519PrivateKey, nonce: str) -> dict:
    public_key = private_key.public_key().public_bytes_raw().hex()
    message = f"hermes-ygg-hello/1 {nonce} {public_key}".encode("ascii")
    return {
        "type": "hello",
        "protocol": 1,
        "pubkey": public_key,
        "nonce": nonce,
        "sig": private_key.sign(message).hex(),
        "features": [],
    }
# ygg-client-example-end
```

An accepted hello is answered on the same connection:

```json
{"type":"hello","protocol":1,"features":["models","model_modes","commands","attachments","generative-ui","ui-control","session-delete","file-transfer","file-transfer-binary","managed-files"]}
```

`features` lists optional capabilities; a feature is active only when both
sides advertise it. An absent or empty array means the base text path only.
Recognized features:

| Feature | Meaning |
| --- | --- |
| `models` | The model catalog request is available. |
| `model_modes` | The catalog may carry per-model mode lists and a `current_mode`; advertised exactly with `models`. |
| `commands` | The slash-command catalog request is available. |
| `attachments` | Prompts may declare and upload attachments. |
| `generative-ui` | The server may emit `tool` frames. |
| `ui-control` | UI `tool`, `tool_wait`, `tool_result`, and `ui_response` frames may use 256 KiB. |
| `session-delete` | The `delete_session` request is available. |
| `file-transfer` | The server may emit `file_ref` offers (inferred MIME types and optional bounded image previews) and serve `file_get` downloads. |
| `file-transfer-binary` | Downloads use the binary mode below instead of base64 `file_data` frames. Advertised only while file serving is available. |
| `managed-files` | The managed-files requests below are available. Advertised only while the shared managed-files handler is available. |

### Model catalog

A client may request the model catalog on a dedicated connection:

```json
{"type":"models","session_id":"default"}
```

The server replies with a bounded catalog:

```json
{"type":"models","providers":[{"slug":"openai","name":"OpenAI","models":["gpt-5.1"],"total_models":1,"is_current":true}],"current_model":"gpt-5.1","current_provider":"openai"}
```

The catalog frame is capped at 64 KiB; invalid provider rows are dropped and
models are trimmed until the frame fits. When `model_modes` is advertised, a
row may also carry `modes`, a mapping from model id to that model's list of
mode names, and the frame may carry a top-level `current_mode` string (mode
names are opaque, at most 8 per model and 32 bytes each, listed only for
models the row carries); both are absent when the gateway's catalog provides
no mode data, which is today's shape. A client switches models by sending a
normal prompt `/model <model> --provider <slug>`; the gateway streams the
switch confirmation as an ordinary turn.

### Command catalog

A client may request the slash-command catalog on a dedicated connection:

```json
{"type":"commands","session_id":"default"}
```

```json
{"type":"commands","commands":[{"name":"model","description":"Switch model","category":"Core","argument_mode":"text","args_hint":"<model>","aliases":["models"]}]}
```

The catalog is capped at 64 KiB and 200 entries; entries with an empty name or
an over-long field are dropped. An unavailable source answers
`command_catalog_unavailable`.

### Prompt

The client sends exactly one prompt:

```json
{"type":"prompt","session_id":"default","text":"hello"}
```

`text` must be a string and non-empty unless the prompt declares attachments.
`session_id` is optional; absent, `null`, blank, or whitespace-only values
become `default`. Any other value must match
`^(?!.*\.\.)[A-Za-z0-9_.-]{1,128}$`.

The server replies with exactly one `start`, zero or more optional frames, and
exactly one terminal frame:

```json
{"type":"start","session_id":"default"}
{"type":"tool","id":"call-1","name":"read_file","arguments":{"path":"/tmp/x"},"truncated":false}
{"type":"delta","content":"Hello"}
{"type":"delta","content":" there"}
{"type":"done","metadata":{"schema":1,"generated_at":"2026-12-08T10:00:00.000Z","latency_ms":42,"model":"gpt-5.1","provider":"openai"}}
```

Delta content is append-only and never repeats text already sent. Each delta
carries at most 16 KiB of UTF-8 content split on character boundaries. The
terminal frame is either `done` or `error`; no frame follows it and the server
closes the connection.

`tool` frames are display data only: they never change delta text or the
terminal outcome. An ordinary frame is capped at 16 KiB. With `ui-control`
negotiated, a UI frame may carry `mode` (`present`, `prompt_user`,
`render_spec`), `title`, `display` (`inline` or `standalone`), and
`request_id`, and is capped at 256 KiB. The optional `done.metadata` object is
validated; malformed or oversized metadata is omitted without failing the turn.

```json
{"type":"error","message":"timeout"}
```

Error values are stable: `invalid_prompt`, `protocol_unsupported`,
`prompt_too_large`, `unauthorized`, `rate_limited`, `too_many_connections`,
`session_busy`, `response_too_large`, `timeout`, `internal_error`,
`command_catalog_unavailable`, `invalid_attachment`, `attachment_too_large`,
`attachment_rejected`, `file_unavailable`, `session_delete_unavailable`,
`managed_files_unavailable`, `invalid_path`, `path_forbidden`, `not_found`,
`not_a_file`, `not_a_directory`, `conflict`, `directory_not_empty`,
`file_too_large`, and `io_error`.
Error frames carry no paths, stack traces, or secrets.

### Attachments

When `attachments` is negotiated, a prompt may declare files and then upload
their bytes as base64 `attachment` frames after the prompt line:

```json
{"type":"prompt","session_id":"default","text":"look","attachments":[{"id":"a1","name":"report.txt","mime":"text/plain","size":11}]}
{"type":"attachment","id":"a1","data":"aGVsbG8gd29ybGQ="}
```

Limits: at most 10 attachments, 10 MiB each, 25 MiB in total, and each encoded
line stays within 64 KiB. Every declared id must receive exactly its declared
size; duplicate, unknown, missing, malformed, or oversized data rejects the
prompt with `invalid_attachment` or `attachment_too_large` before the assistant
is invoked. A server that cannot pass attachments to the gateway answers
`attachment_rejected`.

### UI control

When `ui-control` is negotiated, the server may emit a UI `tool` frame followed
by `tool_wait`; the client answers on the same connection:

```json
{"type":"tool_wait","request_id":"req-1","tool_call_id":"call-1","mode":"prompt_user"}
{"type":"ui_response","request_id":"req-1","tool_call_id":"call-1","response_type":"answer","payload":{"value":"yes"}}
{"type":"tool_result","request_id":"req-1","tool_call_id":"call-1","mode":"prompt_user"}
```

`response_type` is `answer` for `prompt_user` and `spec_validation` for
`render_spec`. A response is accepted only when its request id, tool-call id,
and response type match a pending call on the current connection. Duplicate,
wrong-request, and post-terminal responses are ignored; `tool_wait` and
`tool_result` are idempotent and never terminate the turn.

Hermes' built-in `clarify` tool renders through the same UI: each native
clarify question arrives as a `prompt_user` card (choices, multi-select,
free-text "Other", Skip, Cancel) and the answer resolves the clarify in the
same turn. When no stream can render the card, the gateway falls back to its
text clarify prompt.

### File offers and downloads

When `file-transfer` is negotiated, the assistant may offer files before the
terminal frame:

```json
{"type":"file_ref","id":"file-1","name":"report.txt","mime":"text/plain","size":11,"sha256":"<64 hex>"}
```

`serve_files` infers each offer's `mime` from the file name (default
`application/octet-stream`). For PNG, JPEG, GIF, or WebP images within the
shared preview limits, `file_ref` may also carry an optional `preview`: a
standard-base64 JPEG thumbnail of at most 32768 characters generated off the
event loop through `hermes-channel-common`. If preview generation fails, the
preview is invalid, or adding it would exceed the 64 KiB line cap, the server
omits `preview` and still sends the offer and digest. Tool results contain
only the offered names and sizes, never preview bytes, host paths, or digests.

Nothing is transferred until the client asks. A download uses a dedicated
connection, completes the signed hello, and sends one request:

```json
{"type":"file_get","file_id":"file-1","offset":0}
```

The server answers with one or more `file_data` frames and honors the offset:

```json
{"type":"file_data","file_id":"file-1","offset":0,"data":"aGVsbG8gd29ybGQ=","eof":true}
```

Only files offered to that authenticated client are served; ids are scoped to
the client, offsets must be below the declared size, chunks are at most 36 KiB
decoded, and a file above 256 GiB is never offered. Each client's live offers
are bounded independently, so one client finishing or exceeding its offer
budget never removes another client's offer. Offers expire 15 minutes after
they are created. An unknown, expired, displaced, or foreign id answers
`file_unavailable`. Every offer carries a streamed
SHA-256 `sha256` digest (no size gate); verify the assembled file after
either mode.

When `file-transfer-binary` is also negotiated, a download instead switches
the dedicated connection to a counted raw stream: one `file_data_start`
header line (`file_id`, `offset`, `size`, `remaining`), then exactly
`remaining` raw file bytes with no base64 or per-chunk framing, then the
server closes the connection. Refusals stay pre-payload `file_unavailable`
frames; a connection that ends early is resumed by re-sending the current
local length as `offset`. Server download writes that make no progress for
30 seconds are aborted and remain resumable. Without the binary feature,
the text `file_data` mode above is unchanged.

### Managed files

When `managed-files` is negotiated, signed-in clients can browse and manage
host files over dedicated connections. The server advertises `managed-files`
in its hello only when the shared managed-files library loads and a usable
policy handler can be built (an import or policy failure leaves the feature
unadvertised). Each operation opens one connection, completes the signed
hello, and sends one UTF-8 JSON request frame of at most 64 KiB:

```json
{"type":"files_list","path":"/home/operator"}
{"type":"files_read","path":"/home/operator/report.txt"}
{"type":"files_upload","path":"/home/operator/report.txt","size":11}
{"type":"files_mkdir","path":"/home/operator/new/nested"}
{"type":"files_delete","path":"/home/operator/old","recursive":true}
```

The connection is dedicated to that request; no prompt is created, no agent
turn runs, and no prompt quota or session state is consumed. Malformed JSON,
missing fields, unknown request types, or wrong field types answer
`invalid_prompt`; a path string containing NUL, an invalid UTF-8 path value, or
a path over 4096 UTF-8 bytes answers `invalid_path`; a request line over
64 KiB answers `prompt_too_large`; all end the exchange before any filesystem
operation. Managed-files requests are refused with
`managed_files_unavailable` unless the client hello also listed `managed-files`
and the server handler is available.

Paths are confined to the policy roots: `Home` plus the plugin served-files
folder (`HERMES_YGG_FILES_DIR` / config `files_dir`) when it is an existing
readable directory, or one locked root via `HERMES_DASHBOARD_FILES_ROOT` or a
hosted `/opt/data` (`HERMES_HOME=/opt/data`). When locked, `can_change_path`
is false and only the `Files` root is returned. Multiple profiles may configure
the same `files_dir`: only served files under it are shared, while each profile
keeps its own state directory, key/address, allowlist, sidecar, and marker.
Concurrent managed-files mutations across profiles sharing one root are
serialized through the shared library's per-user runtime locks outside the
served root; upload commits fail with `conflict` if the target changed since the
upload began, competing uploads to the same new path yield one success and one
`conflict`, and `.hermes-upload-*` temp names are hidden from listings and
refused for direct access. No profile state, lock, or ownership marker is
written inside `files_dir`; same-user profiles are the supported coordination
scope (cross-user shared roots are unsupported unless users coordinate through
matching lock-directory permissions). Credential paths such as `.env` and
`~/.ssh` are hidden from listings and refused with `path_forbidden`.
A blank or whitespace-only path resolves to the shared policy default root
(`Home` unless locked), not `invalid_path`; the shared operations then apply
their normal rules (for example reading the root directory answers
`not_a_file`).

`files_list` accepts an optional string `path` (default: home, and a blank
path also selects the default root) and answers with one newline-terminated
frame capped at 256 KiB and 1000 entries:

```json
{"type":"files_list","path":"/home/operator","parent":null,"can_change_path":true,"roots":[{"label":"Home","path":"/home/operator"},{"label":"Served files","path":"/srv/ygg-files"}],"entries":[{"name":"docs","path":"/home/operator/docs","is_directory":true,"size":null,"mtime":1765000000.0,"mime_type":null},{"name":"report.txt","path":"/home/operator/report.txt","is_directory":false,"size":11,"mtime":1765000000.0,"mime_type":"text/plain"}]}
```

Excess entries are omitted and the frame carries `"truncated":true` when the
1000-entry or 256 KiB bound is reached. Entries are sorted directories first,
then by name; each entry carries `name`, `path`, `is_directory`, optional
`broken_link`, `size`, `mtime`, and `mime_type`.

`files_read` answers with a pre-payload error frame or one `files_read_start`
JSON line followed by exactly `size` raw bytes in at most 256 KiB chunks, then
closes the connection:

```json
{"type":"files_read_start","path":"/home/operator/report.txt","name":"report.txt","size":11,"mime_type":"text/plain"}
```

Refusals (`invalid_path`, `not_found`, `path_forbidden`, `not_a_file`,
`file_too_large`, `io_error`) precede every content byte. Files over 100 MiB
fail `file_too_large` (exactly 100 MiB is allowed). A write that makes no
progress for 30 seconds is aborted and the connection closes.

`files_upload` validates path and `size` through the shared library before any
body byte is accepted and before sending `files_upload_ready`:

```json
{"type":"files_upload_ready","path":"/home/operator/report.txt"}
```

The client then sends exactly `size` raw bytes; the server atomically replaces
the destination and replies:

```json
{"type":"files_upload","path":"/home/operator/report.txt","entry":{"name":"report.txt","path":"/home/operator/report.txt","is_directory":false,"size":11,"mtime":1765000000.0,"mime_type":"text/plain"}}
```

Refusals (`invalid_path`, `path_forbidden`, `conflict`, `file_too_large`,
`io_error`) send only an error frame before `files_upload_ready`. A zero or
non-positive size answers `invalid_prompt`; a size over 100 MiB answers
`file_too_large` (exactly 100 MiB is allowed). Extra bytes sent after the
declared size are not written and the exchange ends. A short, aborted, or
stalled upload (30-second idle timeout) removes the temporary file, leaves any
existing destination unchanged, and sends an error when the connection still
allows writing.

`files_mkdir` creates the directory and its missing parents and replies with
its canonical path and entry metadata:

```json
{"type":"files_mkdir","path":"/home/operator/new/nested","entry":{"name":"nested","path":"/home/operator/new/nested","is_directory":true,"size":null,"mtime":1765000000.0,"mime_type":null}}
```

`files_delete` requires boolean `recursive` and replies after removing the
target:

```json
{"type":"files_delete","path":"/home/operator/old","deleted":true}
```

Deleting a directory without `recursive:true` answers `directory_not_empty`;
sensitive paths, filesystem roots, and allowed policy roots answer
`path_forbidden`. Limits: 100 MiB per file, 256 KiB/1000-entry listings, 64 KiB
request frames, 256 KiB raw stream chunks, and 30-second transfer idle
timeouts. Managed filesystem work and listing frame construction run off the
event loop; paths and file contents are never logged. Malformed handler
metadata yields `internal_error`; unexpected filesystem `OSError`s map to
`io_error` and other unexpected failures to `internal_error`.

### Session deletion

When `session-delete` is negotiated, the client may delete the agent-side
session on a dedicated connection:

```json
{"type":"delete_session","session_id":"default"}
{"type":"delete_session","session_id":"default","deleted":true}
```

`deleted:false` means the agent session was already absent and counts as
success. A prompt in flight for the same pair answers `session_busy`; an
unsupported server answers `session_delete_unavailable`.

## Sessions and limits

The pair of authenticated client public key and session id identifies one
conversation; reconnecting with the same pair continues it. Only one prompt per
pair may be in flight; a second prompt for the same pair receives
`session_busy` and the first stream continues. Different pairs run
independently.

| Limit | Default |
| --- | --- |
| Request deadline (hello plus prompt) | 30 seconds |
| Concurrent connections, including unauthenticated | `HERMES_YGG_MAX_CONNECTIONS` (64) |
| Prompts in flight per client key | `HERMES_YGG_MAX_PROMPTS_PER_CLIENT` (2) |
| Prompts per client key in a sliding 60-second window | `HERMES_YGG_MAX_PROMPTS_PER_MINUTE` (30) |
| Assistant bytes per turn | `HERMES_YGG_MAX_RESPONSE_BYTES` (4 MiB) |
| Turn duration | `HERMES_YGG_TURN_TIMEOUT` (600 seconds) |

Exceeding the per-client prompt limit (or the connection limit) answers
`too_many_connections`; the error code is the same for both bounds, and only
the per-client case leaves the first stream running. Rejected hellos consume no
prompt quota. A turn that exceeds its byte budget ends with a single
`response_too_large` terminal error.

### Close and Stop behavior

- A fully closed client connection during a prompt stops the stream and
  requests cancellation of the active Hermes turn for that client key and
  session through Hermes' adapter cancellation seams; protocol 1 adds no cancel
  frame. No terminal frame is written, late output from the stopped turn is
  discarded, and the stopped turn is not recorded as completed.
- While server-side cancellation settles, the client key and session slot stay
  reserved for up to 5 seconds. A prompt sent for the same pair during that
  window receives `session_busy`; after the slot is released, a later prompt is
  accepted. Unrelated sessions continue normally.
- Cancellation is bounded: if the running Hermes version exposes no supported
  cancellation seam, cancellation raises, or it does not confirm within the
  bound, the server still releases the slot after the wait so the session can
  continue, while residual output from the stopped turn stays suppressed. Older
  clients may see `session_busy` right after Stop and need to retry.
- Closing only the write side (a TCP half-close) is not a stop: the server
  still delivers the complete response and does not cancel the turn.

## Security model

- The public Yggdrasil network is untrusted; any node can reach the public port.
- The authorization boundary is the signed hello plus the allowlist of client
  Ed25519 public keys, checked before the prompt is read. It fails closed.
- Yggdrasil already encrypts traffic between nodes end to end; protocol 1 adds
  no TLS layer.
- The listener binds to `127.0.0.1` only. `yggstack -remote-tcp` exposes it on
  the node's Yggdrasil address; ordinary host interfaces expose nothing.
- State and key files are private (`0700`/`0600`), written atomically, and
  validated fail-closed. Logs never include private keys, prompt text, or
  response text.
- There are no unsolicited messages: a reply is delivered only into the
  connection that asked for it.

## Minimal client walkthrough

1. Read the ticket from `/ygg_info`; the node address is the bracketed IPv6
   address and the port follows it.
2. Connect over TCP to `[address]:port`.
3. Read the `challenge` frame.
4. Build the hello with the signing example above and send it as one line.
5. Read the server `hello`; a `error` frame means the key is not allowlisted or
   the signature did not verify.
6. Send one prompt line.
7. Read `start`, then every `delta` until `done` or `error`; concatenate delta
   content in order.
8. Keep `session_id` to continue the conversation on a later connection.

A complete client must also verify the `key` in the ticket against the node's
public key when that matters to the application.

## Development

```bash
python3 -m pytest -q
python3 -m compileall -q .
openspec validate --all
```

`transport.py`, `transport_core/`, `tools_names.py`, `results.py`,
`hashing.py`, `files.py` and `sidecar/` never import Hermes; the shared
Hermes-free behavior lives in `hermes_channel_common`. `gateway_adapter.py`
holds the thin platform adapter and imports the gateway only inside `register`.

| Module | Contents |
| --- | --- |
| `gateway_adapter.py` | Thin Yggdrasil platform adapter built on `hermes_channel_common` |
| `tools.py` | UI tools and the retained `present` task |
| `tools_names.py` | Platform name, tool prefix; delegates naming rules to the library |
| `results.py` | Re-exports the library's compact `{"ok": ...}` tool-result JSON |
| `files.py` | `serve_files` tool and the per-client offer registry |
| `hashing.py` | Re-exports the library's streamed SHA-256 helper |
| `sidecar/` | Managed `yggstack` download, config, supervision |
