# After installing the Yggdrasil Channel

The plugin is enabled. One step remains, and it is not an action the agent can
perform from inside the gateway.

## Platform switch

Enable the platform before restarting; without it the plugin loads but the
Yggdrasil listener and `yggstack` sidecar do not start.

```bash
hermes config set gateway.platforms.ygg.enabled true
```

## Restart is an external action

The gateway restart is performed by the operator or by the host, outside the
running gateway process. Do not ask the agent to restart the gateway and do not
attempt it from a tool call.

If a tool or command reports `gateway_lifecycle_block`, that refusal is expected:
the gateway protects itself from restarting under an active turn. The operator
or the host performs the restart through the normal host or service-manager
path.

## Shared library dependency

Installing or enabling this plugin is the only install step: Hermes prepares
its Python dependencies from `pyproject.toml`, including
`hermes-channel-common>=0.5`. The shared package resolves from the plugin's
`[tool.uv.sources]` git source with no `rev`, `tag`, or `branch`.
There is no separate shared plugin install or pinned SHA. Updating the plugin
re-resolves the floating shared package without changing the declared
`hermes-channel-common>=0.5` requirement, so no new dependency-consent prompt is
introduced; startup reports a clear diagnostic naming `hermes-channel-common`
if an old shared copy without the external-state helpers is loaded. Update
publication works while the gateway runs; if Hermes does not hot-activate the
new Python code, a normal host restart loads it.

## After the restart

1. Open the gateway and run `/ygg_info`. The status should become `ready` and the
   output should include the Yggdrasil address, public port, and dial ticket.
2. The first start downloads the pinned `yggstack` binary, verifies its SHA-256
   digest, and creates a persistent identity. A download failure leaves the
   status `unavailable` and `/ygg_info` names the failing step; set
   `HERMES_YGG_BIN` to a local executable for an offline host. Migrated or
   existing `yggstack/` binaries are still verified against the pinned digest
   and stamp before execution.
3. Authorize the first client with `/ygg_allow <public-key>`. The key is the
   client's 64-character hexadecimal Ed25519 public key.
4. Have the client connect with the ticket from `/ygg_info` and sign the
   challenge. A correctly signed and allowlisted hello completes a turn; an
   `unauthorized` error means the key is not allowlisted or the signature did
   not verify.

State lives outside the plugin checkout in a profile-scoped external directory:
`~/.hermes/plugin-state/ygg-channel` for the default profile and
`~/.hermes/profiles/<profile>/plugin-state/ygg-channel` for profile installs.
`ygg.key`, `ygg.conf`, `allowlist.json`, the managed `yggstack/` tree, and the
private `yggstack.managed.json` sidecar marker live there, so the plugin
checkout stays free of mutable state. Startup claims the directory for the
profile/plugin scope (`.hermes-state-owner.json`), tightens owned permissive
paths automatically without manual `chmod` or state moves, and fails closed on
symlinked, foreign-owned, unrepairable, or malformed state or on a directory
already owned by another profile/scope. `HERMES_YGG_STATE_DIR` overrides the
location, but any override resolving inside the plugin directory is rejected
with a diagnostic naming the setting and path. `HERMES_YGG_BIN` still works
without disabling default external state or legacy migration.

By default the loopback listener uses an OS-assigned ephemeral port
(`HERMES_YGG_LOCAL_PORT=0`), mapped from the configured public port (`4242`) by
the sidecar, so multiple profiles run concurrently without port conflicts; an
explicit non-zero local port is honored exactly and an occupied explicit port
fails startup naming the setting and port.

On first start over a legacy plugin-local layout (with no
`HERMES_YGG_STATE_DIR` override), `ygg.key`, `ygg.conf`, `allowlist.json`, and
the verified `yggstack/` tree are migrated automatically; existing external
entries win, unsafe entries are skipped, and repeated starts are idempotent. If
the plugin is disabled, Hermes loads no code: enable or load it once to migrate
before deleting or updating a disabled legacy copy. For a legacy 0.16.x
install, stop the gateway once from the host before the first update to avoid
racing its unmarked old sidecar, then start normally; after that standard
updates need no stop, chmod, cleanup, or environment steps.

`hermes plugins remove` deletes only the plugin checkout; external state stays
owner-only and is reused on reinstall. To reset identity/data explicitly per
profile (other profiles are untouched):

```bash
rm -rf "${HOME}/.hermes/plugin-state/ygg-channel"
rm -rf "${HOME}/.hermes/profiles/<profile>/plugin-state/ygg-channel"
```

Multiple profiles may share one `HERMES_YGG_FILES_DIR`. Only served files are
shared: each profile keeps its own state directory, key/address, allowlist, and
sidecar, while concurrent managed-files mutations across the shared root are
serialized through the shared library's per-user locks outside the served root
(upload commits report `conflict` when the target changed, `.hermes-upload-*`
temp names are hidden and refused, and no profile state, lock, or ownership
marker is written inside `files_dir`). Same-user profiles are the supported
coordination scope; cross-user shared roots require matching lock-directory
coordination.
