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
re-resolves the floating shared package.

## After the restart

1. Open the gateway and run `/ygg_info`. The status should become `ready` and the
   output should include the Yggdrasil address, public port, and dial ticket.
2. The first start downloads the pinned `yggstack` binary, verifies its SHA-256
   digest, and creates a persistent identity. A download failure leaves the
   status `unavailable` and `/ygg_info` names the failing step; set
   `HERMES_YGG_BIN` to a local executable for an offline host.
3. Authorize the first client with `/ygg_allow <public-key>`. The key is the
   client's 64-character hexadecimal Ed25519 public key.
4. Have the client connect with the ticket from `/ygg_info` and sign the
   challenge. A correctly signed and allowlisted hello completes a turn; an
   `unauthorized` error means the key is not allowlisted or the signature did
   not verify.

State lives in `HERMES_YGG_STATE_DIR` (the plugin directory by default):
`ygg.key`, `ygg.conf`, `allowlist.json`, and the managed `yggstack/` binary.
Keep that directory private and back it up if the node identity matters.
