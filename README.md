# `@iliad/realtime`

Framework-neutral, credential-policy-neutral realtime client lifecycle. The
package owns connection state, bounded reconnect, generation fencing, safe
event dispatch, cleanup, and consumer-supplied authoritative resynchronization.

Hosts supply opaque credentials and decide how a credential is transported by
their socket factory. The package does not decode, validate, mint, refresh,
log, persist, or transport credentials on its own. It has no UI framework,
domain, transport-provider, authentication-provider, or application
dependency.

An abnormal disconnect follows the generic lifecycle rule: bounded reconnect,
host-provided authoritative resynchronization, and only then creation of the
replacement socket generation. A failed resynchronization leaves the client
degraded and never promotes a replacement socket.

## Public API

The root export provides `createRealtimeClient` and the lifecycle, socket,
credential-provider, resynchronization, diagnostics, and subscription types in
`src/types.ts`. Credential values are opaque. The host-provided socket factory
owns transport, while the host-provided resynchronization callback owns domain
and security behavior.

## Development

```sh
pnpm install --frozen-lockfile
pnpm typecheck
pnpm test
pnpm check:boundaries
pnpm build
pnpm format:check
```

Tests use fake sockets, deterministic timers, injected credentials, and an
injected resynchronization callback. They require no consumer repository,
browser, external service, or network at test time.

## Provenance

This repository is a bounded extraction from `ntomono01`:

- source main SHA: `e7782b5f18682a0da6528ff3cc95f6097a0fcb37`
- REALTIME-01B merge SHA: `4eeac4ed0c85a6638aba37f7c9a07cba4da7796a`
- source path: `packages/realtime`
- source package version: `0.1.0`
- source Git tree: `bc80ef5e673b185c39dd4657a7e3b6807cb0bf1f`
- source archive SHA-256: `dd2fb86b6ea23749540f3dba3dad110c970938ee1fcde78db978b17793d1e2de`
- extraction date: `2026-08-09`

The extraction does not rewrite or remove the source package. No license is
asserted or added by this extraction.

Reconnect attempts accumulate across short-lived socket opens. The budget resets after 30 seconds of continuous connection or an explicit stop and restart.
