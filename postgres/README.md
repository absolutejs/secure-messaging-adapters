# `@absolutejs/secure-messaging-postgres`

The recommended production `SecureMessagingStore` for AbsoluteJS. One database
transaction atomically commits sealed MLS state, an inbound replay receipt, and
encrypted outbox entries. Conversation updates use revision compare-and-swap.

```ts
import postgres from "postgres";
import {
  createPostgresJsSecureMessagingClient,
  createPostgresSecureMessagingStore,
} from "@absolutejs/secure-messaging-postgres";

const sql = postgres(process.env.DATABASE_URL!);
const store = createPostgresSecureMessagingStore({
  client: createPostgresJsSecureMessagingClient(sql),
  deviceId: authenticatedDevice.id,
  durability: "local-wal",
  tenantId: authenticatedTenant.id,
});
```

`createNodePostgresSecureMessagingClient(pool)` supports `pg` pools without
making either driver a runtime dependency.

`durability` is mandatory. `local-wal` forces `synchronous_commit=on` for every
adapter transaction, regardless of a weaker session or database default.
`synchronous-replica` forces `synchronous_commit=remote_apply` and must only be
used with an intentionally configured synchronous standby. It can block when
that standby is unavailable, so rehearse failover and define an operator-owned
availability policy instead of weakening durability silently.
Both modes fail closed when PostgreSQL reports `fsync=off`; the replica mode
also rejects an empty `synchronous_standby_names` setting.

For a fresh installation apply the combined `SECURE_MESSAGING_POSTGRES_MIGRATION`
or both SQL exports in order. The original `./migrations/postgres.sql` remains
migration 001. Preserve its checksum. Apply `./migrations/dispatch.sql` as a
separate migration after draining legacy work and before starting 0.8 writers.
Both migrations are idempotent. Call `deleteExpiredInbound()` repeatedly from a maintenance job
until it returns zero.

Tenant/device scope, conversation, message, and queue identifiers are SHA-256
digested before use as keys. Device scope is mandatory because two devices hold
different MLS state for the same conversation. Delivery routing metadata and
encrypted frames remain visible to the database; message plaintext and unsealed
MLS state do not.

Run `@absolutejs/secure-messaging-store-conformance` against an isolated tenant
after database upgrades and restore drills.

This release accepts the `@absolutejs/secure-messaging@0.6` store contract and
classifies mutation response loss as `SecureMessagingDurabilityUncertainError`.
Reconnect to the authoritative database and call
`resolveSecureMessagingStoreCommit()` before retrying a conversation commit.

Licensed under Apache-2.0.

## Timeouts and health

Each statement has `statementTimeoutMs` to finish (default 30 seconds). A
single statement gets a client-side deadline, and a transaction also sets
`statement_timeout` so PostgreSQL cancels the work. A write that misses its
deadline is reported as durability uncertain, because it may have applied:
reload state before retrying.

With `@absolutejs/secure-messaging` 0.7.2 or later, the `/health` checks report
the driver's real reason beneath the uncertain wrapper (refused password,
unreachable host, missing tables, read-only). A stored row that can't be decoded
is reported as `invalid`, not as an outage.

## Secure Messaging 0.8

Stop older writers and reconcile all pending frames offline before cutover. Preserve dispatch state, queue order and review history together on restore. A lost acknowledgement requires the same transport deduplication record. Denials and expiry survive restarts. Only reviewed discard can remove expired work. Run the shared conformance suite with a fresh namespace per scenario.

Apply migrations/002_dispatch.sql after 001. For application writes import createPostgresMessagingLedger and MESSAGING_LEDGER_SCHEMA_SQL from @absolutejs/secure-messaging-postgres/ledger on the server. Apply the schema once, then pass a Reliability transaction runner, tenantId, deviceId and a protected codec whose seal and open authenticate the supplied context with host-managed keys. Keep pending() and resolve() behind fresh operator authorization. Confirm only with the original verified binding and replies, or record verified no-effect and issue fresh authorization. Keep old keys available for replay. Run bash postgres/tests/verifyStores.sh from the workspace root for disposable database tests.

## Secure Messaging 0.9

Before switching clients, stop older writers and reconcile outstanding frames offline. Preserve the dispatch journal, review history and exact outbox IDs across upgrades and conversation removal. Isolate durable storage per tenant and device. Use live authorization, verified rejoin and privileged review callbacks. Recover a claim only after confirming the former worker has stopped and all pending writes have drained.

## Secure Messaging 0.10

Stop old clients and reconcile outstanding frames and package claims offline. Preserve the dispatch journal. Verify enrollment for each current device and use fresh packages. Require exact device and enrollment revisions for invitations and replacement. Configure a shared durable directory independently of per-device conversation storage. Block application traffic until revoked members have been removed or replaced. See the Secure Messaging 0.10 migration guide.

Apply the exported migrations/enrollment.sql (003) separately after 001 and 002. Leave the original migrations intact. The new empty tables grant no access. Use createPostgresEnrollmentStore with a trusted client and explicit local-wal or synchronous-replica durability. Pass the result to createMessagingDirectory on the host. Share it across the tenant. Keep database roles and backup access restricted. Restore all journals together, including grant IDs, package fingerprints and revocations. Do not truncate or expire these tables.

Each operation serializes against the tenant row. Use a dedicated transaction connection and a primary with fsync enabled. Choose synchronous-replica when failover must preserve acknowledged operations. For an uncertain commit inspect the approval ID and reconcile the conversation and transport before starting any new attempt. Never reuse the package.

## Secure Messaging 0.11

Keep the transactional enrollment and recovery store outside the conversation restore domain. Stop legacy writers and follow the core offline adoption guide. Verify authority continuity against independent evidence before allowing access. If history cannot be reconciled, retire the old scope and require fresh enrollment and invitations.

## Independent recovery checkpoints (0.5.2)

This opt-in enrollment store requires Secure Messaging 0.11. Keep conversation storage, enrollment and checkpoint recovery independent. Use two separately operated PostgreSQL clusters for enrollment and checkpoints. A second schema or database on the same cluster is rejected. Different cluster IDs alone cannot prove separate backups, credentials or administrators.

### Offline provisioning

1. Fence every writer, including old clients. Obtain each cluster's system_identifier as **text** from pg_catalog.pg_control_system() through trusted provisioning. Pin it in deployment configuration. Supply separate least-privilege clients, fixed trusted search paths and bounded connection, statement and lock timeouts. Each role needs access to this identity function. Keep credentials in the host secret manager.
2. With migration roles call provisionMessagingRecovery({ enrollment, checkpoints }) with two objects containing client, clusterId and durability (local-wal or synchronous-replica). This verifies identities and installs 004_checkpoint.sql on the checkpoint cluster and 003_enrollment.sql on enrollment. Each step is transactional and repeatable. A partial installation requires completion before use. For runtime allow SELECT, INSERT and UPDATE on the respective state tables and only INSERT on checkpoint history. Protect and retain that history independently. No user content belongs in review references.
3. Configure runtime clients separately. The checkpoint backend can instead implement MessagingCheckpointBackend with durable linearizable reads, atomic compare-and-set on the exact prior token, unique tokens and append-only history including reviews. Return null only for verified absence. Throw on outage. Never bootstrap a missing tenant automatically.

```ts
const authority = createCheckpointedEnrollmentStore({
  ...enrollment,
  checkpoints: createPostgresMessagingCheckpoints(checkpointDatabase),
  maxEntries: 10_000,
  maxBytes: 32 * 1024 * 1024,
  verifyContinuity,
  verifyReview,
});
const directory = createMessagingDirectory({
  ...directoryOptions,
  store: authority.store,
  recovery: authority.recovery,
});
```

verifyContinuity(tenantId) must check current host permission to use this authority generation and the independent checkpoint cluster's continuity. Fail closed during recovery. verifyReview(inventory, decision) must independently authenticate the operator, verify the writer fence and confirm the exact tenant, prior token, observed digest, decision and evidence. Never derive approval solely from inspect. Do not expose the backend or administrative methods to clients.

4. Run inspect(tenantId) offline. Independently verify all enrollment records, revocations, consumption history and conversation anchors. Call review(tenantId, decision) with decision set to adopt only for an independently verified initial state, expectedToken null, expectedDigest matching observed, workersStopped true, actorId, reason and evidence. Include empty tenants. Resume exclusively through this store. Never mix uncheckpointed writers with this path.

### Recovery and operations

Every transaction verifies a bounded full tenant scan before work and again before commit. Count limits include every stored entry. Byte limits include UTF-8 key digests and values. The maximum settings are 100,000 entries and 1 GiB. Choose substantially smaller limits based on load. Allow for growing history and database overhead. Exceeding a limit fails closed. Review capacity before adjusting limits. Avoid network work inside the transaction callback and await every operation.

Before a changed transaction commits, the independent cluster stores both candidate and previous digests. It confirms the new digest only after commit. A lost acknowledgement can leave a pending checkpoint. On failure stop writers, inspect both histories and verify the actual commit outcome externally. Use decision recover and the exact current head token with the same review fields. Only the known prior or prepared state can be accepted. Restore independently verified data first if the observed state conflicts. Never retry an uncertain application operation automatically. A restored checkpoint cluster cannot establish its own freshness. If either history cannot be reconciled, retire the scope, re-enroll devices and require fresh invitations.

Use authority.monitor(tenantId) for a single tenant. Register its health definition with Health, register collect with Metrics and pass the event from incident(key) to Incidents applyIncidentEvent. Persist incident decisions through the host's existing delivery store. These probes each perform a scan. Schedule them at a bounded cadence, use distinct registries or aggregate across tenants, and keep detailed review records private. Run bash postgres/tests/verifyStores.sh from the workspace for isolated restore and interrupted-commit drills.
