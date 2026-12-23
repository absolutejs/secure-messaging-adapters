# `@absolutejs/secure-messaging-redis`

An atomic Redis `SecureMessagingStore` for operators deliberately using Redis as
durable primary storage. Lua scripts commit sealed MLS state, replay receipts,
and encrypted outbox entries as one transition. Every tenant uses a Redis Cluster
hash tag so all transaction keys occupy one slot.

```ts
const redis = createClient({ url: process.env.REDIS_URL });
await redis.connect();

const store = createRedisSecureMessagingStore({
  client: createNodeRedisSecureMessagingClient(redis),
  deviceId: authenticatedDevice.id,
  durability: {
    mode: "aof",
    replicaFsyncs: 1,
    timeoutMilliseconds: 5_000,
  },
  tenantId: authenticatedTenant.id,
});
```

An ioredis wrapper is also exported. Configure AOF and RDB persistence,
replication, backups, and `maxmemory-policy noeviction`. A cache or evicting Redis
deployment is unsafe for MLS state. PostgreSQL is the default recommendation.

Durability is mandatory and explicit. `aof` uses Redis 7.2+ `WAITAOF` after
each successful mutation and fails closed unless the local AOF plus the requested
replica AOF count acknowledge it. `replicated` uses `WAIT`, which reduces but
does not eliminate failover data loss. `memory` performs no acknowledgement and
must be limited to tests or deliberately lossy development environments. A
durability timeout is an ambiguous commit: reload state before retrying.
The adapter reports this boundary as
`SecureMessagingDurabilityUncertainError`. Resolve the authoritative primary and
call `resolveSecureMessagingStoreCommit()` with the intended conversation and
expected revision; retry only when it returns `retry`. `applied` means the exact
conversation and its atomic replay/outbox effects already committed, while
`conflict` must never be overwritten.

Sentinel operators should also configure `min-replicas-to-write` and
`min-replicas-max-lag` so an isolated former primary stops accepting mutations.
That admission gate reduces the unsafe partition window but does not replace
`WAIT`/`WAITAOF`, authoritative-primary resolution, or uncertainty handling.

Create application users from the exported least-privilege contract instead of
granting command categories or using the legacy default user:

```ts
const permissions = createSecureMessagingRedisAclRules();
await admin.call(
  "ACL",
  "SETUSER",
  username,
  "reset",
  "on",
  `>${generatedPassword}`,
  ...permissions,
);
```

The default profile grants no Pub/Sub channels, scopes keys to
`absolute:secure-messaging:*`, denies every command category, and restores only
the connection, read, Lua-internal mutation, and durability commands used by
this adapter. Custom prefixes must contain only ASCII letters, digits, colon,
underscore, and hyphen so ACL glob metacharacters cannot widen key access.

The built-in node-redis and ioredis wrappers are for a direct standalone or
Sentinel-managed primary connection. Although the hash tag keeps Lua keys in one
Redis Cluster slot, a keyless `WAIT` or `WAITAOF` sent through a generic Cluster
router is not proven to use that same primary connection. Cluster operators must
provide a custom `SecureMessagingRedisClient` that pins `eval` and durability
acknowledgement to the same shard connection; this is an independent-review
target, not an inferred guarantee.

Inbound replay receipts use absolute expiry. Tenant and device IDs jointly bind
the Redis Cluster namespace because each device has distinct MLS state.
Conversation state and outbox entries do not expire and must never be evicted.
Run the shared conformance suite after failover and restore drills.

Licensed under Apache-2.0.

## Timeouts and health

Each command has `commandTimeoutMs` to finish (default 10 seconds). `WAIT` and
`WAITAOF` get their own timeout added on top. A write that misses its deadline
is reported as durability uncertain, because it may have applied.

With `@absolutejs/secure-messaging` 0.7.2 or later, the `/health` checks read
Redis error words beneath the uncertain wrapper: `NOAUTH` and `WRONGPASS` as
refused credentials, `READONLY` as read-only, `OOM` as full, and `LOADING` or
`BUSY` as busy. Stored data, or a script reply, that can't be decoded is
reported as `invalid`.

## Secure Messaging 0.8

Stop older writers and reconcile all pending frames offline before cutover. Preserve dispatch state, queue order and review history together on restore. A lost acknowledgement requires the same transport deduplication record. Denials and expiry survive restarts. Only reviewed discard can remove expired work. Run the shared conformance suite with a fresh namespace per scenario.

Use persistent Redis with append-only writes, durable acknowledgements, no eviction and a fresh ordered queue after migration. Memory-only mode is for synthetic tests.

## Secure Messaging 0.9

Before switching clients, stop older writers and reconcile outstanding frames offline. Preserve the dispatch journal, review history and exact outbox IDs across upgrades and conversation removal. Isolate durable storage per tenant and device. Use live authorization, verified rejoin and privileged review callbacks. Recover a claim only after confirming the former worker has stopped and all pending writes have drained.
Use persistent Redis with no eviction and durable AOF acknowledgements. Never expire conversation claims.

## Secure Messaging 0.10

Stop old clients and reconcile outstanding frames and package claims offline. Preserve the dispatch journal. Verify enrollment for each current device and use fresh packages. Require exact device and enrollment revisions for invitations and replacement. Configure a shared durable directory independently of per-device conversation storage. Block application traffic until revoked members have been removed or replaced. See the Secure Messaging 0.10 migration guide.

## Secure Messaging 0.11

Keep the transactional enrollment and recovery store outside the conversation restore domain. Stop legacy writers and follow the core offline adoption guide. Verify authority continuity against independent evidence before allowing access. If history cannot be reconciled, retire the old scope and require fresh enrollment and invitations.
