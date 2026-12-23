# `@absolutejs/secure-messaging-store-conformance`

Framework-neutral, repeatable drills for every `SecureMessagingStore` adapter.
The runner checks atomic state/replay/outbox commits, revision compare-and-swap,
replay conflicts, rollback, concurrent writers, idempotent outbox acknowledgement,
revision rollback rejection, revision-checked deletion, cloning, and ambiguous
commit retries.

`runSecureMessagingDurabilityUncertaintyConformance()` injects the real
post-mutation acknowledgement-loss boundary. It requires the adapter to throw
`SecureMessagingDurabilityUncertainError`, resolves the authoritative store,
handles both the already-applied and safe-to-retry outcomes, and proves the
final state and outbox effect exist exactly once.

```ts
await runSecureMessagingStoreConformance({
  createStore: (scenario) => createStoreForIsolatedTenant(scenario),
});
```

Use an isolated tenant or freshly reset database for every scenario. Run this
suite in adapter CI, before PaaS releases, and during scheduled durability drills.

Backup drills can call `seedSecureMessagingStoreRecovery`, capture an
operator-controlled backup, call `mutateSecureMessagingStoreAfterRecoveryPoint`
against the source, restore into an isolated target, and then call
`verifySecureMessagingStoreRecovery` against that target. The fixture contains
only synthetic identifiers and encrypted bytes, so drill evidence never needs
tenant data or key material.

Licensed under Apache-2.0.

## Secure Messaging 0.8

Stop older writers and reconcile all pending frames offline before cutover. Preserve dispatch state, queue order and review history together on restore. A lost acknowledgement requires the same transport deduplication record. Denials and expiry survive restarts. Only reviewed discard can remove expired work. Run the shared conformance suite with a fresh namespace per scenario.

## Secure Messaging 0.9

Before switching clients, stop older writers and reconcile outstanding frames offline. Preserve the dispatch journal, review history and exact outbox IDs across upgrades and conversation removal. Isolate durable storage per tenant and device. Use live authorization, verified rejoin and privileged review callbacks. Recover a claim only after confirming the former worker has stopped and all pending writes have drained.

## Secure Messaging 0.10

Stop old clients and reconcile outstanding frames and package claims offline. Preserve the dispatch journal. Verify enrollment for each current device and use fresh packages. Require exact device and enrollment revisions for invitations and replacement. Configure a shared durable directory independently of per-device conversation storage. Block application traffic until revoked members have been removed or replaced. See the Secure Messaging 0.10 migration guide.

## Secure Messaging 0.11

Keep the transactional enrollment and recovery store outside the conversation restore domain. Stop legacy writers and follow the core offline adoption guide. Verify authority continuity against independent evidence before allowing access. If history cannot be reconciled, retire the old scope and require fresh enrollment and invitations.
