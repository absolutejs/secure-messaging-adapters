// Only for verifyStores.sh against its two disposable clusters.
import { Pool } from "pg";
import {
  createNodePostgresSecureMessagingClient as connect,
  createCheckpointedEnrollmentStore,
  createPostgresMessagingCheckpoints,
  provisionMessagingRecovery,
} from "../src";
import { strict as assert } from "node:assert";

const phase = process.argv[2];
assert(phase === "baseline" || phase === "advance" || phase === "restored");
const primary = process.env.SECURE_MESSAGING_TEST_POSTGRES_URL;
const other = process.env.SECURE_MESSAGING_TEST_CHECKPOINT_URL;
assert(primary && other);
const a = new Pool({ connectionString: primary }),
  b = new Pool({ connectionString: other });
try {
  const setup = async (p: Pool) => ({
    client: connect(p),
    durability: "local-wal" as const,
    clusterId: (
      await p.query(
        "select system_identifier::text id from pg_control_system()",
      )
    ).rows[0].id as string,
  });
  const enrollment = await setup(a),
    secondary = await setup(b);
  const tenant = "offline-restore-drill";
  if (phase === "baseline")
    await provisionMessagingRecovery({ enrollment, checkpoints: secondary });
  const service = createCheckpointedEnrollmentStore({
    ...enrollment,
    checkpoints: createPostgresMessagingCheckpoints(secondary),
    maxEntries: 10,
    maxBytes: 4096,
    verifyContinuity: async () => true,
    verifyReview: async () => phase === "baseline",
  });
  if (phase === "baseline") {
    const inventory = await service.inspect(tenant);
    assert.equal(inventory.entries, 0);
    await service.review(tenant, {
      actorId: "fixture",
      workersStopped: true,
      reason: "initial empty tenant",
      evidence: "clean clusters",
      decision: "adopt",
      expectedDigest: inventory.observed,
      expectedToken: null,
    });
    await service.store.transaction(tenant, (tx) =>
      tx.put("membership", "active"),
    );
  } else if (phase === "advance") {
    await service.store.transaction(tenant, (tx) =>
      tx.put("membership", "revoked"),
    );
  } else {
    assert.equal(
      (
        await a.query(
          "SELECT value FROM absolute_secure_messaging_directory WHERE value='active'",
        )
      ).rowCount,
      1,
    );
    let called = false;
    await assert.rejects(
      service.store.transaction(tenant, async () => {
        called = true;
      }),
      /differs from checkpoint/,
    );
    assert.equal(called, false);
    assert.equal((await service.inspect(tenant)).head?.blocked, true);
    console.log("Full PostgreSQL restore rejected before handler entry");
  }
} finally {
  await a.end();
  await b.end();
}
