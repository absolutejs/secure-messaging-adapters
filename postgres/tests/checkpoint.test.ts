import { test, expect } from "bun:test";
import { Pool } from "pg";
import {
  createNodePostgresSecureMessagingClient as connect,
  createCheckpointedEnrollmentStore as create,
  createPostgresMessagingCheckpoints as backend,
  provisionMessagingRecovery as provision,
  SECURE_MESSAGING_CHECKPOINT_MIGRATION,
} from "../src";
import { createMessagingDirectory } from "@absolutejs/secure-messaging";
test("independent migration matches exported checkpoint SQL", async () => {
  expect(
    (
      await Bun.file(
        new URL("../migrations/004_checkpoint.sql", import.meta.url),
      ).text()
    ).trim(),
  ).toBe(SECURE_MESSAGING_CHECKPOINT_MIGRATION);
});
const url = process.env.SECURE_MESSAGING_TEST_POSTGRES_URL,
  other = process.env.SECURE_MESSAGING_TEST_CHECKPOINT_URL;
test.skipIf(!url || !other)(
  "two-cluster restore, bounded scans, interrupted commits and reviewed recovery",
  async () => {
    const a = new Pool({ connectionString: url, max: 4 }),
      b = new Pool({ connectionString: other, max: 4 });
    try {
      const setup = async (p: Pool) => ({
        client: connect(p),
        durability: "local-wal" as const,
        clusterId: (
          await p.query(
            "select system_identifier::text id from pg_control_system()",
          )
        ).rows[0].id,
      });
      const enrollment = await setup(a),
        secondary = await setup(b);
      await expect(
        provision({ enrollment, checkpoints: enrollment }),
      ).rejects.toThrow();
      await expect(
        provision({
          enrollment,
          checkpoints: { ...secondary, client: enrollment.client },
        }),
      ).rejects.toThrow();
      for (let i = 0; i < 2; i++)
        await provision({ enrollment, checkpoints: secondary });
      const checkpoints = backend(secondary);
      let trusted = true,
        reviewed = true;
      const options = {
        ...enrollment,
        checkpoints,
        maxEntries: 100,
        maxBytes: 100000,
        verifyContinuity: async () => trusted,
        verifyReview: async () => reviewed,
      };
      const service = create(options);
      const tenant = crypto.randomUUID();
      const review = async () => {
        const { observed, head } = await service.inspect(tenant);
        return {
          actorId: "operator",
          workersStopped: true as const,
          reason: "offline reconciliation",
          evidence: "external-record",
          decision: head ? ("recover" as const) : ("adopt" as const),
          expectedDigest: observed,
          expectedToken: head?.token ?? null,
        };
      };
      const get = () => service.store.transaction(tenant, (tx) => tx.get("k"));
      const monitor = service.monitor(tenant);
      await expect(get()).rejects.toThrow();
      reviewed = false;
      await expect(service.review(tenant, await review())).rejects.toThrow();
      reviewed = true;
      const initial = await review();
      await service.review(tenant, initial);
      await expect(service.review(tenant, initial)).rejects.toThrow();
      const directory = createMessagingDirectory({
        tenantId: tenant,
        actor: { deviceId: "d", identityId: "u", revision: 1 },
        store: service.store,
        recovery: service.recovery,
        authority: {
          authorize: async () => true,
          approve: async () => "approval",
          verifyEnrollment: async () => true,
          verifyPackage: async () => true,
        },
      });
      await directory.enroll(
        {
          deviceId: "d",
          identityId: "u",
          issuedAt: Date.now() - 1000,
          expiresAt: Date.now() + 30000,
          bytes: Uint8Array.of(1),
        },
        1,
        "verified",
      );
      expect((await monitor.health.check()).status).toBe("pass");
      await service.store.transaction(tenant, (tx) => tx.put("k", "first"));
      const snapshot = await a.query(
        "SELECT * FROM absolute_secure_messaging_directory WHERE value='first'",
      );
      const { tenant_digest, entry_digest } = snapshot.rows[0];
      await service.store.transaction(tenant, (tx) => tx.put("k", "second"));
      const restore = async (value: string) =>
        a.query(
          "UPDATE absolute_secure_messaging_directory SET value=$1 WHERE tenant_digest=$2 AND entry_digest=$3",
          [value, tenant_digest, entry_digest],
        );
      await restore("first");
      let called = false;
      await expect(
        service.store.transaction(tenant, async () => {
          called = true;
        }),
      ).rejects.toThrow();
      expect(called).toBe(false);
      expect((await monitor.collect())[0]?.value).toBe(0);
      expect((await monitor.incident("primary")).kind).toBe("problem");
      await expect(service.review(tenant, await review())).rejects.toThrow();
      await restore("second");
      await expect(get()).rejects.toThrow();
      await service.review(tenant, await review());
      for (const beforeCommit of [true, false]) {
        const broken = create({
          ...options,
          checkpoints: {
            ...checkpoints,
            compareAndSet: async (...args) => {
              if (!beforeCommit && !args[2].pending)
                throw Error("finalization unavailable");
              const ok = await checkpoints.compareAndSet(...args);
              if (beforeCommit) throw Error("prepared acknowledgement lost");
              return ok;
            },
          },
        });
        await expect(
          broken.store.transaction(tenant, (tx) => tx.put("k", "third")),
        ).rejects.toThrow();
        await expect(get()).rejects.toThrow();
        const r = await review();
        await expect(
          service.review(tenant, { ...r, expectedDigest: "wrong" }),
        ).rejects.toThrow();
        await service.review(tenant, r);
        expect(await get()).toBe(beforeCommit ? "second" : "third");
      }
      for (const cap of [{ maxEntries: 1 }, { maxBytes: 1 }])
        await expect(
          create({ ...options, ...cap }).store.transaction(tenant, async () => {
            called = true;
          }),
        ).rejects.toThrow();
      expect(called).toBe(false);
      trusted = false;
      await expect(get()).rejects.toThrow();
      expect((await monitor.health.check()).status).toBe("fail");
      trusted = true;
      expect((await monitor.incident("primary")).kind).toBe("recovered");
      expect(
        (
          await b.query(
            "SELECT count(*)::int n FROM absolute_messaging_checkpoint_history WHERE review IS NOT NULL AND tenant_digest=$1",
            [tenant_digest],
          )
        ).rows[0].n,
      ).toBe(4);
    } finally {
      await a.end();
      await b.end();
    }
  },
);
