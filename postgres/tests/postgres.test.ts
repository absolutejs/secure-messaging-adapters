import { SecureMessagingDurabilityUncertainError } from "@absolutejs/secure-messaging";
import {
  runSecureMessagingDurabilityUncertaintyConformance,
  runSecureMessagingStoreConformance,
} from "@absolutejs/secure-messaging-store-conformance";
import { afterAll, expect, test } from "bun:test";
import { Pool } from "pg";
import {
  SECURE_MESSAGING_POSTGRES_MIGRATION,
  createNodePostgresSecureMessagingClient,
  createPostgresSecureMessagingStore,
  type SecureMessagingPostgresTransaction,
} from "../src";

const databaseUrl = process.env.SECURE_MESSAGING_TEST_POSTGRES_URL;
const pool =
  databaseUrl === undefined
    ? undefined
    : new Pool({ connectionString: databaseUrl, max: 8 });

afterAll(async () => {
  await pool?.end();
});

test("packaged migration matches the exported idempotent migration", async () => {
  const shipped = await Bun.file(
    new URL(
      import.meta
        .resolve("@absolutejs/secure-messaging-postgres/migrations/postgres.sql"),
    ),
  ).text();
  const next = await Bun.file(
    new URL(
      import.meta
        .resolve("@absolutejs/secure-messaging-postgres/migrations/dispatch.sql"),
    ),
  ).text();
  expect(shipped.trim() + "\n\n" + next.trim()).toBe(
    SECURE_MESSAGING_POSTGRES_MIGRATION,
  );
  expect(shipped).toContain("CREATE TABLE IF NOT EXISTS");
  expect(shipped).toContain("CREATE INDEX IF NOT EXISTS");
});

test("transaction response loss is explicitly uncertain", async () => {
  const store = createPostgresSecureMessagingStore({
    client: {
      query: async <Row>() => ({ rowCount: 0, rows: [] as Row[] }),
      transaction: async () => {
        throw new Error("private database diagnostic");
      },
    },
    deviceId: "device-1",
    durability: "local-wal",
    tenantId: "tenant-1",
  });
  await expect(
    store.commit({
      conversation: {
        conversationId: "conversation-1",
        revision: 1,
        sealedState: Uint8Array.of(1),
        securityMode: "strict-e2ee",
        status: "active",
      },
    }),
  ).rejects.toBeInstanceOf(SecureMessagingDurabilityUncertainError);
});

test.skipIf(pool === undefined)(
  "passes every conformance and crash-boundary drill against PostgreSQL",
  async () => {
    if (pool === undefined) throw new Error("PostgreSQL test URL is required");
    for (const name of ["postgres", "dispatch"]) {
      const url = new URL(
        import.meta.resolve(
          "@absolutejs/secure-messaging-postgres/migrations/" + name + ".sql",
        ),
      );
      await pool.query(await Bun.file(url).text());
    }
    await pool.query(SECURE_MESSAGING_POSTGRES_MIGRATION);
    const client = createNodePostgresSecureMessagingClient(pool);
    const runId = crypto.randomUUID();
    const result = await runSecureMessagingStoreConformance({
      createStore: (scenario) =>
        createPostgresSecureMessagingStore({
          client,
          deviceId: "device-1",
          durability: "local-wal",
          tenantId: `${runId}:${scenario}`,
        }),
    });
    expect(result.scenarios).toHaveLength(12);
    const uncertaintyTenant = `${runId}:durability-uncertainty`;
    const faultClient = {
      ...client,
      transaction: async <Value>(
        operation: (
          transaction: SecureMessagingPostgresTransaction,
        ) => Promise<Value>,
      ) => {
        await client.transaction(operation);
        throw new Error("simulated lost commit response");
      },
    };
    const uncertainty =
      await runSecureMessagingDurabilityUncertaintyConformance({
        commitWithLostAcknowledgement: (input) =>
          createPostgresSecureMessagingStore({
            client: faultClient,
            deviceId: "device-1",
            durability: "local-wal",
            tenantId: uncertaintyTenant,
          }).commit(input),
        resolveAuthoritativeStore: () =>
          createPostgresSecureMessagingStore({
            client,
            deviceId: "device-1",
            durability: "local-wal",
            tenantId: uncertaintyTenant,
          }),
      });
    expect(uncertainty.initialResolution).toBe("applied");
    const tenantId = `${runId}:device-isolation`;
    const first = createPostgresSecureMessagingStore({
      client,
      deviceId: "device-a",
      durability: "local-wal",
      tenantId,
    });
    const second = createPostgresSecureMessagingStore({
      client,
      deviceId: "device-b",
      durability: "local-wal",
      tenantId,
    });
    const state = (marker: number) => ({
      conversationId: "shared-conversation",
      revision: 1,
      sealedState: Uint8Array.of(marker),
      securityMode: "strict-e2ee" as const,
      status: "active" as const,
    });
    expect(await first.commit({ conversation: state(1) })).toBe("committed");
    expect(await second.commit({ conversation: state(2) })).toBe("committed");
    expect([
      ...(await first.loadConversation("shared-conversation"))!.sealedState,
    ]).toEqual([1]);
    expect([
      ...(await second.loadConversation("shared-conversation"))!.sealedState,
    ]).toEqual([2]);
  },
);

test("public source uses type aliases rather than interfaces", async () => {
  const source = await Bun.file(
    new URL("../src/index.ts", import.meta.url),
  ).text();
  expect(source).not.toMatch(/\binterface\s+[A-Za-z_$]/u);
});

test.skipIf(!pool)(
  "offline enrollment cutover preserves old journals and fences concurrent workers",
  async () => {
    if (!pool) throw Error("test database missing");
    const { createMessagingDirectory } =
      await import("@absolutejs/secure-messaging");
    const {
      SECURE_MESSAGING_ENROLLMENT_MIGRATION,
      createPostgresEnrollmentStore,
    } = await import("../src");
    const sql = await Bun.file(
      new URL(
        import.meta
          .resolve("@absolutejs/secure-messaging-postgres/migrations/enrollment.sql"),
      ),
    ).text();
    expect(sql.trim()).toBe(SECURE_MESSAGING_ENROLLMENT_MIGRATION);
    await pool.query(SECURE_MESSAGING_POSTGRES_MIGRATION);
    const tenantId = crypto.randomUUID();
    const client = createNodePostgresSecureMessagingClient(pool);
    const prior = createPostgresSecureMessagingStore({
      tenantId,
      deviceId: "a",
      client,
      durability: "local-wal",
    });
    expect(await prior.changeDispatch("prior", null, "revoked")).toBe(true);
    await pool.query(sql);
    await pool.query(sql);
    expect(await prior.getDispatch("prior")).toBe("revoked");
    const store = () =>
      createPostgresEnrollmentStore({
        client: createNodePostgresSecureMessagingClient(pool!),
        durability: "local-wal",
      });
    const device = (deviceId: string, n: number) => ({
      deviceId,
      identityId: "user",
      bytes: Uint8Array.of(n),
      issuedAt: 1,
    });
    let arrivals = 0;
    let release!: () => void;
    const allReady = new Promise<void>((resolve) => {
      release = resolve;
    });
    const setup = (deviceId: string, tenant = tenantId) =>
      createMessagingDirectory({
        recovery: { independent: true, verifyContinuity: async () => true },
        tenantId: tenant,
        actor: { identityId: "user", deviceId, revision: 1 },
        store: store(),
        authority: {
          authorize: async () => true,
          verifyEnrollment: async () => true,
          verifyPackage: async () => true,
          approve: async () => {
            if (++arrivals === 8) release();
            await allReady;
            return crypto.randomUUID();
          },
        },
      });
    const a = setup("a"),
      b = setup("b");
    const credential = device("b", 2);
    await expect(a.lookup(b.actor)).rejects.toThrow();
    await a.enroll(device("a", 1), 1, "review");
    await b.enroll(credential, 1, "review");
    await expect(
      setup("a", crypto.randomUUID()).lookup(b.actor),
    ).rejects.toThrow();
    const item = {
      bytes: Uint8Array.of(3),
      id: "package",
      credential,
      expiresAt: Date.now() + 30000,
      protocol: "test",
    };
    await b.publish(item);
    const req = {
      action: "invite" as const,
      conversationId: "test",
      target: b.actor,
      lost: [],
    };
    const results = await Promise.allSettled(
      Array.from({ length: 8 }, (_, i) =>
        setup("a").claim({ ...req, conversationId: "c" + i }),
      ),
    );
    expect(arrivals).toBe(8);
    const won = results.filter((r) => r.status === "fulfilled");
    expect(won.length).toBe(1);
    const { claim } = won[0]!.value;
    await expect(setup("a").claim(req)).rejects.toThrow();
    expect(await setup("a").inspect(claim.approvalId)).toMatchObject({
      outcome: "consumed",
    });
    await expect(
      setup("b").publish({ ...item, id: "another" }),
    ).rejects.toThrow();
    const claims = await Promise.all(
      ["one", "two"].map((value) =>
        setup("a").continuity.change("head", null, value),
      ),
    );
    expect(claims.filter(Boolean)).toHaveLength(1);
    expect(await setup("a").continuity.read("head")).toBe(
      claims[0] ? "one" : "two",
    );
    await setup("a").continuity.consumeInvitation("c", "m", "frame", "welcome");
    await expect(
      setup("a").continuity.consumeInvitation("c", "m2", "frame2", "welcome"),
    ).rejects.toThrow();
    await setup("b").revoke(b.actor, "lost");
    await expect(setup("a").recheck(claim)).rejects.toThrow();
    await expect(setup("b").enroll(credential, 2, "old")).rejects.toThrow();
    await expect(
      store().transaction(tenantId, async (tx) => {
        await tx.put("probe", "partial");
        throw Error("rollback");
      }),
    ).rejects.toThrow();
    expect(
      await store().transaction(tenantId, (tx) => tx.get("probe")),
    ).toBeNull();
  },
);
