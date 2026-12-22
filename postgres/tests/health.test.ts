import { messagingFailureKind } from "@absolutejs/secure-messaging/health";
import { expect, test } from "bun:test";
import { createPostgresSecureMessagingStore } from "../src";

const base = {
  deviceId: "device-1",
  durability: "local-wal" as const,
  tenantId: "tenant-1",
};

test("a query that never answers times out instead of hanging", async () => {
  const store = createPostgresSecureMessagingStore({
    ...base,
    client: {
      query: () => new Promise(() => {}),
      transaction: () => new Promise(() => {}),
    },
    statementTimeoutMs: 20,
  });
  const failed = await store.listOutbox(10).catch((error: unknown) => error);
  expect(messagingFailureKind(failed)).toBe("timeout");
});

test("a stored row that can't be decoded says invalid, not an outage", async () => {
  const store = createPostgresSecureMessagingStore({
    ...base,
    client: {
      query: async <Row>() => ({
        rowCount: 1,
        rows: [{ payload_json: "{not json" }] as Row[],
      }),
      transaction: async () => {
        throw new Error("unused");
      },
    },
  });
  const failed = await store.listOutbox(10).catch((error: unknown) => error);
  expect(messagingFailureKind(failed)).toBe("invalid");
});

test("a refused password beneath 'uncertain' is reported as refused", async () => {
  const store = createPostgresSecureMessagingStore({
    ...base,
    client: {
      query: async <Row>() => ({ rowCount: 0, rows: [] as Row[] }),
      transaction: async () => {
        throw Object.assign(new Error("password authentication failed"), {
          code: "28P01",
        });
      },
    },
  });
  const failed = await store
    .commit({
      conversation: {
        conversationId: "c",
        revision: 1,
        sealedState: Uint8Array.of(1),
        securityMode: "strict-e2ee",
        status: "active",
      },
    })
    .catch((error: unknown) => error);
  expect(messagingFailureKind(failed)).toBe("credentials");
});
