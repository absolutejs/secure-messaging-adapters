import { messagingFailureKind } from "@absolutejs/secure-messaging/health";
import { expect, test } from "bun:test";
import { createRedisSecureMessagingStore } from "../src";

const client = {
  eval: async () => "committed",
  get: async () => null,
  hgetall: async () => ({}),
  wait: async () => 0,
  waitaof: async () => [0, 0],
  zrange: async () => [] as string[],
};
const base = {
  deviceId: "device-1",
  durability: { mode: "memory" as const },
  tenantId: "tenant-1",
};

test("a command that never answers times out instead of hanging", async () => {
  const store = createRedisSecureMessagingStore({
    ...base,
    client: { ...client, zrange: () => new Promise<string[]>(() => {}) },
    commandTimeoutMs: 20,
  });
  const failed = await store.listOutbox(10).catch((error: unknown) => error);
  expect(messagingFailureKind(failed)).toBe("timeout");
});

test("a stored conversation that can't be decoded says invalid", async () => {
  const store = createRedisSecureMessagingStore({
    ...base,
    client: { ...client, hgetall: async () => ({ unexpected: "x" }) },
  });
  const failed = await store
    .loadConversation("conversation-1")
    .catch((error: unknown) => error);
  expect(messagingFailureKind(failed)).toBe("invalid");
});

test("a refused password says so, beneath the uncertain wrapper", async () => {
  const store = createRedisSecureMessagingStore({
    ...base,
    client: {
      ...client,
      eval: async () => {
        throw new Error("WRONGPASS invalid username-password pair");
      },
    },
  });
  const failed = await store
    .recordInbound({
      conversationId: "c",
      digest: "d",
      expiresAt: Date.now() + 60_000,
      messageId: "m",
    })
    .catch((error: unknown) => error);
  expect(messagingFailureKind(failed)).toBe("credentials");
});
