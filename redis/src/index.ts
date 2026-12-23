import type {
  SecureMessagingInboundReceipt,
  SecureMessagingOutboxEntry,
  SecureMessagingStore,
  SecureMessagingStoredConversation,
} from "@absolutejs/secure-messaging";
import { SecureMessagingDurabilityUncertainError } from "@absolutejs/secure-messaging";

const encoder = new TextEncoder();
const MAXIMUM_IDENTIFIER_BYTES = 512;
const DEFAULT_MAXIMUM_STATE_BYTES = 8 * 1024 * 1024;
const DEFAULT_MAXIMUM_OUTBOX_BYTES = 2 * 1024 * 1024;
export const SECURE_MESSAGING_REDIS_DEFAULT_KEY_PREFIX =
  "absolute:secure-messaging:" as const;

export const SECURE_MESSAGING_REDIS_ACL_COMMANDS = Object.freeze([
  "client|setinfo",
  "client|setname",
  "del",
  "eval",
  "get",
  "hget",
  "hgetall",
  "hset",
  "info",
  "ping",
  "set",
  "wait",
  "waitaof",
  "zadd",
  "zrange",
  "zrem",
] as const);

export const createSecureMessagingRedisAclRules = (
  options: {
    readonly keyPrefix?: string;
  } = {},
): readonly string[] => {
  const keyPrefix =
    options.keyPrefix ?? SECURE_MESSAGING_REDIS_DEFAULT_KEY_PREFIX;
  if (!/^[A-Za-z0-9:_-]{1,256}$/u.test(keyPrefix))
    throw new Error("Secure messaging Redis ACL key prefix is unsafe");
  return Object.freeze([
    "resetkeys",
    `~${keyPrefix}*`,
    "resetchannels",
    "-@all",
    ...SECURE_MESSAGING_REDIS_ACL_COMMANDS.map((command) => `+${command}`),
  ]);
};

export type SecureMessagingRedisClient = {
  readonly eval: (
    script: string,
    keys: readonly string[],
    arguments_: readonly string[],
  ) => Promise<unknown>;
  readonly get: (key: string) => Promise<string | null | undefined>;
  readonly hgetall: (key: string) => Promise<Record<string, string> | null>;
  readonly zrange: (
    key: string,
    start: number,
    stop: number,
  ) => Promise<readonly string[]>;
  readonly wait: (
    replicas: number,
    timeoutMilliseconds: number,
  ) => Promise<unknown>;
  readonly waitaof: (
    localFsyncs: number,
    replicaFsyncs: number,
    timeoutMilliseconds: number,
  ) => Promise<unknown>;
};

export type SecureMessagingRedisDurability =
  | { readonly mode: "memory" }
  | {
      readonly mode: "replicated";
      readonly replicas: number;
      readonly timeoutMilliseconds: number;
    }
  | {
      readonly mode: "aof";
      readonly replicaFsyncs: number;
      readonly timeoutMilliseconds: number;
    };

export type NodeRedisLike = {
  readonly eval: (
    script: string,
    options: {
      readonly arguments: readonly string[];
      readonly keys: readonly string[];
    },
  ) => Promise<unknown>;
  readonly get: (key: string) => Promise<string | null>;
  readonly hGetAll: (key: string) => Promise<Record<string, string>>;
  readonly zRange: (
    key: string,
    start: number,
    stop: number,
  ) => Promise<string[]>;
  readonly sendCommand: (arguments_: readonly string[]) => Promise<unknown>;
  readonly wait: (
    replicas: number,
    timeoutMilliseconds: number,
  ) => Promise<unknown>;
};

export type IoRedisLike = {
  readonly call: (...arguments_: string[]) => Promise<unknown>;
  readonly eval: (
    script: string,
    numberOfKeys: number,
    ...keysAndArguments: string[]
  ) => Promise<unknown>;
  readonly get: (key: string) => Promise<string | null>;
  readonly hgetall: (key: string) => Promise<Record<string, string>>;
  readonly zrange: (
    key: string,
    start: number,
    stop: number,
  ) => Promise<string[]>;
  readonly wait: (
    replicas: number,
    timeoutMilliseconds: number,
  ) => Promise<unknown>;
};

export const createNodeRedisSecureMessagingClient = (
  value: unknown,
): SecureMessagingRedisClient => {
  if (typeof value !== "object" || value === null) fail();
  const client = value as NodeRedisLike;
  if (
    typeof client.eval !== "function" ||
    typeof client.get !== "function" ||
    typeof client.hGetAll !== "function" ||
    typeof client.zRange !== "function" ||
    typeof client.sendCommand !== "function" ||
    typeof client.wait !== "function"
  )
    fail();
  return Object.freeze({
    eval: (script, keys, arguments_) =>
      client.eval(script, { arguments: arguments_, keys }),
    get: (key) => client.get(key),
    hgetall: (key) => client.hGetAll(key),
    zrange: (key, start, stop) => client.zRange(key, start, stop),
    wait: (replicas, timeoutMilliseconds) =>
      client.wait(replicas, timeoutMilliseconds),
    waitaof: (localFsyncs, replicaFsyncs, timeoutMilliseconds) =>
      client.sendCommand([
        "WAITAOF",
        String(localFsyncs),
        String(replicaFsyncs),
        String(timeoutMilliseconds),
      ]),
  });
};

export const createIoRedisSecureMessagingClient = (
  value: unknown,
): SecureMessagingRedisClient => {
  if (typeof value !== "object" || value === null) fail();
  const client = value as IoRedisLike;
  if (
    typeof client.eval !== "function" ||
    typeof client.get !== "function" ||
    typeof client.hgetall !== "function" ||
    typeof client.zrange !== "function" ||
    typeof client.call !== "function" ||
    typeof client.wait !== "function"
  )
    fail();
  return Object.freeze({
    eval: (script, keys, arguments_) =>
      client.eval(script, keys.length, ...keys, ...arguments_),
    get: (key) => client.get(key),
    hgetall: (key) => client.hgetall(key),
    zrange: (key, start, stop) => client.zrange(key, start, stop),
    wait: (replicas, timeoutMilliseconds) =>
      client.wait(replicas, timeoutMilliseconds),
    waitaof: (localFsyncs, replicaFsyncs, timeoutMilliseconds) =>
      client.call(
        "WAITAOF",
        String(localFsyncs),
        String(replicaFsyncs),
        String(timeoutMilliseconds),
      ),
  });
};

export const SECURE_MESSAGING_REDIS_COMMIT_SCRIPT = `
local conversation_key = KEYS[1]
local outbox_index = KEYS[2]
local inbound_key = KEYS[3]
local expected_revision = ARGV[1]
local new_revision = ARGV[2]
local outbox_count = tonumber(ARGV[8])

local last = redis.call('ZRANGE', outbox_index, -1, -1, 'WITHSCORES')
local sequence = tonumber(last[2] or '0')
if sequence + outbox_count > 9007199254740991 then return 'state-conflict' end
local current_revision = redis.call('HGET', conversation_key, 'revision')
if expected_revision == '' then
  if current_revision then return 'state-conflict' end
else
  if current_revision ~= expected_revision then return 'state-conflict' end
end

if ARGV[6] == '1' then
  local prior_digest = redis.call('GET', inbound_key)
  if prior_digest and prior_digest ~= ARGV[7] then return 'replay-conflict' end
end

for index = 1, outbox_count do
  local payload = ARGV[8 + index]
  local prior_payload = redis.call('GET', KEYS[3 + index])
  if prior_payload and prior_payload ~= payload then return 'state-conflict' end
end

redis.call('HSET', conversation_key,
  'revision', new_revision,
  'sealed_state', ARGV[3],
  'security_mode', ARGV[4],
  'status', ARGV[5])
if ARGV[6] == '1' then
  redis.call('SET', inbound_key, ARGV[7], 'PXAT', ARGV[9 + outbox_count])
end
for index = 1, outbox_count do
  local payload_key = KEYS[3 + index]
  redis.call('SET', payload_key, ARGV[8 + index])
  redis.call('ZADD', outbox_index, 'NX', sequence + index, payload_key)
end
return 'committed'
`.trim();

export const SECURE_MESSAGING_REDIS_RECORD_INBOUND_SCRIPT = `
local prior = redis.call('GET', KEYS[1])
if prior then
  if prior == ARGV[1] then return 'duplicate' end
  return 'conflict'
end
redis.call('SET', KEYS[1], ARGV[1], 'PXAT', ARGV[2])
return 'recorded'
`.trim();

export const SECURE_MESSAGING_REDIS_REMOVE_CONVERSATION_SCRIPT = `
if redis.call('HGET', KEYS[1], 'revision') ~= ARGV[1] then return 0 end
redis.call('DEL', KEYS[1])
return 1
`.trim();

export const SECURE_MESSAGING_REDIS_REMOVE_OUTBOX_SCRIPT = `
for index = 2, #KEYS do
  redis.call('DEL', KEYS[index])
  redis.call('ZREM', KEYS[1], KEYS[index])
end
return #KEYS - 1
`.trim();

const fail = (): never => {
  throw new Error("Secure messaging Redis store failed");
};

/* Stored data that can't be decoded, or a reply that isn't one of the script's
 * answers, is corrupt data, not a broken server: the `messagingFailure` hint
 * says so to @absolutejs/secure-messaging/health. */
const corrupt = (cause?: unknown): never => {
  throw Object.assign(
    new Error(
      "Secure messaging Redis store failed",
      cause === undefined ? undefined : { cause },
    ),
    { messagingFailure: "invalid" },
  );
};

const DEFAULT_COMMAND_TIMEOUT_MS = 10_000;

/* A command that never answers would hold a send or a receive forever. WAIT
 * and WAITAOF carry their own timeout, so theirs is added on top. A write
 * that misses its deadline is reported as uncertain, which it is. */
const timedRedisClient = (
  client: SecureMessagingRedisClient,
  timeoutMs: number,
): SecureMessagingRedisClient => {
  const deadline = <Value>(run: Promise<Value>, extraMs = 0) => {
    let timer: ReturnType<typeof setTimeout> | undefined;
    const timeout = new Promise<never>((_, reject) => {
      timer = setTimeout(() => {
        const error = new Error("Secure messaging Redis command timed out");
        error.name = "TimeoutError";
        reject(error);
      }, timeoutMs + extraMs);
      timer.unref?.();
    });
    return Promise.race([run, timeout]).finally(() => clearTimeout(timer));
  };
  return Object.freeze({
    eval: (script, keys, arguments_) =>
      deadline(client.eval(script, keys, arguments_)),
    get: (key) => deadline(client.get(key)),
    hgetall: (key) => deadline(client.hgetall(key)),
    wait: (replicas, timeoutMilliseconds) =>
      deadline(client.wait(replicas, timeoutMilliseconds), timeoutMilliseconds),
    waitaof: (localFsyncs, replicaFsyncs, timeoutMilliseconds) =>
      deadline(
        client.waitaof(localFsyncs, replicaFsyncs, timeoutMilliseconds),
        timeoutMilliseconds,
      ),
    zrange: (key, start, stop) => deadline(client.zrange(key, start, stop)),
  });
};

const durabilityUncertain = (cause?: unknown): never => {
  throw new SecureMessagingDurabilityUncertainError(
    cause === undefined ? undefined : { cause },
  );
};

const mutate = async <Value>(operation: () => Promise<Value>) => {
  try {
    return await operation();
  } catch (error) {
    if (error instanceof SecureMessagingDurabilityUncertainError) throw error;
    return durabilityUncertain(error);
  }
};

const boundedIdentifier = (value: string) => {
  if (
    value.length === 0 ||
    encoder.encode(value).byteLength > MAXIMUM_IDENTIFIER_BYTES
  )
    fail();
  return value;
};

const positiveLimit = (value: number) => {
  if (!Number.isSafeInteger(value) || value < 1) fail();
  return value;
};

const byteValue = (value: Uint8Array, maximum: number) => {
  if (value.byteLength === 0 || value.byteLength > maximum) fail();
  return Uint8Array.from(value);
};

const base64urlEncode = (value: Uint8Array) => {
  let binary = "";
  for (const byte of value) binary += String.fromCharCode(byte);
  return btoa(binary)
    .replaceAll("+", "-")
    .replaceAll("/", "_")
    .replace(/=+$/u, "");
};

const base64urlDecode = (value: unknown, maximum: number) => {
  if (
    typeof value !== "string" ||
    value.length === 0 ||
    value.length % 4 === 1 ||
    !/^[A-Za-z0-9_-]+$/u.test(value)
  )
    return fail();
  const encoded = value;
  try {
    const binary = atob(
      encoded.replaceAll("-", "+").replaceAll("_", "/") +
        "=".repeat((4 - (encoded.length % 4)) % 4),
    );
    const decoded = Uint8Array.from(binary, (character) =>
      character.charCodeAt(0),
    );
    if (
      decoded.byteLength === 0 ||
      decoded.byteLength > maximum ||
      base64urlEncode(decoded) !== encoded
    )
      fail();
    return decoded;
  } catch {
    return fail();
  }
};

const digest = async (value: string) =>
  base64urlEncode(
    new Uint8Array(
      await crypto.subtle.digest("SHA-256", encoder.encode(value)),
    ),
  );

const exactKeys = (
  value: Record<string, unknown>,
  allowed: readonly string[],
) => {
  const names = new Set(allowed);
  if (Object.keys(value).some((key) => !names.has(key))) fail();
};

const objectValue = (value: unknown) => {
  if (typeof value !== "object" || value === null || Array.isArray(value))
    fail();
  return value as Record<string, unknown>;
};

const serializeOutbox = (
  entry: SecureMessagingOutboxEntry,
  maximum: number,
) => {
  boundedIdentifier(entry.queueId);
  boundedIdentifier(entry.message.conversationId);
  boundedIdentifier(entry.message.id);
  const payload = JSON.stringify({
    bytes: base64urlEncode(byteValue(entry.message.bytes, maximum)),
    conversationId: entry.message.conversationId,
    id: entry.message.id,
    kind: entry.message.kind,
    ...(entry.message.recipientDeviceId === undefined
      ? {}
      : {
          recipientDeviceId: boundedIdentifier(entry.message.recipientDeviceId),
        }),
    queueId: entry.queueId,
  });
  if (encoder.encode(payload).byteLength > maximum) fail();
  return payload;
};

const deserializeOutbox = (
  payload: string,
  maximum: number,
): SecureMessagingOutboxEntry => {
  if (payload.length === 0 || encoder.encode(payload).byteLength > maximum)
    fail();
  try {
    const value = objectValue(JSON.parse(payload));
    exactKeys(value, [
      "bytes",
      "conversationId",
      "id",
      "kind",
      "recipientDeviceId",
      "queueId",
    ]);
    const conversationId = value.conversationId;
    const id = value.id;
    const kind = value.kind;
    const queueId = value.queueId;
    const recipientDeviceId = value.recipientDeviceId;
    if (
      typeof conversationId !== "string" ||
      typeof id !== "string" ||
      (kind !== "application" &&
        kind !== "commit" &&
        kind !== "proposal" &&
        kind !== "welcome") ||
      typeof queueId !== "string" ||
      (recipientDeviceId !== undefined && typeof recipientDeviceId !== "string")
    )
      return fail();
    return Object.freeze({
      message: Object.freeze({
        bytes: base64urlDecode(value.bytes, maximum),
        conversationId: boundedIdentifier(conversationId),
        id: boundedIdentifier(id),
        kind,
        ...(recipientDeviceId === undefined
          ? {}
          : { recipientDeviceId: boundedIdentifier(recipientDeviceId) }),
      }),
      queueId: boundedIdentifier(queueId),
    });
  } catch {
    return fail();
  }
};

const validateConversation = (
  value: SecureMessagingStoredConversation,
  maximum: number,
) => {
  boundedIdentifier(value.conversationId);
  positiveLimit(value.revision);
  byteValue(value.sealedState, maximum);
  if (
    (value.securityMode !== "strict-e2ee" &&
      value.securityMode !== "managed-recovery") ||
    (value.status !== "active" && value.status !== "pending-invitation")
  )
    fail();
};

const validateInbound = (value: SecureMessagingInboundReceipt, now: number) => {
  boundedIdentifier(value.conversationId);
  boundedIdentifier(value.messageId);
  boundedIdentifier(value.digest);
  if (!Number.isSafeInteger(value.expiresAt) || value.expiresAt <= now) fail();
};

const resultValue = <Value extends string>(
  value: unknown,
  allowed: readonly Value[],
) => {
  if (typeof value === "string" && allowed.includes(value as Value))
    return value as Value;
  return corrupt();
};

const nonnegativeInteger = (value: number) => {
  if (!Number.isSafeInteger(value) || value < 0) fail();
  return value;
};

const durabilityCount = (value: unknown) => {
  const parsed = typeof value === "string" ? Number(value) : value;
  return typeof parsed === "number" && Number.isSafeInteger(parsed)
    ? parsed
    : fail();
};

export const createRedisSecureMessagingStore = (options: {
  readonly client: SecureMessagingRedisClient;
  readonly durability: SecureMessagingRedisDurability;
  readonly keyPrefix?: string;
  readonly maximumOutboxBytes?: number;
  readonly maximumStateBytes?: number;
  readonly now?: () => number;
  readonly deviceId: string;
  readonly tenantId: string;
  /** How long one command may take. Default 10 seconds. */
  readonly commandTimeoutMs?: number;
}): SecureMessagingStore => {
  boundedIdentifier(options.tenantId);
  boundedIdentifier(options.deviceId);
  const client = timedRedisClient(
    options.client,
    positiveLimit(options.commandTimeoutMs ?? DEFAULT_COMMAND_TIMEOUT_MS),
  );
  const prefix = options.keyPrefix ?? SECURE_MESSAGING_REDIS_DEFAULT_KEY_PREFIX;
  if (prefix.length === 0 || prefix.length > 256 || prefix.includes("{"))
    fail();
  const now = options.now ?? Date.now;
  const maximumOutboxBytes = positiveLimit(
    options.maximumOutboxBytes ?? DEFAULT_MAXIMUM_OUTBOX_BYTES,
  );
  const maximumStateBytes = positiveLimit(
    options.maximumStateBytes ?? DEFAULT_MAXIMUM_STATE_BYTES,
  );
  const tenantDigestPromise = digest(
    JSON.stringify([options.tenantId, options.deviceId]),
  );
  if (options.durability.mode === "replicated") {
    positiveLimit(options.durability.replicas);
    positiveLimit(options.durability.timeoutMilliseconds);
  } else if (options.durability.mode === "aof") {
    nonnegativeInteger(options.durability.replicaFsyncs);
    positiveLimit(options.durability.timeoutMilliseconds);
  }
  const confirmDurability = async () => {
    if (options.durability.mode === "memory") return;
    try {
      if (options.durability.mode === "replicated") {
        const replicas = durabilityCount(
          await client.wait(
            options.durability.replicas,
            options.durability.timeoutMilliseconds,
          ),
        );
        if (replicas < options.durability.replicas) durabilityUncertain();
        return;
      }
      const result = await client.waitaof(
        1,
        options.durability.replicaFsyncs,
        options.durability.timeoutMilliseconds,
      );
      const acknowledgements =
        Array.isArray(result) && result.length === 2
          ? result
          : durabilityUncertain();
      const local = durabilityCount(acknowledgements[0]);
      const replicas = durabilityCount(acknowledgements[1]);
      if (local < 1 || replicas < options.durability.replicaFsyncs)
        durabilityUncertain();
    } catch (error) {
      if (error instanceof SecureMessagingDurabilityUncertainError) throw error;
      durabilityUncertain(error);
    }
  };
  const base = async () => `${prefix}{${await tenantDigestPromise}}`;
  const conversationKey = async (id: string) =>
    `${await base()}:conversation:${await digest(boundedIdentifier(id))}`;
  const inboundKey = async (conversationId: string, messageId: string) =>
    `${await base()}:inbound:${await digest(boundedIdentifier(conversationId))}:${await digest(boundedIdentifier(messageId))}`;
  const outboxIndex = async () => `${await base()}:outbox`;
  const outboxKey = async (queueId: string) =>
    `${await base()}:outbox-entry:${await digest(boundedIdentifier(queueId))}`;

  return Object.freeze({
    getDispatch: async (key: string) =>
      (await client.get((await outboxKey(key)) + ":dispatch")) ?? null,
    changeDispatch: async (
      key: string,
      expected: string | null,
      value: string,
      audit?: string,
    ) => {
      if (
        !value ||
        value.length > (key.startsWith("enrollment.") ? 1048576 : 4096) ||
        (audit !== undefined && (!audit || audit.length > 8192))
      )
        fail();
      const k = await outboxKey(key);
      const changed = await mutate(async () =>
        resultValue(
          await client.eval(
            `
local prior=redis.call('GET',KEYS[1])
if (prior or '') ~= ARGV[1] then return 'stale' end
if ARGV[3] ~= '' then redis.call('SET',KEYS[2],ARGV[3]) end
redis.call('SET',KEYS[1],ARGV[2])
return 'changed'`,
            [k + ":dispatch", k + ":review:" + crypto.randomUUID()],
            [expected ?? "", value, audit ?? ""],
          ),
          ["stale", "changed"] as const,
        ),
      );
      if (changed !== "changed") return false;
      await confirmDurability();
      return true;
    },
    commit: async ({
      conversation,
      expectedRevision,
      inbound,
      outbox = [],
    }) => {
      validateConversation(conversation, maximumStateBytes);
      if (
        expectedRevision !== undefined &&
        (!Number.isSafeInteger(expectedRevision) || expectedRevision < 1)
      )
        fail();
      if (
        (expectedRevision === undefined && conversation.revision !== 1) ||
        (expectedRevision !== undefined &&
          conversation.revision !== expectedRevision + 1)
      )
        return "state-conflict";
      if (outbox.length > 1_000) fail();
      const currentTime = now();
      if (inbound !== undefined) validateInbound(inbound, currentTime);
      const payloads = outbox.map((entry) =>
        serializeOutbox(entry, maximumOutboxBytes),
      );
      const keys = [
        await conversationKey(conversation.conversationId),
        await outboxIndex(),
        inbound === undefined
          ? await conversationKey(conversation.conversationId)
          : await inboundKey(inbound.conversationId, inbound.messageId),
        ...(await Promise.all(outbox.map(({ queueId }) => outboxKey(queueId)))),
      ];
      const result = await mutate(async () =>
        resultValue(
          await client.eval(SECURE_MESSAGING_REDIS_COMMIT_SCRIPT, keys, [
            expectedRevision === undefined ? "" : String(expectedRevision),
            String(conversation.revision),
            base64urlEncode(
              byteValue(conversation.sealedState, maximumStateBytes),
            ),
            conversation.securityMode,
            conversation.status,
            inbound === undefined ? "0" : "1",
            inbound?.digest ?? "",
            String(outbox.length),
            ...payloads,
            String(inbound?.expiresAt ?? 0),
            String(currentTime),
          ]),
          ["committed", "replay-conflict", "state-conflict"] as const,
        ),
      );
      if (result === "committed") await confirmDurability();
      return result;
    },
    inspectInbound: async (receipt) => {
      boundedIdentifier(receipt.digest);
      const prior = await client.get(
        await inboundKey(receipt.conversationId, receipt.messageId),
      );
      return prior === undefined || prior === null
        ? "new"
        : prior === receipt.digest
          ? "duplicate"
          : "conflict";
    },
    listOutbox: async (limit) => {
      if (!Number.isSafeInteger(limit) || limit < 1 || limit > 1_000) fail();
      const keys = await client.zrange(await outboxIndex(), 0, limit - 1);
      const entries: SecureMessagingOutboxEntry[] = [];
      for (const key of keys) {
        const payload = await client.get(key);
        if (payload !== undefined && payload !== null) {
          try {
            entries.push(deserializeOutbox(payload, maximumOutboxBytes));
          } catch (cause) {
            corrupt(cause);
          }
        }
      }
      return Object.freeze(entries);
    },
    loadConversation: async (conversationId) => {
      const stored = await client.hgetall(
        await conversationKey(conversationId),
      );
      if (stored === null || Object.keys(stored).length === 0) return undefined;
      try {
        exactKeys(stored, [
          "revision",
          "sealed_state",
          "security_mode",
          "status",
        ]);
        const revision = Number(stored.revision);
        const value: SecureMessagingStoredConversation = {
          conversationId,
          revision,
          sealedState: base64urlDecode(stored.sealed_state, maximumStateBytes),
          securityMode:
            stored.security_mode as SecureMessagingStoredConversation["securityMode"],
          status: stored.status as SecureMessagingStoredConversation["status"],
        };
        validateConversation(value, maximumStateBytes);
        return Object.freeze(value);
      } catch (cause) {
        return corrupt(cause);
      }
    },
    recordInbound: async (receipt) => {
      const currentTime = now();
      validateInbound(receipt, currentTime);
      const result = await mutate(async () =>
        resultValue(
          await client.eval(
            SECURE_MESSAGING_REDIS_RECORD_INBOUND_SCRIPT,
            [await inboundKey(receipt.conversationId, receipt.messageId)],
            [receipt.digest, String(receipt.expiresAt)],
          ),
          ["recorded", "duplicate", "conflict"] as const,
        ),
      );
      if (result === "recorded") await confirmDurability();
      return result;
    },
    removeConversation: async (conversationId, expectedRevision) => {
      positiveLimit(expectedRevision);
      const removed = await mutate(
        async () =>
          (await client.eval(
            SECURE_MESSAGING_REDIS_REMOVE_CONVERSATION_SCRIPT,
            [await conversationKey(conversationId)],
            [String(expectedRevision)],
          )) === 1,
      );
      if (removed) await confirmDurability();
      return removed;
    },
    removeOutbox: async (queueIds) => {
      if (queueIds.length > 1_000) fail();
      if (queueIds.length === 0) return;
      await mutate(async () =>
        client.eval(
          SECURE_MESSAGING_REDIS_REMOVE_OUTBOX_SCRIPT,
          [
            await outboxIndex(),
            ...(await Promise.all(queueIds.map(outboxKey))),
          ],
          [],
        ),
      );
      await confirmDurability();
    },
  });
};
