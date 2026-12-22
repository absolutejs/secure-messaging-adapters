import {
  createPostgresToolLedger,
  TOOL_LEDGER_SCHEMA_SQL,
  type TransactionRunner,
} from "@absolutejs/reliability";
import type {
  MessagingReplyRecord,
  MessagingReplyLedger,
} from "@absolutejs/secure-messaging";
export const MESSAGING_LEDGER_SCHEMA_SQL =
  TOOL_LEDGER_SCHEMA_SQL +
  `
CREATE TABLE IF NOT EXISTS absolute_secure_messaging_handler_results(
 tenant text NOT NULL,device text NOT NULL,object_key text NOT NULL,sealed text NOT NULL,
 PRIMARY KEY(tenant,device,object_key));
`;
export function createPostgresMessagingLedger({
  runner,
  tenantId,
  deviceId,
  codec,
}: {
  runner: TransactionRunner;
  tenantId: string;
  deviceId: string;
  codec: {
    seal(plaintext: string, context: string): Promise<string>;
    open(ciphertext: string, context: string): Promise<string>;
  };
}) {
  if (typeof codec?.seal !== "function" || typeof codec.open !== "function")
    throw Error("Protected reply codec required");
  const context = (key: string) =>
    JSON.stringify(["secure-messaging.reply.v1", tenantId, deviceId, key]);
  const ledger = createPostgresToolLedger<MessagingReplyRecord>({
    runner,
    tenant: tenantId,
    account: deviceId,
    results: {
      async save(key, value) {
        const plain = JSON.stringify(value);
        const sealed = await codec.seal(plain, context(key));
        if (
          typeof sealed !== "string" ||
          !sealed ||
          sealed.includes(plain) ||
          sealed.length > 16777216
        )
          throw Error("Invalid protected reply");
        await runner.transaction((sql) =>
          sql.query(
            "INSERT INTO absolute_secure_messaging_handler_results VALUES ($1,$2,$3,$4)",
            [tenantId, deviceId, key, sealed],
          ),
        );
      },
      async load(key) {
        const { rows } = await runner.transaction((sql) =>
          sql.query(
            "SELECT sealed FROM absolute_secure_messaging_handler_results WHERE tenant=$1 AND device=$2 AND object_key=$3",
            [tenantId, deviceId, key],
          ),
        );
        const sealed = rows[0]?.sealed;
        if (typeof sealed !== "string" || sealed.length > 16777216)
          throw Error("Missing protected reply");
        const plain = await codec.open(sealed, context(key));
        if (typeof plain !== "string" || plain.length > 8388608)
          throw Error("Invalid reply");
        return JSON.parse(plain);
      },
    },
  });
  return {
    ...ledger,
    protected: true as const,
  } satisfies MessagingReplyLedger & typeof ledger;
}
