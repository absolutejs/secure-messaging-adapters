import { expect, test } from "bun:test";
import { SQL } from "bun";
import type { TransactionRunner } from "@absolutejs/reliability";
import {
  createPostgresMessagingLedger,
  MESSAGING_LEDGER_SCHEMA_SQL,
} from "../src/ledger";
const url = process.env.SECURE_MESSAGING_TEST_POSTGRES_URL;
test.skipIf(!url)(
  "protected reply ledger survives contention, restart, lost completion and audited recovery",
  async () => {
    const schema = "delivery_" + crypto.randomUUID().replaceAll("-", "");
    const admin = new SQL(url!, { max: 1 });
    const db = new SQL(url!, { max: 4 });
    try {
      await admin.unsafe("CREATE SCHEMA " + schema);
      await admin.unsafe("SET search_path TO " + schema);
      await admin.unsafe(MESSAGING_LEDGER_SCHEMA_SQL);
      const runner: TransactionRunner = {
        transaction: async <T>(
          fn: Parameters<TransactionRunner["transaction"]>[0],
        ) =>
          (await db.begin(async (tx) => {
            await tx.unsafe("SET LOCAL search_path TO " + schema);
            return await fn({
              query: async (text, values = []) => {
                const rows = await tx.unsafe(text, [...values]);
                return { rows: [...rows], rowCount: rows.count };
              },
            });
          })) as T,
      };
      const vault = new Map<string, string>();
      const make = () =>
        createPostgresMessagingLedger({
          tenantId: "t",
          deviceId: "d",
          runner,
          codec: {
            async seal(value, ctx) {
              vault.set(ctx, value);
              return "opaque";
            },
            async open(_, ctx) {
              return vault.get(ctx)!;
            },
          },
        });
      const request = {
        name: "write",
        fingerprint: "f",
        approval: {
          tenant: "t",
          account: "d",
          authorizationId: "a",
          businessKey: "one",
          expiresAt: Date.now() + 60000,
        },
      };
      let n = 0;
      const result = { binding: "f", replies: [] };
      const run = async () => {
        n++;
        return result;
      };
      await Promise.allSettled([
        make().execute(request, run),
        make().execute(request, run),
      ]);
      expect(await make().execute(request, run)).toEqual(result);
      expect(n).toBe(1);
      expect(
        (
          await admin.unsafe(
            "SELECT sealed FROM absolute_secure_messaging_handler_results",
          )
        )[0].sealed,
      ).toBe("opaque");
      await expect(
        make().execute({ ...request, fingerprint: "different" }, run),
      ).rejects.toThrow();
      request.approval.authorizationId = "b";
      request.approval.businessKey = "two";
      await expect(
        make().execute(request, async () => {
          throw Error("lost");
        }),
      ).rejects.toThrow();
      await expect(make().execute(request, run)).rejects.toThrow();
      expect(n).toBe(1);
      await expect(
        make().resolve({
          businessKey: "two",
          actor: "admin",
          reviewId: "stale",
          reason: "verified",
          evidence: "proof",
          decision: "no-effect",
        }),
      ).rejects.toThrow();
      const [pending] = await make().pending();
      await make().resolve({
        businessKey: "two",
        actor: "admin",
        reviewId: pending!.reviewId,
        reason: "verified",
        evidence: "proof",
        decision: "confirm",
        result,
      });
      expect(await make().execute(request, run)).toEqual(result);
      expect(n).toBe(1);
    } finally {
      await db.close();
      await admin.unsafe("DROP SCHEMA IF EXISTS " + schema + " CASCADE");
      await admin.close();
    }
  },
  30000,
);
