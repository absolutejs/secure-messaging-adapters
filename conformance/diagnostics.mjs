// Static checks only. Never evaluate caller expressions or report option values.
const targets = [
  {
    name: "runSecureMessagingDurabilityUncertaintyConformance",
    from: "@absolutejs/secure-messaging-store-conformance",
    fields: {
      commitWithLostAcknowledgement: "function",
      resolveAuthoritativeStore: "function",
    },
  },
];
function inspectSecureMessagingStoreConformance(review, { absent, unknown }) {
  const { call, errors, pending } = review;
  const target = targets.find(
    (entry) => entry.name === call.name && entry.from === call.from,
  );
  for (const [key, kind] of Object.entries(target.fields)) {
    const field = call.argumentField?.(0, key);
    if (!field || field.literal === absent) {
      if (
        ["commitWithLostAcknowledgement", "resolveAuthoritativeStore"].includes(
          key,
        )
      )
        errors.add("Provide the " + key + " callback");
      continue;
    }
    const { literal: value, callback } = field;
    if (value === unknown && callback === unknown) {
      pending.add(key);
      continue;
    }
    const valid = Array.isArray(kind)
      ? kind.includes(value)
      : kind === "function"
        ? callback === true
        : typeof value === kind;
    if (!valid) {
      errors.add(
        "Set " +
          key +
          " to " +
          (Array.isArray(kind) ? "one of " + kind.join(", ") : "a " + kind),
      );
      continue;
    }
  }
}
export default {
  contract: 1,
  check(context) {
    if (!context.reviewSource)
      return [
        {
          id: "source",
          label: "secure-messaging-store-conformance diagnostics",
          status: "skip",
          detail: "Use Doctor 0.147.0 or later for package source checks.",
        },
      ];
    return context.reviewSource(
      targets,
      inspectSecureMessagingStoreConformance,
    );
  },
};
