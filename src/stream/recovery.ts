import { DiscoverySeeds, HandoverSession, continuousReader } from "boilstream-consumer";
import type { ConsumerFactory } from "./history";

// The SDK owns each retry budget, jitter and Retry-After. A signed-in client
// may remain offline longer. Restart only a continuous reader after exhaustion,
// with one cancellable cool-down. Never wrap finite snapshots, POSTs or DDL.
export function recoveringReaders(
  create: ConsumerFactory,
  headless: boolean | "delegated" = false,
  direct?: typeof fetch,
): ConsumerFactory {
  // One pool per workspace. Speculative discovery goes directly to the
  // validated candidate, never through the rotating seed fallback.
  const seeds = new DiscoverySeeds();
  const handover = direct && new HandoverSession(direct);
  return (url, options) => {
    if (!options.maxRetries) return create(url, options);
    const routing = options.ownerRouting;
    // Bound readers already selected the exact admitted transport.
    if (
      routing &&
      routing.allowedOrigins.length > 1 &&
      !(options.mode === "live" && options.getBinding)
    ) {
      options = {
        ...options,
        ownerRouting: {
          ...routing,
          seeds,
          ...(options.mode === "live" && handover && { handover }),
        },
      };
    }
    // Finite reads may rotate seeds inside their own budget, never restart.
    if (options.mode !== "live") return create(url, options);
    if (headless && options.onTransportExhausted) {
      const { onTransportLost, onTransportExhausted } = options;
      options = {
        ...options,
        onTransportLost() {
          try {
            onTransportLost?.();
          } finally {
            onTransportExhausted();
          }
        },
      };
    }
    // Only the delegated reader is live-only and never resumes history.
    // The SDK clears its cursor and invalidates the inbox on refresh-required.
    // A quiet stream can need a refresh before its first message. Allow one
    // restart after admission. Only a committed batch can replenish it.
    let canRefresh = false;
    if (headless === "delegated" && options.cursor === undefined) {
      const apply = options.onBatch;
      const start = options.onLiveStart;
      let admitted = false;
      options = {
        ...options,
        async onLiveStart(...args: Parameters<typeof start>) {
          await start(...args);
          if (!admitted) canRefresh = true;
          admitted = true;
        },
        async onBatch(...args: Parameters<typeof apply>) {
          await apply(...args);
          canRefresh = true;
        },
      };
    }
    // A replacement consumer has no admitted owner. Never reuse the initial
    // cursor after exhaustion or a refresh that invalidated its generation.
    let first = true;
    return continuousReader(
      () => {
        const current = first ? options : { ...options, cursor: undefined };
        first = false;
        return create(url, current);
      },
      {
        onExhausted: headless ? options.onTransportExhausted : undefined,
        allowRefresh() {
          const allowed = canRefresh;
          canRefresh = false;
          return allowed;
        },
      },
    );
  };
}
