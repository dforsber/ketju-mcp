import { vi } from "vitest";
import type { ReadGrant } from "../../src/mcp/delegated";
import type { SessionAuthority } from "../../src/mcp/bound-access";

const origin = "https://typed-fixture.test";
export function fixtureConnection(fetch: typeof globalThis.fetch) {
  const connection = { origin, fetch, setupNonce: async () => "nonce" };
  return () => connection;
}

export function fixtureAuthority(grant: ReadGrant) {
  const {
    owner,
    persona,
    tenant,
    catalog,
    channel,
    topic,
    expires: until,
  } = grant;
  const bind = vi.fn<SessionAuthority["bind"]>(
    async (_connection, session, op) => ({
      grant: grant.grant,
      owner,
      persona,
      tenant,
      catalog,
      session,
      channel,
      topic,
      until,
      operation: op.op === "live" ? "live" : "ingest",
      live: op.op === "live" ? [{ channel, topic, until }] : [],
    }),
  );
  return { owner: () => origin, bind };
}
