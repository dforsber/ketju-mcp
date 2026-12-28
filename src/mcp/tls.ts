// Node's default fetch has a separate TLS stack from the SDK's HTTP/2 pool.
// Keep the original Fetch body and abort semantics, including OAuth forms.
import { hybridTls } from "boilstream-consumer/native";
import { Agent } from "undici";

export function verifiedFetch(ca?: Buffer): typeof fetch {
  const dispatcher = new Agent({ connect: { ...hybridTls, ca } });
  return async (input, init) => {
    const url = new URL(input instanceof Request ? input.url : input);
    if (url.protocol !== "https:") throw new Error("HTTPS required");
    const options = { ...init, dispatcher, redirect: "error" as const };
    return globalThis.fetch(input, options);
  };
}

export const machineFetch = verifiedFetch();
