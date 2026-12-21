import { sha256 } from "@noble/hashes/sha2.js";
import { bytesToHex } from "@noble/hashes/utils.js";

export function stableResourceId(seed: string) {
  const digest = sha256(new TextEncoder().encode(seed));
  digest[6] = (digest[6] & 15) | 128;
  digest[8] = (digest[8] & 63) | 128;
  const hex = bytesToHex(digest.subarray(0, 16));
  return [
    hex.slice(0, 8),
    hex.slice(8, 12),
    hex.slice(12, 16),
    hex.slice(16, 20),
    hex.slice(20),
  ].join("-");
}
export function starterId(catalog: string, name: string) {
  return stableResourceId("agent-channels/starter/v1/" + catalog + "/" + name);
}
