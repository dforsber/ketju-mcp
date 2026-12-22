// Ketju deployment configuration, separate from authority. Enable only after
// every conversation table in the named workspace has the new INSERT policy.
export function typingPolicyEnabled(
  manifest: string | undefined,
  issuer: string,
  catalog: string,
) {
  return !!manifest?.split(/[,\s]+/).includes(issuer + "/" + catalog);
}
