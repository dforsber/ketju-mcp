export function safeLink(value: string): string | undefined {
  try {
    const u = new URL(value);
    if (
      !["http:", "https:"].includes(u.protocol) ||
      u.username ||
      u.password ||
      /[\u0000-\u0020\\]/.test(value)
    )
      return;
    return u.href;
  } catch {
    return;
  }
}
