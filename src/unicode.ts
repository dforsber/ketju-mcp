// Some older WebViews match half of a valid emoji with a Unicode-mode
// surrogate range. Inspect UTF-16 code units before UTF-8 encoding instead.
export function isWellFormedText(value: string): boolean {
  for (let i = 0; i < value.length; i++) {
    const unit = value.charCodeAt(i);
    if (unit < 0xd800 || unit > 0xdfff) continue;
    if (unit > 0xdbff || ++i === value.length) return false;
    const low = value.charCodeAt(i);
    if (low < 0xdc00 || low > 0xdfff) return false;
  }
  return true;
}
