// Translate static HTML at send time so existing native, web, and history
// renderers all see ordinary markdown-v1. No HTML reaches a WebView.
import { parseFragment, type DefaultTreeAdapterTypes as T } from "parse5";
import { z } from "zod";
import { safeLink } from "../links";
import type { Message } from "../model";
import type { Attachment } from "../chat/schema";
import { attachmentLimits } from "../chat/attachment-limits";

export const richFields = {
  format: z.enum(["plain", "html"]).optional(),
  image_id: z
    .string()
    .uuid()
    .optional()
    .describe(
      "Reattach an existing image from this exact conversation by its asset ID.",
    ),
};
function markdownText(s: string) {
  return s.replace(/[\\`*_{}\[\]<>#!|~+-]/g, "\\$&");
}
function convert(node: T.Node, depth: number, literal = false): string {
  if (depth > 48) throw Error("HTML nesting limit");
  if (node.nodeName === "#text" && "value" in node)
    return literal ? node.value : markdownText(node.value.replace(/\s+/g, " "));
  if (
    !("tagName" in node) ||
    node.namespaceURI !== "http://www.w3.org/1999/xhtml"
  )
    return "";
  const tag = node.tagName;
  if (
    [
      "script",
      "style",
      "iframe",
      "form",
      "object",
      "embed",
      "template",
      "head",
      "noscript",
      "img",
      "video",
      "audio",
    ].includes(tag)
  )
    return "";
  const text = node.childNodes
    .map((n) =>
      convert(n, depth + 1, literal || tag === "pre" || tag === "code"),
    )
    .join("");
  if (literal) return text;
  if (tag === "br") return "  \n";
  if (tag === "a") {
    const href = safeLink(
      node.attrs.find((a) => a.name === "href")?.value ?? "",
    );
    return href ? "[" + text + "](<" + href.replace(/>/g, "%3E") + ">)" : text;
  }
  if (tag === "strong" || tag === "b") return "**" + text + "**";
  if (tag === "em" || tag === "i") return "*" + text + "*";
  if (tag === "pre" || tag === "code") {
    const fence = "`".repeat(
      Math.max(
        tag === "pre" ? 3 : 1,
        ...Array.from(text.matchAll(/`+/g), (m) => m[0].length + 1),
      ),
    );
    return tag === "pre"
      ? "\n\n" + fence + "\n" + text + "\n" + fence + "\n\n"
      : fence + " " + text + " " + fence;
  }
  if (/^h[1-6]$/.test(tag))
    return "\n\n" + "#".repeat(Number(tag[1])) + " " + text.trim() + "\n\n";
  if (tag === "li")
    return (
      "\n" +
      (node.parentNode &&
      "tagName" in node.parentNode &&
      node.parentNode.tagName === "ol"
        ? "1. "
        : "- ") +
      text.trim()
    );
  if (
    [
      "p",
      "div",
      "article",
      "section",
      "ul",
      "ol",
      "table",
      "tr",
      "blockquote",
    ].includes(tag)
  )
    return "\n\n" + text.trim() + "\n\n";
  if (tag === "td" || tag === "th") return text + " ";
  return text;
}
export function richBody(
  input: { body: string; format?: "plain" | "html" },
  fallback: "plain" | "markdown-v1",
) {
  if (input.format !== "html")
    return { body: input.body, body_format: input.format ?? fallback };
  const body = parseFragment(input.body)
    .childNodes.map((n) => convert(n, 0))
    .join("")
    .trim();
  if (!body || body.length > 8192)
    throw Error("HTML report is empty or too long");
  return { body, body_format: "markdown-v1" as const };
}
export function imageRefs(message: Message) {
  return (
    (!message.deleted && message.source?.attachments.filter(isImage)) || []
  );
}
function isImage(file: Attachment) {
  return (
    file.storage_ref === "asset:" + file.attachment_id &&
    ["image/jpeg", "image/png", "image/webp", "image/gif"].includes(
      file.mime_type,
    ) &&
    file.size_bytes > 0n &&
    file.size_bytes <= BigInt(attachmentLimits.fileBytes)
  );
}
export function existingImage(
  rows: readonly Message[],
  id?: string,
): Attachment[] {
  if (!id) return [];
  for (const row of rows) {
    const file = imageRefs(row).find((f) => f.attachment_id === id);
    if (file) return [file];
  }
  throw Error("Image is unavailable in this conversation");
}
