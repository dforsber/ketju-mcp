import type { Block, Widget, WidgetAction } from "./protocol";

const escape = (value: string) =>
  value.replace(
    /[&<>"']/g,
    (c) =>
      ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" })[
        c
      ]!,
  );
const id = (value: string) => {
  if (!/^[a-z][a-z0-9_-]{0,31}$/.test(value))
    throw Error("Invalid app component ID");
  return value;
};
const binding = (block: string, item: string) => id(block) + "/" + id(item);

// Containers accept HTML fragments produced by these helpers. text() escapes user content.
export const ui = {
  text: escape,
  panel: (...children: string[]) =>
    '<section data-ui="panel">' + children.join("") + "</section>",
  grid: (...children: string[]) =>
    '<div data-ui="grid">' + children.join("") + "</div>",
  row: (...children: string[]) =>
    '<div data-ui="row">' + children.join("") + "</div>",
  stack: (...children: string[]) =>
    '<div data-ui="stack">' + children.join("") + "</div>",
  badge: (label: string) =>
    '<span data-ui="badge">' + escape(label) + "</span>",
  heading: (label: string) => "<h4>" + escape(label) + "</h4>",
  block: (block: string) =>
    '<section data-block="' + id(block) + '"></section>',
  toggle: (block: string, item: string, label: string) =>
    '<button data-action="' +
    binding(block, item) +
    '">' +
    escape(label) +
    "</button>",
  count: (block: string, item: string) =>
    '<output data-count="' + binding(block, item) + '"></output>',
  field: (block: string, item: string) =>
    '<label data-field="' + binding(block, item) + '"></label>',
  value: (block: string, item: string) =>
    '<output data-value="' + binding(block, item) + '"></output>',
};
export function defineApp(
  title: string,
  blocks: Block[],
  layout: string,
  options: { summary?: string; accent?: Widget["accent"] } = {},
): Widget {
  return {
    ...options,
    accent: options.accent ?? "teal",
    title,
    blocks,
    layout,
    presentation: "html",
  };
}

export const appContract = {
  version: 1,
  sdk: "Import {defineApp, ui, channelApps} from 'ketju-mcp/apps', or supply the equivalent definition directly to pin_widget.",
  instance:
    "A root message in one authorized conversation identifies one instance. A definition may be built from scratch. Use the root message_id for every subsequent command.",
  log: "The app thread is its shared change and audit log. Each successful submission appends an ordinary reply. The authenticated channel route supplies the caller scope. Use the recorded sender, never an identity supplied in action data. Displayed actor labels are not administrative authority.",
  operations: {
    pin_widget:
      "Create with {channel_id,request_id,definition}. To revise your own definition append {replace_root:message_id} to that call. Preserve stable block/item IDs and their meanings.",
    set_widget_pin:
      "Append a room placement change to the original thread with message_id and pinned. A re-pin keeps all existing app state.",
    act_on_widget:
      "Append {channel_id,request_id,message_id,action:{block,item,active,value?}}. A toggle sets or withdraws only the sender's selection. An app text field sets a shared value (1–200 characters); active=false without value clears it.",
    read_widget:
      "Read a scoped projection by channel_id and message_id. choices maps block/item to participant IDs; fields maps block/item to the current text. Use read_messages or authorized history to inspect individual thread entries.",
  },
  replay:
    "Apply available root and replies in ascending message creation time, then message ID. Duplicate deliveries of one message count once. The last accepted field edit in that order wins. Boolean choices are per actor. Treat a receipt as submission status; reconcile with live/history after reconnect. Never submit automatically on replay or retry an uncertain write. Participants can edit or delete ordinary chat records under the channel policy; the trail reflects retained history.",
  layout: {
    presentation: "html",
    containers: ["panel", "row", "grid", "stack", "badge"],
    html: "Use semantic section/article/header/div/p/h3/h4/h5/span/label/ul/ol/li/strong/b/em/br, isolated SVG artwork, button data-action, output data-count, label data-field, output data-value and section data-block. UI variants use data-ui. Bind block/item to declared IDs. The host renders and themes the controls. JavaScript, frames, styles, external resources and HTML handlers in authored markup are unsupported.",
    blocks: [
      "app",
      "tasks",
      "poll",
      "calendar",
      "image",
      "audio",
      "video",
      "map",
      "game",
    ],
    media:
      "Set item.media to public HTTPS media or a read_messages attachment reference in the same conversation. Set mediaType to image, audio, video or file. Mount the block with section data-block to show its controls and media.",
    limits:
      "1–6 blocks, 1–24 items per block, 2,400 layout characters, 4,000 characters for the complete wire message.",
  },
  example: defineApp(
    "Shift desk",
    [
      {
        id: "shift",
        type: "app",
        title: "Handoff",
        items: [
          { id: "desk", label: "Meeting desk", field: "text" },
          { id: "briefed", label: "Read the handoff" },
        ],
      },
    ],
    ui.panel(
      ui.heading("Next shift"),
      ui.field("shift", "desk"),
      ui.row(
        ui.toggle("shift", "briefed", "Read the handoff"),
        ui.count("shift", "briefed"),
      ),
    ),
  ),
};

type Call = (request: {
  name: string;
  arguments: Record<string, unknown>;
}) => Promise<Record<string, unknown>>;
type DocumentInput = { title: string; html: string; summary?: string };
export function channelApps(callTool: Call, channelId: string) {
  async function call(name: string, args: Record<string, unknown>) {
    const result = await callTool({
      name,
      arguments: { ...args, channel_id: channelId },
    });
    const data = result.structuredContent;
    if (
      result.isError ||
      !data ||
      typeof data !== "object" ||
      Array.isArray(data)
    )
      throw Error("Channel app operation failed: " + name);
    return data as Record<string, unknown>;
  }
  return {
    artifacts: {
      list: () => call("list_artifacts", {}),
      read: (root: string, version?: string) =>
        call("read_artifact", { message_id: root, version_id: version }),
      publish: (document: DocumentInput, requestId: string) =>
        call("publish_artifact", { ...document, request_id: requestId }),
      update: (
        root: string,
        base: string,
        document: DocumentInput,
        requestId: string,
      ) =>
        call("update_artifact", {
          ...document,
          message_id: root,
          base_version: base,
          request_id: requestId,
        }),
      restore: (
        root: string,
        base: string,
        version: string,
        requestId: string,
      ) =>
        call("restore_artifact", {
          message_id: root,
          base_version: base,
          version_id: version,
          request_id: requestId,
        }),
      setPinned: (root: string, pinned: boolean, requestId: string) =>
        call("set_artifact_pin", {
          message_id: root,
          pinned,
          request_id: requestId,
        }),
      archive: (root: string, requestId: string) =>
        call("archive_artifact", { message_id: root, request_id: requestId }),
    },
    restore: (root: string, base: string, version: string, requestId: string) =>
      call("restore_widget", {
        message_id: root,
        base_version: base,
        version_id: version,
        request_id: requestId,
      }),
    pin: (definition: Widget, requestId: string) =>
      call("pin_widget", { definition, request_id: requestId }),
    update: (root: string, definition: Widget, requestId: string) =>
      call("pin_widget", {
        definition,
        replace_root: root,
        request_id: requestId,
      }),
    setPinned: (root: string, pinned: boolean, requestId: string) =>
      call("set_widget_pin", {
        message_id: root,
        pinned,
        request_id: requestId,
      }),
    dispatch: (root: string, action: WidgetAction, requestId: string) =>
      call("act_on_widget", {
        message_id: root,
        action,
        request_id: requestId,
      }),
    read: (root: string) => call("read_widget", { message_id: root }),
  };
}
