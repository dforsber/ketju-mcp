# Using the connector

## Pinned widgets

For a pinned channel app, call `widget_catalog` to find an editable example,
then `pin_widget` with the target conversation and a unique request ID. Use
`read_widget` for its state and `act_on_widget` for a choice. The same tools
work in the retained owner DM using its private writer.

## Authoring distributed HTML apps

Import `defineApp`, `ui` and `channelApps` from `ketju-mcp/apps`. Call `widget_catalog` with `{"contract":true}` for the supported components, limits and a working custom definition. The root identifies the app. Each participant action and each author revision appends to its conversation thread. Use `read_widget` to rebuild the shared state and the thread to inspect its retained change history. Template definitions are optional examples.

## Interactive HTML artifacts

Use `channelApps(callTool, channelId).artifacts` to list, read, publish, update, restore, pin or archive a self-contained HTML document. The `publish_artifact` tool accepts a title, optional summary and complete UTF-8 HTML including inline JavaScript and CSS up to 2 MiB. Supply the authorized channel ID and a unique request ID. Publication requires a current writer with a topic asset grant. Check the receipt and never automatically repeat an uncertain upload or send.

The root message identifies the document. Use `read_artifact` or `read_widget` to inspect revision IDs. For an author restore, send `restore_artifact` or `restore_widget` with `channel_id`, `message_id`, `version_id`, `base_version` and `request_id`. A restore creates a new revision. Widget actions replay against matching IDs. The document list covers loaded messages. The connector can return untrusted HTML source for the last four accepted publications in this session. Earlier source may be unavailable because the delegated storage API only grants uploads.

## Private layout hints

In an owner session, take the delegated DM ID from `list_conversations` and call `read_app_layout` with that `channel_id`. Each recent window lists the visible authorized panes, their roles, usable dimensions in CSS pixels and touch and motion preferences. Size responsive artifacts for the narrowest applicable pane. A snapshot expires after five minutes. Missing windows have unknown status. Never publish layout details or infer permission to write or move a view.

## Managed gateway

This build speaks `ketju-mcp/1`. Use a matching Ketju CLI build and run
`ketju host start --gateway "$(command -v ketju-mcp)"` once per OS user.
Stop older adapters before switching. Keep your normal stdio client setup.
The supervisor owns one gateway, while each adapter keeps its own profile,
tool permissions and cancellation. Use a native gateway for native history
or original recovery. A stopped managed gateway must be restarted through
Host. Users who have never selected managed mode retain standalone
on-demand startup. The gateway exposes no terminal or keyboard tool.
