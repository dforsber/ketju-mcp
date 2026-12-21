import { prepareOverlay } from "./overlay";
import type { McpServer } from "@modelcontextprotocol/sdk/server/mcp.js";
import { themeSpec } from "../features/chat/theme-spec";
import { artwork } from "../features/chat/theme-art";

export function prepareThemeTool(server: McpServer) {
  server.registerTool(
    "create_channel_theme",
    {
      description:
        "Design a personal channel theme locally. Choose a motif, hex color, texture and opacity percent. Choose controls and trim. Return the recipe for user preview in Channel details or gallery import and a transparent SVG preview. Never sends messages or changes anyone’s preferences.",
      annotations: { readOnlyHint: true, openWorldHint: false },
      inputSchema: themeSpec,
    },
    async (recipe) => ({
      structuredContent: { recipe },
      content: [
        { type: "text", text: JSON.stringify(recipe) },
        {
          type: "resource",
          resource: {
            uri: "theme:///preview.svg",
            mimeType: "image/svg+xml",
            text: artwork(recipe),
          },
        },
      ],
    }),
  );
  prepareOverlay(server);
}
