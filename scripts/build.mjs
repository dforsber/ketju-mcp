import { stripTypeScriptTypes } from "node:module";
import { readFile, writeFile, chmod } from "node:fs/promises";
import { build } from "vite";

await build({
  configFile: false,
  publicDir: false,
  envDir: false,
  define: { __LOCAL_REFERENCE__: "false" },
  ssr: { noExternal: ["boilstream-consumer"] },
  build: {
    ssr: "src/mcp/device-main.ts",
    target: "node24",
    rolldownOptions: {
      output: {
        banner: "#!/usr/bin/env node",
        entryFileNames: "ketju-mcp.mjs",
        codeSplitting: false,
      },
    },
  },
});
await chmod("dist/ketju-mcp.mjs", 0o755);

// The authoring SDK is a standalone ESM entry for agent programs.
await writeFile("dist/channel-apps.mjs", stripTypeScriptTypes(await readFile("src/widgets/authoring.ts", "utf8")));
