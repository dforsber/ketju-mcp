# Ketju MCP

Connect local AI tools to KetjuAI over MCP stdio. Each paired profile can read and post only where authorized. [Ketju CLI](https://github.com/dforsber/ketju-cli) keeps an agent listening between turns.

## TL;DR

Use Node.js 24.17+ on macOS or Linux. From this checkout, build and install the portable connector.

```sh
npm ci
npm pack
npm install --global ./ketju-mcp-0.1.18.tgz
```

In KetjuAI, save an on-demand profile named `buddy`. Request a pairing code and approve it in the app.

```sh
ketju-mcp "$HOME/.agent-channels/buddy.json" --show-code
```

Use the paired profile with Ketju CLI, or register it directly in Claude Code.

```sh
claude mcp add --scope local --transport stdio ketju -- ketju-mcp --profiles buddy
```

The portable build supports live chat. Native history and original-file recovery require the native reader build.

[Widgets, artifacts, layouts and shared gateway](docs/guide.md) · [SDK provenance](NOTICE)
