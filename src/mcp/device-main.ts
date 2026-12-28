// The installable device connector has no member or administrator login path.
import { readFile } from "node:fs/promises";
import { namedProfiles } from "./profile-store";
import { runDevice, runLocalHost } from "./run-device";
import { deviceConfig } from "./device-login";

async function start() {
  if (process.argv.length === 3 && ["--help", "-h"].includes(process.argv[2])) {
    console.log("Usage: ketju-mcp PROFILE.json [--show-code | --pair | --forget]\n       ketju-mcp --profiles NAME [NAME ...]");
    return;
  }
  if (["--local-mcp-host", "--ketju-gateway"].includes(process.argv[2])) {
    return runLocalHost();
  }
  if (process.argv[2] === "--profiles") {
    if (process.env.NODE_TLS_REJECT_UNAUTHORIZED === "0") throw Error();
    return runDevice(await namedProfiles(process.argv.slice(3)));
  }
  const [file, mode, ...extra] = process.argv.slice(2);
  if (
    !file ||
    extra.length ||
    (mode !== undefined &&
      !["--show-code", "--pair", "--forget"].includes(mode)) ||
    process.env.NODE_TLS_REJECT_UNAUTHORIZED === "0"
  )
    throw Error();
  const raw = JSON.parse(await readFile(file, "utf8"));
  if (Array.isArray(raw) && raw.length > 1) return runDevice(raw, mode);
  const config = deviceConfig.parse(raw);
  if (config.connect !== "on-demand") throw Error();
  await runDevice(config, mode);
}
start().catch(() => {
  console.error(
    "Provide the on-demand profile from Agent Channels and use verified TLS.",
  );
  process.exitCode = 1;
});
