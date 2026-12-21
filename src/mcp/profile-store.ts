import { createHash, randomUUID } from "node:crypto";
import { constants } from "node:fs";
import { lstat, open, rename, unlink, writeFile } from "node:fs/promises";
import { homedir } from "node:os";
import { join } from "node:path";
import { deviceConfig, type DeviceConfig } from "../account/machine-config";

async function directory(home: string) {
  const dir = join(home, ".agent-channels");
  const info = await lstat(dir);
  if (
    !info.isDirectory() ||
    info.uid !== process.getuid?.() ||
    info.mode & 0o077
  )
    throw Error("Private profile directory required");
  return dir;
}
async function read(path: string) {
  const file = await open(
    path,
    constants.O_RDONLY | constants.O_NOFOLLOW | constants.O_NONBLOCK,
  );
  try {
    const info = await file.stat();
    if (
      !info.isFile() ||
      info.uid !== process.getuid?.() ||
      info.mode & 0o077 ||
      info.size > 32768
    )
      throw Error("Invalid private profile");
    return await file.readFile("utf8");
  } finally {
    await file.close();
  }
}
// Only operator-supplied names, never a path or glob from MCP tool arguments.
export async function namedProfiles(names: string[], home = homedir()) {
  if (
    !names.length ||
    names.length > 32 ||
    new Set(names).size !== names.length ||
    names.some((n) => !/^[a-z][a-z0-9_-]{0,30}$/.test(n))
  )
    throw Error("Invalid profile list");
  const dir = await directory(home);
  return Promise.all(
    names.map(async (name) => {
      const config = deviceConfig.parse(
        JSON.parse(await read(join(dir, name + ".json"))),
      );
      if (config.profile !== name || config.connect !== "on-demand")
        throw Error("Profile mismatch");
      return config;
    }),
  );
}
// A hint, never a credential or grant. Changing scope or instructions drops it.
export async function selectionHint(
  profiles: DeviceConfig[],
  home = homedir(),
) {
  const dir = await directory(home);
  const scope = createHash("sha256")
    .update(JSON.stringify(profiles))
    .digest("hex");
  const path = join(dir, ".last-" + scope);
  const last = await read(path).catch(() => undefined);
  return {
    recent: profiles.find((p) => p.profile === last)?.profile,
    async save(profile: string) {
      if (!profiles.some((p) => p.profile === profile))
        throw Error("Unknown profile");
      const tmp = join(dir, "." + randomUUID());
      await writeFile(tmp, profile, { flag: "wx", mode: 0o600 });
      try {
        await rename(tmp, path);
      } finally {
        await unlink(tmp).catch(() => undefined);
      }
    },
  };
}
