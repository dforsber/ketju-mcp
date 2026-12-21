// @vitest-environment node
import { it, expect } from "vitest";
import {
  mkdtemp,
  mkdir,
  writeFile,
  readdir,
  readFile,
  symlink,
  chmod,
  rm,
} from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { randomUUID } from "node:crypto";
import { namedProfiles, selectionHint } from "./profile-store";

it("remembers a selection within one operator allowlist and rejects unsafe files", async () => {
  const home = await mkdtemp(join(tmpdir(), "mcp-profiles-"));
  try {
    const dir = join(home, ".agent-channels");
    await mkdir(dir, { mode: 0o700 });
    const base = {
      access: "delegated",
      owner: randomUUID(),
      tenant: 1,
      channel: randomUUID(),
      catalog: randomUUID(),
      connect: "on-demand",
    };
    for (const name of ["aino", "otso"])
      await writeFile(
        join(dir, name + ".json"),
        JSON.stringify({
          ...base,
          persona: randomUUID(),
          profile: name,
          handle: name,
        }),
        { mode: 0o600 },
      );
    const profiles = await namedProfiles(["aino", "otso"], home);
    const hint = await selectionHint(profiles, home);
    await hint.save("otso");
    expect((await selectionHint(profiles, home)).recent).toBe("otso");
    expect(
      (await selectionHint(profiles.slice(1), home)).recent,
    ).toBeUndefined();
    const file = (await readdir(dir)).find((f) => f.startsWith(".last-"))!;
    expect(await readFile(join(dir, file), "utf8")).toBe("otso");
    await expect(namedProfiles(["../escape"], home)).rejects.toThrow();
    await symlink("otso.json", join(dir, "link.json"));
    await expect(namedProfiles(["link"], home)).rejects.toThrow();
    await chmod(join(dir, "otso.json"), 0o644);
    await expect(namedProfiles(["otso"], home)).rejects.toThrow();
  } finally {
    await rm(home, { recursive: true, force: true });
  }
});
