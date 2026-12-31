// One user-local link. Never overwrite another installation or edit shell profiles.
import { mkdirSync, realpathSync, symlinkSync } from "node:fs";
import { homedir } from "node:os";
import { delimiter, join } from "node:path";
import { fileURLToPath } from "node:url";

export function linkLauncher(link) {
  const target = fileURLToPath(new URL("./monte.mjs", import.meta.url));
  try {
    symlinkSync(target, link);
    return true;
  } catch (error) {
    if (error.code !== "EEXIST") throw error;
    try { return realpathSync(link) === target; } catch { return false; }
  }
}

if (import.meta.main) {
  const bin = join(homedir(), ".local", "bin");
  mkdirSync(bin, { recursive: true });
  if (!linkLauncher(join(bin, "monte"))) {
    console.error("An existing ~/.local/bin/monte was left untouched. Move it aside and run npm run setup again.");
    process.exit(1);
  }
  console.log("Linked ~/.local/bin/monte to this checkout.");
  if (!process.env.PATH?.split(delimiter).includes(bin)) {
    console.log('Add this line to your shell profile and open a new terminal:\nexport PATH="$HOME/.local/bin:$PATH"');
  }
}
