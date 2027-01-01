#!/usr/bin/env node
// Developer launcher. Only an explicit "live" uses the desktop app's SSH tunnel.
import { spawn } from "node:child_process";
import { once } from "node:events";
import { accessSync, constants } from "node:fs";
import { delimiter, join } from "node:path";
import { fileURLToPath } from "node:url";

const app = fileURLToPath(new URL("../", import.meta.url));
const usage = `Usage: monte [live] [--check]
  monte               Start the local mock and open the desktop app (read only).
  monte live          Open the desktop app with its saved SSH connection (read only).
  monte --check       Verify the local mock and exit.
  monte live --check  Check local prerequisites without connecting or opening the app.
  monte --help        Show this help.`;

function checkTools() {
  const executable = path => {
    try { accessSync(path, constants.X_OK); return true; } catch { return false; }
  };
  for (const name of ["npm", "cargo", "ssh"]) {
    if (!process.env.PATH?.split(delimiter).some(dir => executable(join(dir, name)))) {
      throw new Error(`${name} is missing from PATH.`);
    }
  }
  for (const name of ["tsc", "vite"]) {
    if (!executable(join(app, "node_modules", ".bin", name))) {
      throw new Error("Missing frontend dependencies. Run npm ci in apps/monte.");
    }
  }
  console.log("Local tools found. SSH settings and remote connectivity were not tested.");
}

async function startMock() {
  // Binding port zero on the mock itself avoids a race with other local processes.
  Object.assign(process.env, {
    HOST: "127.0.0.1", PORT: "0", REPO: fileURLToPath(new URL("../../../", import.meta.url)),
    MOCK_CONTROL_TOKEN: "", MOCK_EMBED_TOKEN: "0", MOCK_INCIDENTS: "0",
  });
  const { server } = await import("../mock/backend.mjs");
  if (!server.listening) await once(server, "listening");
  const backend = `http://127.0.0.1:${server.address().port}`;
  const response = await fetch(backend + "/state.json", {
    signal: AbortSignal.timeout(5000), redirect: "error",
  });
  const data = await response.json();
  if (!response.ok || data.status?.environment !== "mock" || data.status.connection !== "connected"
      || !Array.isArray(data.strategies) || !data.strategies.length) {
    throw new Error("The mock did not return synthetic strategies. Launch cancelled.");
  }
  console.log(`monte · Local mock · Read only · ${data.strategies.length} strategies`);
  return backend;
}

async function desktop(env) {
  const child = spawn("npm", ["run", "desktop"], { cwd: app, env, stdio: "inherit" });
  const [code, signal] = await once(child, "exit");
  return code ?? (signal === "SIGINT" ? 130 : 1);
}

export async function launch(args, open = desktop, mock = startMock) {
  if (args.length === 1 && ["--help", "-h"].includes(args[0])) {
    console.log(usage);
    return 0;
  }
  const live = args[0] === "live";
  const flags = live ? args.slice(1) : args;
  const check = flags.length === 1 && flags[0] === "--check";
  if (flags.length && !check) throw new Error(usage);

  const env = { ...process.env, MONTE_CONTROLS: "0", MONTE_CLICK_TRADING: "0" };
  for (const name of ["MONTE_BACKEND", "MONTE_BACKEND_URL", "MONTE_CONTROL_TOKEN", "MONTE_SSH",
    "MONTE_SETTINGS", "HOST", "PORT", "MOCK_CONTROL_TOKEN", "MOCK_EMBED_TOKEN", "MOCK_INCIDENTS"]) {
    delete env[name];
  }
  if (live) {
    if (check) {
      checkTools();
      return 0;
    }
    console.log("monte · Live data · Read only · Desktop SSH tunnel");
  } else {
    env.MONTE_BACKEND = await mock();
    if (check) return 0;
  }
  return open(env);
}

// The synthetic feed and its timers belong to this process and end with the app.
if (import.meta.main) {
  launch(process.argv.slice(2)).then(code => process.exit(code), error => {
    console.error("monte:", error.message);
    process.exit(1);
  });
}
