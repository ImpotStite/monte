// What to do when the tunnel will not come up, from what ssh said. ssh runs
// without a terminal (BatchMode), so anything it would have asked becomes a
// failure here; each is turned into the one thing that fixes it.

export interface SshAdvice {
  /** What is wrong and what to do, in a sentence. */
  text: string;
  /** A command to run once in a terminal, offered to copy. */
  command?: string;
}

/** Shell-safe enough for an ssh alias or user@host (valid_host allows no more). */
const quoteHost = (host: string) => (/^[A-Za-z0-9._@-]+$/.test(host) ? host : `'${host.replace(/'/g, "")}'`);

/**
 * Advice for a tunnel that is down, from ssh's last words. Null when there is
 * nothing more useful to say than what ssh said.
 */
export function sshAdvice(detail: string, host: string): SshAdvice | null {
  const said = detail.toLowerCase();
  const target = quoteHost(host.trim() || "<host>");
  // A changed key could be someone in between: no command to wave it through.
  if (said.includes("identification has changed") || (said.includes("host key for") && said.includes("has changed"))) {
    return { text: "The server's key is not the one this Mac knew. Ask whoever runs the server whether it changed before trusting the new one." };
  }
  if (said.includes("host key verification failed")) {
    return { text: "This Mac does not know the server yet. Connect once in a terminal and accept its key; then Connect here.", command: `ssh ${target}` };
  }
  if (said.includes("too many authentication failures")) {
    return { text: "ssh offered too many keys before the right one. Name the key for this host with IdentityFile and IdentitiesOnly yes in ~/.ssh/config." };
  }
  if (said.includes("permission denied")) {
    return { text: "The server refused the key. Load it into the agent with the keychain, so it needs no prompt; if it still fails, the key is not on the server.", command: "ssh-add --apple-use-keychain" };
  }
  if (said.includes("could not resolve hostname")) {
    return { text: `ssh does not know "${host.trim()}". Use an alias from ~/.ssh/config (the list above), or user@machine.` };
  }
  if (said.includes("timed out") || said.includes("no route to host") || said.includes("network is unreachable")) {
    return { text: "The server does not answer from this network. If it is reached through a VPN, connect it first; monte tries again by itself." };
  }
  if (said.includes("connection refused")) {
    return { text: "The machine answered but refused SSH: the address or the SSH port in ~/.ssh/config may be wrong." };
  }
  return null;
}

/** Advice for a tunnel that is up while the backend behind it does not answer. */
export function silentBackendAdvice(port: string): SshAdvice {
  return { text: `The tunnel is open but nothing answers on port ${port.trim() || "8787"} on the server: the port may be another one, or the viewer is not running there.` };
}
