import test from "node:test";
import assert from "node:assert/strict";
import { sshAdvice, silentBackendAdvice } from "../src/lib/sshAdvice.ts";

test("an unknown server: connect once in a terminal, with the command", () => {
  const advice = sshAdvice("Host key verification failed.", "liveviewer");
  assert.equal(advice?.command, "ssh liveviewer");
});

test("a changed server key gets no command to wave it through", () => {
  const advice = sshAdvice("@@@ WARNING: REMOTE HOST IDENTIFICATION HAS CHANGED! @@@\nHost key verification failed.", "liveviewer");
  assert.match(advice!.text, /not the one this Mac knew/);
  assert.equal(advice?.command, undefined);
});

test("a refused key: load it into the agent", () => {
  assert.equal(sshAdvice("me@box: Permission denied (publickey).", "box")?.command, "ssh-add --apple-use-keychain");
});

test("too many keys is told apart from a refused one", () => {
  assert.match(sshAdvice("Received disconnect: Too many authentication failures", "box")!.text, /IdentitiesOnly/);
});

test("an unknown name, an unreachable network, a refused port", () => {
  assert.match(sshAdvice("ssh: Could not resolve hostname boxx: nodename nor servname provided", "boxx")!.text, /does not know "boxx"/);
  assert.match(sshAdvice("ssh: connect to host 10.0.0.2 port 22: Operation timed out", "box")!.text, /VPN/);
  assert.match(sshAdvice("ssh: connect to host 10.0.0.2 port 22: Connection refused", "box")!.text, /refused SSH/);
});

test("nothing to add to what ssh said", () => {
  assert.equal(sshAdvice("ssh exited with status 255", "box"), null);
});

test("a host that is not a plain name is not pasted raw into a command", () => {
  assert.equal(sshAdvice("Host key verification failed.", "box; rm -rf ~")?.command, "ssh 'box; rm -rf ~'");
});

test("a silent backend names the port", () => {
  assert.match(silentBackendAdvice("9000").text, /port 9000/);
});
