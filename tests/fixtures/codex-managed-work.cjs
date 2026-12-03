// Run the real host callback against a disposable managed socket and starter.
const assert = require("node:assert/strict");
const { execFile } = require("node:child_process");
const { once } = require("node:events");
const fs = require("node:fs");
const http = require("node:http");
const { createRequire } = require("node:module");
const net = require("node:net");
const path = require("node:path");
const { promisify } = require("node:util");
const [runtime, client, test] = process.argv.slice(2);
const { WebSocketServer } = createRequire(runtime)("ws");

async function run() {
  const home = fs.mkdtempSync("/tmp/managed-work-");
  const control = path.join(home, "app-server-control");
  const socket = path.join(control, "app-server-control.sock");
  const starts = path.join(home, "starts");
  const backend = http.createServer();
  const denied = http.createServer((_req, res) => res.writeHead(403).end());
  const ws = new WebSocketServer({server: backend});
  const methods = [];
  ws.on("connection", connection => connection.on("message", bytes => {
    const {id, method} = JSON.parse(bytes);
    methods.push(method);
    if (method === "initialized") return;
    const replies = {initialize: {}, "server/diagnostics": {process: {id: process.pid}}, "thread/list": {data: [], nextCursor: null}};
    assert(Object.hasOwn(replies, method));
    connection.send(JSON.stringify({id, result: replies[method]}));
  }));
  async function list(expectation) {
    await promisify(execFile)(client, ["--exact", test, "--nocapture"], {
      env: {...process.env, PATH: home + path.delimiter + process.env.PATH,
        CODEX_HOME: home, AGENT_RUNTIME_PATH: runtime, BEEP_BOOP_TEST_MANAGED_LIST: expectation},
      timeout: 15000,
    });
  }
  try {
    fs.mkdirSync(control);
    const ready = path.join(home, "fixture.sock");
    backend.listen(ready);
    await once(backend, "listening");
    fs.writeFileSync(path.join(home, "codex"), `#!${process.execPath}
const fs = require("node:fs"), assert = require("node:assert/strict");
assert.deepEqual(process.argv.slice(2), ["app-server", "daemon", "start"]);
assert.equal(process.env.CODEX_HOME, ${JSON.stringify(home)});
fs.appendFileSync(${JSON.stringify(starts)}, "start\\n");
fs.rmSync(${JSON.stringify(socket)}, {force: true});
fs.symlinkSync(${JSON.stringify(ready)}, ${JSON.stringify(socket)});
`, {mode: 0o700});

    await list("connected");  // Missing socket.
    await list("connected");  // Already listening.
    assert.equal(fs.readFileSync(starts, "utf8"), "start\n");
    fs.unlinkSync(socket);
    const stale = net.createServer();
    const prior = path.join(home, "prior.sock");
    stale.listen(prior);
    await once(stale, "listening");
    fs.renameSync(prior, socket);
    await new Promise(resolve => stale.close(resolve)); // Stale inode, ECONNREFUSED.
    await list("connected");
    assert.equal(fs.readFileSync(starts, "utf8"), "start\nstart\n");
    fs.unlinkSync(socket);
    denied.listen(socket);
    await once(denied, "listening");
    await list("rejected");
    await new Promise(resolve => denied.close(resolve));
    fs.rmdirSync(control);
    fs.writeFileSync(control, ""); // A malformed profile path returns ENOTDIR.
    await list("rejected");
    assert.equal(fs.readFileSync(starts, "utf8"), "start\nstart\n");
    assert.deepEqual(methods, Array(3).fill(["initialize", "initialized", "server/diagnostics", "thread/list"]).flat());
  } finally {
    ws.close();
    backend.close();
    denied.close();
    fs.rmSync(home, {recursive: true, force: true});
  }
}
run().catch(error => {console.error(error.stderr || error); process.exitCode = 1;});
