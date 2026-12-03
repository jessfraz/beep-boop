// The managed daemon speaks WebSocket over a local Unix socket. Use the runtime's
// existing WebSocket client, leaving the daemon and its sessions owned by Codex.
const { createRequire } = require("node:module");
const { execFile } = require("node:child_process");
const { once } = require("node:events");
const net = require("node:net");
const readline = require("node:readline");
const { promisify } = require("node:util");
const WebSocket = createRequire(process.argv[1])("ws");
async function connectSocket() {
  const stream = net.connect({ path: process.argv[2] });
  await once(stream, "connect");
  return stream;
}
async function connectDaemon() {
  try {
    return await connectSocket();
  } catch (error) {
    const home = process.argv[3];
    if (!home || (error.code !== "ENOENT" && error.code !== "ECONNREFUSED")) throw error;
    // Only the Unix connect failed. A live daemon owns its protocol and chats.
    await promisify(execFile)("codex", ["app-server", "daemon", "start"], {
      env: { ...process.env, CODEX_HOME: home },
      // Leave time to initialize the socket within the caller's 30s deadline.
      timeout: 25000,
    });
    return connectSocket();
  }
}
const socket = new WebSocket("ws://localhost/", {
  createConnection: (_options, callback) => {
    connectDaemon().then(stream => callback(null, stream), callback);
  },
  perMessageDeflate: false,
  maxPayload: 64 * 1024 * 1024,
});
socket.on("error", () => process.exit(1));
socket.on("close", () => process.exit(0));
socket.on("open", () => {
  const input = readline.createInterface({ input: process.stdin });
  input.on("line", (line) => socket.send(line));
  input.on("close", () => socket.close());
});
socket.on("message", (bytes) => {
  const message = JSON.parse(bytes);
  // Native clients can answer approval and user-input requests. This client
  // only consumes RPC replies and polls durable turn records for results.
  if (message.id !== undefined && message.method === undefined) {
    if (!process.stdout.write(bytes.toString() + "\n")) {
      socket.pause();
      process.stdout.once("drain", () => socket.resume());
    }
  }
});
