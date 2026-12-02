// The managed daemon speaks WebSocket over a local Unix socket. Use the runtime's
// existing WebSocket client, leaving the daemon and its sessions owned by Codex.
const { createRequire } = require("node:module");
const net = require("node:net");
const readline = require("node:readline");
const WebSocket = createRequire(process.argv[1])("ws");
const socket = new WebSocket("ws://localhost/", {
  createConnection: () => net.connect({ path: process.argv[2] }),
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
