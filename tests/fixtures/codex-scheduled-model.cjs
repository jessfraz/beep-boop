const { createServer } = require("node:http");
const { appendFile, access } = require("node:fs/promises");
const { join } = require("node:path");
const { setTimeout } = require("node:timers/promises");
const root = process.argv[2];
const server = createServer(async (req, res) => {
  if (req.url !== "/v1/responses" || req.method !== "POST") {
    res.writeHead(404).end();
    return;
  }
  const chunks = [];
  for await (const chunk of req) chunks.push(chunk);
  const body = JSON.parse(Buffer.concat(chunks));
  const input = JSON.stringify(body.input);
  const job = ["alpha", "beta"].find(id => input.includes("scheduled-" + id + "-fixture"));
  if (!job) { res.writeHead(400).end("Expected scheduled work"); return; }
  const metadata = JSON.parse(body.client_metadata["x-codex-turn-metadata"]);
  await appendFile(join(root, job + ".requests"), JSON.stringify({thread_id:metadata.thread_id,turn_id:metadata.turn_id})+"\n");
  while (!res.destroyed) {
    try { await access(join(root, job + ".release")); break; }
    catch (error) { if (error.code !== "ENOENT") throw error; }
    await setTimeout(20);
  }
  if (res.destroyed) return;
  const events = [
    { type: "response.created", response: {id: job} },
    { type: "response.output_item.done", item: {type: "message", id: "reply-"+job,
      phase: "final_answer", role: "assistant", content: [{type:"output_text", text: "Completed "+job+" fixture."}]} },
    { type: "response.completed", response: {id: job, usage: {input_tokens: 0, output_tokens: 0, total_tokens: 0}} },
  ];
  res.writeHead(200, {"Content-Type":"text/event-stream"});
  res.end(events.map(event => "data: "+JSON.stringify(event)+"\n\n").join(""));
});
server.listen(0, "127.0.0.1", () => console.log(server.address().port));
