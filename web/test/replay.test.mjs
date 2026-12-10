// Replay stream coverage: the GET /generations/{id}/events path shares the
// exact framing/parser loop as the POST chat stream, and a non-200 — in
// particular the 404 a finished generation returns — surfaces as the ordinary
// ApiError so the caller can fall back to a history reload.
import { test } from "node:test";
import assert from "node:assert/strict";
import { register } from "node:module";

register("./resolver.mjs", import.meta.url);

globalThis.document = { cookie: "" };
const { streamGenerationEvents } = await import("../assets/app/sse.js");

test("replay GET parses the same SSE frame contract as the POST stream", async () => {
  const frames =
    'event: start\ndata: {"generation_id":"g1","message_id":"m1"}\n\n' +
    'event: tool_end\ndata: {"call_id":"c1","status":"ok","summary":"done"}\n\n' +
    'event: done\ndata: {"status":"complete","rounds":[]}\n\n';
  const seen = [];
  globalThis.fetch = async () => ({
    ok: true,
    status: 200,
    body: {
      getReader: () => {
        const bytes = new TextEncoder().encode(frames);
        let off = 0;
        return {
          read: async () =>
            off < bytes.length
              ? { value: bytes.subarray(off, (off += 7)), done: false }
              : { value: undefined, done: true },
          cancel() {},
        };
      },
    },
  });
  await streamGenerationEvents("/api/v1/generations/g1/events", {
    onStart: (d) => seen.push(["start", d.generation_id]),
    onToolEnd: (d) => seen.push(["tool_end", d.status]),
    onDone: (d) => seen.push(["done", d.status]),
  });
  assert.deepEqual(seen, [
    ["start", "g1"],
    ["tool_end", "ok"],
    ["done", "complete"],
  ]);
});

test("a finished generation's replay 404 rejects with ApiError, never hangs", async () => {
  globalThis.fetch = async () => ({
    ok: false,
    status: 404,
    json: async () => ({ error: { code: "not_found", message: "no live generation" } }),
  });
  await assert.rejects(
    () => streamGenerationEvents("/api/v1/generations/gone/events", {}),
    (err) => err.status === 404 && err.code === "not_found",
  );
});
