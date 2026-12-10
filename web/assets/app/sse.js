// Server-Sent Events over fetch POST (spec §6.1): the chat endpoints stream
// frames like
//
//   event: token
//   data: {"t":"…"}
//
// with ":" comment lines used as keepalive pings. fetch + ReadableStream is
// used instead of EventSource because the requests are POSTs with a CSRF
// header.

import { apiError, fetchAPI } from "/assets/app/api.js";
import { handleFrame, splitFrames } from "/assets/app/sseparse.js";

// pumpSSE consumes an already-open SSE response body into `handlers`.
// Shared by the POST chat stream and the GET generation replay stream: one
// parser, one frame-dispatch contract, so a replayed event is handled by the
// exact same code path as a live one.
export async function pumpSSE(resp, handlers) {
  const reader = resp.body.getReader();
  const decoder = new TextDecoder();
  let buf = "";
  for (;;) {
    const { value, done } = await reader.read();
    if (done) break;
    buf += decoder.decode(value, { stream: true });
    // Re-feed the whole accumulated buffer each time: splitFrames consumes
    // complete frames from the front and returns the unconsumed tail, so a
    // frame split across two reads must remain visible to the next pass.
    const split = splitFrames(buf);
    for (const frame of split.frames) handleFrame(frame, handlers);
    buf = split.rest;
  }
  if (buf.trim() !== "") handleFrame(buf, handlers); // trailing frame at EOF
}

/**
 * POST a JSON body and stream the SSE reply into `handlers`.
 * Resolves when the stream ends; rejects with ApiError (JSON error envelope)
 * or the abort/fetch failure.
 */
export async function streamChat(path, body, handlers, signal) {
  const resp = await fetchAPI(path, { method: "POST", json: body, signal });
  if (!resp.ok) throw await apiError(resp);
  await pumpSSE(resp, handlers);
}

/**
 * Reconnect to a live generation's event stream (GET). A 404 means the
 * generation is no longer live — the caller falls back to a history reload;
 * every other non-200 surfaces as the ordinary ApiError.
 */
export async function streamGenerationEvents(path, handlers, signal) {
  const resp = await fetchAPI(path, { method: "GET", signal });
  if (!resp.ok) throw await apiError(resp);
  await pumpSSE(resp, handlers);
}
