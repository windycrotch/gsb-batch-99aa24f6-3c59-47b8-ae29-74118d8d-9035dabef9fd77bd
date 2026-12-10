// Generation owns its in-flight operation and terminal transitions. The
// navigation port owns identity; the view port owns thread DOM assembly.
import { api, ApiError } from "/assets/app/api.js";
import { streamChat, streamGenerationEvents } from "/assets/app/sse.js";
import { toolCardNode, paintToolArgs, callFromEvent, paintCallOutcome, sharedFileFor, displayedImageFor } from "/assets/app/thread.js";
// Orphaned-generation markers: when the POST stream vanishes (refresh, tab
// crash, network drop) while a generation may still be running server-side,
// its id is parked in sessionStorage. The next page load reconnects through
// GET /generations/{id}/events, so a refresh can never duplicate a card or
// strand an approval prompt. Session-scoped by design: the marker dies with
// the tab session exactly like the SSE connection did, and it never travels
// to another device or conversation view.
const ORPHAN_PREFIX = "mullsmith:orphan-gen:";
// A marker older than this can only describe a generation the server has
// long since closed (the approval timeout alone is ten minutes). Expired
// markers are swept on read so sessionStorage cannot grow without bound.
const ORPHAN_TTL_MS = 24 * 60 * 60 * 1000;

function orphanKey(convId, genId) {
  return ORPHAN_PREFIX + convId + ":" + genId;
}

function rememberOrphan(convId, genId) {
  if (!convId || !genId) return;
  try {
    sessionStorage.setItem(orphanKey(convId, genId), JSON.stringify({ at: Date.now() }));
  } catch {
    /* storage unavailable: the reconcile reload still recovers durable rows */
  }
}

function forgetOrphan(convId, genId) {
  if (!convId || !genId) return;
  try {
    sessionStorage.removeItem(orphanKey(convId, genId));
  } catch {
    /* ignore */
  }
}

// pruneExpiredOrphans drops markers past the TTL. It scans only the small,
// session-scoped key space and is called alongside each recovery scan.
function pruneExpiredOrphans() {
  try {
    const now = Date.now();
    const stale = [];
    for (let i = 0; i < sessionStorage.length; i++) {
      const k = sessionStorage.key(i);
      if (!k || !k.startsWith(ORPHAN_PREFIX)) continue;
      let at = 0;
      try {
        at = JSON.parse(sessionStorage.getItem(k) || "{}").at || 0;
      } catch {
        at = 0;
      }
      if (now - at > ORPHAN_TTL_MS) stale.push(k);
    }
    for (const k of stale) sessionStorage.removeItem(k);
  } catch {
    /* no sessionStorage: nothing to prune */
  }
}

export function orphanedGenerations(convId) {
  pruneExpiredOrphans();
  const out = [];
  try {
    const prefix = ORPHAN_PREFIX + convId + ":";
    for (let i = 0; i < sessionStorage.length; i++) {
      const k = sessionStorage.key(i);
      if (k && k.startsWith(prefix)) out.push(k.slice(prefix.length));
    }
  } catch {
    /* no sessionStorage: nothing to recover */
  }
  return out;
}

export function createGenerationController({
  navigation, view, getMeta, syncComposerButtons, toast, handleErr, applyTitle, showCtxFull, updateCtxMeter, promoteConversation
}) {
  const $ = (selector) => document.querySelector(selector);
  let inflight = null;
  // Generations with a replay GET already in flight: guards against the same
  // orphan marker being resumed twice when a navigation commit and a
  // reconcile completion both call recoverOrphans in quick succession.
  const resuming = new Set();
  const {
    openRound, cardHost, stopSpinner, syncRoundBody, syncAssistantVisibility, ensureThinking, artifactCard, displayImage, attachApproval, retireStrandedCards, settleRound, attachRegen, refreshLastAssistant, maybeScroll,
    findRound, adoptRound, findCallCard, settleCard,
  } = view;

  // buildState assembles the per-stream bookkeeping. `replay` marks a GET
  // reconnection: it never owns an optimistic draft and its failures resolve
  // through a history reload rather than a draft rollback.
  function buildState(convId) {
    const controller = new AbortController();
    return {
      controller,
      genId: "",
      msgId: "", // id of the round currently streaming (C7)
      started: false,
      replay: false,
      errorData: null,
      nodes: null, // = st.cur.nodes: thinking/spinner helpers read this
      // Rounds in row order (C7): one entry per announced model round,
      // { id, nodes, raw, reasoning }. The bubble boundaries here ARE the
      // stored row boundaries — that is the whole live/reload agreement.
      rounds: [],
      byId: new Map(), // message_id → round, the target every event names
      cur: null, // the round currently streaming
      cards: {}, // call_id → { card, args } for the live tool cards
      // The ownership pair (review3 issue 2): WHICH conversation this
      // request addresses and WHICH view epoch owned the screen when it
      // started — the pair a navigation commit compares against before
      // disposing a generation the new thread replaces.
      convId,
      epoch: navigation.owner.current(),
    };
  }

  // buildHandlers is ONE set of SSE handlers for the POST stream and the GET
  // replay stream, so a replayed frame is processed by exactly the code a
  // live frame would hit. Every mutating handler is idempotent: a reconnected
  // stream re-receives its snapshot (start/tool_start/awaiting_approval) and
  // must not paint a second bubble or a second card.
  function buildHandlers(st) {
    const live = () => inflight === st && navigation.currentId === st.convId;
    const ensureRound = (msgId) => {
      const existing = st.byId.get(msgId);
      if (existing) return existing; // replay idempotency: same row, one bubble
      // A reconnected stream: the history render may already own the bubble.
      // Adopt it so tokens continue the same node and no duplicate appears.
      if (findRound(msgId)) return adoptRound(st, msgId);
      openRound(st, msgId);
      return st.cur;
    };
    return {
      live,
      onStart(d) {
        if (!live()) return;
        navigation.recordActivity(); // a live stream IS newer activity (finding 4)
        st.genId = d.generation_id || "";
        st.msgId = d.message_id || "";
        rememberOrphan(st.convId, st.genId); // recoverable from the next page load
        ensureRound(st.msgId); // `start` names round 1's own row (C7)
        st.started = true;
        maybeScroll(true);
      },
      onRound(d) {
        if (!live()) return;
        // A fresh assistant row exists for the next model round (C7):
        // open the bubble it names, so the live split matches history.
        st.msgId = d.message_id || "";
        ensureRound(st.msgId);
        maybeScroll(true);
      },
      onToken(t) {
        if (!live()) return;
        stopSpinner(st); // output is flowing: the "waiting" dots are done
        if (!st.cur) return;
        st.cur.raw += t;
        st.cur.nodes.text.textContent = st.cur.raw; // plain text while streaming
        syncRoundBody(st.cur);
        maybeScroll();
      },
      onReasoning(t) {
        if (!live()) return;
        if (!st.cur) return;
        st.cur.reasoning += t;
        if (!getMeta() || !getMeta().show_reasoning || !st.nodes) return;
        ensureThinking(st);
        st.nodes.thinkPre.textContent = st.cur.reasoning;
        maybeScroll();
      },
      onToolStart(d) {
        if (!live()) return;
        // Replay idempotency: the snapshot (or the history render) can already
        // hold a card for this call. Never build a second one.
        if (st.cards[d.call_id]) return;
        const round = st.byId.get(d.message_id);
        const existing = round && findCallCard(round.nodes.el, d.call_id);
        if (existing) {
          st.cards[d.call_id] = { card: existing, args: d.arguments || "", tool: d.tool, settled: false };
          return;
        }
        const host = cardHost(st, d);
        if (!host) return;
        const quiet = getMeta()?.tool_cards === "useful" && Boolean(d.status_only);
        const card = quiet ? null : toolCardNode(d.call_id, d.tool);
        const args = d.arguments || "";
        if (card) {
          host.append(card);
          paintToolArgs(card, args);
        }
        st.cards[d.call_id] = { card, args, tool: d.tool, settled: false };
        if (quiet) {
          const r = st.byId.get(d.message_id);
          if (r) syncAssistantVisibility(r.nodes.el);
        }
        maybeScroll();
      },
      onToolEnd(d) {
        if (!live()) return;
        const round = st.byId.get(d.message_id);
        // The SAME projection a reload renders from tool_calls.display
        // (C7): one paintCallOutcome for both views.
        const view = callFromEvent(d);
        const quiet = getMeta()?.tool_cards === "useful" && view.statusOnly && view.status === "ok";
        let c = st.cards[d.call_id];
        if (c && c.settled) return; // replay tail repeating the snapshot: no double paint
        if (!c) {
          // History render (or a snapshot start frame this connection missed)
          // may already hold the card; adopt it before deciding to create one.
          const existing = round && findCallCard(round.nodes.el, d.call_id);
          if (existing) {
            c = st.cards[d.call_id] = { card: existing, args: d.arguments || "", tool: d.tool, settled: false };
          }
        }
        if (!c) {
          const host = cardHost(st, d);
          if (host && !quiet) {
            const card = toolCardNode(d.call_id, d.tool);
            host.append(card);
            paintToolArgs(card, d.arguments || "");
            c = st.cards[d.call_id] = { card, args: d.arguments || "", tool: d.tool, settled: false };
          } else if (quiet) {
            c = st.cards[d.call_id] = { card: null, args: d.arguments || "", tool: d.tool, settled: false };
          }
        } else if (!c.card && !quiet) {
          const host = cardHost(st, d);
          if (host) {
            c.card = toolCardNode(d.call_id, d.tool || c.tool);
            host.append(c.card);
            paintToolArgs(c.card, c.args);
          }
        }
        if (c && c.card) {
          settleCard(c.card, view, getMeta()?.tool_cards);
          c.settled = true;
        }
        // files_share ⇒ a visible download card next to the card (§10.2).
        const file = sharedFileFor(view);
        if (file && c && !c.sharedPainted) {
          c.sharedPainted = true;
          const host = cardHost(st, d);
          if (host) host.append(artifactCard(file));
        }
        const image = displayedImageFor(view);
        if (image && c && !c.imagePainted) {
          c.imagePainted = true;
          const host = cardHost(st, d);
          const figure = displayImage(image);
          if (host && figure) host.append(figure);
        }
        if (round) syncAssistantVisibility(round.nodes.el);
        maybeScroll();
      },
      onAwaitingApproval(d) {
        if (!live()) return;
        const round = st.byId.get(d.message_id);
        // A history render can show the audit row as an "approval expired"
        // card; the live prompt supersedes it in place with working controls.
        let c = st.cards[d.call_id];
        if (!c) {
          const existing = round && findCallCard(round.nodes.el, d.call_id);
          if (existing) {
            existing.classList.remove("st-pending_approval", "st-running", "st-lost");
            existing.classList.add("st-awaiting");
            const state = existing.querySelector(".tool-state");
            if (state) state.textContent = "needs approval";
            c = st.cards[d.call_id] = { card: existing, args: d.arguments || "", tool: d.tool, settled: false };
          }
        }
        const host = cardHost(st, d);
        if (!host && !(c && c.card)) return;
        if (!c || !c.card) {
          const card = toolCardNode(d.call_id, d.tool);
          host.append(card);
          if (!c) c = st.cards[d.call_id] = { card, args: d.arguments || "", tool: d.tool, settled: false };
          else c.card = card;
        }
        // attachApproval itself no-ops on a duplicate approval-row, so a
        // re-announced prompt reuses the same controls instead of stacking.
        attachApproval(c.card, st, d);
        if (round) syncAssistantVisibility(round.nodes.el);
        maybeScroll(true);
      },
      onError(d) {
        st.errorData = d;
      },
      onTitle(d) {
        if (d.title) applyTitle(d.conversation_id || navigation.currentId, d.title);
      },
      onDone(d) {
        finishGeneration(st, d);
      },
    };
  }

  async function startGeneration(url, body, rollback, onAccepted, onUncertain) {
    const st = buildState(navigation.currentId);
    inflight = st;
    syncComposerButtons();
    const handlers = buildHandlers(st);
    // One ownership rule for every live callback (finding 5, extended by
    // review3 issue 2): events belong on screen only while this is still
    // the live generation AND the conversation it addresses is the one on
    // display. The epoch is deliberately NOT part of live(): a repeat click
    // on the CURRENT conversation bumps navOwner without orphaning a stream
    // that still belongs there.
    // One terminal transition for the UNCERTAIN pre-start outcome (review3
    // issue 4): the request may have been accepted before the connection
    // died, so a rollback that ASSUMES refusal is not safe — the caller
    // reconciles against the server instead (reload, draft, toast).
    const settleUncertain = (err) => {
      if (inflight !== st) return;
      inflight = null;
      syncComposerButtons();
      if (onUncertain) onUncertain(err);
      else if (rollback) rollback();
    };
    try {
      await streamChat(url, body, handlers, st.controller.signal);
      // Upstream closed cleanly but never said done. After start the answer
      // was interrupted; BEFORE start the outcome is uncertain (review3
      // issue 4) — the request may have been accepted and the reply is
      // already durable — so reconcile exactly like a network death.
      if (inflight === st) {
        if (st.started) finishGeneration(st, { status: "lost" });
        else settleUncertain(new Error("The connection closed before the reply started."));
      }
    } catch (err) {
      if (err.name === "AbortError") {
        // One idempotent terminal transition (finding 5): finishGeneration
        // is the single owner of cleanup, and its own staleness check makes
        // it a no-op once the stream was abandoned. The old bare `return`
        // left inflight SET whenever Stop's abort API failed and the
        // fetch abort arrived here — the composer refused every later send.
        finishGeneration(st, { status: "aborted" });
        return;
      }
      if (err instanceof ApiError && err.status === 401) {
        // A late 401 from an ABANDONED request is not the current screen's
        // verdict (review2 finding 4): clearing inflight here erased a
        // newer live generation's bookkeeping. The generation that owns the
        // screen will meet its own auth failure if the session is really
        // gone.
        if (!handlers.live()) return;
        inflight = null;
        syncComposerButtons();
        handleErr(err, "send");
        return;
      }
      if (st.started) {
        finishGeneration(st, { status: "lost" });
      } else {
        // Pre-start rollback is screen-mutating (restores the draft, may
        // pin the ctx-full panel): an abandoned generation must not run it
        // against a composer that belongs to the newer one (review2
        // finding 4's reproduced sequence).
        if (!handlers.live()) return;
        // A DEFINITE refusal versus an uncertain loss (review3 issue 4): a
        // code in the envelope is this API's own rejection, written before
        // anything was accepted or persisted — rollback is honest. Without
        // a code the death came from transport or proxy, and whether the
        // POST landed is unknown: reconcile instead of hiding a durable
        // message behind a restored draft.
        if (err instanceof ApiError && err.code) {
          if (rollback) rollback();
          if (err.code === "context_full" || err.code === "history_limit") {
            // The thread can take no more turns (or no more MESSAGES — the
            // replay cap): pin the explanation where the fullness figures
            // live instead of a toast that fades in five seconds.
            showCtxFull(err.message);
          } else {
            toast(err.message || "Could not start a reply.");
          }
          inflight = null;
          syncComposerButtons();
        } else {
          settleUncertain(err);
        }
      }
    }
  }

  // resumeGeneration reconnects a stream whose page vanished while the
  // generation stayed alive. The durable snapshot rebuilds every bubble and
  // card (including a live approval prompt), then the event tail carries the
  // rest to the same done event. There is no optimistic draft: failures end
  // in a history reconcile, never a rollback.
  async function resumeGeneration(genId, convId, onUnavailable) {
    if (inflight) return; // another stream already owns the screen
    if (navigation.currentId !== convId) return; // scoped to the displayed thread
    const st = buildState(convId);
    st.replay = true;
    st.genId = genId;
    inflight = st;
    syncComposerButtons();
    const handlers = buildHandlers(st);
    const reconcile = () => {
      if (inflight !== st) return;
      inflight = null;
      syncComposerButtons();
      // The durable rows are the whole truth now; reload them under the
      // current view epoch so a stale snapshot can never paint over newer
      // activity.
      navigation.beginReconcile(convId, st.epoch);
    };
    try {
      await streamGenerationEvents(api.generationEvents(genId), handlers, st.controller.signal);
      if (inflight === st && !st.started) {
        // Empty replay with no frames: treat like a vanished live stream.
        reconcile();
      } else if (inflight === st) {
        // Closed without a done event — reconcile rather than leave bubbles
        // in a provisional state.
        finishGeneration(st, { status: "lost" });
      }
    } catch (err) {
      if (err.name === "AbortError") {
        finishGeneration(st, { status: "aborted" });
        return;
      }
      if (err instanceof ApiError && err.status === 401) {
        if (!handlers.live()) return;
        inflight = null;
        syncComposerButtons();
        handleErr(err, "reconnect");
        return;
      }
      // 404: the generation ended while the page was dead. Its rows are
      // complete, so the marker is spent and an ordinary history reload
      // shows the finished call.
      if (err instanceof ApiError && err.status === 404) {
        forgetOrphan(convId, genId);
        if (onUnavailable) onUnavailable();
        reconcile();
        return;
      }
      reconcile();
    }
  }

  // recoverOrphans re-attaches every generation a previous page load left a
  // marker for in THIS conversation. Called once when the thread commits.
  function recoverOrphans(convId) {
    const ids = orphanedGenerations(convId);
    for (const genId of ids) {
      if (resuming.has(genId)) continue; // a replay GET is already running
      resuming.add(genId);
      resumeGeneration(genId, convId, () => {}).finally(() => resuming.delete(genId));
    }
  }

  function finishGeneration(st, done) {
    stopSpinner(st); // every exit path must end the animation
    retireStrandedCards(st);
    if (inflight !== st) return; // abandoned mid-flight; bubble is gone
    inflight = null;
    forgetOrphan(st.convId, st.genId); // the terminal state is durable now
    navigation.recordActivity(); // the finished answer outranks any history on the wire
    syncComposerButtons();
    if (!st.rounds.length) return; // nothing ever streamed onto the screen
    const err = (st.errorData && st.errorData.message) || "";
    // Endpoint failures arrive after the assistant round has started, so
    // they historically appeared only as the round's small durable status
    // note. Announce them prominently too; the inline note remains after
    // the red toast fades and keeps the failed round meaningful on reload.
    if (st.errorData && st.errorData.code === "upstream_error" && err) toast(err);
    const outcomes = new Map((done.rounds || []).map((entry) => [entry.message_id, entry]));
    for (const r of st.rounds) {
      const entry = outcomes.get(r.id);
      if (entry) {
        settleRound(r, entry.status, entry.note,
          entry.completion_tokens, entry.duration_ms, entry.first_answer_ms,
          entry.generation_ms, err);
      } else {
        // Transport loss or a failed save can leave an announced round
        // without a durable outcome. Keep its identity and mark it interrupted.
        settleRound(r, done.status === "complete" ? "lost" : (done.status || "lost"),
          "", 0, 0, 0, 0, err);
      }
    }
    if (done.usage_tokens > 0) updateCtxMeter(done.usage_tokens); // freshest fullness figure
    for (const r of st.rounds) {
      // the button becomes visible now — make it work, per settled row
      if (r.nodes.el.dataset.id) {
        if (st.genId) r.nodes.el.dataset.gen = st.genId; // the shared turn marker (C7)
        attachRegen(r.nodes.el);
      }
    }
    refreshLastAssistant();
    maybeScroll();
  }

  async function stopStream() {
    const st = inflight;
    if (!st) return;
    $("#btn-stop").disabled = true;
    try {
      // Server-side abort persists the partial answer and closes with done.
      await api.abortGeneration(st.genId);
    } catch {
      st.controller.abort(); // endpoint gone anyway: just detach the stream
    } finally {
      $("#btn-stop").disabled = false;
    }
  }

  async function regenerateFrom(el, msgId) {
    // Same screen ownership as Send (review3 issue 2): while a navigation
    // is loading, this bubble may not even be on the thread that commits.
    if (inflight || navigation.navPendingId || navigation.reconcileId === navigation.currentId || !msgId) return;
    // Captured before the removal and the request: reloads and the reorder
    // belong to THIS thread, under THIS view epoch (review3 issues 2 and 4
    // meet here — a definite refusal and an uncertain death both reconcile
    // against the server, and neither may paint a screen we left).
    const convId = navigation.currentId;
    const view = navigation.owner.current();
    // Both terminal paths RELOAD, and both go through the recovery state:
    // while the truth is being re-fetched nothing else may address this
    // thread, an older snapshot can never paint over a newer answer, and a
    // failed reload is announced rather than swallowed (review3 finding 4).
    const reload = () => navigation.beginReconcile(convId, view);
    // Retire the WHOLE turn from the screen, not just the clicked bubble:
    // the server deletes every row of the generation, and the same marker
    // groups the streamed rounds.
    const gen = el.dataset.gen;
    for (const bubble of document.querySelectorAll(`#thread .msg[data-gen="${gen}"]`)) bubble.remove();
    await startGeneration(
      `/api/v1/messages/${encodeURIComponent(msgId)}/regenerate`,
      undefined,
      reload,
      () => promoteConversation(convId), // a fresh reply is a post too
      reload // uncertain acceptance: the deleted row may have been replaced — the server holds the truth
    );
  }

  function abandonInflight() {
    const st = inflight;
    if (!st) return;
    stopSpinner(st); // the bubble is going away; don't spin on a detached node
    inflight = null;
    st.controller.abort(); // kills the fetch; its AbortError lands on a dead token
    syncComposerButtons();
    if (st.genId && !st.replay) {
      // The original POST is being abandoned by navigation or a new send.
      // Abort server-side so the generation cannot keep running tool calls
      // for a view nobody is watching; the marker stays until its terminal
      // state is durable, when the next reconcile clears it.
      api.abortGeneration(st.genId).catch(() => { /* already finished or gone */ });
    }
    // A reconnected GET being abandoned is a viewer change only: the
    // generation itself still belongs to the original POST's lifecycle.
  }

  return {
    get current() { return inflight; },
    startGeneration, stopStream, regenerateFrom, abandonInflight, recoverOrphans,
    resolveApproval: (...args) => api.resolveApproval(...args),
  };
}
