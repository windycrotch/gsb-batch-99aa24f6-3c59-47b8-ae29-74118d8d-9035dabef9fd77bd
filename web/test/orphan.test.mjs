// Orphaned-generation markers are the client-side half of the reconnect
// contract: a stream whose page vanished parks its generation id in
// sessionStorage, the next page load reconnects through it, and a terminal
// state or an aged marker removes it so storage cannot grow without bound.
import { test } from "node:test";
import assert from "node:assert/strict";
import { register } from "node:module";

register("./resolver.mjs", import.meta.url);

// A minimal DOM sufficient for the module graph; these tests only touch
// sessionStorage and the exported helpers.
function makeEl() {
  return {
    classList: { add() {}, remove() {}, toggle() {}, contains() { return false; } },
    addEventListener() {}, removeEventListener() {}, querySelector() { return makeEl(); },
    querySelectorAll() { return []; }, closest() { return makeEl(); }, append() {},
  };
}
globalThis.window = {
  matchMedia: () => ({ matches: false, addEventListener() {}, removeEventListener() {} }),
  addEventListener() {}, removeEventListener() {},
};
globalThis.location = { hash: "" };
globalThis.localStorage = { getItem: () => null, setItem() {}, removeItem() {} };
const store = new Map();
globalThis.sessionStorage = {
  getItem: (k) => (store.has(k) ? store.get(k) : null),
  setItem: (k, v) => store.set(k, v),
  removeItem: (k) => store.delete(k),
  key: (i) => [...store.keys()][i],
  get length() { return store.size; },
  clear: () => store.clear(),
};
globalThis.document = {
  cookie: "",
  body: makeEl(),
  documentElement: makeEl(),
  querySelector: () => makeEl(),
  querySelectorAll: () => [],
  createElement: () => makeEl(),
  createDocumentFragment: () => makeEl(),
  createTextNode: (t) => ({ textContent: t }),
  addEventListener() {}, removeEventListener() {},
};
globalThis.__MULLSMITH_TEST__ = true;

const mod = await import("../assets/app/generation.js");
const { orphanedGenerations } = mod;

test("orphan markers are conversation scoped and expire past their TTL", () => {
  store.clear();
  const key = "mullsmith:orphan-gen:conv-A:gen-1";
  // Fresh marker is visible to its own conversation only.
  store.set(key, JSON.stringify({ at: Date.now() }));
  assert.deepEqual(orphanedGenerations("conv-A"), ["gen-1"]);
  assert.deepEqual(orphanedGenerations("conv-B"), []);

  // An aged marker is pruned on read and stops being reported.
  store.set(key, JSON.stringify({ at: Date.now() - 25 * 60 * 60 * 1000 }));
  assert.deepEqual(orphanedGenerations("conv-A"), []);
  assert.equal(store.has(key), false, "expired marker was not removed");
});

test("unrelated sessionStorage keys are never treated as orphans", () => {
  store.clear();
  store.set("mullsmith:other", "1");
  store.set("mullsmith:orphan-gen:conv-A:gen-2", JSON.stringify({ at: Date.now() }));
  assert.deepEqual(orphanedGenerations("conv-A"), ["gen-2"]);
});
