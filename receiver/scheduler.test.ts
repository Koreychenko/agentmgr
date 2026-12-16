import { afterEach, expect, test } from "bun:test";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { setImmediate } from "node:timers/promises";
import receiver from "./agentmgr-receiver";

const roots: string[] = [];
afterEach(() => { for (const dir of roots.splice(0)) rmSync(dir, { recursive: true, force: true }); });

async function until(condition: () => boolean) {
  for (let i = 0; i < 200 && !condition(); i++) await setImmediate();
  expect(condition()).toBe(true);
}

function harness() {
  const grant = { schedule_id: "sch", run_id: "run", attempt_id: "", prompt: "Recall the code" };
  const stateDir = mkdtempSync(join(tmpdir(), "agentmgr-"));
  roots.push(stateDir);
  type Message = { attribution: string; customType: string; details: typeof grant };
  const branch: object[] = [];
  const sent: Array<{ msg: Message; opts: object }> = [];
  const receipts: Array<{ outcome: string; text?: string }> = [];
  const keys = new Map<string, string>();
  const state = {
    session: "original", created: "first", idle: false, claims: 0, clock: 0, offline: false, pending: true,
    inflight: false, duplicate: false, busyAtGrant: false, claimBarrier: undefined as Promise<void> | undefined,
    elsewhere: false, rejected: 0, dropClaim: false,
  };
  const ctx = {
    agent: { kind: "main" }, isIdle: () => state.idle, hasPendingMessages: () => false,
    sessionManager: {
      getSessionId: () => state.session, getSessionFile: () => "test.jsonl", getBranch: () => branch,
      getHeader: () => ({ timestamp: state.created }), isOwnedElsewhere: () => state.elsewhere,
    },
  };
  const handlers: Record<string, Function> = {};
  const pi = {
    on(name: string, handler: Function) { handlers[name] = handler; },
    sendMessage(msg: Message, opts: object) { sent.push({ msg, opts }); },
  };
  const fetch = async (url: string, init: RequestInit) => {
    if (url.endsWith("/stream")) return new Response(new ReadableStream());
    const token = new Headers(init.headers).get("authorization")!;
    if (url.endsWith("/inflight")) {
      const journal = state.created === "first" ? state.session : state.created;
      if (keys.has(journal)) expect(token).toBe(keys.get(journal)!);
      keys.set(journal, token);
      return Response.json(state.inflight && token === keys.get("original") ? grant : {});
    }
    if (url.endsWith("/claim")) {
      state.claims++;
      if ((state.pending || state.duplicate) && token === keys.get("original")) {
        if (!state.duplicate) grant.attempt_id = JSON.parse(String(init.body)).attempt_id;
        state.pending = false;
        state.inflight = true;
        if (state.busyAtGrant) state.idle = false;
        if (state.claimBarrier) await state.claimBarrier;
        if (state.dropClaim) {
          state.dropClaim = false;
          throw new Error("claim response lost after commit");
        }
        return Response.json(grant);
      }
      return Response.json({});
    }
    if (state.offline) {
      state.rejected++;
      throw new Error("offline");
    }
    const receipt = JSON.parse(String(init.body));
    receipts.push(receipt);
    state.inflight = receipt.outcome === "admitted";
    if (receipt.outcome === "deferred") state.pending = true;
    return Response.json({ ok: true });
  };
  // Only the event and delivery subset of the extension API is needed here.
  const api = pi as unknown as Parameters<typeof receiver>[0];
  receiver(api, { fetch, stateDir, now: () => state.clock, sleep: async () => { await setImmediate(); } });
  const emit = (type: string, data = {}) => handlers[type]({ type, ...data }, ctx);
  function admit(delayed = false, competing = false) {
    const msg = sent[0].msg;
    emit("agent_start");
    emit("turn_start", { turnIndex: 0 });
    if (competing) emit("message_end", { message: { role: "user" } });
    const entry = { type: "custom_message", id: "stable-entry", customType: msg.customType, details: msg.details };
    if (!delayed) branch.push(entry);
    emit("message_end", { message: { ...msg, role: "custom" } });
    return () => { if (delayed) branch.push(entry); };
  }
  function end(stopReason: string, text: string, turnIndex = 0) {
    const message = { role: "assistant", stopReason, content: [{ type: "thinking", thinking: "private" }, { type: "text", text }] };
    emit("turn_end", { turnIndex, message });
    emit("agent_end", { messages: [...branch, message] });
  }
  return { emit, admit, end, state, sent, keys, receipts, start: () => emit("session_start"), stop: () => emit("session_shutdown") };
}

test("busy and disconnected work waits for the same controller, unrelated history never supplies an answer", async () => {
  const h = harness();
  await h.start();
  await until(() => h.keys.has("original"));
  expect(h.state.claims).toBe(0);
  await h.stop();
  h.state.session = "other";
  h.state.idle = true;
  await h.start();
  await until(() => h.state.claims > 0);
  expect(h.keys.get("other")).not.toBe(h.keys.get("original"));
  expect(h.sent).toHaveLength(0);
  await h.stop();
  h.state.session = "original";
  await h.start();
  await until(() => h.sent.length === 1);
  expect(h.sent[0].msg.attribution).toBe("agent");
  expect(h.sent[0].opts).toEqual({ triggerTurn: true, deliverAs: "followUp" });
  h.emit("agent_start");
  h.emit("turn_start", { turnIndex: 0 });
  h.end("stop", "unrelated");
  expect(h.receipts).toHaveLength(0);
  const publish = h.admit(true);
  publish();
  await until(() => h.receipts.length === 1);
  expect(h.receipts[0]).toMatchObject({ outcome: "admitted", turn_id: "stable-entry" });
  h.emit("turn_end", { turnIndex: 0, message: { role: "assistant", stopReason: "toolUse", content: [{ type: "text", text: "intermediate" }] } });
  h.emit("turn_start", { turnIndex: 1 });
  h.state.duplicate = true;
  h.end("stop", "actual\n".repeat(5000), 1);
  h.emit("agent_start");
  h.emit("turn_start", { turnIndex: 0 });
  h.end("stop", "later unrelated");
  const claims = h.state.claims;
  await until(() => h.state.claims > claims + 1);
  expect(h.sent).toHaveLength(1);
  expect(h.receipts.at(-1)).toEqual({ outcome: "replied", run_id: "run", attempt_id: h.sent[0].msg.details.attempt_id, turn_id: "stable-entry", text: "actual\n".repeat(5000) });
  await h.stop();
});

for (const [stop, outcome] of [["stop", "no_text"], ["error", "failed"], ["aborted", "interrupted"]]) {
  test(`OMP ${outcome} is distinct from a reply`, async () => {
    const h = harness();
    h.state.idle = true;
    await h.start();
    await until(() => h.sent.length === 1);
    h.admit();
    h.end(stop, "");
    await until(() => h.receipts.at(-1)?.outcome === outcome);
    expect(h.receipts.at(-1)?.text).toBe("");
    await h.stop();
  });
}

test("losing the idle race defers before submission and recovers a failed deferral", async () => {
  const h = harness();
  h.state.busyAtGrant = h.state.offline = h.state.idle = true;
  await h.start();
  await until(() => h.state.rejected > 0);
  h.state.offline = false;
  await until(() => h.receipts[0]?.outcome === "deferred");
  expect(h.sent).toHaveLength(0);
  h.state.busyAtGrant = false;
  h.state.idle = true;
  await until(() => h.sent.length === 1);
  h.admit();
  h.end("stop", "after idle");
  await until(() => h.receipts.at(-1)?.text === "after idle");
  await h.stop();
});

test("a user and marker coalesced in either order cannot establish a scheduled reply", async () => {
  const h = harness();
  h.state.idle = true;
  await h.start();
  await until(() => h.sent.length === 1);
  h.admit(false, true);
  h.end("stop", "shared answer");
  await until(() => h.receipts.at(-1)?.outcome === "ambiguous");
  expect(h.receipts.at(-1)?.text).toBeUndefined();
  await h.stop();
});

test("a committed claim with a lost response is released only before submission", async () => {
  const h = harness();
  h.state.dropClaim = h.state.idle = true;
  await h.start();
  await until(() => h.sent.length === 1);
  expect(h.receipts.map((r) => r.outcome)).toEqual(["deferred"]);
  h.admit();
  h.end("stop", "only answer");
  await until(() => h.receipts.at(-1)?.text === "only answer");
  expect(h.sent).toHaveLength(1);
  await h.stop();
});

test("a session switch drains an unsubmitted claim and replays only the deferral after an outage", async () => {
  const h = harness();
  const gate = Promise.withResolvers<void>();
  h.state.claimBarrier = gate.promise;
  h.state.idle = true;
  await h.start();
  await until(() => h.state.inflight);
  h.state.offline = true;
  const stopped = h.stop();
  gate.resolve();
  await stopped;
  expect(h.state.rejected).toBeGreaterThan(0);
  expect(h.sent).toHaveLength(0);
  h.state.offline = false;
  await h.start();
  await until(() => h.sent.length === 1);
  expect(h.receipts.map((r) => r.outcome)).toEqual(["deferred"]);
  h.admit();
  h.end("stop", "after resume");
  await until(() => h.receipts.at(-1)?.text === "after resume");
  await h.stop();
});

test("a fresh journal reusing an explicit session ID and a non-owner cannot claim the original work", async () => {
  const h = harness();
  await h.start();
  await until(() => h.keys.has("original"));
  await h.stop();
  h.state.idle = true;
  h.state.elsewhere = true;
  await h.start();
  await h.stop();
  expect(h.state.claims).toBe(0);
  h.state.elsewhere = false;
  h.state.created = "new journal";
  await h.start();
  await until(() => h.state.claims > 0);
  expect(h.keys.get("new journal")).not.toBe(h.keys.get("original"));
  expect(h.sent).toHaveLength(0);
  await h.stop();
});

test("a late transcript marker binds the frozen answer, never a later turn", async () => {
  const h = harness();
  h.state.idle = true;
  await h.start();
  await until(() => h.sent.length === 1);
  const publish = h.admit(true);
  h.end("stop", "frozen");
  h.emit("agent_start");
  h.emit("turn_start", { turnIndex: 0 });
  h.end("stop", "unrelated");
  publish();
  await until(() => h.receipts.at(-1)?.text === "frozen");
  expect(h.receipts.at(-1)).toMatchObject({ turn_id: "stable-entry", outcome: "replied" });
  await h.stop();
});

for (const newLoop of [false, true]) {
  test(`async pause is not a terminal reply; new loop=${newLoop}`, async () => {
    const h = harness();
    h.state.idle = true;
    await h.start();
    await until(() => h.sent.length === 1);
    h.admit();
    h.emit("turn_end", { turnIndex: 0, message: { role: "assistant", stopReason: "stop", content: [{ type: "text", text: "candidate" }] } });
    h.emit("agent_end", { willContinue: true, awaitingAsyncWork: true });
    await until(() => h.receipts.length === 1);
    expect(h.receipts[0].outcome).toBe("admitted");
    if (newLoop) {
      h.emit("agent_start");
      h.emit("turn_start", { turnIndex: 0 });
      h.end("stop", "not safely linked");
    } else {
      h.emit("agent_end");
    }
    await until(() => h.receipts.length === 2);
    expect(h.receipts[1].outcome).toBe(newLoop ? "ambiguous" : "replied");
    expect(h.receipts[1].text).toBe(newLoop ? undefined : "candidate");
    await h.stop();
  });
}

test("ambiguous submission never retries or borrows a later assistant turn", async () => {
  const h = harness();
  h.state.idle = true;
  await h.start();
  await until(() => h.sent.length === 1);
  h.state.clock = 31_000;
  await until(() => h.receipts[0]?.outcome === "ambiguous");
  h.end("stop", "not the result");
  expect(h.receipts[0].text).toBeUndefined();
  expect(h.sent).toHaveLength(1);
  await h.stop();
});

test("an admitted turn cannot take an unrelated user's reply; terminal outbox survives manager outage", async () => {
  const h = harness();
  h.state.idle = true;
  await h.start();
  await until(() => h.sent.length === 1);
  h.admit();
  h.state.offline = true;
  h.emit("message_end", { message: { role: "user", content: "other question" } });
  h.end("stop", "not the result");
  await h.stop();
  h.state.offline = false;
  await h.start();
  await until(() => h.receipts.at(-1)?.outcome === "ambiguous");
  expect(h.receipts.at(-1)?.text).toBeUndefined();
  expect(h.sent).toHaveLength(1);
  await h.stop();
});
