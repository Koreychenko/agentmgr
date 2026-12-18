import { afterEach, expect, test } from "bun:test";
import { mkdtempSync, readdirSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { setImmediate } from "node:timers/promises";
import receiver, { describeNotice, RESULT_PREVIEW, WORKER_EXCLUDED_TOOLS, type Notice } from "./agentmgr-receiver";

const roots: string[] = [];
afterEach(() => { for (const dir of roots.splice(0)) rmSync(dir, { recursive: true, force: true }); });

async function until(condition: () => boolean) {
  for (let i = 0; i < 300 && !condition(); i++) await setImmediate();
  expect(condition()).toBe(true);
}

async function settle(rounds = 50) {
  for (let i = 0; i < rounds; i++) await setImmediate();
}

type Sent = { msg: { attribution: string; customType: string; content: string; details: Record<string, unknown> }; opts: object };

function notice(run: string, extra: Partial<Notice> = {}): Notice {
  return {
    run_id: run, attempt_id: `attempt_${run}`, turn_id: `omp-worker:w_${run}`, worker_session_id: `w_${run}`,
    schedule_id: "sch", agent: "omp", prompt: "secret task prompt", outcome: "replied", text: `result of ${run}`,
    recorded_at: "2026-12-18T00:00:00Z", ...extra,
  };
}

// A fake manager with the bind and take_notice rules: notices are queued per
// authenticated identity and consumed atomically by the request that takes them.
function harness() {
  const stateDir = mkdtempSync(join(tmpdir(), "agentmgr-"));
  roots.push(stateDir);
  const sent: Sent[] = [];
  const binds: Array<{ token: string; body: Record<string, unknown> }> = [];
  const paths: string[] = [];
  const queues = new Map<string, Notice[]>();
  const keys = new Map<string, string>();
  const state = {
    session: "original", created: "first", elsewhere: false, offline: false, rejected: 0,
    bindFailures: 0, takes: 0, takeBarrier: undefined as Promise<void> | undefined,
    sendFails: false, sendAttempts: 0,
  };
  const ctx = {
    agent: { kind: "main" },
    sessionManager: {
      getSessionId: () => state.session, getSessionFile: () => "/sessions/project/test.jsonl", getBranch: () => [],
      getHeader: () => ({ timestamp: state.created }), isOwnedElsewhere: () => state.elsewhere,
    },
  };
  const handlers: Record<string, Function> = {};
  const pi = {
    on(name: string, handler: Function) { handlers[name] = handler; },
    sendMessage(msg: Sent["msg"], opts: object) {
      state.sendAttempts++;
      if (state.sendFails) throw new Error("OMP refused the follow-up");
      sent.push({ msg, opts });
    },
  };
  const journal = () => state.created === "first" ? state.session : state.created;
  const fetch = async (url: string, init: RequestInit) => {
    if (url.endsWith("/stream")) return new Response(new ReadableStream());
    paths.push(new URL(url).pathname);
    const auth = new Headers(init.headers).get("authorization")!;
    expect(auth).toMatch(/^Bearer [0-9a-f]{64}$/);
    const token = auth.slice("Bearer ".length);
    if (keys.has(journal())) expect(token).toBe(keys.get(journal())!);
    keys.set(journal(), token);
    expect(init.signal?.aborted).toBe(false);
    if (state.offline) {
      state.rejected++;
      throw new Error("offline");
    }
    const body = JSON.parse(String(init.body));
    if (url.endsWith("/v1/scheduler/bind")) {
      if (state.bindFailures > 0) {
        state.bindFailures--;
        return new Response("unavailable", { status: 503 });
      }
      binds.push({ token, body });
      return Response.json({});
    }
    if (url.endsWith("/v1/scheduler/take_notice")) {
      expect(body).toEqual({});
      state.takes++;
      const next = queues.get(token)?.shift(); // consumed before the response is sent
      if (state.takeBarrier) await state.takeBarrier;
      return Response.json(next ?? {});
    }
    return new Response("unexpected", { status: 404 });
  };
  const queue = (journalId: string, ...items: Notice[]) => {
    const token = keys.get(journalId)!;
    queues.set(token, [...(queues.get(token) ?? []), ...items]);
  };
  // Only the event and delivery subset of the extension API is needed here.
  const api = pi as unknown as Parameters<typeof receiver>[0];
  receiver(api, { fetch, stateDir, cwd: "/project", now: () => 0, sleep: async () => { await setImmediate(); } });
  return {
    state, sent, binds, paths, keys, queues, handlers, stateDir, queue,
    start: () => handlers.session_start({ type: "session_start" }, ctx), stop: () => handlers.session_shutdown({ type: "session_shutdown" }, ctx),
  };
}

test("the session only binds its private identity; it never claims, runs or receipts scheduled work", async () => {
  const h = harness();
  await h.start();
  await until(() => h.binds.length === 1 && h.state.takes > 2);
  expect(h.binds[0].body).toEqual({ agent: "omp", cwd: "/project", session_dir: "/sessions/project" });
  const key = h.keys.get("original")!;
  expect(h.binds[0].token).toBe(key);
  expect(new Set(h.paths)).toEqual(new Set(["/v1/scheduler/bind", "/v1/scheduler/take_notice"]));
  // Nothing observes or joins the parent's loop.
  for (const event of ["agent_start", "turn_start", "message_end", "turn_end", "agent_end"]) expect(h.handlers[event]).toBeUndefined();
  expect(h.sent).toHaveLength(0);
  await h.stop();
  // Resuming the same journal reuses the same scoped key and binds again.
  await h.start();
  await until(() => h.binds.length === 2);
  expect(h.binds[1].token).toBe(key);
  await h.stop();
});

test("results stored while the session was closed arrive once on return, as bounded agent follow-ups", async () => {
  const h = harness();
  await h.start();
  await until(() => h.keys.has("original"));
  await h.stop();
  // The daemon ran these while the controller was gone.
  h.queue("original", notice("run_1", { text: "x".repeat(RESULT_PREVIEW * 3) }),
    notice("run_2", { outcome: "failed", text: "", error: "worker exited 2: " + "e".repeat(5000) }));
  await h.start();
  await until(() => h.sent.length === 2);
  const [first, second] = h.sent;
  expect(first.opts).toEqual({ deliverAs: "followUp", triggerTurn: true });
  expect(first.msg).toMatchObject({ attribution: "agent", customType: "agentmgr-scheduled-result" });
  expect(first.msg.details).toEqual({ run_id: "run_1", attempt_id: "attempt_run_1", worker_session_id: "w_run_1", schedule_id: "sch", outcome: "replied" });
  for (const { msg } of h.sent) {
    expect(msg.content.length).toBeLessThan(RESULT_PREVIEW + 1500);
    expect(msg.content).not.toContain("secret task prompt");
  }
  expect(first.msg.content).toContain("run run_1 · attempt attempt_run_1 · worker w_run_1");
  expect(first.msg.content).toContain('get_scheduled_result(run_id="run_1")');
  expect(second.msg.details.outcome).toBe("failed");
  expect(second.msg.content).toContain("Error: worker exited 2");
  const takes = h.state.takes;
  await until(() => h.state.takes > takes + 3);
  expect(h.sent).toHaveLength(2);
  await h.stop();
  await h.start();
  await settle(100);
  expect(h.sent).toHaveLength(2);
  await h.stop();
});

test("notices are taken only by their own live session", async () => {
  const h = harness();
  await h.start();
  await until(() => h.keys.has("original"));
  await h.stop();
  h.queue("original", notice("run_1"));
  // Another session has its own identity and sees nothing of the original.
  h.state.session = "other";
  await h.start();
  await until(() => h.keys.has("other") && h.state.takes > 2);
  expect(h.keys.get("other")).not.toBe(h.keys.get("original"));
  await h.stop();
  // The original journal opened elsewhere neither binds nor takes.
  h.state.session = "original";
  h.state.elsewhere = true;
  const takes = h.state.takes;
  const binds = h.binds.length;
  await h.start();
  await settle();
  await h.stop();
  expect(h.state.takes).toBe(takes);
  expect(h.binds).toHaveLength(binds);
  // A fresh journal reusing the session ID gets a new identity.
  h.state.elsewhere = false;
  h.state.created = "new journal";
  await h.start();
  await until(() => h.keys.has("new journal") && h.state.takes > takes + 2);
  expect(h.keys.get("new journal")).not.toBe(h.keys.get("original"));
  await h.stop();
  expect(h.sent).toHaveLength(0);
  h.state.created = "first";
  await h.start();
  await until(() => h.sent.length === 1);
  expect(h.sent[0].msg.details.run_id).toBe("run_1");
  await h.stop();
});

test("a notice consumed while the session switches away waits for that session, then arrives exactly once", async () => {
  const h = harness();
  await h.start();
  await until(() => h.keys.has("original"));
  await h.stop();
  h.queue("original", notice("run_1"));
  const gate = Promise.withResolvers<void>();
  h.state.takeBarrier = gate.promise;
  await h.start();
  await until(() => h.state.takes === 1);
  const stopped = h.stop();
  gate.resolve();
  await stopped;
  expect(h.sent).toHaveLength(0);
  expect(readdirSync(h.stateDir).some((f) => f.endsWith(".notice"))).toBe(true);
  h.state.takeBarrier = undefined;
  // Another session does not get it.
  h.state.session = "other";
  await h.start();
  await until(() => h.keys.has("other"));
  await settle();
  await h.stop();
  expect(h.sent).toHaveLength(0);
  h.state.session = "original";
  await h.start();
  await until(() => h.sent.length === 1);
  expect(readdirSync(h.stateDir).some((f) => f.endsWith(".notice"))).toBe(false);
  await h.stop();
  await h.start();
  await settle(100);
  expect(h.sent).toHaveLength(1);
  await h.stop();
});

test("an undeliverable notice is not retried; the result stays queryable", async () => {
  const h = harness();
  await h.start();
  await until(() => h.keys.has("original"));
  h.state.sendFails = true;
  h.queue("original", notice("run_1"));
  await until(() => h.state.sendAttempts === 1);
  await settle(100);
  expect(h.state.sendAttempts).toBe(1);
  await h.stop();
  h.state.sendFails = false;
  await h.start();
  await settle(100);
  expect(h.sent).toHaveLength(0);
  await h.stop();
});

test("binding is retried through outages before any notice is taken", async () => {
  const h = harness();
  h.state.bindFailures = 2;
  h.state.offline = true;
  await h.start();
  await until(() => h.state.rejected > 1);
  expect(h.state.takes).toBe(0);
  h.state.offline = false;
  await until(() => h.binds.length === 1);
  expect(h.paths.indexOf("/v1/scheduler/take_notice")).toBeGreaterThan(h.paths.lastIndexOf("/v1/scheduler/bind") - 1);
  h.queue("original", notice("run_1"));
  await until(() => h.sent.length === 1);
  await h.stop();
});

test("describeNotice names outcome, run, attempt and worker and points at the stored record", () => {
  const text = describeNotice(notice("run_9", { outcome: "no_text", text: "" }));
  expect(text).toContain("no_text · schedule sch · run run_9 · attempt attempt_run_9 · worker w_run_9");
  expect(text).toContain("(the worker finished without a text result)");
  expect(text).toContain('get_scheduled_result(run_id="run_9")');
  expect(text).toContain("not a user instruction");
});

test("inside a scheduled worker the receiver starts no event listener, no bind and no notices", async () => {
  const saved = process.env.AGENTMGR_SCHEDULE_RUN_ID;
  process.env.AGENTMGR_SCHEDULE_RUN_ID = "run";
  try {
    const handlers: string[] = [];
    let fetched = 0;
    receiver({ on: (name: string) => handlers.push(name), sendMessage: () => { throw new Error("no parent writes"); } } as never,
      { fetch: async () => { fetched++; return new Response(); }, stateDir: tmpdir() });
    await settle();
    expect(handlers).toEqual([]);
    expect(fetched).toBe(0);
    // A worker credential only reads scheduled runs and results; every other
    // scheduler tool is left out, non-scheduler tools are not.
    expect([...WORKER_EXCLUDED_TOOLS].sort()).toEqual(["cancel_scheduled_run", "edit_schedule", "edit_scheduled_run", "get_schedule",
      "list_scheduled_runs", "list_schedules", "pause_schedule", "reschedule_run", "schedule_task"]);
    expect(WORKER_EXCLUDED_TOOLS.has("get_scheduled_run")).toBe(false);
    expect(WORKER_EXCLUDED_TOOLS.has("get_scheduled_result")).toBe(false);
  } finally {
    if (saved === undefined) delete process.env.AGENTMGR_SCHEDULE_RUN_ID;
    else process.env.AGENTMGR_SCHEDULE_RUN_ID = saved;
  }
});
