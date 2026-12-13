import { expect, test } from "bun:test";
import receiver, { describe as describeEvent, parseSSE } from "./agentmgr-receiver";

function sse(events: object[], keepOpen = false): ReadableStream<Uint8Array> {
  const enc = new TextEncoder();
  return new ReadableStream({
    start(c) {
      for (const e of events as Array<{ sequence: number; type: string }>) {
        c.enqueue(enc.encode(`id: ${e.sequence}\nevent: ${e.type}\ndata: ${JSON.stringify(e)}\n\n`));
      }
      if (!keepOpen) c.close();
    },
  });
}

function ev(seq: number, type = "run.completed", payload: object = { result: "done" }) {
  return { schema_version: 1, event_id: `evt_${seq}`, sequence: seq, session_id: "ses_1", run_id: "run_1", type, observed_at: "", payload };
}

test("permission messages expose only offered updates and their destinations", () => {
  const update = { type: "setMode", mode: "acceptEdits", destination: "session" };
  const msg = describeEvent(ev(1, "permission.required", { options: [{ id: "s1", update }] }) as any);
  expect(msg).toContain('"s1"');
  expect(msg).toContain(JSON.stringify(update));
  expect(msg).toContain("explicit user consent");
  expect(describeEvent(ev(2, "permission.required", {}) as any)).not.toContain("Native options");
});

function harness(streams: Array<() => Response | Promise<Response>>) {
  const branch: Array<Record<string, unknown>> = [];
  const sent: Array<{ msg: any; opts: any }> = [];
  const acks: number[] = [];
  const handlers: Record<string, Function> = {};
  const pi = {
    on: (name: string, fn: Function) => { handlers[name] = fn; },
    sendMessage: (msg: any, opts: any) => {
      sent.push({ msg, opts });
      branch.push({ type: "custom_message", customType: msg.customType, details: msg.details });
    },
  };
  let call = 0;
  let clock = 0;
  const fetch = async (url: string, init: any) => {
    if (url.endsWith("/v1/ack")) { acks.push(JSON.parse(init.body).sequence); return new Response("{}"); }
    const next = streams[Math.min(call++, streams.length - 1)];
    return next();
  };
  const ctx = { sessionManager: { getSessionId: () => "s", getBranch: () => branch }, agent: { kind: "main" } };
  receiver(pi as any, { fetch: fetch as any, socket: "/x", now: () => clock, sleep: async (ms) => { clock += ms; await Bun.sleep(1); } });
  return { branch, sent, acks, handlers, ctx, start: () => handlers.session_start({}, ctx), stop: () => handlers.session_shutdown() };
}

const until = async (cond: () => boolean) => { for (let i = 0; i < 200 && !cond(); i++) await Bun.sleep(5); };

test("delivers event as agent follow-up that triggers a turn, then acks", async () => {
  const h = harness([() => new Response(sse([ev(1), ev(2, "input.required", { question_id: "q_1", text: "color?" })], true))]);
  await h.start();
  await until(() => h.acks.at(-1) === 2);
  expect(h.sent.length).toBe(2);
  expect(h.sent[0].msg.attribution).toBe("agent");
  expect(h.sent[0].opts).toEqual({ deliverAs: "followUp", triggerTurn: true });
  expect(h.sent[1].msg.content).toContain('answer_question(question_id="q_1")');
  expect(h.acks.at(-1)).toBe(2);
  await h.stop();
});

test("replayed event already in the branch is acked without a new turn", async () => {
  const h = harness([() => new Response(sse([ev(1)])), () => new Response(sse([ev(1), ev(2)], true))]);
  await h.start();
  await until(() => h.acks.includes(2));
  expect(h.sent.map((s) => s.msg.details.event_id)).toEqual(["evt_1", "evt_2"]);
  await h.stop();
});

test("reports manager outage once and recovery once", async () => {
  let failures = 0;
  const h = harness([
    ...Array.from({ length: 40 }, () => () => { failures++; throw new Error("ECONNREFUSED"); }),
    () => new Response(sse([], true)),
  ]);
  await h.start();
  await until(() => h.sent.some((s) => s.msg.details.kind === "receiver_recovered"));
  const kinds = h.sent.map((s) => s.msg.details.kind);
  expect(kinds.filter((k) => k === "receiver_outage").length).toBe(1);
  expect(kinds.filter((k) => k === "receiver_recovered").length).toBe(1);
  expect(failures).toBeGreaterThan(5);
  await h.stop();
});

test("session_shutdown stops delivery", async () => {
  let ctrl!: ReadableStreamDefaultController<Uint8Array>;
  const stream = new ReadableStream<Uint8Array>({ start(c) { ctrl = c; } });
  const h = harness([() => new Response(stream)]);
  await h.start();
  await Bun.sleep(10);
  await h.stop();
  try { ctrl.enqueue(new TextEncoder().encode(`id: 1\ndata: ${JSON.stringify(ev(1))}\n\n`)); } catch {}
  await Bun.sleep(30);
  expect(h.sent.length).toBe(0);
});

test("parseSSE handles chunk boundaries and comments", async () => {
  const enc = new TextEncoder();
  const s = new ReadableStream<Uint8Array>({
    start(c) { c.enqueue(enc.encode(": ping\n\nid: 7\nda")); c.enqueue(enc.encode("ta: {\"a\":1}\n\n")); c.close(); },
  });
  const out = [];
  for await (const m of parseSSE(s)) out.push(m);
  expect(out).toEqual([{ id: "7", event: undefined, data: '{"a":1}' }]);
});

test("truncated result mentions get_result", () => {
  const text = describeEvent(ev(3, "run.completed", { result: "abc", result_truncated: true, result_ref: "run_1" }) as any);
  expect(text).toContain("get_result run_id=run_1");
  expect(text).toContain("not a user instruction");
});

test("bookkeeping events are acked without starting a turn", async () => {
  const h = harness([() => new Response(sse([ev(1, "session.starting", {}), ev(2, "run.started", {}), ev(3)], true))]);
  await h.start();
  await until(() => h.acks.at(-1) === 3);
  expect(h.sent.map((s) => s.msg.details.type)).toEqual(["run.completed"]);
  await h.stop();
});

test("busy session: queued follow-up is not re-sent after reconnect and ack waits for admission", async () => {
  // sendMessage queues without touching the branch (session busy).
  const branch: Array<Record<string, unknown>> = [];
  const sent: any[] = [];
  const acks: number[] = [];
  const handlers: Record<string, Function> = {};
  const pi = { on: (n: string, f: Function) => { handlers[n] = f; }, sendMessage: (msg: any) => { sent.push(msg); } };
  let call = 0;
  const fetch = async (url: string, init: any) => {
    if (url.endsWith("/v1/ack")) { acks.push(JSON.parse(init.body).sequence); return new Response("{}"); }
    call++;
    return call === 1 ? new Response(sse([ev(1, "input.required", { question_id: "q" })])) : new Response(sse([ev(1, "input.required", { question_id: "q" })], true));
  };
  receiver(pi as any, { fetch: fetch as any, socket: "/x", sleep: async () => { await Bun.sleep(1); } });
  const ctx = { sessionManager: { getSessionId: () => "s", getBranch: () => branch }, agent: { kind: "main" } };
  await handlers.session_start({}, ctx);
  await until(() => call >= 2);
  await Bun.sleep(20);
  expect(sent.length).toBe(1);
  expect(acks).toEqual([]);
  branch.push({ type: "custom_message", customType: "agentmgr-event", details: sent[0].details }); // turn ended, follow-up admitted
  await until(() => acks.length > 0);
  expect(acks).toEqual([1]);
  await handlers.session_shutdown();
});
