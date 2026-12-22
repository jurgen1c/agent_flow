import { afterEach, beforeEach, expect, test } from "bun:test";
import fs from "node:fs";
import path from "node:path";
import os from "node:os";
import {
  buildAgentFlowRunActionSnapshot, createAgentFlowLifecycleRun, createAgentFlowWorkflowRegistry, executeAgentFlowCommandPipeline,
  executeAgentFlowRunAction, openAgentFlowRunState, parseAgentFlowWorkflowOrThrow,
  simulateAgentFlowWorkflow, startAgentFlowRunInspectionApi, type AgentFlowRunAction,
  type AgentFlowRunStateStore
} from "../../src/runtime";
import { runCli } from "../../src/cli/router";

let cwd: string;
let store: AgentFlowRunStateStore;
beforeEach(async () => {
  cwd = fs.mkdtempSync(path.join(os.tmpdir(), "agent-flow-inspection-"));
  fs.mkdirSync(path.join(cwd, ".git"));
  store = await openAgentFlowRunState({ cwd });
});
afterEach(() => {
  store.close();
  fs.rmSync(cwd, { recursive: true, force: true });
});

function definition(steps: unknown[], options = {}) {
  return parseAgentFlowWorkflowOrThrow(JSON.stringify({
    name: "approval-pilot", version: 1, style: "pipeline", maturity: "experimental", steps, ...options
  }));
}
function start(steps: unknown[], options = {}, id = "ticket") {
  const workflow = definition(steps, options);
  createAgentFlowLifecycleRun(store, { id, workflow });
  return executeAgentFlowCommandPipeline(store, id, workflow);
}
const snapshot = () => buildAgentFlowRunActionSnapshot(store, "ticket");
function act(action: AgentFlowRunAction, fields = {}) {
  return executeAgentFlowRunAction(store, "ticket", { action, guard: snapshot().guard, ...fields });
}
const command = (id: string, command: string, fields = {}) => ({ id, type: "command", command, ...fields });
const gate = { id: "gate", type: "manual_gate", message: "Proceed?", options: ["continue", "fail", "cancel"] };
const trace = () => fs.readFileSync(path.join(cwd, "trace"), "utf8").trim().split("\n");

test("resumes after a successful pause across restart and consumes the guard once", async () => {
  await start([command("first", "echo first >> trace", { then: "pause" }), command("last", "echo last >> trace")]);
  const guard = snapshot().guard;
  store.close();
  store = await openAgentFlowRunState({ cwd });
  expect(await act("resume", { guard })).toMatchObject({ status: "completed", completedSteps: ["first", "last"] });
  await expect(act("resume", { guard })).rejects.toMatchObject({ status: 409 });
  expect(trace()).toEqual(["first", "last"]);
});

test("a failed command consumes its attempt even without a successful routing checkpoint", async () => {
  await start([command("check", "echo ran >> trace; exit 1")], { limits: { max_step_attempts: { check: 1 } } });
  for (let i = 0; i < 2 && snapshot().actions.some((a) => a.action === "resume" && a.enabled); i++) {
    await act("resume");
  }
  expect(trace()).toEqual(["ran"]);
  expect(store.listSteps("ticket").map((step) => step.attempt)).toEqual([1]);
});

for (const [outcome, status, decision] of [
  ["continue", "completed", "approved"], ["fail", "failed", "rejected"], ["cancel", "cancelled", "cancelled"]
]) {
  test(`guards the declared manual outcome ${outcome} and records its actual disposition`, async () => {
    await start([gate]);
    await expect(act("choose", { outcome: "approve" })).rejects.toMatchObject({ status: 409 });
    expect(await act("choose", { outcome, reason: "Checked locally" })).toMatchObject({ status });
    expect(store.listApprovals("ticket")[0]).toMatchObject({
      status: decision, decision: outcome, decidedBy: "local-ui", context: { reason: "Checked locally" }
    });
    expect(store.listSteps("ticket")[0]?.output).toMatchObject({ outcome });
    expect(store.listEvents("ticket").find((event) => event.type === "run.resume")?.payload)
      .toMatchObject({ outcome, reason: "Checked locally" });
  });
}

test("refreshes only the stale request and rejects the original guard", async () => {
  const workflow = definition([{ id: "review", type: "approval", reviewer: "human", artifacts: ["plan.md"] }],
    { approvals: { review: { invalidated_by: ["watched.md"] } } });
  createAgentFlowLifecycleRun(store, { id: "ticket", workflow });
  const write = (id: string, content: string) => store.writeArtifact({
    id, runId: "ticket", path: id + ".md", kind: "fixture", contentType: "text/markdown", content, overwrite: true
  });
  write("plan", "plan");
  write("watched", "1");
  await executeAgentFlowCommandPipeline(store, "ticket", workflow);
  const guard = snapshot().guard;
  write("watched", "2");
  await expect(act("approve", { guard })).rejects.toMatchObject({ status: 409 });
  expect(await act("refresh_approval")).toMatchObject({ status: "paused" });
  expect(snapshot().waiting?.approvalId).toEndWith("attempt-2");
  await expect(act("approve", { guard })).rejects.toMatchObject({ status: 409 });
  expect(await act("approve")).toMatchObject({ status: "completed" });
  expect(store.listApprovals("ticket").map((a) => a.status)).toEqual(["stale", "approved"]);
});

test("rejects a simulation-only container before earlier commands can modify the workspace", async () => {
  const workflow = definition([command("before", "echo started > trace"), {
    id: "split", type: "parallel", strategy: "fail_fast",
    branches: [command("read", "echo worker", { session: "worker" })]
  }], { sessions: { worker: { provider: "fixture" } } });
  expect(simulateAgentFlowWorkflow(workflow, {}).executionBlockers?.[0]).toContain("split");
  createAgentFlowLifecycleRun(store, { id: "ticket", workflow });
  await expect(executeAgentFlowCommandPipeline(store, "ticket", workflow))
    .rejects.toMatchObject({ code: "AGENT_FLOW_EXECUTION_UNSUPPORTED" });
  expect(fs.existsSync(path.join(cwd, "trace"))).toBe(false);
  expect(store.listSteps("ticket")).toEqual([]);
});

test("runs bounded iterations through a human step, keeps attempts monotonic and resumes the parent", async () => {
  const result = await start([{ id: "repeat", type: "loop", max_iterations: 2, body: [
    command("write", "echo worker >> trace"), gate, { id: "again", type: "result", status: "continue" }
  ] }, command("done", "echo done >> trace")]);
  expect(result.status).toBe("paused");
  expect((await act("choose", { outcome: "continue" })).status).toBe("paused");
  expect((await act("choose", { outcome: "continue" })).status).toBe("completed");
  expect(trace()).toEqual(["worker", "worker", "done"]);
  expect(store.listSteps("ticket").filter((s) => s.stepId === "write").map((s) => s.attempt)).toEqual([1, 2]);
});

for (const done of [true, false]) {
  test(`evaluates until after the body with done=${done} and stops at the configured bound`, async () => {
    const workflow = definition([{ id: "repeat", type: "loop", until: "inputs.done == true", max_iterations: 2,
      body: [command("write", "echo worker >> trace")] }, command("done", "echo done >> trace")],
    { style: "recovery_pipeline", inputs: { done: { required: true } } });
    createAgentFlowLifecycleRun(store, { id: "ticket", workflow, inputs: { done } });
    const result = await executeAgentFlowCommandPipeline(store, "ticket", workflow);
    expect(result.status).toBe(done ? "completed" : "failed");
    expect(trace()).toEqual(done ? ["worker", "done"] : ["worker", "worker"]);
    if (!done) expect(result.timedOut).toBe(true);
  });
}

test("restores a CLI fixture on approval and refuses missing providers before accepting the decision", async () => {
  const workflow = definition([{ ...gate, options: ["approve", "cancel"] }, {
    id: "draft", type: "session_request", session: "writer", prompt: "draft.md", inputs: ["ticket.md"], outputs: ["plan.md"]
  }], { sessions: { writer: { provider: "fixture" } } });
  fs.writeFileSync(path.join(cwd, "draft.md"), "Draft a plan.");
  fs.writeFileSync(path.join(cwd, "workflow.yml"), JSON.stringify(workflow));
  const fixture = path.join(cwd, "fixture.json");
  fs.writeFileSync(fixture, JSON.stringify({
    artifacts: { "ticket.md": "request" }, steps: { draft: { outputs: { "plan.md": "plan" } } }
  }));
  const stream = { write: () => true };
  expect(await runCli(["run", "workflow.yml", "--id", "ticket", "--fixture", "fixture.json"],
    { stdout: stream, stderr: stream }, { cwd })).toBe(3);
  fs.renameSync(fixture, fixture + ".missing");
  await expect(act("approve")).rejects.toMatchObject({ status: 409 });
  expect(store.listApprovals("ticket")[0]?.status).toBe("requested");
  fs.renameSync(fixture + ".missing", fixture);
  expect(await act("approve")).toMatchObject({ status: "completed" });
  expect(store.readArtifact("ticket", "plan.md").content.toString()).toBe("plan");
});

test("run searches preserve question marks and trailing review filters", async () => {
  await start([gate], { name: "why?not" });
  await start([gate], { name: "why" }, "other");
  await start([command("done", "true")], { name: "why?not" }, "finished");
  const server = await startAgentFlowRunInspectionApi({ cwd, port: 0, readOnly: true });
  try {
    const response = await fetch(server.url + "/api/runs?q=why?not&review=1", {
      headers: { "x-agent-flow-token": server.token }
    });
    expect((await response.json()).runs.map((row: { id: string }) => row.id)).toEqual(["ticket"]);
  } finally {
    await server.close();
  }
});

test("pages runs and events and bounds checksum-pinned previews with controls disabled", async () => {
  await start([gate]);
  await start([command("done", "true")], {}, "second");
  const write = (content: string) => store.writeArtifact({
    id: "doc", runId: "ticket", path: "doc.json", kind: "fixture", contentType: "application/json", content, overwrite: true
  });
  const doc = write(JSON.stringify({ note: "visible", password: "hidden-value" }));
  const server = await startAgentFlowRunInspectionApi({ cwd, port: 0, readOnly: true });
  try {
    const headers = { "x-agent-flow-token": server.token, "x-agent-flow-run-id": "ticket" };
    const get = (resource: string) => fetch(server.url + "/api/" + resource, { headers });
    const first = await (await get("runs?limit=1")).json();
    const second = await (await get("runs?limit=1&before=" + first.nextCursor)).json();
    expect(first.runs[0].id).not.toBe(second.runs[0].id);
    expect((await (await get("runs?review=1")).json()).runs.map((r: {id: string}) => r.id)).toEqual(["ticket"]);
    expect((await (await get("run?section=events&after=1&limit=1")).json()).items[0].sequence).toBe(2);
    const preview = "run?section=preview&path=doc.json&checksum=" + doc.checksum;
    const result = await (await get(preview)).json();
    expect(result.text).toContain("visible");
    expect(result.text).not.toContain("hidden-value");
    write("{}");
    expect((await get(preview)).status).toBe(409);
    expect((await get("run/actions")).status).toBe(200);
    expect((await fetch(server.url + "/api/run/actions", { headers, method: "POST" })).status).toBe(403);
  } finally {
    await server.close();
  }
});

test("rehearses plan approval, independent reviews, feedback, renewed evidence and release gates offline", async () => {
  for (const file of ["workflows/dev-flow.yml", "fixtures/dev-flow/offline.json",
    "prompts/development-plan.md", "prompts/implement-ticket.md", "prompts/address-review.md"]) {
    const target = path.join(cwd, "examples", file);
    fs.mkdirSync(path.dirname(target), { recursive: true });
    fs.copyFileSync(path.join("examples", file), target);
  }
  const stream = { write: () => true };
  expect(await runCli(["run", "examples/workflows/dev-flow.yml", "--id", "ticket",
    "--fixture", "examples/fixtures/dev-flow/offline.json"], { stdout: stream, stderr: stream }, { cwd })).toBe(3);
  expect(snapshot().waiting?.stepId).toBe("plan_review");
  expect(await act("approve")).toMatchObject({ status: "paused", snapshot: { waiting: { stepId: "developer" } } });
  const previous = snapshot().waiting?.evidence?.find((entry) => entry.path === "change.diff");
  await expect(act("reject")).rejects.toMatchObject({ code: "AGENT_FLOW_ACTION_REASON_REQUIRED" });
  const reason = "Use the existing scope and test history.";
  expect(await act("reject", { reason })).toMatchObject({ status: "paused", snapshot: { waiting: { stepId: "developer" } } });
  expect(JSON.parse(store.readArtifact("ticket", "approvals/developer.json").content.toString()))
    .toEqual({ decision: reason, status: "rejected" });
  expect(snapshot().waiting?.evidence?.find((entry) => entry.path === "change.diff")?.checksum).not.toBe(previous?.checksum);
  expect((await act("approve")).snapshot.waiting?.stepId).toBe("staging");
  expect((await act("approve")).snapshot.waiting?.stepId).toBe("production");
  expect((await act("approve")).status).toBe("completed");
  for (const stepId of ["checks", "logic_review", "database_review"]) {
    expect(store.listSteps("ticket").filter((step) => step.stepId === stepId)).toHaveLength(2);
  }
});

test("a manual gate pause returns a retrievable receipt without changing run status", async () => {
  await start([{ ...gate, options: ["pause", "approve"] }]);
  const server = await startAgentFlowRunInspectionApi({ cwd, port: 0 });
  const headers = { "x-agent-flow-token": server.token, "x-agent-flow-run-id": "ticket", "content-type": "application/json" };
  const url = server.url + "/api/run/actions";
  try {
    const response = await fetch(url, { method: "POST", headers,
      body: JSON.stringify({ action: "choose", outcome: "pause", reason: "  Waiting on QA. token=secret-example-value  ", guard: snapshot().guard }) });
    expect(response.status).toBe(200);
    const result = await response.json();
    expect(result).toMatchObject({ status: "paused", changed: true });
    const state = await (await fetch(url, { headers })).json();
    expect(state.receipts).toContainEqual(expect.objectContaining({
      id: result.receiptId, status: "completed", action: "choose"
    }));
    expect(snapshot().waiting?.stepId).toBe("gate");
    const pause = store.listEvents("ticket").find(event => event.type === "manual_gate.paused");
    expect(pause?.payload).toMatchObject({ outcome: "pause", decidedBy: "local-ui", reason: expect.stringContaining("Waiting on QA.") });
    expect(JSON.stringify(pause)).not.toContain("secret-example-value");
  } finally {
    await server.close();
  }
});

test("acknowledges a durable approval before a long command settles and keeps cancellation available", async () => {
  await start([{ ...gate, options: ["approve", "cancel"] }, command("slow", "sleep 3"), command("next", "echo ran > trace")]);
  const server = await startAgentFlowRunInspectionApi({ cwd, port: 0 });
  const headers = { "x-agent-flow-token": server.token, "x-agent-flow-run-id": "ticket",
    "content-type": "application/json", prefer: "respond-async" };
  const post = (action: string, guard: string) => fetch(server.url + "/api/run/actions", {
    method: "POST", headers, body: JSON.stringify({ action, guard })
  });
  try {
    const guard = snapshot().guard;
    const response = await post("approve", guard);
    expect(response.status).toBe(202);
    const body = await response.json();
    expect(body).toMatchObject({ accepted: true, status: "running" });
    expect(store.receipt("ticket",body.receiptId)?.status).toBe("running");
    expect(store.listApprovals("ticket")[0]?.status).toBe("approved");
    expect((await post("approve", guard)).status).toBe(409);
    expect((await post("cancel", snapshot().guard)).status).toBe(200);
    expect(store.getRun("ticket")?.status).toBe("cancelled");
    expect(fs.existsSync(path.join(cwd, "trace"))).toBe(false);
  } finally {
    await server.close();
  }
});

test("does not repeat the last successful effect on plain CLI resume", async () => {
  await start([command("first", "echo once >> trace", { then: "pause" })]);
  const stream = { write: () => true };
  expect(await runCli(["resume", "ticket"], { stdout: stream, stderr: stream }, { cwd })).toBe(0);
  expect(trace()).toEqual(["once"]);
});

for (const target of ["later", "complete"]) test("expired enclosing loop blocks a gate jump to " + target, async () => {
  const body = [{ ...gate, options: ["approve", "cancel"], on_approve: target }];
  const result = await start([{ id: "outer", type: "loop", max_duration_seconds: 0.15,
    body: target === "later" ? body : [{ id: "inner", type: "loop", max_iterations: 2, body }]
  }, command("later", "echo escaped > trace")]);
  expect(result.status).toBe("paused");
  await Bun.sleep(200);
  expect((await act("approve")).status).toBe("failed");
  expect(store.listApprovals("ticket").at(-1)?.status).toBe("cancelled");
  expect(store.latestStepRecoveryState("ticket", "gate")?.status).toBe("cancelled");
  expect(store.listFailures("ticket").some(failure => failure.classification === "loop_limit")).toBe(true);
  expect(fs.existsSync(path.join(cwd, "trace"))).toBe(false);
});

test("stops a polling loop during its interval at the duration bound", async () => {
  const result = await start([{
    id: "repeat", type: "loop", every_seconds: 5, max_duration_seconds: 0.15,
    body: [command("work", "echo ran >> trace")]
  }, command("later", "echo later >> trace")]);
  expect(result).toMatchObject({ status: "failed", timedOut: true });
  expect(trace()).toEqual(["ran"]);
});

test("rejects simulation-only steps in a linked workflow before parent effects", async () => {
  const child = definition([command("report", "echo ok > report.md", { outputs: ["report.md"] }), { id: "split", type: "parallel", strategy: "fail_fast",
    branches: [{ id: "check", session: "reader" }] }], { name: "child", sessions: { reader: { provider: "fixture" } } });
  const workflow = definition([command("before", "echo started > trace"),
    { id: "delegate", type: "workflow", workflow: "child", inputs: {}, outputs: ["report.md"] }]);
  const registry = createAgentFlowWorkflowRegistry().register("child", child);
  createAgentFlowLifecycleRun(store, { id: "ticket", workflow });
  await expect(executeAgentFlowCommandPipeline(store, "ticket", workflow, undefined, undefined, undefined, undefined, registry))
    .rejects.toMatchObject({ code: "AGENT_FLOW_EXECUTION_UNSUPPORTED" });
  expect(fs.existsSync(path.join(cwd, "trace"))).toBe(false);
});

test("cancelling at an interaction settles its enclosing loop and does not start another iteration", async () => {
  expect(await start([{ id: "repeat", type: "loop", max_iterations: 3,
    body: [gate, command("work", "echo ran >> trace")] }])).toMatchObject({ status: "paused" });
  expect((await act("cancel")).status).toBe("cancelled");
  expect(store.latestStepRecoveryState("ticket", "repeat")?.status).toBe("cancelled");
  expect(fs.existsSync(path.join(cwd, "trace"))).toBe(false);
});

for (const broken of [false,true]) test("review group shares verified evidence and publishes atomically, invalid=" + broken, async () => {
  const {createAgentFlowSessionProviderRegistry} = await import("../../src/runtime");
  const names = ["logic","database","simplicity"];
  const workflow = definition([{
    id:"reviews",type:"parallel",strategy:"fail_fast",max_concurrency:2,
    steps:names.map(id => ({id,type:"review",reviewer:id,subject:"author",artifacts:["patch.md"],outputs:[id+".json"]}))
  }],{style:"collaborative",collaboration:{enabled:true}, sessions:{author:{role:"author",provider:"fixture"},...Object.fromEntries(names.map(id => [id,
    {provider:"fixture",role:id+" specialist",resume:false,authority:{can_approve:true,can_request_changes:true,can_modify_files:false}}]))}});
  createAgentFlowLifecycleRun(store,{id:"ticket",workflow});
  store.writeArtifact({id:"patch",runId:"ticket",path:"patch.md",contentType:"text/plain",content:"test",kind:"fixture"});
  let active=0,peak=0;
  const providers = createAgentFlowSessionProviderRegistry().register("fixture",async request => {
    active++;
    peak=Math.max(active,peak);
    expect(request.prompt.content).toContain(request.sessionId+" specialist");
    expect(request.inputs).toHaveLength(1);
    await Bun.sleep(15);
    expect(store.getArtifact("ticket","logic.json")).toBeNull();
    active--;
    return { outputs:{ [request.outputs[0]!]:broken && request.sessionId==="simplicity" ? "invalid" :
      JSON.stringify({status:"approved",findings:[]}) }};
  });
  const result=await executeAgentFlowCommandPipeline(store,"ticket",workflow,undefined,providers);
  expect(result.status).toBe(broken?"failed":"completed");
  expect(peak).toBe(2);
  const artifacts = store.listArtifacts("ticket");
  if (broken) {
    expect(artifacts.map(item => item.kind).sort()).toEqual(["failure_payload", "failure_payload", "fixture"]);
    expect(store.listFailures("ticket")).toEqual(expect.arrayContaining([
      expect.objectContaining({ stepId: "reviews", classification: "parallel_failure" }),
      expect.objectContaining({ stepId: "simplicity", classification: "session_request_failure" })
    ]));
  } else {
    expect(artifacts).toHaveLength(7);
  }
});

for (const strategy of ["ask_user", "fail", "arbiter", "arbiter_then_user", "owner_decides"]) {
  const usesArbiter = strategy === "arbiter" || strategy === "arbiter_then_user";
  const fallback = strategy === "arbiter_then_user";
  test("parallel review budget resolves the whole group via " + strategy, async () => {
    const { createAgentFlowSessionProviderRegistry, validateAgentFlowWorkflow } = await import("../../src/runtime");
    const names = ["logic", "database"];
    const session = { provider: "fixture", role: "reviewer", resume: false,
      authority: { can_approve: true, can_request_changes: true, can_modify_files: false } };
    const workflow = definition([
      { id: "reviews", type: "parallel", strategy: "fail_fast", steps: names.map(id => ({
        id, type: "review", reviewer: id, subject: strategy === "owner_decides" && id === "logic" ? " author " : "author",
        artifacts: ["patch.md"], outputs: [id + ".json"]
      })) },
      { id: "route", type: "condition",
        if: 'artifacts.logic.status == "approved" && artifacts.database.status == "approved"', then: "complete", else: "reviews" }
    ], {
      style: "collaborative", collaboration: { enabled: true, max_review_cycles: 1,
        on_disagreement: usesArbiter ? { strategy, arbiter: "lead", max_rounds: 1 } : { strategy } },
      sessions: { logic: session, database: session, author: { ...session, role: "author" }, lead: session }
    });
    expect(validateAgentFlowWorkflow(workflow)).toEqual({ valid: true, errors: [] });
    const changes = { status: "changes_requested", findings: [{ summary: "Please clarify" }] };
    const simulation = simulateAgentFlowWorkflow(workflow, {
      artifacts: { "patch.md": "test" },
      steps: {
        logic: { outputs: { "logic.json": changes } },
        database: { outputs: { "database.json": changes } },
        reviews: { input: "approve", disagreement: [fallback ? "unresolved" : "approved"] }
      }
    });
    expect(simulation.status).toBe(strategy === "fail" ? "failed" : "completed");
    createAgentFlowLifecycleRun(store, { id: "ticket", workflow });
    store.writeArtifact({ id: "patch", runId: "ticket", path: "patch.md", content: "test", contentType: "text/plain", kind: "fixture" });
    const calls: string[] = [];
    const providers = createAgentFlowSessionProviderRegistry().register("fixture", request => {
      calls.push(request.sessionId);
      const reviewer = names.includes(request.sessionId);
      if (!reviewer) expect(request.inputs).toHaveLength(3);
      const resolution = fallback
        ? { status: "unresolved", rationale: "Needs human judgment." }
        : { status: "resolved", decision: "approved", rationale: "Reviewed both results." };
      return { outputs: { [request.outputs[0]!]: JSON.stringify(reviewer ? changes : resolution) } };
    });
    const result = await executeAgentFlowCommandPipeline(store, "ticket", workflow, undefined, providers);
    expect(calls.slice(0, 2).sort()).toEqual(["database", "logic"]);
    expect(calls.slice(2)).toEqual(usesArbiter ? ["lead"] : strategy === "owner_decides" ? ["author"] : []);
    if (strategy === "fail") {
      expect(result.status).toBe("failed");
      expect(store.listFailures("ticket")[0]?.classification).toBe("collaboration_disagreement");
      return;
    }
    if (strategy === "ask_user" || fallback) {
      expect(result.status).toBe("paused");
      expect(snapshot().waiting).toMatchObject({ stepId: "reviews", kind: "disagreement" });
      store.close();
      store = await openAgentFlowRunState({ cwd });
      const action = await executeAgentFlowRunAction(store, "ticket", { action: "approve", guard: snapshot().guard },
        { sessionProviders: providers });
      expect(action.status).toBe("completed");
    } else expect(result.status).toBe("completed");
    for (const name of names) {
      expect(JSON.parse(store.readArtifact("ticket", name + ".json").content.toString()).status).toBe("approved");
    }
  });
}

test("handoff delivers declared evidence once and keeps recipient read only",async()=>{
  const {createAgentFlowSessionProviderRegistry}=await import("../../src/runtime");
  fs.writeFileSync(path.join(cwd,"task.md"),"read");
  const workflow=definition([{id:"pass",type:"handoff",from:" owner ",to:" reader ",artifacts:["patch.md"]},
    ...["one","two"].map(id=>({id,type:"session_request",session:"reader",prompt:"task.md",inputs:[],context:{read:true},outputs:[id+".md"]}))],
    {style:"collaborative",collaboration:{enabled:true},sessions:{owner:{role:"owner",provider:"fixture"},reader:{role:"reader",provider:"fixture"}}});
  createAgentFlowLifecycleRun(store,{id:"ticket",workflow});
  store.writeArtifact({id:"patch",runId:"ticket",path:"patch.md",contentType:"text/plain",content:"test",kind:"fixture"});
  const seen:string[][]=[];
  const providers=createAgentFlowSessionProviderRegistry().register("fixture",request=>{
    seen.push(request.inputs.map(i=>i.path));
    expect(request.canModifyFiles).toBe(false);
    return {outputs:{[request.outputs[0]!]:"ok"}};
  });
  expect((await executeAgentFlowCommandPipeline(store,"ticket",workflow,undefined,providers)).status).toBe("completed");
  expect(seen).toEqual([["patch.md"],[]]);
  expect(store.getRun("ticket")!.context.handoffs).toEqual({});
});

for (const lost of [true, false, "lookup"] as const) test("live integration binds approval and executes once, lost receipt=" + lost, async()=>{
  const workflow=definition([{id:"request",type:"input_request",question:"Message?",save_as:"message.md"},
    {id:"consent",type:"approval",reviewer:"human",artifacts:["message.md"],on_approve:"send",on_reject:"cancel"},
    {id:"send",type:"external_action",integration:"post",approval:"consent",artifacts:["message.md"],output:"receipt.json"}]);
  const configPath=path.join(cwd,"config.yml");
  const program = path.join(cwd, "fake.cjs");
  const lookup = path.join(cwd, "lookup.cjs");
  const adapter = `#!/usr/bin/env node
const fs = require("node:fs");
const request = JSON.parse(fs.readFileSync(0, "utf8"));
fs.appendFileSync("trace", JSON.stringify(request) + "\\n");
if (request.mode === "execute" && ${!!lost}) process.exit(1);
if (request.mode === "reconcile" && ${lost === "lookup"} && !__filename.endsWith("lookup.cjs")) process.exit(1);
console.log(JSON.stringify({ id: "1", verified: true,
  idempotencyKey: request.mode === "reconcile" ? request.idempotencyKey : undefined }));
`;
  fs.writeFileSync(program, adapter, { mode: 0o700 });
  if (lost === "lookup") fs.writeFileSync(lookup, adapter, { mode: 0o700 });
  const settings = { channel: "team", fields: JSON.stringify({ priority: { id: "3" } }), literal: "{{ inputs.unknown }}" };
  fs.writeFileSync(configPath,JSON.stringify({version:1,integration_targets:{fake:{
    driver:"program", program, settings, ...(lost === "lookup" ? { reconcile_program: lookup } : {})
  }}}));
  fs.writeFileSync(path.join(cwd,".agent-flow.yml"),JSON.stringify({version:1,integrations:{post:"fake"}}));
  fs.writeFileSync(path.join(cwd,"workflow.yml"),JSON.stringify(workflow));
  const stream={write:()=>true};
  const args=["run","workflow.yml","--id","ticket","--config",configPath];
  expect(await runCli(args,{stdout:stream,stderr:stream},{cwd})).toBe(1);
  expect(await runCli([...args,"--live"],{stdout:stream,stderr:stream},{cwd})).toBe(3);
  const runtime={config:{configPath}};
  await executeAgentFlowRunAction(store,"ticket",{action:"provide_input",answer:"hello",guard:snapshot().guard},runtime);
  const prompt = snapshot().waiting!.prompt!;
  expect(JSON.parse(prompt.slice(prompt.indexOf("{"))).destination).toEqual(settings);
  expect(fs.existsSync(path.join(cwd,"trace"))).toBe(false);
  const decision={action:"approve" as const,guard:snapshot().guard};
  let result=await executeAgentFlowRunAction(store,"ticket",decision,runtime);
  if(lost){
    expect(result.status).toBe("paused");
    expect(store.recentReceipts("ticket")[0]?.status).toBe("uncertain");
    store.close();
    store=await openAgentFlowRunState({cwd});
    result=await executeAgentFlowRunAction(store,"ticket",{action:"resume",guard:snapshot().guard},runtime);
    const requests = trace().map(line => JSON.parse(line));
    expect(requests.map(r => r.mode)).toEqual(["execute", "reconcile"]);
    expect(requests[1].idempotencyKey).toBe(requests[0].idempotencyKey);
  }
  expect(result).toMatchObject({status:"completed"});
  expect(JSON.parse(store.readArtifact("ticket", "receipt.json").content.toString())).toEqual({ id: "1", verified: true });
  await expect(executeAgentFlowRunAction(store,"ticket",decision,runtime)).rejects.toMatchObject({status:409});
  expect(JSON.parse(trace()[0]!).inputs[0].text.trim()).toBe("hello");
  expect(store.recentReceipts("ticket")[0]?.status).toBe("completed");
});

test("runs the live template through isolated models, real Git worktree and approved mock deliveries", async () => {
  const { execFileSync } = await import("node:child_process");
  const git = (...args:string[]) => execFileSync("git",args,{cwd,encoding:"utf8"}).trim();
  git("init","-q");
  git("config", "diff.lossy.textconv", "echo converted");
  fs.writeFileSync(path.join(cwd,".gitattributes"), "file diff=lossy\n");
  fs.writeFileSync(path.join(cwd,"file"),"old\n");
  git("add","file",".gitattributes");
  git("-c","user.name=test","-c","user.email=test@example.invalid","commit","-qm","base");
  const base = git("rev-parse","HEAD");
  for (const name of ["dev-flow/live.yml","dev-flow/patch.md","prompts/development-plan.md"]) {
    const file = "examples/"+name;
    fs.mkdirSync(path.dirname(path.join(cwd,file)),{recursive:true});
    fs.copyFileSync(file,path.join(cwd,file));
  }
  // The skipped alternative must not disable SHA verification of the actual workspace producer.
  const livePath = path.join(cwd, "examples/dev-flow/live.yml");
  fs.writeFileSync(livePath, fs.readFileSync(livePath, "utf8")
    .replace("id: implement, type:", "id: implement, then: check_consent, type:")
    .replace("  - { id: check_consent,", [
      "  - { id: alt_gate, type: approval, reviewer: human, artifacts: [change.diff], on_approve: alt }",
      "  - { id: alt, type: external_action, integration: ticket, approval: alt_gate, artifacts: [change.diff], output: checked.json }",
      "  - { id: check_consent,"
    ].join("\n")));
  const program=path.join(cwd,"adapter.cjs");
  fs.writeFileSync(program,`#!/usr/bin/env node
const req=JSON.parse(require("node:fs").readFileSync(0,"utf8"));
if(req.mode==="check") console.log(JSON.stringify({passed:true,sha:req.sha}));
else if(req.inputs?.[0]?.path==="checked.json" && ["execute","reconcile"].includes(req.mode)) {
 const fs = require("node:fs");
 if (req.mode === "execute") fs.writeFileSync("operation",req.idempotencyKey);
 const sha = fs.existsSync("confirmed") ? JSON.parse(req.inputs[0].text).sha : "0".repeat(40);
 console.log(JSON.stringify({verified:true,id:"published",sha,idempotencyKey:fs.readFileSync("operation","utf8")}));
}
else if(req.mode==="execute") console.log(JSON.stringify({verified:true,id:"example"}));
else {
 const outputs={};
 for(const p of req.outputs) outputs[p]=p==="change.diff"?"--- a/file\\n+++ b/file\\n@@ -1 +1 @@\\n-old\\n+new\\n":
   p.endsWith(".json")?JSON.stringify({status:"approved",findings:[]}):"plan";
 console.log(JSON.stringify({outputs}));
}`,{mode:0o700});
  const configPath=path.join(cwd,"config.yml");
  const integrations:Record<string,string>={planner:"isolated",reviewer:"isolated",engineer:"isolated",checks:"verify"};
  for(const name of ["ticket","publish","pull_request","merge","staging_checks","production","production_checks","completion"]) integrations[name]="mock";
  const providers=Object.fromEntries(["reviewer","planner","engineer"].map(alias=>[alias,{target:"model",kind:"frontier"}]));
  fs.writeFileSync(path.join(cwd,".agent-flow.yml"),JSON.stringify({version:1,providers,integrations}));
  fs.writeFileSync(configPath,JSON.stringify({version:1,targets:{model:{kind:"frontier",driver:"codex-cli",model:"fake",enabled:true}},
    integration_targets:{mock:{driver:"program",program},isolated:{driver:"isolated",program},
      verify:{driver:"workspace",program,settings:{base_sha:base,message:"test"}}}}));
  let output="";
  const stream={write:(v:string)=>{output+=v;return true;}};
  const code=await runCli(["run","examples/dev-flow/live.yml","--id","ticket","--config",configPath,"--live"],
    {stdout:stream,stderr:stream},{cwd});
  expect(code,output).toBe(3);
  const gates:string[]=[];
  try {
    for(let i=0;i<24;i++){
      const {waiting,guard}=snapshot();
      if(!waiting) break;
      gates.push(waiting.stepId);
      const revise=waiting.stepId==="developer" && gates.filter(g=>g==="developer").length<=3;
      if (waiting.stepId === "reviews") expect(waiting.kind).toBe("disagreement");
      const result=await executeAgentFlowRunAction(store,"ticket",revise ? {guard,action:"reject",reason:"Document the change."} : waiting.kind==="input_request"
        ? {guard,action:"provide_input",answer:"request"} : {guard,action:"approve"},{config:{configPath}});
      if (waiting.stepId === "push_consent") {
        const reconcile = () => executeAgentFlowRunAction(store, "ticket", { guard: snapshot().guard, action: "resume" },
          { config: { configPath } });
        expect(result.status).toBe("paused");
        expect(result.snapshot.waiting).toBeNull();
        expect((await reconcile()).snapshot.waiting).toBeNull();
        expect(store.getArtifact("ticket", "published.json")).toBeNull();
        fs.writeFileSync(path.join(cwd, "confirmed"), "yes");
        expect((await reconcile()).snapshot.waiting?.stepId).toBe("pr_consent");
        continue;
      }
      if(result.status==="failed" || (result.status==="paused" && !result.snapshot.waiting))
        throw new Error(waiting.stepId+" "+result.message);
    }
    expect(store.getRun("ticket")?.status).toBe("completed");
    expect(gates.filter(g=>g==="developer")).toHaveLength(4);
    expect(gates.filter(g=>g==="reviews")).toHaveLength(1);
    expect(gates.slice(-7)).toEqual(["staging_consent","merge_consent","stage_health","production_consent","health_consent","update","send_consent"]);
    expect(fs.readFileSync(path.join(cwd,"file"),"utf8")).toBe("old\n");
    const evidence=JSON.parse(store.readArtifact("ticket","checked.json").content.toString());
    expect(evidence.diff).toContain("+new");
    expect(fs.existsSync(path.join(path.dirname(evidence.tree), "change.patch"))).toBe(false);
    expect(evidence.sha).not.toEqual(base);
  } finally {
    if(store.getArtifact("ticket","checked.json")){
      const {tree}=JSON.parse(store.readArtifact("ticket","checked.json").content.toString());
      git("worktree","remove",tree);
      fs.rmSync(path.dirname(tree),{recursive:true,force:true});
    }
  }
},30000);
