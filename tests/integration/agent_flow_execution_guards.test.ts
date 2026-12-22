import { afterEach, beforeEach, expect, spyOn, test } from "bun:test";
import fs from "node:fs";
import { createHash } from "node:crypto";
import os from "node:os";
import path from "node:path";
import { collectRequiredWorkflowProviders, collectSessionRequestSteps, duplicateFixtureSessionStep } from "../../src/runtime/resume_runtime";
import { bindIntegrations, checkBoundaries, describeAction, externalOperation, integrationPin, type Targets } from "../../src/runtime/integrations";
import { executableReviewGroup } from "../../src/runtime/validation";
import { runCli } from "../../src/cli/router";
import {
  buildAgentFlowRunActionSnapshot, buildAgentFlowRunInspectionOverview, buildAgentFlowWorkflowGraph, createAgentFlowLifecycleRun, createAgentFlowSessionProviderRegistry,
  executeAgentFlowCommandPipeline, resumeAgentFlowCommandPipeline, executeAgentFlowRunAction, openAgentFlowRunState,
  parseAgentFlowWorkflowOrThrow, simulateAgentFlowWorkflow, validateAgentFlowWorkflow,
  createAgentFlowWorkflowRegistry, startAgentFlowRunInspectionApi, type AgentFlowRunStateStore
} from "../../src/runtime";

let cwd: string;
let store: AgentFlowRunStateStore;
const id = "check";
const file = (name: string) => path.join(cwd, name);
const write = (name: string, data: unknown) => fs.writeFileSync(file(name), JSON.stringify(data));
const snapshot = () => buildAgentFlowRunActionSnapshot(store, id);
const done = { id: "done", type: "result", status: "completed" };
const definition = (steps: unknown[], options = {}) => ({
  name: "guard-check", version: 1, maturity: "experimental", style: "pipeline", steps, ...options
});
async function cli(...args: string[]) {
  let output = "";
  const stream = { write(text: string) { output += text; return true; } };
  const code = await runCli(args, { stdout: stream, stderr: stream }, { cwd });
  return { code, output };
}
beforeEach(async () => {
  cwd = fs.mkdtempSync(path.join(os.tmpdir(), "guard-check-"));
  fs.mkdirSync(file(".git"));
  store = await openAgentFlowRunState({ cwd });
});
afterEach(() => {
  store.close();
  fs.rmSync(cwd, { force: true, recursive: true });
});

test("an isolated provider cannot change or become native at a non-live approval", async () => {
  const providers = { writer: { target: "model", kind: "frontier" } };
  const targets = { model: { driver: "codex-cli", kind: "frontier", model: "example", enabled: true } };
  const configPath = file("installer.yml");
  const configure = (setting: string, program = "isolated.cjs") => write("installer.yml", { version: 1, targets,
    integration_targets: { isolated: { driver: "isolated", program: file(program), settings: { setting } } }
  });
  const repository = { version: 1, providers, integrations: { writer: "isolated", unrelated: "uninstalled" } };
  configure("original");
  write(".agent-flow.yml", repository);
  fs.writeFileSync(file("isolated.cjs"), '#!/usr/bin/env node\nprocess.stdin.resume();console.log(JSON.stringify({outputs:{"plan.md":"plan"}}));',{mode:0o700});
  fs.writeFileSync(file("prompt.md"), "Draft a plan.");
  write("flow.yml", definition([
    { id: "plan", type: "session_request", session: "author", prompt: "prompt.md", inputs: [], context: { task: "test" }, outputs: ["plan.md"] },
    { id: "approve", type: "approval", reviewer: "human", artifacts: ["plan.md"], on_approve: "complete" }
  ], { limits: { max_frontier_calls: 2 }, sessions: { author: { provider: "writer" } } }));
  const start = await cli("run", "flow.yml", "--id", id, "--config", configPath);
  expect(start.code, start.output).toBe(3);
  const approve = () => executeAgentFlowRunAction(store, id, { guard: snapshot().guard, action: "approve" }, { config: { configPath } });
  write(".agent-flow.yml", { version: 1, providers });
  await expect(approve()).rejects.toMatchObject({ code: "AGENT_FLOW_PROVIDER_CONFIG_DRIFT" });
  write(".agent-flow.yml", repository);
  configure("original", "different.cjs");
  await expect(approve()).rejects.toMatchObject({ code: "AGENT_FLOW_PROVIDER_CONFIG_DRIFT" });
  configure("changed");
  await expect(approve()).rejects.toMatchObject({ code: "AGENT_FLOW_PROVIDER_CONFIG_DRIFT" });
  expect(store.listApprovals(id)[0]?.status).toBe("requested");
  configure("original");
  expect((await approve()).status).toBe("completed");
});

function delivery(evidence: string, mode = "deny", program = "cat >> trace; echo '{\"verified\":true,\"id\":\"one\"}'", repeat = false, overwrite = false, output: string | null = "sent.json") {
  fs.writeFileSync(file("post"), "#!/bin/sh\n" + program + "\n", { mode: 0o700 });
  write(".agent-flow.yml", { version: 1, integrations: { send: "adapter" } });
  write("installer.yml", { version: 1, integration_targets: { adapter: { driver: "program", program: file("post") } } });
  write("flow.yml", definition([
    { id: "ask", type: "input_request", question: "Message?", save_as: evidence },
    { id: "consent", type: "approval", reviewer: "human", artifacts: [evidence], on_approve: "send" },
    { id: "send", type: "external_action", integration: "send", artifacts: [evidence], approval: "consent", ...(output ? { output } : {}), overwrite,
      ...(repeat ? { then: "consent" } : {}) }
  ], { policies: { sensitive_inputs: mode }, ...(repeat ? { style: "recovery_pipeline", limits: { max_recovery_cycles: 2, max_step_attempts: { send: 2 } } }
    : { limits: { max_step_attempts: { send: 1 } } }) }));
  return cli("run", "flow.yml", "--id", id, "--live", "--config", file("installer.yml"));
}

for (const [name, mode, answer] of [
  ["credentials.txt", "deny", "private material"],
  ["message.json", "redact", '{"nested":{"pass\\u0077ord":"private material"}}'],
  ["message.json", "deny", "not valid JSON"]
] as const) {
  test("refuses unsafe evidence before presenting a delivery approval " + name + " " + mode, async () => {
    const start = await delivery(name, mode);
    expect(start.code, start.output).toBe(3);
    const simulation = simulateAgentFlowWorkflow(parseAgentFlowWorkflowOrThrow(fs.readFileSync(file("flow.yml"), "utf8")), {
      steps: { ask: { input: answer }, consent: { input: "approve" }, send: { outputs: { "sent.json": "ok" } } }
    });
    expect(simulation.status).toBe("unresolved");
    expect(simulation.visitedSteps.map(step => step.id)).not.toContain("send");
    const result = await executeAgentFlowRunAction(store, id, { guard: snapshot().guard, action: "provide_input", answer },
      { config: { configPath: file("installer.yml") } });
    expect(result.status).toBe("failed");
    expect(store.listApprovals(id)).toHaveLength(0);
    expect(fs.existsSync(file("trace"))).toBe(false);
  });
}

test("a second approval cannot dispatch over the previous receipt without overwrite", async () => {
  const start = await delivery("message.md", "deny", undefined, true);
  expect(start.code, start.output).toBe(3);
  const runtime = { config: { configPath: file("installer.yml") } };
  await executeAgentFlowRunAction(store, id, { guard: snapshot().guard, action: "provide_input", answer: "hello" }, runtime);
  const approve = () => executeAgentFlowRunAction(store, id, { guard: snapshot().guard, action: "approve" }, runtime);
  expect((await approve()).status).toBe("paused");
  expect(snapshot().waiting?.stepId).toBe("consent");
  const original = store.getArtifact(id, "sent.json")!;
  expect(original.kind).toBe("action_receipt");
  expect((await approve()).status).toBe("paused");
  expect(store.getArtifact(id, "sent.json")?.generation).toBe(original.generation);
  expect(store.recentReceipts(id)).toHaveLength(1);
  expect(JSON.parse(fs.readFileSync(file("trace"), "utf8")).mode).toBe("execute");
});

test("a different artifact owner blocks delivery even after a proposal", async () => {
  expect((await delivery("message.md")).code).toBe(3);
  const runtime = { config: { configPath: file("installer.yml") } };
  await executeAgentFlowRunAction(store, id, { guard: snapshot().guard, action: "provide_input", answer: "hello" }, runtime);
  const owner = { id: "another", kind: "fixture" };
  store.writeArtifact({ runId: id, ...owner, path: "sent.json", content: "{}", contentType: "application/json" });
  await executeAgentFlowRunAction(store, id, { guard: snapshot().guard, action: "approve" }, runtime);
  expect(fs.existsSync(file("trace"))).toBe(false);
  expect(store.recentReceipts(id)).toHaveLength(0);
  expect(store.getArtifact(id, "sent.json")?.id).toBe(owner.id);
});

function receiptPath() {
  const name = "a-" + createHash("sha256").update("sent.json").digest("hex");
  return path.join(store.getArtifactPolicyRoot(id), name);
}

test("an unowned file cannot be overwritten even when receipt replacement is enabled", async () => {
  expect((await delivery("message.md", "deny", undefined, false, true)).code).toBe(3);
  const runtime = { config: { configPath: file("installer.yml") } };
  await executeAgentFlowRunAction(store, id, { guard: snapshot().guard, action: "provide_input", answer: "hello" }, runtime);
  const target = receiptPath();
  fs.writeFileSync(target, "unrelated");
  expect(store.getArtifactBackingSnapshot(id, "sent.json").exists).toBe(true);
  expect(store.getArtifact(id, "sent.json")).toBeNull();
  const result = await executeAgentFlowRunAction(store, id, { guard: snapshot().guard, action: "approve" }, runtime);
  expect(fs.existsSync(file("trace"))).toBe(false);
  expect(result.status).toBe("paused");
  expect(store.recentReceipts(id)).toHaveLength(0);
  expect(fs.readFileSync(target, "utf8")).toBe("unrelated");
});

for (const directory of [false, true]) test("preserve a receipt conflict during dispatch, directory=" + directory, async () => {
  const program = "cat >> trace; " + (directory ? "mkdir " : "printf unrelated > ") + "\"$(cat receipt-path)\"; echo '{\"verified\":true,\"id\":\"sent\"}'";
  expect((await delivery("message.md", "deny", program, false, true)).code).toBe(3);
  const runtime = { config: { configPath: file("installer.yml") } };
  await executeAgentFlowRunAction(store, id, { guard: snapshot().guard, action: "provide_input", answer: "hello" }, runtime);
  fs.writeFileSync(file("receipt-path"), receiptPath());
  const result = await executeAgentFlowRunAction(store, id, { guard: snapshot().guard, action: "approve" }, runtime);
  expect(result.status).toBe("paused");
  expect(store.recentReceipts(id)[0]?.status).toBe("completed");
  expect(store.getArtifact(id, "sent.json")).toBeNull();
  if (directory) {
    expect(fs.statSync(receiptPath()).isDirectory()).toBe(true);
    expect((await executeAgentFlowRunAction(store, id, { guard: snapshot().guard, action: "resume" }, runtime)).status).toBe("paused");
  } else expect(fs.readFileSync(receiptPath(), "utf8")).toBe("unrelated");
  fs.renameSync(receiptPath(), file("preserved"));
  const resumed = await executeAgentFlowRunAction(store, id, { guard: snapshot().guard, action: "resume" }, runtime);
  expect(resumed.status).toBe("completed");
  expect(JSON.parse(fs.readFileSync(file("trace"), "utf8")).mode).toBe("execute");
  expect(JSON.parse(store.readArtifact(id, "sent.json").content.toString())).toEqual({ verified: true, id: "sent" });
});

test("each fresh approval of identical evidence creates its own remote operation", async () => {
  const program = "cat >> trace; echo >> trace; echo '{\"verified\":true,\"id\":\"sent\"}'";
  expect((await delivery("message.md", "deny", program, true, true)).code).toBe(3);
  const runtime = { config: { configPath: file("installer.yml") } };
  await executeAgentFlowRunAction(store, id, { guard: snapshot().guard, action: "provide_input", answer: "hello" }, runtime);
  for (let attempt = 1; attempt <= 2; attempt++) {
    const result = await executeAgentFlowRunAction(store, id, { guard: snapshot().guard, action: "approve" }, runtime);
    expect(result.status).toBe("paused");
    expect(store.recentReceipts(id)).toHaveLength(attempt);
  }
  const requests = fs.readFileSync(file("trace"), "utf8").trim().split("\n").map(line => JSON.parse(line));
  expect(requests).toHaveLength(2);
  expect(requests[0].inputs).toEqual(requests[1].inputs);
  expect(requests[0].idempotencyKey).not.toBe(requests[1].idempotencyKey);
});

test("the installer can reconstruct the approved UTF-8 bytes including the BOM", async () => {
  const text = "\uFEFFRésumé";
  expect((await delivery("message.md")).code).toBe(3);
  const runtime = { config: { configPath: file("installer.yml") } };
  await executeAgentFlowRunAction(store, id, { guard: snapshot().guard, action: "provide_input", answer: text }, runtime);
  const result = await executeAgentFlowRunAction(store, id, { guard: snapshot().guard, action: "approve" }, runtime);
  expect(result.status).toBe("completed");
  const [input] = JSON.parse(fs.readFileSync(file("trace"), "utf8")).inputs;
  expect(input.text).toBe(text);
  expect(input.checksum).toBe("sha256:" + createHash("sha256").update(input.text).digest("hex"));
});

test("a pending legacy receipt reconciles with its original proposal digest", async () => {
  const program = "cat >> trace; cat proof";
  expect((await delivery("message.md", "deny", program)).code).toBe(3);
  const runtime = { config: { configPath: file("installer.yml") } };
  await executeAgentFlowRunAction(store, id, { guard: snapshot().guard, action: "provide_input", answer: "hello" }, runtime);
  const gate = store.listApprovals(id).at(-1)!;
  const message = String(gate.context.message);
  const { digest } = JSON.parse(message.slice(message.indexOf("{")));
  const legacy = "external:" + createHash("sha256").update(JSON.stringify(["send", gate.id])).digest("hex");
  store.beginReceipt(id, legacy, "send");
  store.finishReceipt(id, legacy, "uncertain");
  write("proof", { id: "original", verified: true, idempotencyKey: digest });
  const result = await executeAgentFlowRunAction(store, id, { guard: snapshot().guard, action: "approve" }, runtime);
  expect(result.status).toBe("completed");
  expect(JSON.parse(fs.readFileSync(file("trace"), "utf8"))).toMatchObject({ mode: "reconcile", idempotencyKey: digest });
  expect(store.recentReceipts(id)).toHaveLength(1);
  expect(store.receipt(id, legacy)?.status).toBe("completed");
});

test("plain resume restores an installer override to reconcile without resending", async () => {
  const program = `exec node -e '
    const fs = require("node:fs");
    const request = JSON.parse(fs.readFileSync(0, "utf8"));
    fs.appendFileSync("trace", JSON.stringify(request) + "\\n");
    if (request.mode === "execute") process.exit(1);
    const key = fs.readFileSync("proof", "utf8");
    console.log(JSON.stringify({ id: "ok", verified: true, idempotencyKey: key || undefined }));
  '`;
  expect((await delivery("message.md", "deny", program)).code).toBe(3);
  const config = ["--config", file("installer.yml")];
  expect((await cli("resume", id, ...config, "--answer", "hello")).code).toBe(3);
  expect((await cli("resume", id, "--outcome", "approve", ...config)).code).toBe(3);
  const original = JSON.parse(fs.readFileSync(file("trace"), "utf8")).idempotencyKey;
  expect(store.externalDispatchCount(" check ", " send ")).toBe(1);
  expect(store.recentReceipts(" check ")).toEqual(store.recentReceipts(id));
  fs.mkdirSync(receiptPath());
  expect((await cli("resume", id, ...config)).code).toBe(3);
  expect(store.recentReceipts(id)[0]?.status).toBe("uncertain");
  fs.renameSync(receiptPath(), file("saved-directory"));
  for (const invalid of ["", "0".repeat(64)]) {
    fs.writeFileSync(file("proof"), invalid);
    expect((await cli("resume", id, ...config)).code).toBe(3);
    expect(store.recentReceipts(id)[0]?.status).toBe("uncertain");
    expect(store.getArtifact(id, "sent.json")).toBeNull();
  }
  fs.writeFileSync(file("proof"), original);
  const result = await cli("resume", " check ", ...config);
  expect(result.code, result.output).toBe(0);
  const requests = fs.readFileSync(file("trace"), "utf8").trim().split("\n").map(line => JSON.parse(line));
  expect(requests.map(r => r.mode)).toEqual(["execute", "reconcile", "reconcile", "reconcile"]);
  expect(requests.every(r => r.idempotencyKey === original)).toBe(true);
  const attempts = store.listSteps(id).filter(step => step.stepId === "send");
  expect(attempts.map(step => step.input)).toEqual([{ type: "external_action" },
    ...Array(4).fill({ type: "external_action", receiptRecovery: true })]);
  expect(JSON.parse(store.readArtifact(id, "sent.json").content.toString())).toEqual({ id: "ok", verified: true });
});

test("plain resume accepts a fixture and rejects conflicting selectors", async () => {
  write("data.json", {});
  write("flow.yml", definition([{ id: "first", type: "command", command: "true", then: "pause" }, done]));
  expect((await cli("run", "flow.yml", "--id", id)).code).toBe(3);
  for (const args of [["--reason", "why"], ["--config"], ["--answer", "x", "--outcome", "approve"],
    ["--fixture","data.json","--fixture","data.json"]]) {
    expect((await cli("resume", id, ...args)).code).toBe(1);
  }
  const result = await cli("resume", id, "--fixture", "data.json");
  expect(result.code, result.output).toBe(0);
});

for (const target of ["continue", "ignore"]) test("approval " + target + " reaches unsupported siblings", async () => {
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "before", type: "command", command: "echo ran > trace", outputs: ["trace"] },
    { id: "check", type: "approval", reviewer: "human", artifacts: ["trace"], on_approve: "done", on_reject: target },
    { id: "split", type: "parallel", strategy: "fail_fast", steps: [{ id: "worker", type: "command", command: "true" }] },
    done
  ])));
  expect(validateAgentFlowWorkflow(workflow)).toEqual({ valid: true, errors: [] });
  expect(simulateAgentFlowWorkflow(workflow, {}).executionBlockers?.[0]).toContain("split");
  createAgentFlowLifecycleRun(store, { id, workflow });
  await expect(executeAgentFlowCommandPipeline(store, id, workflow)).rejects.toMatchObject({ code: "AGENT_FLOW_EXECUTION_UNSUPPORTED" });
  expect(fs.existsSync(file("trace"))).toBe(false);
});

function group(maxCalls: number, concurrency = 2) {
  const names = ["logic", "database"];
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "reviews", type: "parallel", strategy: "fail_fast", max_concurrency: concurrency,
      steps: names.map(name => ({ id: name, type: "review", reviewer: name, subject: "author",
        artifacts: ["patch.md"], outputs: [name + ".json"] })) }
  ], {
    style: "collaborative", limits: { max_model_calls: maxCalls, max_step_attempts: { database: 1 } }, collaboration: { enabled: true },
    sessions: { author: { role: "author", provider: "fixture" }, ...Object.fromEntries(names.map(name => [name,
      { provider: "fixture", role: "reviewer", resume: false,
        authority: { can_approve: true, can_request_changes: true, can_modify_files: false } }])) }
  })));
  createAgentFlowLifecycleRun(store, { id, workflow });
  store.writeArtifact({ id: "patch", runId: id, path: "patch.md", kind: "fixture", contentType: "text/plain", content: "diff" });
  return workflow;
}

test("parallel model limits pause without publishing partial evidence", async () => {
  const workflow = group(1);
  let calls = 0;
  const providers = createAgentFlowSessionProviderRegistry().register("fixture", request => {
    calls++;
    return { outputs: { [request.outputs[0]!]: JSON.stringify({ status: "approved", findings: [] }) } };
  });
  const result = await executeAgentFlowCommandPipeline(store, id, workflow, undefined, providers);
  expect(result.status).toBe("paused");
  expect(calls).toBe(1);
  expect(store.listFailures(id)).toContainEqual(expect.objectContaining({ stepId: "reviews", outcome: "pause" }));
  expect(store.listEvents(id)).toContainEqual(expect.objectContaining({ stepId: "reviews", type: "recovery.limit_reached",
    payload: expect.objectContaining({ limit: "max_model_calls", outcome: "pause" }) }));
  expect(store.getArtifact(id, "logic.json")).toBeNull();
  expect(store.getArtifact(id, "database.json")).toBeNull();
});

for (const action of ["cancel", "pause"] as const) {
  const status = action === "cancel" ? "cancelled" : "paused";
  test(action + " settles the parallel parent and both reviewers", async () => {
    const workflow = group(2);
    const started = Promise.withResolvers<void>();
    let calls = 0;
    const providers = createAgentFlowSessionProviderRegistry().register("fixture", async request => {
      if (++calls === 2) started.resolve();
      await new Promise<void>(resolve => request.signal.addEventListener("abort", () => resolve(), { once: true }));
      return { outputs: {} };
    });
    const pending = executeAgentFlowCommandPipeline(store, id, workflow, undefined, providers);
    await started.promise;
    await executeAgentFlowRunAction(store, id, { guard: snapshot().guard, action });
    expect((await pending).status).toBe(status);
    for (const stepId of ["reviews", "logic", "database"]) {
      expect(store.latestStepRecoveryState(id, stepId)?.status).toBe(status);
      expect(store.listEvents(id)).toContainEqual(expect.objectContaining({ stepId, type: "step.interrupted" }));
    }
    for (const name of ["logic", "database"]) {
      expect(store.getSession(id, name)?.status).toBe(status);
      expect(store.getArtifact(id, name + ".json")).toBeNull();
    }
  });

  test(action + " settles an in-flight external action without claiming delivery", async () => {
    const start = await delivery("message.md", "deny", "cat >> trace; exec sleep 5");
    expect(start.code, start.output).toBe(3);
    const runtime = { config: { configPath: file("installer.yml") } };
    await executeAgentFlowRunAction(store, id, { action: "provide_input", answer: "hello", guard: snapshot().guard }, runtime);
    const pending = executeAgentFlowRunAction(store, id, { action: "approve", guard: snapshot().guard }, runtime);
    for (let i = 0; i < 150 && !fs.existsSync(file("trace")); i++) await Bun.sleep(10);
    expect(fs.existsSync(file("trace"))).toBe(true);
    await executeAgentFlowRunAction(store, id, { guard: snapshot().guard, action });
    expect((await pending).status).toBe(status);
    expect(store.latestStepRecoveryState(id, "send")?.status).toBe(status);
    expect(store.listEvents(id)).toContainEqual(expect.objectContaining({ stepId: "send", type: "step.interrupted" }));
    expect(store.recentReceipts(id)[0]?.status).toBe("uncertain");
  });
}

test("offline workflows ignore unselected integration aliases while live runs and config validate check them", async () => {
  write(".agent-flow.yml", { version: 1, integrations: { publish: "uninstalled" } });
  write("offline.yml", definition([done]));
  const result = await cli("run", "offline.yml", "--id", id);
  expect(result.code, result.output).toBe(0);
  expect((await cli("config", "validate")).output).toContain("Unknown integration target");
  expect((await cli("run", "offline.yml", "--live", "--id", "live")).output).toContain("Unknown integration target");
});

test("a command return_to cannot hide an unsupported sibling from execution preflight", async () => {
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "before", type: "command", command: "echo ran > trace", return_to: "complete" },
    { id: "split", type: "parallel", strategy: "fail_fast", steps: [{ id: "worker", type: "command", command: "true" }] }
  ])));
  expect(validateAgentFlowWorkflow(workflow)).toEqual({ valid: true, errors: [] });
  expect(simulateAgentFlowWorkflow(workflow, {}).executionBlockers?.[0]).toContain("split");
  createAgentFlowLifecycleRun(store, { id, workflow });
  await expect(executeAgentFlowCommandPipeline(store, id, workflow)).rejects.toMatchObject({ code: "AGENT_FLOW_EXECUTION_UNSUPPORTED" });
  expect(fs.existsSync(file("trace"))).toBe(false);
});

const reviewer = { provider: "fixture", role: "reviewer", resume: false,
  authority: { can_approve: true, can_request_changes: true, can_modify_files: false } };
const author = { provider: "fixture", role: "author" };

test("an approval cannot replace handoff evidence even with overwrite enabled", async () => {
  const handoff = { id: "pass", type: "handoff", from: "author", to: "reader", artifacts: ["audit.json"] };
  const options = { style: "collaborative", collaboration: { enabled: true }, sessions: { author, reader: reviewer } };
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    handoff, { id: "gate", type: "approval", reviewer: "reader", artifacts: ["plan.md"], output: "audit.json", overwrite: true }
  ], options)));
  expect(validateAgentFlowWorkflow(workflow)).toEqual({ valid: true, errors: [] });
  createAgentFlowLifecycleRun(store, { id, workflow });
  for (const name of ["plan.md", "audit.json"]) store.writeArtifact({ id: name, runId: id, path: name, kind: "fixture",
    content: "{}", contentType: "application/json" });
  let calls = 0;
  const providers = createAgentFlowSessionProviderRegistry().register("fixture", () => {
    calls++;
    return { outputs: { "audit.json": JSON.stringify({ status: "approved", decision: "OK" }) } };
  });
  const result = await executeAgentFlowCommandPipeline(store, id, workflow, undefined, providers);
  expect(calls).toBe(0);
  expect(result).toMatchObject({ status: "paused", message: expect.stringContaining("must not overwrite evidence") });
  expect(store.readArtifact(id, "audit.json").content.toString()).toBe("{}");
});

test("a handoff cannot use whitespace to target its own session", () => {
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "pass", type: "handoff", from: "author", to: " author ", artifacts: ["audit.json"] }
  ], { style: "collaborative", collaboration: { enabled: true }, sessions: { author } })));
  expect(validateAgentFlowWorkflow(workflow).errors.some(e => e.code === "workflow.handoff.invalid")).toBe(true);
});

test("pausing between loop iterations cannot replay a consumed failed command or reset the wait", async () => {
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "repeat", type: "loop", max_iterations: 2, every_seconds: 0.5, body: [
      { id: "work", type: "command", command: "echo ran >> trace; exit 1", on_failure: { then: "continue", allowed: true } }
    ] }, done
  ])));
  expect(validateAgentFlowWorkflow(workflow)).toEqual({ valid: true, errors: [] });
  createAgentFlowLifecycleRun(store, { id, workflow });
  const running = executeAgentFlowCommandPipeline(store, id, workflow);
  for (let i = 0; i < 200 && store.latestStepRecoveryState(id, "work")?.status !== "failed"; i++) await Bun.sleep(10);
  await executeAgentFlowRunAction(store, id, { guard: snapshot().guard, action: "pause" });
  expect((await running).status).toBe("paused");
  const frame = store.latestStepRecoveryState(id, "repeat")!.output as { wakeAt: number };
  store.close();
  store = await openAgentFlowRunState({ cwd });
  const result = await executeAgentFlowRunAction(store, id, { guard: snapshot().guard, action: "resume" });
  expect(result.status).toBe("completed");
  expect(fs.readFileSync(file("trace"), "utf8")).toBe("ran\nran\n");
  expect(frame.wakeAt).toBeGreaterThan(0);
  expect(Date.now()).toBeGreaterThanOrEqual(frame.wakeAt);
});

function reviewCycle(rejection: string) {
  return parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "reviews", type: "parallel", strategy: "fail_fast", steps: ["left", "right"].map(name => ({
      id: name, type: "review", reviewer: name, subject: "author", artifacts: ["patch.md"], outputs: [name + ".json"]
    })) },
    { id: "gate", type: "approval", reviewer: "human", artifacts: ["patch.md"], on_approve: "complete", on_reject: rejection },
    { id: "revise", type: "command", command: "echo revised >> trace", then: "reviews" }
  ], { style: "collaborative", collaboration: { enabled: true, max_review_cycles: 1, on_disagreement: { strategy: "ask_user" } },
    sessions: { author, left: reviewer, right: reviewer } })));
}

for (const target of ["continue", "ignore"]) test("parallel rejection via " + target + " invokes the disagreement policy", async () => {
  const workflow = reviewCycle(target);
  expect(validateAgentFlowWorkflow(workflow)).toEqual({ valid: true, errors: [] });
  createAgentFlowLifecycleRun(store, { id, workflow });
  store.writeArtifact({ id: "patch", runId: id, path: "patch.md", kind: "fixture", contentType: "text/plain", content: "diff" });
  const providers = createAgentFlowSessionProviderRegistry().register("fixture", request => ({
    outputs: { [request.outputs[0]!]: JSON.stringify({ status: "approved", findings: [] }) }
  }));
  expect((await executeAgentFlowCommandPipeline(store, id, workflow, undefined, providers)).status).toBe("paused");
  expect(store.completedReviewCycles(" check ", " reviews ")).toBe(1);
  expect(store.consumedAttempts(" check ")).toEqual(store.consumedAttempts(id));
  expect(store.completedStepIds(" check ")).toEqual(["reviews"]);
  const result = await executeAgentFlowRunAction(store, id, { guard: snapshot().guard, action: "reject", reason: "Revise" },
    { sessionProviders: providers });
  expect(result.snapshot.waiting).toMatchObject({ kind: "disagreement", stepId: "reviews" });
  expect(fs.readFileSync(file("trace"), "utf8")).toBe("revised\n");
});

for (const outcome of ["cancel", "fail"]) test("stale recovery honors a committed parallel " + outcome, async () => {
  const workflow = reviewCycle("revise");
  workflow.steps.push({ ...done, id: outcome });
  createAgentFlowLifecycleRun(store, { id, workflow });
  store.writeArtifact({ id: "patch", runId: id, path: "patch.md", kind: "fixture", contentType: "text/plain", content: "diff" });
  store.acquireRunLock(id, "run", { ttlMs: 60_000 });
  store.transitionRunWithEvent(id, { status: "running", allowedFrom: ["pending"], event: { type: "run.started" } });
  store.updateRun(id, { currentStepId: "reviews", context: { ...store.getRun(id)!.context,
    executionRouting: { stepAttemptLimits: {}, visits: { reviews: 1 }, recoveryCycles: {}, recoveryInvocations: {},
      disagreementEpisodes: {}, disagreementRounds: {}, attempts: { reviews: 2 } } } });
  const output = { attempt: 2, outcome };
  store.upsertStep({ runId: id, stepId: "reviews", attempt: 2, status: "completed", output });
  store.appendRunEvent(id, { type: "step.completed", stepId: "reviews", payload: output });
  store.close();
  store = await openAgentFlowRunState({ cwd });
  const providers = createAgentFlowSessionProviderRegistry().register("fixture", () => { throw new Error("unexpected review"); });
  const result = await executeAgentFlowCommandPipeline(store, id, workflow, undefined, providers);
  expect(result.status).toBe(outcome === "cancel" ? "cancelled" : "failed");
  expect(store.listApprovals(id)).toHaveLength(0);
});

for (const source of ["flag", "environment"])
  test("inspect resolves relative installer config from the invocation subdirectory via " + source, async () => {
  expect((await delivery("message.md")).code).toBe(3);
  fs.mkdirSync(file("sub"));
  fs.renameSync(file("installer.yml"), file("sub/installer.yml"));
  const child = Bun.spawn([process.execPath, path.resolve(import.meta.dir, "../../src/cli/index.ts"),
    "inspect", "--port", "0", "--actions", ...(source === "flag" ? ["--config", "installer.yml"] : [])], {
      cwd: file("sub"), stdout: "pipe", stderr: "pipe",
      env: { ...process.env, AGENT_FLOW_CONFIG: source === "flag" ? "missing.yml" : "installer.yml" }
    });
  try {
    let output = "";
    for await (const chunk of child.stdout) {
      output += Buffer.from(chunk).toString();
      if (output.includes("#token=") && output.endsWith("\n")) break;
    }
    const ui = new URL(output.trim().split("\n").at(-1)!);
    const headers = { "x-agent-flow-token": new URLSearchParams(ui.hash.slice(1)).get("token")!,
      "x-agent-flow-run-id": id, "content-type": "application/json" };
    const response = await fetch(ui.origin + "/api/run/actions", { method: "POST", headers,
      body: JSON.stringify({ action: "provide_input", answer: "hello", guard: snapshot().guard }) });
    expect(response.status, await response.text()).toBe(200);
    expect(snapshot().waiting?.stepId).toBe("consent");
  } finally {
    child.kill();
    await child.exited;
  }
});

test("receipt recovery preserves the budget for the next approval and still limits new sends", async () => {
  const program = `exec node -e '
    const fs = require("node:fs");
    const request = JSON.parse(fs.readFileSync(0, "utf8"));
    fs.appendFileSync("trace", request.mode + "\\n");
    if (!fs.existsSync("first")) {
      fs.writeFileSync("first", request.idempotencyKey);
      process.exit(1);
    }
    const idempotencyKey = request.mode === "reconcile" ? fs.readFileSync("first", "utf8") : undefined;
    console.log(JSON.stringify({ id: "sent", verified: true, idempotencyKey }));
  '`;
  expect((await delivery("message.md", "deny", program, true, true)).code).toBe(3);
  const runtime = { config: { configPath: file("installer.yml") } };
  const act = (action: "approve" | "resume") => executeAgentFlowRunAction(store, id, { guard: snapshot().guard, action }, runtime);
  await executeAgentFlowRunAction(store, id, { guard: snapshot().guard, action: "provide_input", answer: "hello" }, runtime);
  expect((await act("approve")).status).toBe("paused");
  expect((await act("resume")).snapshot.waiting?.stepId).toBe("consent");
  expect((await act("approve")).snapshot.waiting?.stepId).toBe("consent");
  await act("approve");
  expect(fs.readFileSync(file("trace"), "utf8")).toBe("execute\nreconcile\nexecute\n");
  expect(store.listFailures(id).some(failure => failure.classification === "step_attempt_limit")).toBe(true);
});

test("cancellation during receipt preflight prevents dispatch", async () => {
  expect((await delivery("message.md")).code).toBe(3);
  const runtime = { config: { configPath: file("installer.yml") } };
  await executeAgentFlowRunAction(store, id, { guard: snapshot().guard, action: "provide_input", answer: "hello" }, runtime);
  const other = await openAgentFlowRunState({ cwd });
  const inspect = store.getArtifactBackingSnapshot.bind(store);
  let cancelled = false;
  store.getArtifactBackingSnapshot = (run, name) => {
    const snapshot = inspect(run, name);
    if (!cancelled && name === "sent.json") {
      other.transitionRunWithEvent(id, { status: "cancelled", allowedFrom: ["running"],
        event: { type: "run.cancelled", payload: { status: "cancelled" } } });
      cancelled = true;
    }
    return snapshot;
  };
  try {
    const result = await executeAgentFlowRunAction(store, id, { guard: snapshot().guard, action: "approve" }, runtime);
    expect(result.status).toBe("cancelled");
    expect(cancelled).toBe(true);
    expect(fs.existsSync(file("trace"))).toBe(false);
    expect(store.recentReceipts(id)).toHaveLength(0);
  } finally {
    other.close();
  }
});

test("routing through a typed parallel branch still preflights its outgoing route", async () => {
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "first", type: "command", command: "echo ran > trace", then: "branch" },
    { id: "one", type: "parallel", strategy: "fail_fast", branches: [
      { id: "branch", type: "command", session: "s", command: "true", then: "two" }
    ] },
    { id: "two", type: "parallel", strategy: "fail_fast", steps: [{ id: "last", type: "command", command: "true" }] }
  ], { sessions: { s: { provider: "fixture" } } })));
  expect(validateAgentFlowWorkflow(workflow)).toEqual({ valid: true, errors: [] });
  expect(simulateAgentFlowWorkflow(workflow, {}).executionBlockers?.[0]).toContain("two");
  createAgentFlowLifecycleRun(store, { id, workflow });
  await expect(executeAgentFlowCommandPipeline(store, id, workflow)).rejects.toMatchObject({ code: "AGENT_FLOW_EXECUTION_UNSUPPORTED" });
  expect(fs.existsSync(file("trace"))).toBe(false);
});

test("a padded review step ID cannot hide a direct route into a parallel group", () => {
  const workflow = reviewCycle("revise");
  const members = workflow.steps[0]!.steps as { id: string }[];
  members[0]!.id = " left ";
  workflow.steps.unshift({ id: "first", type: "command", command: "true", then: "left" });
  expect(validateAgentFlowWorkflow(workflow).errors.map(e => e.code)).toContain("workflow.parallel.branch.route");
  expect(simulateAgentFlowWorkflow(workflow, {}).executionBlockers?.length).toBeGreaterThan(0);
});

test("queued reviewers retain their own attempt budget across a pause", async () => {
  const workflow = group(4, 1);
  const started = Promise.withResolvers<void>();
  const calls: string[] = [];
  const providers = createAgentFlowSessionProviderRegistry().register("fixture", async request => {
    calls.push(request.sessionId);
    if (calls.length === 1) {
      started.resolve();
      await new Promise<void>(resolve => request.signal.addEventListener("abort", () => resolve(), { once: true }));
    }
    return { outputs: { [request.outputs[0]!]: JSON.stringify({ status: "approved", findings: [] }) } };
  });
  const pending = executeAgentFlowCommandPipeline(store, id, workflow, undefined, providers);
  await started.promise;
  await executeAgentFlowRunAction(store, id, { guard: snapshot().guard, action: "pause" });
  expect((await pending).status).toBe("paused");
  expect(store.latestStepRecoveryState(id, "database")).toBeNull();
  const resumed = await executeAgentFlowRunAction(store, id, { guard: snapshot().guard, action: "resume" },
    { sessionProviders: providers });
  expect(resumed.status).toBe("completed");
  expect(calls).toEqual(["logic", "logic", "database"]);
  expect(store.latestStepRecoveryState(id, "logic")?.attempt).toBe(2);
  expect(store.latestStepRecoveryState(id, "database")?.attempt).toBe(1);
});

test("a zero-delay synchronous loop yields to a pending pause", async () => {
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "repeat", type: "loop", max_iterations: 12, body: [{ id: "again", type: "result", status: "continue" }] }
  ])));
  createAgentFlowLifecycleRun(store, { id, workflow });
  const timer = setTimeout(() => {
    if (store.getRun(id)?.status === "running") store.updateRun(id, { status: "paused" });
  }, 0);
  try {
    const result = await executeAgentFlowCommandPipeline(store, id, workflow);
    expect(result.status).toBe("paused");
    expect(store.listSteps(id).filter(row => row.stepId === "again").length).toBeLessThan(12);
  } finally {
    clearTimeout(timer);
  }
});

const gate = (id: string) => ({ id, type: "manual_gate", message: "Proceed?", options: ["approve", "cancel"] });

for (const interrupted of [undefined, "pending", "running"] as const)
test("a new loop visit rechecks the guard instead of replaying a previous completion, interrupted=" + interrupted, async () => {
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "repeat", type: "loop", max_iterations: 2, body: [
      gate("a"), { ...gate("b"), short_circuit_if: ["budget.model_calls_remaining == 0"] }, gate("c")
    ] }
  ], { style: "recovery_pipeline", limits: { max_model_calls: 1 } })));
  createAgentFlowLifecycleRun(store, { id, workflow });
  const act = (action: "approve" | "resume") => executeAgentFlowRunAction(store, id, { action, guard: snapshot().guard });
  await executeAgentFlowCommandPipeline(store, id, workflow);
  for (const next of ["b", "c", "a"]) expect((await act("approve")).snapshot.waiting?.stepId).toBe(next);
  store.upsertBudget({ runId: id, id: "model:model_calls", kind: "model_calls", unit: "calls", used: 1, scope: "run", limit: 1 });
  expect((await act("approve")).snapshot.waiting).toBeNull();
  if (interrupted) {
    store.acquireRunLock(id, "run", { ttlMs: 60_000 });
    store.transitionRunWithEvent(id, { status: "pending", allowedFrom: ["paused"], event: { type: "run.resume" } });
    if (interrupted === "running") {
      store.transitionRunWithEvent(id, { status: "running", allowedFrom: ["pending"], event: { type: "run.started" } });
    }
    store.close();
    store = await openAgentFlowRunState({ cwd });
    expect((await executeAgentFlowCommandPipeline(store, id, workflow)).status).toBe("paused");
  } else {
    await act("resume");
  }
  expect(snapshot().waiting).toBeNull();
  expect(store.getRun(id)?.currentStepId).toBe("b");
  expect(store.listFailures(id).filter(failure => failure.classification === "recovery_short_circuit")).toHaveLength(2);
});

test("an interrupted review group retries before consuming a review cycle", async () => {
  const workflow = reviewCycle("revise");
  createAgentFlowLifecycleRun(store, { id, workflow });
  store.writeArtifact({ id: "patch", runId: id, path: "patch.md", kind: "fixture", contentType: "text/plain", content: "diff" });
  const started = Promise.withResolvers<void>();
  let calls = 0;
  const providers = createAgentFlowSessionProviderRegistry().register("fixture", async request => {
    if (++calls <= 2) {
      if (calls === 2) started.resolve();
      await new Promise<void>(resolve => request.signal.addEventListener("abort", () => resolve(), { once: true }));
    }
    return { outputs: { [request.outputs[0]!]: JSON.stringify({ status: "approved", findings: [] }) } };
  });
  const running = executeAgentFlowCommandPipeline(store, id, workflow, undefined, providers);
  await started.promise;
  await executeAgentFlowRunAction(store, id, { action: "pause", guard: snapshot().guard });
  expect((await running).status).toBe("paused");
  const runtime = { sessionProviders: providers };
  const resumed = await executeAgentFlowRunAction(store, id, { action: "resume", guard: snapshot().guard }, runtime);
  expect(resumed.snapshot.waiting?.stepId).toBe("gate");
  expect(calls).toBe(4);
  const rejected = await executeAgentFlowRunAction(store, id, { action: "reject", reason: "Revise", guard: snapshot().guard }, runtime);
  expect(rejected.snapshot.waiting?.kind).toBe("disagreement");
  expect(store.listEvents(id).find(e => e.type === "collaboration.disagreement")?.payload).toMatchObject({ completedReviewCycles: 1 });
});

for (const handler of ["on_remediated", "on_unresolved"]) test(handler + " fallthrough reaches the unsupported sibling", () => {
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "before", type: "command", command: "exit 1", then: "complete", on_failure: {
      route_to: { workflow: "repair" }, on_remediated: { then: "complete" }, on_unresolved: { then: "fail" },
      [handler]: { then: handler === "on_remediated" ? "continue" : "ignore" }
    } },
    { id: "split", type: "parallel", strategy: "fail_fast", steps: [{ id: "worker", type: "command", command: "true" }] }
  ], { style: "recovery_pipeline" })));
  expect(validateAgentFlowWorkflow(workflow)).toEqual({ valid: true, errors: [] });
  expect(simulateAgentFlowWorkflow(workflow, {}).executionBlockers?.[0]).toContain("split");
});

test("the parent inspector receipt survives a decision that pauses at the next child gate", async () => {
  const parse = (steps: unknown[], name: string) => parseAgentFlowWorkflowOrThrow(JSON.stringify(definition(steps, { name })));
  const child = parse([gate("a"), gate("b"), { id: "save", type: "input_request", question: "Text?", save_as: "x.md" }], "child");
  const parent = parse([{ id: "call", type: "workflow", workflow: "child", inputs: {}, outputs: ["x.md"] }], "parent");
  const workflows = createAgentFlowWorkflowRegistry().register(parent.name, parent).register(child.name, child);
  createAgentFlowLifecycleRun(store, { id, workflow: parent });
  await executeAgentFlowCommandPipeline(store, id, parent, undefined, undefined, undefined, undefined, workflows);
  const server = await startAgentFlowRunInspectionApi({ cwd, port: 0, actionRuntime: { workflows } });
  try {
    const response = await fetch(server.url + "/api/run/actions", { method: "POST",
      headers: { "x-agent-flow-token": server.token, "x-agent-flow-run-id": id, "content-type": "application/json" },
      body: JSON.stringify({ action: "approve", guard: snapshot().guard }) });
    const result = await response.json();
    expect(result).toMatchObject({ status: "paused", changed: true });
    expect(store.receipt(id, result.receiptId)?.status).toBe("completed");
    expect(store.recentReceipts(snapshot().waiting!.childRunId!)).toHaveLength(0);
  } finally {
    await server.close();
  }
});

test("external actions reject plural receipt outputs", () => {
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "ask", type: "input_request", question: "Text?", save_as: "x.md" },
    { id: "consent", type: "approval", reviewer: "human", artifacts: ["x.md"], on_approve: "send" },
    { id: "send", type: "external_action", integration: "post", approval: "consent", artifacts: ["x.md"], outputs: ["receipt.json"] }
  ])));
  expect(validateAgentFlowWorkflow(workflow).errors.map(e => e.code)).toContain("workflow.external.outputs");
});

test("integration readiness requires executable reconciliation files", async () => {
  write(".agent-flow.yml", { version: 1, integrations: { notify: "adapter" } });
  const check = () => cli("integrations", "doctor", "--config", file("installer.yml"));
  fs.writeFileSync(file("publish"), "#!/bin/sh\nexit 0\n", { mode: 0o700 });
  for (const lookup of ["missing", ".", "lookup"]) {
    write("installer.yml", { version: 1, integration_targets: { adapter: {
      driver: "program", program: file("publish"), reconcile_program: file(lookup)
    } } });
    if (lookup === "lookup") fs.writeFileSync(file("lookup"), "exit 0", { mode: 0o600 });
    expect((await check()).code).toBe(2);
  }
  fs.chmodSync(file("lookup"), 0o700);
  expect((await check()).code).toBe(0);
});

test("model disagreement limits include the shared inputs and all review outputs", () => {
  const workflow = reviewCycle("revise");
  const members = workflow.steps[0]!.steps as { artifacts: string[] }[];
  const shared = Array.from({ length: 63 }, (_, i) => "evidence" + i + ".md");
  for (const member of members) member.artifacts = shared;
  const issues = () => validateAgentFlowWorkflow(workflow).errors.map(e => e.code);
  expect(issues()).not.toContain("workflow.review.disagreement.inputs.limit");
  Object.assign(workflow.sessions!.author, { authority: reviewer.authority });
  Object.assign(workflow.collaboration!, { on_disagreement: { strategy: "owner_decides" } });
  expect(issues()).toContain("workflow.review.disagreement.inputs.limit");
  shared.pop();
  expect(issues()).toEqual([]);
});

test("a parallel review in a bounded loop honors an explicit disagreement policy", async () => {
  const workflow = reviewCycle("revise");
  const reviews = workflow.steps[0]!;
  workflow.steps = [{ id: "rounds", type: "loop", max_iterations: 3, body: [reviews] }, done];
  Object.assign(workflow.collaboration!, { on_disagreement: { strategy: "fail" } });
  expect(validateAgentFlowWorkflow(workflow)).toEqual({ valid: true, errors: [] });
  const approved = { status: "approved", findings: [] };
  const simulation = simulateAgentFlowWorkflow(workflow, { artifacts: { "patch.md": "diff" },
    steps: { rounds: { iterations: 3 }, left: { outputs: { "left.json": approved } }, right: { outputs: { "right.json": approved } } } });
  createAgentFlowLifecycleRun(store, { id, workflow });
  store.writeArtifact({ id: "patch", runId: id, path: "patch.md", kind: "fixture", contentType: "text/plain", content: "diff" });
  const calls: string[] = [];
  const providers = createAgentFlowSessionProviderRegistry().register("fixture", request => {
    calls.push(request.sessionId);
    return { outputs: { [request.outputs[0]!]: JSON.stringify(approved) } };
  });
  const result = await executeAgentFlowCommandPipeline(store, id, workflow, undefined, providers);
  expect(calls.sort()).toEqual(["left", "right"]);
  expect(result.status).toBe("failed");
  expect(simulation.status).toBe("failed");
  expect(store.listFailures(id)[0]?.classification).toBe("collaboration_disagreement");
});

test("recovered completion history keeps the group as one step and retains member events", async () => {
  const workflow = group(4);
  const providers = createAgentFlowSessionProviderRegistry().register("fixture", request => ({
    outputs: { [request.outputs[0]!]: JSON.stringify({ status: "approved", findings: [] }) }
  }));
  const result = await executeAgentFlowCommandPipeline(store, id, workflow, undefined, providers);
  expect(result.completedSteps).toEqual(["reviews"]);
  expect(store.completedStepIds(id)).toEqual(result.completedSteps);
  expect(store.listEvents(id).filter(e => e.type === "step.completed")).toHaveLength(3);
});

test("external dispatch compares lease expiry to wall time even with an injected clock", async () => {
  store.close();
  store = await openAgentFlowRunState({ cwd, now: () => "2100-01-01T00:00:00.000Z" });
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([done])));
  createAgentFlowLifecycleRun(store, { id, workflow });
  await store.withRunLock(id, "run", async () => {
    store.updateRun(id, { status: "running" });
    store.claimExternalReceipt(id, "external:test", "publish");
    expect(store.receipt(id, "external:test")?.status).toBe("running");
  });
});

test("an existing offline run rejects a conflicting --live request before execution", async () => {
  const data = definition([{ id: "work", type: "command", command: "echo ran > trace" }, done]);
  write("flow.yml", data);
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(data));
  createAgentFlowLifecycleRun(store, { id, workflow });
  const result = await cli("run", "flow.yml", "--id", id, "--live");
  expect(result.code, result.output).toBe(2);
  expect(result.output).toContain("--live");
  expect(store.getRun(id)?.status).toBe("pending");
  expect(fs.existsSync(file("trace"))).toBe(false);
});

test("successful pause continuations still enforce the cycle limit", async () => {
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "check", type: "review", reviewer: "reader", subject: "author", artifacts: ["patch.md"],
      outputs: ["review.json"], then: "pause", overwrite: true },
    { ...gate("again"), on_approve: "check" }
  ], { style: "collaborative", sessions: { author, reader: reviewer }, limits: { max_recovery_cycles: 4 },
    collaboration: { enabled: true, max_review_cycles: 1, on_disagreement: { strategy: "fail" } } })));
  expect(validateAgentFlowWorkflow(workflow)).toEqual({ valid: true, errors: [] });
  createAgentFlowLifecycleRun(store, { id, workflow });
  store.writeArtifact({ id: "patch", runId: id, path: "patch.md", kind: "fixture", contentType: "text/plain", content: "diff" });
  let calls = 0;
  const providers = createAgentFlowSessionProviderRegistry().register("fixture", () => {
    calls++;
    return { outputs: { "review.json": JSON.stringify({ status: "approved", findings: [] }) } };
  });
  const runtime = { sessionProviders: providers };
  expect((await executeAgentFlowCommandPipeline(store, id, workflow, undefined, providers)).status).toBe("paused");
  expect((await executeAgentFlowRunAction(store, id, { guard: snapshot().guard, action: "resume" }, runtime)).snapshot.waiting?.stepId).toBe("again");
  const result = await executeAgentFlowRunAction(store, id, { guard: snapshot().guard, action: "approve" }, runtime);
  expect(calls).toBe(1);
  expect(result.status).toBe("failed");
});

test("a jump out of a loop retires the frame before a later direct body jump", async () => {
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { type: "loop", id: "repeat", max_iterations: 2, body: [{ ...gate("a"), on_approve: "outside" }, gate("b")] },
    { ...gate("outside"), on_approve: "b" }
  ])));
  createAgentFlowLifecycleRun(store, { id, workflow });
  const approve = () => executeAgentFlowRunAction(store, id, { guard: snapshot().guard, action: "approve" });
  await executeAgentFlowCommandPipeline(store, id, workflow);
  expect((await approve()).snapshot.waiting?.stepId).toBe("outside");
  expect((await approve()).snapshot.waiting?.stepId).toBe("b");
  expect((await approve()).status).toBe("completed");
  expect(store.latestStepRecoveryState(id, "repeat")?.status).not.toBe("running");
  expect(store.listSteps(id).filter(row => row.stepId === "a")).toHaveLength(1);
});

test("reviewer attempt limits pause at the parent group and record the exhausted member", async () => {
  const workflow = group(5);
  const started = Promise.withResolvers<void>();
  let count = 0;
  const providers = createAgentFlowSessionProviderRegistry().register("fixture", async request => {
    if (++count <= 2) {
      if (count === 2) started.resolve();
      await new Promise<void>(resolve => request.signal.addEventListener("abort", () => resolve(), { once: true }));
    }
    return { outputs: { [request.outputs[0]!]: JSON.stringify({ status: "approved", findings: [] }) } };
  });
  const running = executeAgentFlowCommandPipeline(store, id, workflow, undefined, providers);
  await started.promise;
  await executeAgentFlowRunAction(store, id, { guard: snapshot().guard, action: "pause" });
  await running;
  const result = await executeAgentFlowRunAction(store, id, { guard: snapshot().guard, action: "resume" },
    { sessionProviders: providers });
  expect(result.status).toBe("paused");
  expect(store.getRun(id)?.currentStepId).toBe("reviews");
  expect(count).toBe(2);
  expect(store.listFailures(id)).toContainEqual(expect.objectContaining({ stepId: "database", classification: "step_attempt_limit" }));
  expect(store.listEvents(id)).toContainEqual(expect.objectContaining({ stepId: "database", type: "recovery.limit_reached" }));
  expect(store.getArtifact(id, "logic.json")).toBeNull();
  expect(store.getArtifact(id, "database.json")).toBeNull();
});

for (const type of ["parallel", "loop"]) test("simulation applies the success route for a " + type, () => {
  const command = { id: "command", type: "command", command: "true" };
  const step = type === "loop" ? { id: "container", type, body: [command], max_iterations: 1, then: "pause" }
    : { id: "container", type, steps: [command], strategy: "fail_fast", goto: "pause" };
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([step, { ...done, status: "failed" }])));
  const result = simulateAgentFlowWorkflow(workflow, { steps: { container: { iterations: 1 }, command: { exit_code: 0 } } });
  expect(result.status).toBe("paused");
  expect(result.visitedSteps.map(step => step.id)).not.toContain("done");
});

test("a reviewer guard stops the whole group before calls and resumes at its parent", async () => {
  const workflow = reviewCycle("cancel");
  workflow.style = "recovery_pipeline";
  workflow.inputs = { stop: { type: "boolean" } };
  workflow.steps = [workflow.steps[0]!];
  Object.assign((workflow.steps[0]!.steps as object[])[1]!, { short_circuit_if: ["inputs.stop == true"] });
  expect(validateAgentFlowWorkflow(workflow)).toEqual({ valid: true, errors: [] });
  createAgentFlowLifecycleRun(store, { id, workflow, inputs: { stop: true } });
  store.writeArtifact({ id: "patch", runId: id, path: "patch.md", kind: "fixture", contentType: "text/plain", content: "diff" });
  let calls = 0;
  const providers = createAgentFlowSessionProviderRegistry().register("fixture", request => {
    calls++;
    return { outputs: { [request.outputs[0]!]: JSON.stringify({ status: "approved", findings: [] }) } };
  });
  const result = await executeAgentFlowCommandPipeline(store, id, workflow, undefined, providers);
  expect(calls).toBe(0);
  expect(result.status).toBe("paused");
  expect(store.getRun(id)?.currentStepId).toBe("reviews");
  expect(store.listFailures(id)[0]).toMatchObject({ stepId: "right", classification: "recovery_short_circuit" });
  await executeAgentFlowRunAction(store, id, { action: "resume", guard: snapshot().guard }, { sessionProviders: providers });
  expect(calls).toBe(0);
  expect(store.getRun(id)?.currentStepId).toBe("reviews");
});

test("resuming a pause route checks repeated targets before another command", async () => {
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "entry", type: "command", command: "true", then: "after" },
    { id: "before", type: "command", command: "true", then: "pause" },
    { id: "after", type: "command", command: "echo ran >> trace", then: "before" }
  ], { style: "recovery_pipeline", limits: { max_recovery_cycles: 1 } })));
  createAgentFlowLifecycleRun(store, { id, workflow });
  expect((await executeAgentFlowCommandPipeline(store, id, workflow)).status).toBe("paused");
  await executeAgentFlowRunAction(store, id, { action: "resume", guard: snapshot().guard });
  expect(store.getRun(id)?.status).toBe("paused");
  expect(store.listFailures(id)).toHaveLength(0);
  await executeAgentFlowRunAction(store, id, { action: "resume", guard: snapshot().guard });
  expect(fs.readFileSync(file("trace"), "utf8")).toBe("ran\nran\n");
  expect(store.listFailures(id)[0]?.message).toContain("max_recovery_cycles");
});

for (const viaContinue of [true, false]) test("revisiting a single-pass loop enforces the inner review budget, continue=" + viaContinue, async () => {
  const workflow = reviewCycle("cancel");
  const body = [workflow.steps[0]!];
  if (viaContinue) body.push({ id: "advance", type: "result", status: "continue" });
  workflow.steps = [{ id: "rounds", type: "loop", max_iterations: 1, body },
    { ...workflow.steps[1]!, on_approve: "rounds" }];
  workflow.limits = { max_recovery_cycles: 4 };
  Object.assign(workflow.collaboration!, { on_disagreement: { strategy: "fail" } });
  expect(validateAgentFlowWorkflow(workflow)).toEqual({ valid: true, errors: [] });
  createAgentFlowLifecycleRun(store, { id, workflow });
  store.writeArtifact({ id: "patch", runId: id, path: "patch.md", kind: "fixture", contentType: "text/plain", content: "diff" });
  let calls = 0;
  const approved = { status: "approved", findings: [] };
  const providers = createAgentFlowSessionProviderRegistry().register("fixture", request => {
    calls++;
    return { outputs: { [request.outputs[0]!]: JSON.stringify(approved) } };
  });
  await executeAgentFlowCommandPipeline(store, id, workflow, undefined, providers);
  const result = await executeAgentFlowRunAction(store, id, { action: "approve", guard: snapshot().guard }, { sessionProviders: providers });
  expect(calls).toBe(2);
  expect(result.status).toBe("failed");
  expect(store.listFailures(id)[0]?.classification).toBe("collaboration_disagreement");
  const simulation = simulateAgentFlowWorkflow(workflow, { artifacts: { "patch.md": "diff" }, steps: {
    gate: { input: "approve" }, rounds: { iterations: 1 },
    left: { outputs: { "left.json": approved } }, right: { outputs: { "right.json": approved } } } });
  expect(simulation.status).toBe("failed");
  expect(simulation.visitedSteps.filter(step => step.id === "left")).toHaveLength(1);
});

for (const scenario of ["resume", "missing", "override"]) test("isolated model preflight and options for " + scenario, async () => {
  write(".agent-flow.yml", { version: 1, providers: { writer: { target: "model", kind: "frontier" } }, integrations: { writer: "wrapper" } });
  write("installer.yml", { version: 1,
    targets: { model: { driver: "codex-cli", kind: "frontier", model: "base", profile: "local", enabled: true } },
    integration_targets: { wrapper: { driver: "isolated", program: file("wrapper") } } });
  if (scenario !== "missing") fs.writeFileSync(file("wrapper"), "#!/bin/sh\ncat > " + file("trace") + "\necho '{\"outputs\":{\"plan.md\":\"ready\"}}'\n", { mode: 0o700 });
  fs.writeFileSync(file("prompt.md"), "Write a plan.");
  write("flow.yml", definition([gate("start"), { id: "draft", type: "session_request", session: "author",
    codex: { model: "chosen", reasoning_effort: "high" }, prompt: "prompt.md", inputs: [], outputs: ["plan.md"], context: { task: "sample" } }],
    { limits: { max_frontier_calls: 2 }, sessions: { author: { provider: "writer", resume: scenario === "resume" } } }));
  const configPath = file("installer.yml");
  const result = await cli("run", "flow.yml", "--id", id, "--config", configPath, "--live");
  if (scenario !== "override") {
    expect(result.output).toContain("isolated");
    expect(store.getRun(id)).toBeNull();
    return;
  }
  expect(result.code, result.output).toBe(3);
  const approve = () => executeAgentFlowRunAction(store, id, { action: "approve", guard: snapshot().guard }, { config: { configPath } });
  fs.chmodSync(file("wrapper"), 0o600);
  await expect(approve()).rejects.toThrow("isolated");
  expect(snapshot().waiting?.stepId).toBe("start");
  fs.chmodSync(file("wrapper"), 0o700);
  expect((await approve()).status).toBe("completed");
  expect(JSON.parse(fs.readFileSync(file("trace"), "utf8"))).toMatchObject({ model: "chosen", profile: "local", reasoningEffort: "high" });
});

test("async child approvals acknowledge the parent receipt while the child runs", async () => {
  const parse = (steps: unknown[], name: string) => parseAgentFlowWorkflowOrThrow(JSON.stringify(definition(steps, { name })));
  const child = parse([gate("a"), { id: "slow", type: "command", command: "sleep 0.4" },
    { id: "save", type: "input_request", question: "Text?", save_as: "x.md" }], "child");
  const parent = parse([{ id: "call", type: "workflow", workflow: "child", inputs: {}, outputs: ["x.md"] }], "parent");
  const workflows = createAgentFlowWorkflowRegistry().register(parent.name, parent).register(child.name, child);
  createAgentFlowLifecycleRun(store, { id, workflow: parent });
  await executeAgentFlowCommandPipeline(store, id, parent, undefined, undefined, undefined, undefined, workflows);
  const server = await startAgentFlowRunInspectionApi({ cwd, port: 0, actionRuntime: { workflows } });
  let shutdown: Promise<void> | undefined;
  try {
    const response = await fetch(server.url + "/api/run/actions", { method: "POST",
      headers: { "x-agent-flow-token": server.token, "x-agent-flow-run-id": id, "content-type": "application/json", prefer: "respond-async" },
      body: JSON.stringify({ action: "approve", guard: snapshot().guard }) });
    expect(response.status).toBe(202);
    const { receiptId } = await response.json();
    expect(store.receipt(id, receiptId)?.status).toBe("running");
    shutdown = server.close();
    await shutdown;
    expect(store.receipt(id, receiptId)?.status).toBe("completed");
    expect(store.getRun(snapshot().waiting!.childRunId!)?.currentStepId).toBe("save");
  } finally {
    await (shutdown ?? server.close());
  }
});

for (const remaining of [1, 2]) test("queued reviewers recheck budget guards, remaining=" + remaining, async () => {
  const workflow = reviewCycle("cancel");
  workflow.style = "recovery_pipeline";
  workflow.limits = { max_model_calls: 2 };
  workflow.steps = [workflow.steps[0]!];
  workflow.steps[0]!.max_concurrency = 1;
  Object.assign((workflow.steps[0]!.steps as object[])[1]!, { short_circuit_if: ["budget.model_calls_remaining == " + remaining] });
  const approved = { status: "approved", findings: [] };
  const sim = simulateAgentFlowWorkflow(workflow, { artifacts: { "patch.md": "diff" }, steps: {
    left: { outputs: { "left.json": approved } }, right: { outputs: { "right.json": approved } }
  } });
  expect(sim.status).toBe("paused");
  expect(sim.visitedSteps.some(step => step.id === "left")).toBe(remaining === 1);
  expect(sim.availableArtifacts).not.toContain("left.json");
  expect(validateAgentFlowWorkflow(workflow)).toEqual({ valid: true, errors: [] });
  createAgentFlowLifecycleRun(store, { id, workflow });
  store.writeArtifact({ id: "patch", runId: id, path: "patch.md", kind: "fixture", contentType: "text/plain", content: "diff" });
  const calls: string[] = [];
  const providers = createAgentFlowSessionProviderRegistry().register("fixture", request => {
    calls.push(request.sessionId);
    return { outputs: { [request.outputs[0]!]: JSON.stringify({ status: "approved", findings: [] }) } };
  });
  const result = await executeAgentFlowCommandPipeline(store, id, workflow, undefined, providers);
  expect(calls).toEqual(remaining === 1 ? ["left"] : []);
  expect(result.status).toBe("paused");
  expect(store.getRun(id)?.currentStepId).toBe("reviews");
  expect(store.consumedAttempts(id).right).toBeUndefined();
  expect(store.getArtifact(id, "left.json")).toBeNull();
  expect(store.listFailures(id)[0]).toMatchObject({ stepId: "right", classification: "recovery_short_circuit" });
});

test("implicit cancellation cannot route to an independent parallel member", () => {
  const workflow = reviewCycle("cancel");
  const group = workflow.steps[0]!;
  Object.assign((group.steps as object[])[0]!, { id: "cancel" });
  workflow.steps = [gate("start"), group];
  expect(validateAgentFlowWorkflow(workflow).errors.map(issue => issue.code)).toContain("workflow.parallel.branch.route");
  expect(simulateAgentFlowWorkflow(workflow, {}).executionBlockers?.[0]).toContain("member cancel");
});

test("guard decisions leave the first actual attempt available after correction", async () => {
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "work", type: "command", command: "echo ok >> trace", short_circuit_if: ["risk.high == true"] }, done
  ], { style: "recovery_pipeline", limits: { max_step_attempts: { work: 1 } } })));
  createAgentFlowLifecycleRun(store, { id, workflow });
  const risk = (high: boolean) => store.writeArtifact({ id: "risk", runId: id, path: "risk.json",
    kind: "fixture", contentType: "application/json", content: JSON.stringify({ high }), overwrite: true });
  risk(true);
  const resume = () => executeAgentFlowRunAction(store, id, { action: "resume", guard: snapshot().guard });
  expect((await executeAgentFlowCommandPipeline(store, id, workflow)).status).toBe("paused");
  expect((await resume()).status).toBe("paused");
  risk(false);
  expect((await resume()).status).toBe("completed");
  expect(fs.readFileSync(file("trace"), "utf8")).toBe("ok\n");
  expect(store.latestStepRecoveryState(id, "work")?.attempt).toBe(1);
});

for (const entryRequiresProvider of [false, true]) test("only reachable providers affect host resume, entry=" + entryRequiresProvider, async () => {
  const basic = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([gate("wait"), done])));
  const model = reviewCycle("cancel");
  model.name = "requires-provider";
  model.steps = [gate("wait"), model.steps[0]!];
  const workflow = entryRequiresProvider ? model : basic;
  const other = entryRequiresProvider ? basic : model;
  const workflows = createAgentFlowWorkflowRegistry().register(other.name, other);
  createAgentFlowLifecycleRun(store, { id, workflow });
  const initial = createAgentFlowSessionProviderRegistry().register("fixture", () => ({ outputs: {} }));
  await executeAgentFlowCommandPipeline(store, id, workflow, undefined, initial);
  const runtime = { workflows, sessionProviders: createAgentFlowSessionProviderRegistry() };
  const approve = () => executeAgentFlowRunAction(store, id, { action: "approve", guard: snapshot().guard }, runtime);
  if (entryRequiresProvider) {
    await expect(approve()).rejects.toThrow("Missing provider fixture");
    expect(snapshot().waiting?.stepId).toBe("wait");
  } else expect((await approve()).status).toBe("completed");
});

for (const scenario of ["doctor", "encoding"]) test("isolated wrapper checks effective " + scenario, async () => {
  const program = file("wrapper");
  write(".agent-flow.yml", { version: 1, providers: { writer: { target: "model", kind: "frontier" } }, integrations: { writer: "wrapper" } });
  write("installer.yml", { version: 1, targets: { model: { driver: "codex-cli", kind: "frontier", model: "base", enabled: true } },
    integration_targets: { wrapper: { driver: "isolated", program } } });
  fs.writeFileSync(program, "#!/bin/sh\ncat > " + file("trace") + "\necho '{\"outputs\":{\"plan.md\":\"ready\"}}'\n", { mode: 0o700 });
  const configPath = file("installer.yml");
  if (scenario === "doctor") {
    const doctor = () => cli("providers", "doctor", "--config", configPath);
    const available = await doctor();
    expect(available.code, available.output).toBe(0);
    expect(available.output).toContain("isolated");
    fs.chmodSync(program, 0o600);
    expect((await doctor()).code).toBe(2);
    return;
  }
  fs.writeFileSync(file("prompt.md"), "Write a plan.");
  write("flow.yml", definition([gate("start"), { id: "draft", type: "session_request", session: "author",
    prompt: "prompt.md", inputs: ["raw.bin"], outputs: ["plan.md"] }], { policies: { sensitive_inputs: "allow" },
    limits: { max_frontier_calls: 2 }, sessions: { author: { provider: "writer" } } }));
  const start = await cli("run", "flow.yml", "--id", id, "--config", configPath);
  expect(start.code, start.output).toBe(3);
  store.writeArtifact({ id: "raw", runId: id, path: "raw.bin", kind: "fixture",
    contentType: "application/octet-stream", content: Buffer.from([0xff, 0xfe]) });
  const result = await executeAgentFlowRunAction(store, id, { action: "approve", guard: snapshot().guard }, { config: { configPath } });
  expect(fs.existsSync(file("trace"))).toBe(false);
  expect(result.status).not.toBe("completed");
  expect(store.listFailures(id)[0]?.message).toContain("UTF-8");
  expect(store.getBudget(id, "model:model_calls")?.used ?? 0).toBe(0);
});

test("a paused loop exit retries the route without replaying the body", async () => {
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([gate("once"),
    { id: "repeat", type: "loop", max_iterations: 1, then: "once",
      body: [{ id: "effect", type: "command", command: "echo ran >> trace" }] }
  ], { style: "recovery_pipeline", limits: { max_step_attempts: { once: 1 }, max_recovery_cycles: 2 } })));
  expect(validateAgentFlowWorkflow(workflow)).toEqual({ valid: true, errors: [] });
  createAgentFlowLifecycleRun(store, { id, workflow });
  await executeAgentFlowCommandPipeline(store, id, workflow);
  for (const action of ["approve", "resume", "resume"] as const) {
    const result = await executeAgentFlowRunAction(store, id, { action, guard: snapshot().guard });
    expect(result.status).toBe("paused");
    expect(store.getRun(id)?.currentStepId).toBe("repeat");
    expect(fs.readFileSync(file("trace"), "utf8")).toBe("ran\n");
    expect(store.latestStepRecoveryState(id, "repeat")?.attempt).toBe(1);
  }
});

for (const policy of ["continue", "ignore"]) test("allowed failure reaches its sibling even with a step named " + policy, () => {
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "before", type: "command", command: "exit 1", then: "complete", on_failure: { then: policy, allowed: true } },
    { id: "split", type: "parallel", strategy: "fail_fast", steps: [{ id: "worker", type: "command", command: "true" }] },
    { ...done, id: policy }
  ])));
  expect(validateAgentFlowWorkflow(workflow)).toEqual({ valid: true, errors: [] });
  expect(simulateAgentFlowWorkflow(workflow, {}).executionBlockers?.[0]).toContain("split");
});

for (const overwrite of [true, false]) test("simulation refuses unrelated receipts with overwrite=" + overwrite, () => {
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "approve", type: "approval", reviewer: "human", artifacts: ["message.md"], on_approve: "send" },
    { id: "send", type: "external_action", integration: "post", artifacts: ["message.md"], approval: "approve", output: "sent.json", overwrite },
    done
  ])));
  const result = simulateAgentFlowWorkflow(workflow, { artifacts: { "message.md": "hello", "sent.json": "original" },
    steps: { approve: { input: "approve" }, send: { outputs: { "sent.json": "new" } } } });
  expect(result.status).toBe("unresolved");
  expect(result.unresolvedBranches[0]?.reason).toContain("sent.json");
  expect(result.visitedSteps.map(step => step.id)).not.toContain("done");
});

for (const watched of [false, true])
for (const issue of ["missing", "modified"]) test("stale approval survives " + issue + " replacement evidence, watched=" + watched, async () => {
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "approve", type: "approval", reviewer: "human", artifacts: ["plan.md"] }
  ], watched ? { approvals: { approve: { invalidated_by: ["watched.md"] } } } : {})));
  createAgentFlowLifecycleRun(store, { id, workflow });
  if (watched) store.writeArtifact({ id: "plan", runId: id, path: "plan.md", kind: "fixture", contentType: "text/plain", content: "plan" });
  const name = watched ? "watched" : "plan";
  const write = (content: string) => store.writeArtifact({ id: name, runId: id, path: name + ".md", kind: "fixture",
    contentType: "text/plain", content, overwrite: true });
  write("original");
  await executeAgentFlowCommandPipeline(store, id, workflow);
  const original = snapshot().waiting!.approvalId;
  const backing = file(write("updated").storagePath);
  if (issue === "missing") fs.renameSync(backing, file("saved"));
  else fs.writeFileSync(backing, "unregistered");
  const refresh = () => executeAgentFlowRunAction(store, id, { action: "refresh_approval", guard: snapshot().guard });
  expect(snapshot().actions.some(item => item.action === "refresh_approval" && item.enabled)).toBe(false);
  await expect(refresh()).rejects.toMatchObject({ status: 409 });
  await expect(resumeAgentFlowCommandPipeline(store, id, workflow, { outcome: "reject", refreshEvidence: true })).rejects.toThrow();
  expect(store.getRun(id)?.status).toBe("paused");
  expect(snapshot().waiting?.approvalId).toBe(original);
  expect(store.listApprovals(id)).toHaveLength(1);
  if (issue === "missing") fs.renameSync(file("saved"), backing);
  else fs.writeFileSync(backing, "updated");
  expect((await refresh()).snapshot.waiting?.approvalId).toEndWith("attempt-2");
});

for (const via of ["cli", "inspector"]) test("approval resumes while a watched artifact is not produced yet, via=" + via, async () => {
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "approve", type: "approval", reviewer: "human", artifacts: ["plan.md"] }
  ], { approvals: { approve: { invalidated_by: ["later.md"] } } })));
  createAgentFlowLifecycleRun(store, { id, workflow });
  store.writeArtifact({ id: "plan", runId: id, path: "plan.md", kind: "fixture", contentType: "text/plain", content: "plan" });
  expect((await executeAgentFlowCommandPipeline(store, id, workflow)).status).toBe("paused");
  expect(snapshot().staleApprovals).toEqual([]);
  if (via === "cli") {
    expect((await resumeAgentFlowCommandPipeline(store, id, workflow, { outcome: "approve" })).status).toBe("completed");
  } else {
    expect(snapshot().actions.find(item => item.action === "approve")?.enabled).toBe(true);
    await executeAgentFlowRunAction(store, id, { action: "approve", guard: snapshot().guard });
    expect(store.getRun(id)?.status).toBe("completed");
  }
});

for (const branches of [false, true]) test("review cycles include condition fallthrough, branches=" + branches, async () => {
  const workflow = reviewCycle("cancel");
  const check = { if: 'artifacts.left.status == "approved"', then: branches ? "ignore" : "continue" };
  workflow.steps = [workflow.steps[0]!, { id: "route", type: "condition", ...(branches ? { branches: [check] } : check), else: "complete" },
    { id: "again", type: "command", command: "true", then: "reviews" }];
  workflow.limits = { max_recovery_cycles: 2 };
  Object.assign(workflow.collaboration!, { on_disagreement: { strategy: "fail" } });
  expect(validateAgentFlowWorkflow(workflow)).toEqual({ valid: true, errors: [] });
  createAgentFlowLifecycleRun(store, { id, workflow });
  store.writeArtifact({ id: "patch", runId: id, path: "patch.md", kind: "fixture", contentType: "text/plain", content: "diff" });
  let calls = 0;
  const providers = createAgentFlowSessionProviderRegistry().register("fixture", request => {
    calls++;
    return { outputs: { [request.outputs[0]!]: JSON.stringify({ status: "approved", findings: [] }) } };
  });
  const result = await executeAgentFlowCommandPipeline(store, id, workflow, undefined, providers);
  expect(calls).toBe(2);
  expect(result.status).toBe("failed");
});

test("repeated arbiter episodes stop at the recovery budget", async () => {
  const workflow = reviewCycle("cancel");
  workflow.steps = [workflow.steps[0]!, { id: "route", type: "condition", if: 'artifacts.left.status == "changes_requested"', then: "reviews", else: "complete" }];
  workflow.limits = { max_recovery_cycles: 1, max_model_calls: 6 };
  Object.assign(workflow.sessions!, { arbiter: { ...reviewer, role: "arbiter" } });
  Object.assign(workflow.collaboration!, { on_disagreement: { strategy: "arbiter", arbiter: "arbiter", max_rounds: 1 } });
  expect(validateAgentFlowWorkflow(workflow)).toEqual({ valid: true, errors: [] });
  createAgentFlowLifecycleRun(store, { id, workflow });
  store.writeArtifact({ id: "patch", runId: id, path: "patch.md", kind: "fixture", contentType: "text/plain", content: "diff" });
  let episodes = 0;
  const resolvingProviders: Array<string | null> = [];
  const review = { status: "changes_requested", findings: [{ summary: "Try again." }] };
  const providers = createAgentFlowSessionProviderRegistry().register("fixture", request => {
    if (request.kind === "disagreement") {
      episodes++;
      resolvingProviders.push(buildAgentFlowRunInspectionOverview(store, id).provider);
    }
    return { outputs: { [request.outputs[0]!]: JSON.stringify(request.kind === "disagreement"
      ? { status: "resolved", decision: "changes_requested", rationale: "Please revise." } : review) } };
  });
  const result = await executeAgentFlowCommandPipeline(store, id, workflow, undefined, providers);
  expect(episodes).toBe(2);
  expect(resolvingProviders).toEqual(["fixture", "fixture"]);
  expect(result.message).toContain("max_recovery_cycles");
  const sim = simulateAgentFlowWorkflow(workflow, { artifacts: { "patch.md": "diff" }, steps: {
    left: { outputs: { "left.json": review } }, right: { outputs: { "right.json": review } },
    reviews: { disagreement: "changes_requested" } } });
  expect(sim.visitedSteps.filter(step => step.type === "disagreement")).toHaveLength(2);
});

test("live HTTP providers require credentials before gates and after an inspector restart", async () => {
  const configPath = file("installer.yml");
  write(".agent-flow.yml", { version: 1, providers: { writer: { target: "model", kind: "frontier" } } });
  write("installer.yml", { version: 1, targets: {
    model: { driver: "openai-responses", kind: "frontier", model: "remote", api_key_env: "AF_EXAMPLE_MODEL", enabled: true }
  } });
  fs.writeFileSync(file("prompt.md"), "Draft");
  const flow = (resume = false, edit = false) => write("flow.yml", definition([gate("start"), gate("confirm"),
    { id: "draft", type: "session_request", session: "writer", prompt: "prompt.md", context: { task: "sample" }, inputs: [], outputs: ["plan.md"] }
  ], { sessions: { writer: { provider: "writer", resume, authority: { can_modify_files: edit }, ...(edit ? { file_scope: { include: ["src/**"] } } : {}) } }, limits: { max_frontier_calls: 2 } }));
  let output = "";
  const start = (env: Record<string, string>) => {
    output = "";
    const out = { write(message: string) { output += message; return true; } };
    return runCli(["run", "flow.yml", "--id", id, "--config", configPath, "--live"], { stdout: out, stderr: out }, { cwd, env });
  };
  flow();
  expect(await start({})).toBe(1);
  expect(output).toContain("AF_EXAMPLE_MODEL");
  const env = { AF_EXAMPLE_MODEL: "fixture-only" };
  flow(true);
  expect(await start(env)).toBe(1);
  expect(output).toContain("cannot resume");
  flow(false, true);
  expect(await start(env), output).toBe(1);
  expect(output).toContain("modify files");
  expect(store.getRun(id)).toBeNull();
  flow();
  expect(await start(env)).toBe(3);
  const approve = (env: Record<string, string>) => executeAgentFlowRunAction(store, id, { action: "approve", guard: snapshot().guard },
    { config: { configPath, env } });
  await expect(approve({})).rejects.toThrow("AF_EXAMPLE_MODEL");
  expect(snapshot().waiting?.stepId).toBe("start");
  expect((await approve(env)).snapshot.waiting?.stepId).toBe("confirm");
});

test("CLI fixture outcomes advance across plain resume", async () => {
  write("flow.yml", definition([{ id: "draft", type: "session_request", session: "author", prompt: "prompt.md",
    inputs: ["notes.md"], outputs: ["plan.md"], on_failure: { then: "pause" } }, done], { sessions: { author } }));
  fs.writeFileSync(file("prompt.md"), "Draft.");
  write("fixture.json", { artifacts: { "notes.md": "notes" },
    steps: { draft: { outcome: ["failed", "succeeded"], outputs: { "plan.md": "ready" } } } });
  const start = await cli("run", "flow.yml", "--id", id, "--fixture", "fixture.json");
  expect(start.code, start.output).toBe(3);
  const resumed = await cli("resume", id);
  expect(resumed.code, resumed.output).toBe(0);
  expect(store.readArtifact(id, "plan.md").content.toString()).toContain("ready");
});

for (const interrupted of [false, true])
test("unresolved recovery pauses retry the failed command after manual repair, interrupted=" + interrupted, async () => {
  fs.writeFileSync(file("prompt.md"), "Try repair.");
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([{
    id: "check", type: "command", command: "test -f fixed", on_failure: {
      route_to: { session: "fixer", prompt: "prompt.md" },
      on_remediated: { then: "complete" }, on_unresolved: { then: "pause" } }
  }, done], { style: "recovery_pipeline", limits: { max_recovery_cycles: 1 }, sessions: { fixer: { provider: "fixture" } } })));
  createAgentFlowLifecycleRun(store, { id, workflow });
  const providers = createAgentFlowSessionProviderRegistry().register("fixture", () => ({ outputs: {}, metadata: { recovery_status: "unresolved" } }));
  const result = await executeAgentFlowCommandPipeline(store, id, workflow, undefined, providers);
  expect(result.status).toBe("paused");
  expect(snapshot().actions.find(item => item.action === "resume")?.enabled).toBe(true);
  fs.writeFileSync(file("fixed"), "yes");
  if (interrupted) {
    store.acquireRunLock(id, "run", { ttlMs: 60_000 });
    store.transitionRunWithEvent(id, { status: "pending", allowedFrom: ["paused"], event: { type: "run.resume" } });
    store.close();
    store = await openAgentFlowRunState({ cwd });
    expect((await executeAgentFlowCommandPipeline(store, id, workflow, undefined, providers)).status).toBe("completed");
  } else {
    const next = await executeAgentFlowRunAction(store, id, { guard: snapshot().guard, action: "resume" }, { sessionProviders: providers });
    expect(next.status).toBe("completed");
  }
  expect(store.latestStepRecoveryState(id, "check")).toMatchObject({ status: "completed", attempt: 2 });
});

for (const type of [undefined, "review", " review "]) test("simulation tracks pending handoffs for " + JSON.stringify(type), () => {
  const consume = type !== undefined;
  const handoff = { id: "pass", type: "handoff", from: "author", to: " reader ", artifacts: ["audit.json"] };
  const read = { id: "read", type, reviewer: "reader", subject: "author", artifacts: ["plan.md"], outputs: ["review.json"] };
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    handoff, ...(consume ? [read] : []), { ...handoff, id: "next", to: "reader" }, done
  ], { style: "collaborative", collaboration: { enabled: true }, sessions: { author, reader: reviewer } })));
  expect(validateAgentFlowWorkflow(workflow)).toEqual({ valid: true, errors: [] });
  const result = simulateAgentFlowWorkflow(workflow, { artifacts: { "audit.json": "{}", "plan.md": "plan" },
    steps: consume ? { read: { outputs: { "review.json": { status: "approved", findings: [] } } } } : {} });
  expect(result.status).toBe(consume ? "completed" : "failed");
});

test("padded review members cannot disable review cycle validation", () => {
  const workflow = reviewCycle("revise");
  workflow.collaboration = { enabled: true };
  for (const m of workflow.steps[0]!.steps as Array<{ id: string }>) m.id = " " + m.id + " ";
  expect(validateAgentFlowWorkflow(workflow).errors.map(e => e.code)).toContain("workflow.collaboration.review_cycles.unbounded");
});

test("a parallel provider error honors a group pause and publishes only the successful retry", async () => {
  const workflow = reviewCycle("cancel");
  workflow.steps = [workflow.steps[0]!, done];
  for (const then of ["pause", "fail"]) {
    workflow.steps[0]!.on_failure = { then };
    const sim = simulateAgentFlowWorkflow(workflow, { artifacts: { "patch.md": "diff" }, steps: {
      left: { outputs: { "left.json": { status: "approved", findings: [] } } }, right: { outcome: "failed" }
    } });
    expect(sim.status).toBe(then === "pause" ? "paused" : "failed");
    expect(sim.artifactValues["left.json"]).toBeUndefined();
  }
  workflow.steps[0]!.on_failure = { then: "pause", retry: 1 };
  expect(validateAgentFlowWorkflow(workflow).errors.map(e => e.code)).toContain("workflow.parallel.failure.unsupported");
  workflow.steps[0]!.on_failure = { then: "pause" };
  expect(validateAgentFlowWorkflow(workflow)).toEqual({ valid: true, errors: [] });
  createAgentFlowLifecycleRun(store, { id, workflow });
  store.writeArtifact({ id: "patch", runId: id, path: "patch.md", kind: "fixture", contentType: "text/plain", content: "diff" });
  let fail = true;
  const providers = createAgentFlowSessionProviderRegistry().register("fixture", request => {
    if (request.sessionId === "right" && fail) throw new Error("Temporarily offline.");
    return { outputs: { [request.outputs[0]!]: JSON.stringify({ status: "approved", findings: [] }) } };
  });
  expect((await executeAgentFlowCommandPipeline(store, id, workflow, undefined, providers)).status).toBe("paused");
  expect(store.getArtifact(id, "left.json")).toBeNull();
  expect(store.getArtifact(id, "right.json")).toBeNull();
  fail = false;
  expect((await executeAgentFlowRunAction(store, id, { action: "resume", guard: snapshot().guard },
    { sessionProviders: providers })).status).toBe("completed");
  expect(store.getArtifact(id, "right.json")).not.toBeNull();
});

for (const stage of ["base", "apply", "verify", "untracked", "oversized", "encoding", "large_diff", "unsafe_success", "unsafe_failure", "pause", "abandoned", "busy"]) test("workspace check settles the receipt at " + stage, async () => {
  const { execFileSync } = await import("node:child_process");
  const git = (...args: string[]) => execFileSync("git", args, { cwd, encoding: "utf8" }).trim();
  git("init", "-q");
  const original = stage === "large_diff" ? "old\ncontext\n" + "x".repeat(2_097_152) + "\n" : stage === "encoding" ? "old\ncontext\ncafé\n" : "old\n";
  fs.writeFileSync(file("file"), original, "latin1");
  git("add", "file");
  git("-c", "user.name=test", "-c", "user.email=test@example.invalid", "commit", "-qm", "base");
  if (stage === "base") git("-c", "user.name=test", "-c", "user.email=test@example.invalid", "tag", "-a", "tagged", "-m", "base");
  const base = git("rev-parse", stage === "base" ? "refs/tags/tagged" : "HEAD");
  fs.writeFileSync(file("check"), "#!/bin/sh\ncat >/dev/null\necho '{\"passed\":false,\"diagnostic\":\"lint failed\"}'\n", { mode: 0o700 });
  if (stage === "untracked" || stage === "encoding" || stage === "busy") {
    git("config", "status.showUntrackedFiles", "no");
    fs.writeFileSync(file("check"), '#!/bin/sh\ncat >/dev/null\n' + (stage === "untracked" ? 'touch untracked\n' : '') + '\nprintf \'{"passed":true,"sha":"%s"}\\n\' "$(git rev-parse HEAD)"\n');
  }
  if (stage === "pause" || stage === "abandoned") {
    fs.writeFileSync(file("check"), `#!/usr/bin/env node
const fs = require("node:fs");
const req = JSON.parse(fs.readFileSync(0, "utf8"));
const marker = __dirname + "/checking";
if (fs.existsSync(marker)) console.log(JSON.stringify({ passed: true, sha: req.sha }));
else { fs.writeFileSync(marker, "yes"); setTimeout(() => process.exit(1), 10000); }`);
  }
  if (stage.startsWith("unsafe_")) {
    fs.writeFileSync(file("check"), `#!/usr/bin/env node
process.stdin.resume();
const sha = require("node:child_process").execSync("git rev-parse HEAD").toString().trim();
console.log(JSON.stringify({passed:${stage === "unsafe_success"},sha,diagnostic:JSON.stringify({password:"sample-value"})}));`);
  }
  if (stage === "oversized") {
    fs.writeFileSync(file("check"), '#!/usr/bin/env node\nprocess.stdin.resume(); console.log(JSON.stringify({passed:true,sha:require("node:child_process").execSync("git rev-parse HEAD").toString().trim(),log:"é".repeat(1048576)}));\n');
  }
  write("installer.yml", { version: 1, integration_targets: { verify: { driver: "workspace", program: file("check"),
    settings: { base_sha: base, message: "Test" } } } });
  write(".agent-flow.yml", { version: 1, integrations: { checks: "verify" } });
  write("flow.yml", definition([{ id: "input", type: "input_request", question: "Patch?", save_as: "change.diff" },
    { id: "gate", type: "approval", reviewer: "human", artifacts: ["change.diff"], on_approve: "check" },
    { id: "check", type: "external_action", integration: "checks", approval: "gate", artifacts: ["change.diff"], output: "checked.json" },
    done]));
  const configPath = file("installer.yml");
  const runtime = { config: { configPath } };
  const start = await cli("run", "flow.yml", "--id", id, "--config", configPath, "--live");
  expect(start.code, start.output).toBe(3);
  const answer = stage === "encoding" || stage === "large_diff" ? "--- a/file\n+++ b/file\n@@ -1,2 +1,2 @@\n-old\n+new\n context\n"
    : stage === "apply" ? "invalid patch" : "--- a/file\n+++ b/file\n@@ -1 +1 @@\n-old\n+new\n";
  await executeAgentFlowRunAction(store, id, { action: "provide_input", answer, guard: snapshot().guard }, runtime);
  try {
    const pending = executeAgentFlowRunAction(store, id, { action: "approve", guard: snapshot().guard }, runtime);
    if (stage === "busy") {
      const finish = store.finishReceipt.bind(store);
      let writes = 0;
      store.finishReceipt = (run, key, status, result) => {
        if (key.startsWith("external:") && status === "completed" && ++writes <= 3)
          throw Object.assign(new Error("database is locked"), { code: "SQLITE_BUSY" });
        finish(run, key, status, result);
      };
      expect((await pending).status).toBe("paused");
      expect(writes).toBe(3);
      expect(store.recentReceipts(id)[0]?.status).toBe("running");
    }
    if (stage === "pause" || stage === "abandoned") {
      // Simulate a lost executor after the dispatch claim and before receipt settlement.
      if (stage === "abandoned") store.settleExternalReceipt = async () => {};
      for (let n = 0; n < 200 && !fs.existsSync(file("checking")); n++) await Bun.sleep(10);
      expect(fs.existsSync(file("checking"))).toBe(true);
      await executeAgentFlowRunAction(store, id, { action: "pause", guard: snapshot().guard }, runtime);
      expect((await pending).status).toBe("paused");
      expect(store.getArtifact(id, "checked.json")).toBeNull();
      if (stage === "abandoned") {
        expect(store.recentReceipts(id)[0]?.status).toBe("running");
        store.acquireRunLock(id, "run", { ttlMs: 60_000 });
        store.close();
        store = await openAgentFlowRunState({ cwd });
        const lock = store.acquireRunLock(id, "run", { ttlMs: 60_000 });
        store.recoverInterruptedRun(lock);
        store.releaseRunLock(lock);
        expect(store.recentReceipts(id)[0]?.status).toBe("uncertain");
      }
    }
    if (stage === "pause" || stage === "abandoned" || stage === "busy") {
      const resumed = await executeAgentFlowRunAction(store, id, { action: "resume", guard: snapshot().guard }, runtime);
      expect(resumed.status).toBe("completed");
      expect(store.recentReceipts(id)).toHaveLength(1);
      expect(store.recentReceipts(id)[0]?.status).toBe("completed");
      expect(store.getArtifact(id, "checked.json")).not.toBeNull();
      return;
    }
    const result = await pending;
    expect(result.status).toBe("failed");
    const receipt = store.recentReceipts(id)[0]!;
    expect(receipt.status).toBe("failed");
    const details = JSON.parse(store.receipt(id, receipt.id)!.result!);
    if (stage.startsWith("unsafe_")) {
      expect(JSON.stringify([details, store.listEvents(id), store.listFailures(id)])).not.toContain("sample-value");
      expect(store.getArtifact(id, "checked.json")).toBeNull();
      return;
    }
    expect(details.stage).toBe(stage === "untracked" ? "verify" : stage === "large_diff" ? "oversized" : stage);
    if (stage === "base") {
      expect(details.base).toBe(base);
      expect(fs.readFileSync(path.join(details.tree, "file"), "utf8")).toBe(original);
    }
    if (stage === "oversized" || stage === "large_diff") {
      expect(details.limit).toBe(2_097_152);
      expect(details.bytes).toBeGreaterThan(2_097_152);
      expect(details.report).toBeUndefined();
    }
    expect(fs.existsSync(path.join(path.dirname(details.tree), "change.patch"))).toBe(false);
    const failure = store.listFailures(id).find(entry => entry.stepId === "check");
    expect(failure).toMatchObject({ classification: "external_action_failure", outcome: "fail", payload: { receiptId: receipt.id } });
    if (stage === "verify") expect(failure?.message).toContain("lint failed");
    if (stage === "verify") expect(details.report).toMatchObject({ passed: false, diagnostic: "lint failed" });
    expect(store.getArtifact(id, "checked.json")).toBeNull();
    expect(fs.readFileSync(file("file"), "latin1")).toBe(original);
  } finally {
    for (const entry of git("worktree", "list", "--porcelain").split("\n")) {
      if (entry.startsWith("worktree " + os.tmpdir() + "/agent-flow-") && entry.endsWith("/checkout")) {
        git("worktree", "remove", "--force", entry.slice(9));
      }
    }
  }
});

test("an undispatched preflight retains the single send attempt", async () => {
  const start = await delivery("message.md");
  expect(start.code, start.output).toBe(3);
  const runtime = { config: { configPath: file("installer.yml") } };
  await executeAgentFlowRunAction(store, id, { action: "provide_input", answer: "hello", guard: snapshot().guard }, runtime);
  fs.writeFileSync(receiptPath(), "unrelated");
  const approve = await executeAgentFlowRunAction(store, id, { action: "approve", guard: snapshot().guard }, runtime);
  expect(approve.status).toBe("paused");
  expect(store.recentReceipts(id)).toHaveLength(0);
  fs.renameSync(receiptPath(), file("saved"));
  const result = await executeAgentFlowRunAction(store, id, { action: "resume", guard: snapshot().guard }, runtime);
  expect(result.status).toBe("completed");
  expect(store.listSteps(id).filter(item => item.stepId === "send")).toHaveLength(2);
  expect(store.recentReceipts(id)).toHaveLength(1);
});

test("reordered integration keys preserve both the live pin and an approved proposal", async () => {
  fs.writeFileSync(file("post"), "#!/bin/sh\ncat >> trace; echo '{\"verified\":true,\"id\":\"one\"}'", { mode: 0o700 });
  write(".agent-flow.yml", { version: 1, integrations: { send: "adapter" } });
  const configure = (reversed: boolean) => write("installer.yml", { version: 1, integration_targets: { adapter: reversed
    ? { settings: { y: "2", x: "1" }, program: file("post"), driver: "program" }
    : { driver: "program", program: file("post"), settings: { x: "1", y: "2" } } } });
  configure(false);
  write("flow.yml", definition([{ id: "ask", type: "input_request", question: "Message?", save_as: "msg.md" },
    { id: "gate", type: "approval", reviewer: "human", artifacts: ["msg.md"], on_approve: "send" },
    { id: "send", type: "external_action", integration: "send", artifacts: ["msg.md"], approval: "gate", output: "sent.json" }]));
  const configPath = file("installer.yml");
  const start = await cli("run", "flow.yml", "--live", "--id", id, "--config", configPath);
  expect(start.code, start.output).toBe(3);
  await executeAgentFlowRunAction(store, id, { action: "provide_input", answer: "hello", guard: snapshot().guard }, { config: { configPath } });
  configure(true);
  const result = await executeAgentFlowRunAction(store, id, { action: "approve", guard: snapshot().guard }, { config: { configPath } });
  expect(result.status).toBe("completed");
  expect(store.recentReceipts(id)).toHaveLength(1);
});

function stagingWorkflow() {
  return parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "ask", type: "input_request", question: "PR?", save_as: "pr.json", then: "merge_gate" },
    { id: "stage", type: "approval", reviewer: "human", artifacts: ["pr.json"], on_approve: "merge_gate" },
    { id: "merge_gate", type: "approval", reviewer: "human", artifacts: ["pr.json"], on_approve: "merge" },
    { id: "merge", type: "external_action", integration: "merge", approval: "merge_gate", staging_consent: "stage",
      artifacts: ["pr.json"], output: "merged.json" }, done
  ])));
}

test("merge simulation enforces the declared staging approval", () => {
  const workflow = stagingWorkflow();
  const simulate = () => simulateAgentFlowWorkflow(workflow, { steps: { ask: { input: "{}" }, stage: { input: "approve" },
    merge_gate: { input: "approve" }, merge: { outputs: { "merged.json": "ok" } } } });
  expect(simulate().status).toBe("unresolved");
  expect(simulate().artifactValues["merged.json"]).toBeUndefined();
  workflow.steps[0]!.then = "stage";
  expect(simulate().status).toBe("completed");
});

for (const stale of [false, true]) test("recovery session checks handoff evidence at settlement, stale=" + stale, async () => {
  fs.writeFileSync(file("prompt.md"), "Fix.");
  const handoff = { id: "pass", type: "handoff", from: "author", to: "fixer", artifacts: ["audit.md"] };
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    handoff, { id: "check", type: "command", command: "exit 1", on_failure: {
      route_to: { session: "fixer", prompt: "prompt.md" }, on_remediated: { then: "again" }, on_unresolved: { then: "pause" } } },
    { ...handoff, id: "again" }, done
  ], { style: "recovery_pipeline", sessions: { author, fixer: { provider: "fixture" } } })));
  expect(validateAgentFlowWorkflow(workflow)).toEqual({ valid: true, errors: [] });
  createAgentFlowLifecycleRun(store, { id, workflow });
  const evidence = store.writeArtifact({ runId: id, id: "audit", path: "audit.md", content: "note", contentType: "text/plain", kind: "fixture" });
  const received: string[] = [];
  const providers = createAgentFlowSessionProviderRegistry().register("fixture", request => {
    received.push(...request.inputs.map(input => input.checksum));
    if (stale) store.writeArtifact({ runId: id, id: "audit", path: "audit.md", content: "changed",
      contentType: "text/plain", kind: "fixture", overwrite: true });
    return { outputs: {}, metadata: { recovery_status: "remediated" } };
  });
  const result = await executeAgentFlowCommandPipeline(store, id, workflow, undefined, providers);
  expect(received).toEqual([evidence.checksum!]);
  if (stale) {
    expect(result.status).not.toBe("completed");
    expect(store.getRun(id)?.context.handoffs).toMatchObject({ fixer: { evidence: [{ path: "audit.md", checksum: evidence.checksum }] } });
    expect(store.getSession(id, "fixer")?.state.recoveryStatus).toBeUndefined();
    expect(store.latestStepRecoveryState(id, "again")).toBeNull();
    return;
  }
  expect(result.status).toBe("completed");
  const sim = simulateAgentFlowWorkflow(workflow, { artifacts: { "audit.md": "note" },
    steps: { check: { outcome: "failed", recovery: "remediated" } } });
  expect(sim.status).toBe("completed");
});

for (const route of ["complete", "continue", "ignore", "gate"]) test("graph joins parallel reviewers at " + route, () => {
  const workflow = reviewCycle("cancel");
  const group = workflow.steps[0]!;
  group.then = route;
  const graph = buildAgentFlowWorkflowGraph(workflow);
  const joins = graph.edges.filter(edge => edge.kind === "join");
  expect(joins.map(edge => edge.to)).toEqual(Array(2).fill(route === "complete" ? "terminal:complete" : "gate"));
  expect(joins.every(edge => graph.nodes.some(node => node.id === edge.to))).toBe(true);
});

async function pausedChild(steps: unknown[], timed = false) {
  const parse = (steps: unknown[], name: string) => parseAgentFlowWorkflowOrThrow(JSON.stringify(definition(steps, { name })));
  const child = parse(steps.some(step => (step as { save_as?: string }).save_as === "x.md") ? steps
    : [...steps, { id: "save", type: "input_request", question: "Text?", save_as: "x.md" }], "child");
  const call = { id: "call", type: "workflow", workflow: "child", inputs: {}, outputs: ["x.md"] };
  const parent = parse(timed ? [{ id: "timer", type: "loop", max_duration_seconds: 60, max_iterations: 1, body: [call] }] : [call], "parent");
  const workflows = createAgentFlowWorkflowRegistry().register(parent.name, parent).register(child.name, child);
  createAgentFlowLifecycleRun(store, { id, workflow: parent });
  await executeAgentFlowCommandPipeline(store, id, parent, undefined, undefined, undefined, undefined, workflows);
  const childId = snapshot().waiting!.childRunId!;
  expect(store.getRun(childId)?.status).toBe("paused");
  return { workflows, childId };
}

test("a child paused without a continuation stays cancellable and cannot become pending", async () => {
  const { workflows, childId } = await pausedChild([{ ...done, status: "paused" }]);
  expect(snapshot().actions.find(item => item.action === "resume")?.enabled).toBe(false);
  await expect(executeAgentFlowRunAction(store, id, { action: "resume", guard: snapshot().guard }, { workflows })).rejects.toThrow();
  expect(store.getRun(childId)?.status).toBe("paused");
  expect(snapshot().actions.find(item => item.action === "cancel")?.enabled).toBe(true);
});

test("inspector settlement survives an exit between the final transition and HTTP response", async () => {
  const { workflows } = await pausedChild([gate("a"), gate("b")]);
  store.actionRequest = { id: "approval", action: "approve", runId: id };
  await executeAgentFlowRunAction(store, id, { action: "approve", guard: snapshot().guard }, { workflows });
  expect(store.receipt(id, "approval")?.status).toBe("completed");
  store.actionRequest = { id: "stop", action: "cancel", runId: id };
  await executeAgentFlowRunAction(store, id, { action: "cancel", guard: snapshot().guard }, { workflows });
  expect(store.receipt(id, "stop")?.status).toBe("completed");
});

test("child lease recovery retires the interrupted inspector request on its parent", async () => {
  const { childId } = await pausedChild([gate("a")]);
  store.acquireRunLock(childId, "run", { ttlMs: 60_000 });
  store.actionRequest = { id: "approval", action: "approve", runId: id };
  store.transitionRunWithEvent(childId, { status: "running", allowedFrom: ["paused"], event: { type: "run.resume" } });
  expect(store.receipt(id, "approval")?.status).toBe("running");
  store.close();
  store = await openAgentFlowRunState({ cwd });
  store.recoverInterruptedRun(store.acquireRunLock(childId, "run", { ttlMs: 60_000 }));
  expect(store.receipt(id, "approval")?.status).toBe("uncertain");
});

test("simulation counts loop routing visits locally and step attempts cumulatively", async () => {
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "repeat", type: "loop", max_iterations: 3, body: [
      { id: "decide", type: "condition", if: "inputs.ok == true", then: "end", else: "fail" },
      { id: "end", type: "result", status: "continue" }
    ] }, done
  ], { style: "recovery_pipeline", inputs: { ok: { type: "boolean" } }, limits: { max_recovery_cycles: 1 } })));
  expect(validateAgentFlowWorkflow(workflow)).toEqual({ valid: true, errors: [] });
  const inputs = { ok: true };
  createAgentFlowLifecycleRun(store, { id, workflow, inputs });
  expect((await executeAgentFlowCommandPipeline(store, id, workflow)).status).toBe("completed");
  const simulate = () => simulateAgentFlowWorkflow(workflow, { inputs, steps: { repeat: { iterations: 3 } } });
  expect(simulate().status).toBe("completed");
  workflow.limits = { max_recovery_cycles: 1, max_step_attempts: { end: 2 } };
  expect(simulate().status).toBe("paused");
});

test("simulation requires and publishes human change reasons", () => {
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "decide", type: "approval", reviewer: "human", artifacts: ["plan.md"], output: "choice.json",
      on_approve: "complete", on_reject: "done", require_change_reason: true }, done
  ])));
  expect(validateAgentFlowWorkflow(workflow)).toEqual({ valid: true, errors: [] });
  const simulate = (reason?: string) => simulateAgentFlowWorkflow(workflow, {
    artifacts: { "plan.md": "draft" }, steps: { decide: { input: "reject", reason } }
  });
  expect(simulate().status).toBe("unresolved");
  expect(simulate("  ").availableArtifacts).not.toContain("choice.json");
  expect(simulate("  Add tests  ").artifactValues["choice.json"]).toEqual({ status: "rejected", decision: "Add tests" });
});

test("an expired loop stops a paused child before accepting another decision", async () => {
  const { childId, workflows } = await pausedChild([gate("first"), gate("second")], true);
  const frame = store.latestStepRecoveryState(id, "timer")!;
  store.upsertStep({ runId: id, stepId: "timer", attempt: frame.attempt, status: "running",
    input: { type: "loop" }, output: { iteration: 1, startedAt: Date.now() - 90_000 } });
  const direct = buildAgentFlowRunActionSnapshot(store, childId);
  await expect(executeAgentFlowRunAction(store, childId, { action: "approve", guard: direct.guard }, { workflows }))
    .rejects.toThrow(/loop.*deadline/i);
  expect(store.getRun(childId)?.status).toBe("paused");
  const result = await executeAgentFlowRunAction(store, id, { action: "approve", guard: snapshot().guard }, { workflows });
  expect(result.status).toBe("failed");
  expect(store.getRun(childId)?.status).toBe("cancelled");
  expect(store.listSteps(childId).some(step => step.stepId === "second")).toBe(false);
  expect(store.listFailures(id).some(failure => failure.classification === "loop_limit")).toBe(true);
});

test("a manual gate overrides then and enforces the parallel review budget", async () => {
  const workflow = reviewCycle("cancel");
  workflow.steps[1] = { ...gate("gate"), on_approve: "continue", then: "complete" };
  for (const member of workflow.steps[0]!.steps as object[]) Object.assign(member, { overwrite: true });
  expect(validateAgentFlowWorkflow(workflow)).toEqual({ valid: true, errors: [] });
  createAgentFlowLifecycleRun(store, { id, workflow });
  store.writeArtifact({ id: "patch", runId: id, path: "patch.md", kind: "fixture", contentType: "text/plain", content: "diff" });
  let calls = 0;
  const providers = createAgentFlowSessionProviderRegistry().register("fixture", request => {
    calls++;
    return { outputs: { [request.outputs[0]!]: JSON.stringify({ status: "approved", findings: [] }) } };
  });
  await executeAgentFlowCommandPipeline(store, id, workflow, undefined, providers);
  const result = await executeAgentFlowRunAction(store, id, { action: "approve", guard: snapshot().guard }, { sessionProviders: providers });
  expect(calls).toBe(2);
  expect(result.snapshot.waiting?.kind).toBe("disagreement");
});

test("manual gate preflight visits only reachable successors", () => {
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { ...gate("ask"), options: ["approve", "reject"], on_approve: "done" },
    { id: "split", type: "parallel", strategy: "fail_fast", steps: [{ id: "worker", type: "command", command: "true" }] }, done
  ])));
  expect(validateAgentFlowWorkflow(workflow)).toEqual({ valid: true, errors: [] });
  expect(simulateAgentFlowWorkflow(workflow, {}).executionBlockers ?? []).toEqual([]);
  workflow.steps[0]!.on_reject = "continue";
  expect(simulateAgentFlowWorkflow(workflow, {}).executionBlockers?.[0]).toContain("split");
});

test("whitespace around a parallel type cannot hide a review cycle", () => {
  const workflow = reviewCycle("revise");
  workflow.steps[0]!.type = " parallel ";
  workflow.collaboration = { enabled: true, max_review_cycles: 1 };
  expect(validateAgentFlowWorkflow(workflow).errors.map(e => e.code)).toContain("workflow.collaboration.on_disagreement.required");
});

test("live preflight resolves review subject aliases on startup and resume", async () => {
  const target = { kind: "local", driver: "openai-compatible", model: "mock", base_url: "http://127.0.0.1:11434/v1", enabled: true };
  write("config.yml", { version: 1, targets: { writer: target, reader: target } });
  write(".agent-flow.yml", { version: 1, providers: { writer: { target: "writer", kind: "local" }, reader: { target: "reader", kind: "local" } } });
  write("flow.yml", definition([gate("before"), gate("later"),
    { id: "draft", type: "input_request", question: "Text?", save_as: "draft.md" },
    { id: "review", type: "review", reviewer: "critic", subject: "author", artifacts: ["draft.md"], outputs: ["comments.json"] }
  ], { style: "collaborative", collaboration: { enabled: true },
    sessions: { author: { ...author, provider: "writer" }, critic: { ...reviewer, provider: "reader" } } }));
  const start = await cli("run", "flow.yml", "--id", id, "--live", "--config", file("config.yml"));
  expect(start.code, start.output).toBe(3);
  expect(store.getRun(id)?.context.providerBindings).toHaveProperty("writer");
  const result = await executeAgentFlowRunAction(store, id, { action: "approve", guard: snapshot().guard }, { config: { configPath: file("config.yml") } });
  expect(result.snapshot.waiting?.stepId).toBe("later");
});

test("external actions cannot route past a failed delivery", () => {
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "ask", type: "input_request", question: "Text?", save_as: "x.md" },
    { id: "gate", type: "approval", reviewer: "human", artifacts: ["x.md"], on_approve: "send" },
    { id: "send", type: "external_action", integration: "post", approval: "gate", artifacts: ["x.md"], output: "receipt.json",
      on_failure: { then: "continue", allowed: true } }, done
  ])));
  expect(validateAgentFlowWorkflow(workflow).errors.map(e => e.code)).toContain("workflow.external.on_failure");
  const result = simulateAgentFlowWorkflow(workflow, {
    steps: { ask: { input: "hello" }, gate: { input: "approve" }, send: { outcome: "failed" } }
  });
  expect(result.status).toBe("paused");
  expect(result.availableArtifacts).not.toContain("receipt.json");
  expect(result.visitedSteps.map(step => step.id)).not.toContain("done");
});

test("until conditions reject ambiguous artifact aliases before running a loop", () => {
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "repeat", type: "loop", max_iterations: 2, until: "artifacts.job_status.done == true", body: [
      { id: "first", type: "command", command: "true", outputs: ["job-status.json"] },
      { id: "second", type: "command", command: "true", outputs: ["job_status.json"] }
    ] }
  ])));
  expect(validateAgentFlowWorkflow(workflow).errors).toContainEqual(expect.objectContaining({
    code: "workflow.condition.artifact.ambiguous", path: "steps[0].until"
  }));
});

for (const staged of [false, true]) test("program-backed merges enforce staging consent, approved=" + staged, async () => {
  const workflow = stagingWorkflow();
  if (staged) {
    workflow.steps[0]!.then = "stage";
    workflow.steps[1]!.id = " stage ";
    workflow.steps[1]!.on_approve = workflow.steps[2]!.id = "merge_gate";
    workflow.steps[3]!.type = " external_action ";
    workflow.steps[3]!.approval = " merge_gate ";
    workflow.steps[3]!.staging_consent = " stage ";
  }
  write("flow.yml", workflow);
  fs.writeFileSync(file("post"), "#!/bin/sh\ncat >> trace; echo '{\"verified\":true,\"id\":\"merged\"}'\n", { mode: 0o700 });
  write(".agent-flow.yml", { version: 1, integrations: { merge: "adapter" } });
  write("installer.yml", { version: 1, integration_targets: { adapter: { driver: "program", program: file("post") } } });
  const runtime = { config: { configPath: file("installer.yml") } };
  const start = await cli("run", "flow.yml", "--id", id, "--live", "--config", file("installer.yml"));
  expect(start.code, start.output).toBe(3);
  await executeAgentFlowRunAction(store, id, { guard: snapshot().guard, action: "provide_input", answer: "{}" }, runtime);
  const approve = () => executeAgentFlowRunAction(store, id, { guard: snapshot().guard, action: "approve" }, runtime);
  if (staged) expect((await approve()).status).toBe("paused");
  const result = await approve();
  expect(fs.existsSync(file("trace"))).toBe(staged);
  expect(result.status).toBe(staged ? "completed" : "failed");
});

for (const jump of [false, true]) test("a late loop answer is discarded before artifact publication, jump=" + jump, async () => {
  const ask = { id: "ask", type: "input_request", question: "Text?", save_as: "answer.md" };
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "timer", type: "loop", max_duration_seconds: 60, max_iterations: 1, body: jump ? [
      { id: "skip", type: "command", command: "true", then: "ask" },
      { id: "inner", type: "loop", max_iterations: 1, body: [ask, { id: "late", type: "command", command: "touch late" }] }
    ] : [ask] }
  ])));
  createAgentFlowLifecycleRun(store, { id, workflow });
  await executeAgentFlowCommandPipeline(store, id, workflow);
  store.upsertStep({ runId: id, stepId: "timer", attempt: 1, status: "running",
    input: { type: "loop" }, output: { iteration: 1, startedAt: Date.now() - 90_000 } });
  const result = await executeAgentFlowRunAction(store, id, { action: "provide_input", answer: "late", guard: snapshot().guard });
  expect(result.status).toBe("failed");
  expect(store.getArtifact(id, "answer.md")).toBeNull();
  expect(fs.existsSync(file("late"))).toBe(false);
  expect(store.latestStepRecoveryState(id, "ask")?.status).toBe("cancelled");
});

test("handoff failure policies allow repair without publishing outputs", async () => {
  const handoff = { id: "pass", type: "handoff", from: "author", to: "reader", artifacts: ["audit.json"], on_failure: { then: "pause" } };
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([handoff, done],
    { sessions: { author, reader: reviewer } })));
  expect(validateAgentFlowWorkflow(workflow)).toEqual({ valid: true, errors: [] });
  createAgentFlowLifecycleRun(store, { id, workflow });
  expect((await executeAgentFlowCommandPipeline(store, id, workflow)).status).toBe("paused");
  expect(simulateAgentFlowWorkflow(workflow, {}).status).toBe("paused");
  expect(store.listFailures(id)[0]).toMatchObject({ classification: "handoff_failure", outcome: "pause" });
  store.writeArtifact({ id: "audit", runId: id, path: "audit.json", kind: "fixture", contentType: "application/json", content: "{}" });
  expect((await executeAgentFlowRunAction(store, id, { action: "resume", guard: snapshot().guard })).status).toBe("completed");
  workflow.steps[0]!.on_failure = { then: "continue", allowed: true };
  expect(validateAgentFlowWorkflow(workflow).errors.map(e => e.code)).toContain("workflow.handoff.failure.unsupported");
});

for (const field of ["output", "outputs"]) test("handoffs cannot create a fixture " + field, () => {
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "pass", type: "handoff", from: "author", to: "reader", artifacts: ["audit.json"],
      [field]: field === "output" ? "made.md" : ["made.md"] }
  ], { sessions: { author, reader: reviewer } })));
  const simulation = simulateAgentFlowWorkflow(workflow, { artifacts: { "audit.json": "{}" }, steps: { pass: { outputs: { "made.md": "fake" } } } });
  expect(simulation.availableArtifacts).not.toContain("made.md");
  expect(validateAgentFlowWorkflow(workflow).errors.map(e => e.code)).toContain("workflow.handoff.outputs");
});

test("direct child actions inherit the parent's fixture path", async () => {
  const child = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([gate("a"),
    { id: "write", type: "session_request", session: "writer", prompt: "prompt.md", inputs: [], context: { task: "write" }, outputs: ["x.md"] }
  ], { name: "child", sessions: { writer: { provider: "fixture" } } })));
  const parent = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "call", type: "workflow", workflow: "child", inputs: {}, outputs: ["x.md"] }
  ])));
  const workflows = createAgentFlowWorkflowRegistry().register(parent.name, parent).register(child.name, child);
  write("fixture.json", { steps: { write: { outputs: { "x.md": "inherited" } } } });
  fs.writeFileSync(file("prompt.md"), "Write.");
  createAgentFlowLifecycleRun(store, { id, workflow: parent, context: { cliFixturePath: file("fixture.json") } });
  await executeAgentFlowCommandPipeline(store, id, parent, undefined, undefined, undefined, undefined, workflows);
  const childId = snapshot().waiting!.childRunId!;
  const direct = buildAgentFlowRunActionSnapshot(store, childId);
  const result = await executeAgentFlowRunAction(store, childId, { action: "approve", guard: direct.guard });
  expect(result.status).toBe("completed");
  expect(store.readArtifact(id, "x.md").content.toString().trim()).toBe("inherited");
});

test("simulation blocks external actions after unrelated approval evidence changes", () => {
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "plan", type: "approval", reviewer: "human", artifacts: ["plan.md"], on_approve: "edit" },
    { id: "edit", type: "command", command: "true", overwrite: true, outputs: ["plan.md"] },
    { id: "consent", type: "approval", reviewer: "human", artifacts: ["message.md"], on_approve: "send" },
    { id: "send", type: "external_action", integration: "post", approval: "consent", artifacts: ["message.md"], output: "sent.json" },
    { id: "after", type: "input_request", question: "Text?", save_as: "answer.md" }
  ])));
  expect(validateAgentFlowWorkflow(workflow)).toEqual({ valid: true, errors: [] });
  const result = simulateAgentFlowWorkflow(workflow, { artifacts: { "plan.md": "old", "message.md": "hello" }, steps: {
    plan: { input: "approve" }, edit: { outputs: { "plan.md": "updated" } }, consent: { input: "approve" },
    send: { outputs: { "sent.json": "ok" } }
  } });
  expect(result.availableArtifacts).not.toContain("sent.json");
  expect(result.status).toBe("failed");
});

for (const strategy of ["arbiter", "owner_decides"]) test("parallel disagreement fixture IDs are unique for " + strategy, () => {
  const entries = ["a", "b"].flatMap(registryName => {
    const workflow = reviewCycle("revise");
    workflow.collaboration = { enabled: true, max_review_cycles: 1, on_disagreement: strategy === "arbiter"
      ? { strategy, arbiter: "judge", max_rounds: 1 } : { strategy } };
    workflow.sessions!.judge = { role: "arbiter", provider: "fixture" };
    for (const member of workflow.steps[0]!.steps as { id: string }[]) member.id += registryName;
    return collectSessionRequestSteps(workflow.steps).map(step => ({ workflow, registryName, step }));
  });
  expect(duplicateFixtureSessionStep(entries)).toEqual({ stepId: "reviews", workflows: ["a", "b"] });
});

test("failure fallthrough still charges the parallel review budget", async () => {
  const workflow = reviewCycle("revise");
  workflow.steps[1] = { id: "check", type: "command", command: "exit 1", then: "complete",
    on_failure: { allowed: true, then: "continue" } };
  workflow.collaboration = { enabled: true, max_review_cycles: 1, on_disagreement: { strategy: "fail" } };
  for (const member of workflow.steps[0]!.steps as object[]) Object.assign(member, { overwrite: true });
  expect(validateAgentFlowWorkflow(workflow)).toEqual({ valid: true, errors: [] });
  const approved = { status: "approved", findings: [] };
  const sim = simulateAgentFlowWorkflow(workflow, { artifacts: { "patch.md": "diff" }, steps: {
    check: { outcome: ["failed", "succeeded"] }, left: { outputs: { "left.json": approved } }, right: { outputs: { "right.json": approved } }
  } });
  expect(sim.status).toBe("failed");
  expect(sim.visitedSteps.filter(step => step.id === "left")).toHaveLength(1);
  createAgentFlowLifecycleRun(store, { id, workflow });
  store.writeArtifact({ id: "patch", runId: id, path: "patch.md", content: "diff", contentType: "text/plain", kind: "fixture" });
  let calls = 0;
  const providers = createAgentFlowSessionProviderRegistry().register("fixture", request => {
    calls++;
    return { outputs: { [request.outputs[0]!]: JSON.stringify(approved) } };
  });
  expect((await executeAgentFlowCommandPipeline(store, id, workflow, undefined, providers)).status).toBe("failed");
  expect(calls).toBe(2);
});

test("child step boundaries respect an enclosing deadline after a successful resume", async () => {
  const { childId, workflows } = await pausedChild([gate("first"),
    { id: "work", type: "command", command: "sleep 0.4" },
    { id: "late", type: "command", command: "touch late" }, gate("second")], true);
  store.upsertStep({ runId: id, stepId: "timer", attempt: 1, status: "running",
    input: { type: "loop" }, output: { iteration: 1, startedAt: Date.now() - 59_700 } });
  const result = await executeAgentFlowRunAction(store, id, { guard: snapshot().guard, action: "approve" }, { workflows });
  expect(store.latestStepRecoveryState(childId, "work")?.status).toBe("completed");
  expect(fs.existsSync(file("late"))).toBe(false);
  expect(result.status).toBe("failed");
  expect(store.listFailures(id).some(f => f.classification === "loop_limit")).toBe(true);
});

test("loops reject failure handlers that cannot run", () => {
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "loop", type: "loop", max_iterations: 1, body: [gate("a")], on_failure: { then: "pause" } }
  ])));
  expect(validateAgentFlowWorkflow(workflow).errors.map(e => e.code)).toContain("workflow.loop.on_failure.unsupported");
});

test("large delivery results stay out of step and event history", async () => {
  const proof = { id: "sent", verified: true, report: "x".repeat(65536) };
  write("proof.json", proof);
  expect((await delivery("message.md", "deny", "cat >> trace; cat proof.json")).code).toBe(3);
  const runtime = { config: { configPath: file("installer.yml") } };
  await executeAgentFlowRunAction(store, id, { guard: snapshot().guard, action: "provide_input", answer: "hello" }, runtime);
  expect((await executeAgentFlowRunAction(store, id, { guard: snapshot().guard, action: "approve" }, runtime)).status).toBe("completed");
  const receipt = store.recentReceipts(id)[0]!;
  expect(JSON.parse(store.receipt(id, receipt.id)!.result!)).toEqual(proof);
  expect(JSON.parse(store.readArtifact(id, "sent.json").content.toString())).toEqual(proof);
  for (const record of [store.latestStepRecoveryState(id, "send")!.output,
    store.listEvents(id).find(event => event.type === "step.completed" && event.stepId === "send")!.payload]) {
    expect(JSON.stringify(record).length).toBeLessThan(1024);
    expect(record).toMatchObject({ receiptId: receipt.id, artifact: "sent.json" });
  }
});

for (const field of ["focus", "role"]) test("review simulation checks sensitive " + field, () => {
  const value = "password=secret123456789";
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "review", type: "review", reviewer: "reader", subject: "author", artifacts: ["plan.md"], outputs: ["review.json"],
      ...(field === "focus" ? { focus: value } : {}) }
  ], { style: "collaborative", collaboration: { enabled: true }, policies: { sensitive_inputs: "deny" },
    sessions: { author, reader: { ...reviewer, ...(field === "role" ? { role: value } : {}) } } })));
  const result = simulateAgentFlowWorkflow(workflow, { artifacts: { "plan.md": "draft" },
    steps: { review: { outputs: { "review.json": { status: "approved", findings: [] } } } } });
  expect(result.status).not.toBe("completed");
  expect(result.availableArtifacts).not.toContain("review.json");
});

test("queued reviewers cannot start beyond the loop deadline", async () => {
  const workflow = reviewCycle("cancel");
  const reviews = { ...workflow.steps[0]!, max_concurrency: 1 };
  workflow.steps = [{ id: "repeat", type: "loop", max_duration_seconds: 0.25, max_iterations: 1, body: [reviews] }, done];
  createAgentFlowLifecycleRun(store, { id, workflow });
  store.writeArtifact({ id: "patch", runId: id, path: "patch.md", kind: "fixture", contentType: "text/plain", content: "diff" });
  let calls = 0;
  const providers = createAgentFlowSessionProviderRegistry().register("fixture", async request => {
    calls++;
    await Bun.sleep(300);
    return { outputs: { [request.outputs[0]!]: JSON.stringify({ status: "approved", findings: [] }) } };
  });
  const result = await executeAgentFlowCommandPipeline(store, id, workflow, undefined, providers);
  expect(calls).toBe(1);
  expect(store.getArtifact(id, "left.json")).toBeNull();
  expect(result).toMatchObject({ status: "failed", timedOut: true });
});

test("late explicit completion cannot promote child outputs", async () => {
  const { childId, workflows } = await pausedChild([
    { id: "ask", type: "input_request", question: "Text?", save_as: "x.md" },
    { id: "slow", type: "command", command: "sleep 0.4", then: "complete" }
  ], true);
  store.upsertStep({ runId: id, stepId: "timer", attempt: 1, status: "running",
    input: { type: "loop" }, output: { iteration: 1, startedAt: Date.now() - 59_700 } });
  const result = await executeAgentFlowRunAction(store, id, { guard: snapshot().guard, action: "provide_input", answer: "draft" }, { workflows });
  expect(store.getArtifact(id, "x.md")).toBeNull();
  expect(store.getRun(childId)?.status).toBe("failed");
  expect(result.status).toBe("failed");
});

test("failed inspector input writes settle as failed requests", async () => {
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "ask", type: "input_request", question: "Text?", save_as: "x.md" }
  ])));
  createAgentFlowLifecycleRun(store, { id, workflow });
  await executeAgentFlowCommandPipeline(store, id, workflow);
  store.writeArtifact({ runId: id, id: "other", path: "x.md", content: "original", contentType: "text/plain", kind: "fixture" });
  store.actionRequest = { id: "input", action: "provide_input", runId: id };
  await expect(executeAgentFlowRunAction(store, id, { guard: snapshot().guard, action: "provide_input", answer: "new" })).rejects.toThrow();
  expect(store.receipt(id, "input")?.status).toBe("failed");
  expect(store.getRun(id)?.status).toBe("paused");
});

test("review handoff preflight stops all simulated workers and uses the group failure policy", () => {
  const workflow = reviewCycle("cancel");
  const reviews = { ...workflow.steps[0]!, on_failure: { then: "pause" } };
  workflow.steps = [{ id: "pass", type: "handoff", from: "author", to: "right", artifacts: ["other.md"] }, reviews, done];
  expect(validateAgentFlowWorkflow(workflow)).toEqual({ valid: true, errors: [] });
  const result = simulateAgentFlowWorkflow(workflow, { artifacts: { "patch.md": "patch", "other.md": "handoff" },
    steps: { left: { outputs: { "left.json": { status: "approved", findings: [] } } } } });
  expect(result.status).toBe("paused");
  expect(result.visitedSteps.map(step => step.id)).toEqual(["pass", "reviews"]);
  expect(result.availableArtifacts).not.toContain("left.json");
});

for (const recovery of [false, true]) test("no retry or recovery after loop expiry, recovery=" + recovery, async () => {
  fs.writeFileSync(file("prompt.md"), "Repair");
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "repeat", type: "loop", max_duration_seconds: 0.2, max_iterations: 1, body: [
      { id: "work", type: "command", command: "echo ran >> trace; sleep 0.25; exit 1",
        on_failure: recovery ? { route_to: { session: "repair", prompt: "prompt.md" },
          on_remediated: { then: "complete" }, on_unresolved: { then: "fail" } } : { retry: 2, then: "fail" } }
    ] }
  ], { style: "recovery_pipeline", sessions: { repair: { provider: "fixture" } }, limits: { max_recovery_cycles: 1 } })));
  expect(validateAgentFlowWorkflow(workflow)).toEqual({ valid: true, errors: [] });
  createAgentFlowLifecycleRun(store, { id, workflow });
  let calls = 0;
  const providers = createAgentFlowSessionProviderRegistry().register("fixture", () => {
    calls++;
    return { outputs: {}, metadata: { recovery_status: "remediated" } };
  });
  const result = await executeAgentFlowCommandPipeline(store, id, workflow, undefined, providers);
  expect(fs.readFileSync(file("trace"), "utf8")).toBe("ran\n");
  expect(calls).toBe(0);
  expect(result).toMatchObject({ status: "failed", timedOut: true });
});

test("external operation keys select the latest numeric approval on timestamp ties", async () => {
  store.close();
  store = await openAgentFlowRunState({ cwd, now: () => "2026-01-01T00:00:00.000Z" });
  const workflow = stagingWorkflow();
  createAgentFlowLifecycleRun(store, { id, workflow });
  for (let attempt = 1; attempt <= 10; attempt++) {
    store.upsertApproval({ runId: id, stepId: "merge_gate", id: "approval:merge_gate:attempt-" + attempt, status: "requested" });
  }
  expect(externalOperation(store, id, workflow.steps[3]!)?.gate.id).toEndWith("attempt-10");
});

test("simulation derives every count-only loop pass even for a short fixture", () => {
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "repeat", type: "loop", max_iterations: 3, body: [{ id: "work", type: "command", command: "true" }] }, done
  ], { limits: { max_step_attempts: { work: 2 } } })));
  for (const iterations of [1, undefined, 3]) {
    expect(simulateAgentFlowWorkflow(workflow, { steps: { repeat: { iterations } } }).status).toBe("paused");
  }
});

async function interruptParent() {
  const child = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "first", type: "command", command: "echo first >> trace" },
    { id: "work", type: "command", command: "if [ ! -e busy ]; then touch busy; sleep 3; fi" },
    { id: "save", type: "input_request", question: "Text?", save_as: "x.md" }
  ], { name: "child" })));
  const call = { id: "call", type: "workflow", workflow: "child", inputs: {}, outputs: ["x.md"] };
  const parent = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "timer", type: "loop", max_duration_seconds: 60, max_iterations: 1, body: [call] }
  ], { name: "parent", limits: { max_step_attempts: { call: 1 } } })));
  const workflows = createAgentFlowWorkflowRegistry().register(parent.name, parent).register(child.name, child);
  createAgentFlowLifecycleRun(store, { id, workflow: parent });
  const pending = executeAgentFlowCommandPipeline(store, id, parent, undefined, undefined, undefined, undefined, workflows);
  for (let i = 0; i < 100 && !fs.existsSync(file("busy")); i++) await Bun.sleep(10);
  expect(fs.existsSync(file("busy"))).toBe(true);
  await executeAgentFlowRunAction(store, id, { action: "pause", guard: snapshot().guard }, { workflows });
  expect((await pending).status).toBe("paused");
  const childId = (store.latestStepRecoveryState(id, "call")!.output as { childRunId: string }).childRunId;
  expect(store.getRun(childId)?.status).toBe("paused");
  return { workflows, childId };
}

test("operator-paused parent resumes the existing child within its one attempt", async () => {
  const { workflows, childId } = await interruptParent();
  await executeAgentFlowRunAction(store, id, { action: "resume", guard: snapshot().guard }, { workflows });
  expect(store.latestStepRecoveryState(childId, "save")?.status).toBe("waiting");
  expect(snapshot().waiting?.childRunId).toBe(childId);
  expect(fs.readFileSync(file("trace"), "utf8")).toBe("first\n");
  expect((await executeAgentFlowRunAction(store, id,
    { action: "provide_input", answer: "yes", guard: snapshot().guard }, { workflows })).status).toBe("completed");
});

for (const status of ["paused", "pending"] as const)
test("interrupted parent bounds a direct child resume without a waiting record, status=" + status, async () => {
  const { workflows, childId } = await interruptParent();
  if (status === "pending") {
    store.transitionRunWithEvent(id, { status, allowedFrom: ["paused"], event: { type: "run.resume" } });
  }
  const { waiting: _waiting, ...context } = store.getRun(id)!.context;
  store.updateRun(id, { context });
  store.upsertStep({ runId: id, stepId: "timer", attempt: 1, status: "running",
    input: { type: "loop" }, output: { iteration: 1, startedAt: Date.now() - 90_000 } });
  const childSnapshot = buildAgentFlowRunActionSnapshot(store, childId);
  expect(childSnapshot.warnings.some(w => /loop.*deadline/i.test(w.message))).toBe(true);
  const guard = childSnapshot.guard;
  await expect(executeAgentFlowRunAction(store, childId, { action: "resume", guard }, { workflows })).rejects.toThrow(/loop.*deadline/i);
  expect(store.latestStepRecoveryState(childId, "save")).toBeNull();
});

for (const phase of ["resolved", "unresolved", "publishing", "finalizing", "settling"]) test("expired arbitration cannot publish or retry, " + phase, async () => {
  const workflow = reviewCycle("cancel");
  const body = [workflow.steps[0]!, { id: "route", type: "condition", if: 'artifacts.left.status == "changes_requested"', then: "reviews", else: "complete" }];
  workflow.steps = [{ id: "timer", type: "loop", max_duration_seconds: 10, max_iterations: 1, body }];
  workflow.limits = { max_recovery_cycles: 1, max_model_calls: 6 };
  Object.assign(workflow.sessions!, { arbiter: { ...reviewer, role: "arbiter" } });
  Object.assign(workflow.collaboration!, { on_disagreement: { strategy: "arbiter", arbiter: "arbiter", max_rounds: 2 } });
  expect(validateAgentFlowWorkflow(workflow)).toEqual({ valid: true, errors: [] });
  createAgentFlowLifecycleRun(store, { id, workflow });
  store.writeArtifact({ id: "patch", runId: id, path: "patch.md", kind: "fixture", contentType: "text/plain", content: "diff" });
  const paths: string[] = [];
  const transfer = { evidence: [{ path: "patch.md", checksum: store.getArtifact(id, "patch.md")!.checksum }] };
  store.updateRun(id, { context: { ...store.getRun(id)!.context, handoffs: { arbiter: transfer } } });
  // Advance the deadline clock at the exact boundary under test. Real
  // filesystem latency must not consume the budget before arbitration.
  const start = Date.now();
  const expire = () => clock.mockReturnValue(start + 10_001);
  if (phase === "publishing") {
    const publish = store.writeArtifactsAtomically.bind(store);
    store.writeArtifactsAtomically = inputs => {
      const result = publish(inputs);
      if (paths.length) expire();
      return result;
    };
  } else if (phase === "finalizing" || phase === "settling") {
    const append = store.appendRunEvent.bind(store);
    store.appendRunEvent = (runId, event) => {
      append(runId, event);
      if (event.type === (phase === "settling" ? "collaboration.disagreement.resolved" : "collaboration.disagreement.round_completed"))
        expire();
    };
  }
  const providers = createAgentFlowSessionProviderRegistry().register("fixture", async request => {
    if (request.kind === "disagreement") {
      paths.push(request.outputs[0]!);
      if (phase === "resolved" || phase === "unresolved") expire();
      return { outputs: { [request.outputs[0]!]: JSON.stringify(phase !== "unresolved"
        ? { status: "resolved", decision: "approved", rationale: "OK" } : { status: "unresolved", rationale: "Tied" }) } };
    }
    return { outputs: { [request.outputs[0]!]: JSON.stringify({ status: "changes_requested", findings: [{ summary: "Revise" }] }) } };
  });
  const clock = spyOn(Date, "now").mockReturnValue(start);
  const result = await executeAgentFlowCommandPipeline(store, id, workflow, undefined, providers)
    .finally(() => clock.mockRestore());
  expect(paths).toHaveLength(1);
  if (phase === "settling") {
    expect(store.listEvents(id).some(e => e.type === "collaboration.disagreement.resolved")).toBe(false);
    expect(store.getArtifact(id, paths[0]!)).not.toBeNull();
    for (const name of ["left.json", "right.json"])
      expect(JSON.parse(store.readArtifact(id, name).content.toString()).status).toBe("changes_requested");
    expect(result.status).toBe("failed");
    expect(store.listFailures(id).some(f => f.classification === "loop_limit")).toBe(true);
    return;
  }
  expect(store.getArtifact(id, paths[0]!)).toBeNull();
  expect(store.listEvents(id).some(e => e.type === "collaboration.disagreement.round_completed")).toBe(false);
  expect(store.getRun(id)?.context.handoffs).toEqual({ arbiter: transfer });
  expect(store.getSession(id, "arbiter")?.status).toBe("cancelled");
  expect(result.status).toBe("failed");
  expect(store.listFailures(id).some(f => f.classification === "loop_limit")).toBe(true);
});

test("pause receipt reflects required notification failure", async () => {
  const { createAgentFlowNotificationRegistry } = await import("../../src/runtime");
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([done], {
    notify: [{ on: "workflow.paused", channels: ["system"], required: true }]
  })));
  const notifications = createAgentFlowNotificationRegistry({ system: () => { throw new Error("unavailable"); } });
  createAgentFlowLifecycleRun(store, { id, workflow });
  store.transitionRunWithEvent(id, { status: "running", allowedFrom: ["pending"], event: { type: "run.started" } });
  store.actionRequest = { id: "pause", action: "pause", runId: id };
  const result = await executeAgentFlowRunAction(store, id, { action: "pause", guard: snapshot().guard }, { notifications });
  expect(result.status).toBe("failed");
  expect(store.receipt(id, "pause")?.status).toBe("failed");
});

for (const type of ["loop", "handoff"]) test("a crash during finalization preserves failed " + type, async () => {
  const step = type === "loop"
    ? { id: "repeat", type, max_iterations: 1, until: "artifacts.ready.done == true",
        body: [{ id: "work", type: "command", command: "echo first >> trace" }] }
    : { id: "pass", type, from: "author", to: "reader", artifacts: ["missing.json"] };
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([step, done],
    { sessions: { author, reader: reviewer } })));
  createAgentFlowLifecycleRun(store, { id, workflow });
  store.writeArtifact({ id: "ready", runId: id, path: "ready.json", kind: "fixture",
    contentType: "application/json", content: '{"done":false}' });
  const transition = store.transitionRunWithEvent.bind(store);
  store.transitionRunWithEvent = (run, input) => {
    if (input.status === "failed") throw new Error("finalization interrupted");
    return transition(run, input);
  };
  await expect(executeAgentFlowCommandPipeline(store, id, workflow)).rejects.toThrow("finalization interrupted");
  store.acquireRunLock(id, "run", { ttlMs: 60_000 });
  store.close();
  store = await openAgentFlowRunState({ cwd });
  const result = await executeAgentFlowCommandPipeline(store, id, workflow);
  expect(result.status).toBe("failed");
  expect(store.listFailures(id)[0]).toMatchObject({ stepId: step.id, outcome: "fail" });
  if (type === "loop") expect(fs.readFileSync(file("trace"), "utf8")).toBe("first\n");
});

test("executable containers cannot manufacture output artifacts from fixtures", () => {
  const workflow = reviewCycle("revise");
  const group = workflow.steps[0]!;
  workflow.steps = [{ id: "timer", type: "loop", max_iterations: 1, body: [group] }];
  for (const field of ["output", "outputs"]) {
    for (const container of [workflow.steps[0]!, group]) {
      container[field] = field === "output" ? "joined.json" : ["joined.json"];
      expect(validateAgentFlowWorkflow(workflow).errors.map(e => e.code)).toContain("workflow." + container.type + ".outputs");
      const simulation = simulateAgentFlowWorkflow(workflow, { artifacts: { "patch.md": "ok" }, steps: {
        timer: { iterations: 1 }, [String(container.id)]: { outputs: { "joined.json": { ok: true } } }
      } });
      expect(simulation.status).toBe("unresolved");
      expect(simulation.availableArtifacts).not.toContain("joined.json");
      delete container[field];
    }
  }
});

test("duration-only rehearsal needs a timeout or a body exit", () => {
  const repeat = { id: "timer", type: "loop", max_duration_seconds: 60,
    body: [{ id: "work", type: "command", command: "true" }] };
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([repeat, done])));
  expect(simulateAgentFlowWorkflow(workflow, { steps: { timer: { iterations: 1 } } }).status).toBe("unresolved");
  expect(simulateAgentFlowWorkflow(workflow, { steps: { timer: { iterations: 1, loop_termination: "max_duration" } } }).status).toBe("timed_out");
  workflow.steps[0]!.body = [{ id: "exit", type: "result", status: "completed" }];
  expect(simulateAgentFlowWorkflow(workflow, { steps: { timer: { iterations: 1 } } }).status).toBe("completed");
});

test("delivery monitor aborts safely on a transient state read error", async () => {
  expect((await delivery("message.md", "deny", "cat >> trace; sleep 0.4; echo '{\"verified\":true,\"id\":\"one\"}'")).code).toBe(3);
  const runtime = { config: { configPath: file("installer.yml") } };
  await executeAgentFlowRunAction(store, id, { action: "provide_input", answer: "hello", guard: snapshot().guard }, runtime);
  const get = store.getRun.bind(store);
  let failed = false;
  store.getRun = run => {
    if (!failed && fs.existsSync(file("trace"))) {
      failed = true;
      throw new Error("database temporarily unavailable");
    }
    return get(run);
  };
  const result = await executeAgentFlowRunAction(store, id, { action: "approve", guard: snapshot().guard }, runtime);
  expect(failed).toBe(true);
  expect(result.status).toBe("paused");
  expect(store.getArtifact(id, "sent.json")).toBeNull();
  expect(store.recentReceipts(id)[0]?.status).toBe("uncertain");
});

test("stale recovery charges the pending first visit to a loop body", async () => {
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "repeat", type: "loop", max_iterations: 1, body: [
      { id: "again", type: "command", command: "echo ran >> trace", then: "again" }
    ] }
  ], { style: "recovery_pipeline", limits: { max_recovery_cycles: 1 } })));
  createAgentFlowLifecycleRun(store, { id, workflow });
  store.acquireRunLock(id, "run", { ttlMs: 60_000 });
  store.transitionRunWithEvent(id, { status: "running", allowedFrom: ["pending"], event: { type: "run.started" } });
  store.upsertStep({ runId: id, stepId: "repeat", status: "running", attempt: 1,
    input: { type: "loop" }, output: { iteration: 1, startedAt: Date.now(), attempt: 1 } });
  store.updateRun(id, { currentStepId: "again", context: { ...store.getRun(id)!.context,
    executionCheckpoint: { stepId: "again", visit: 0, completedAttempts: 0 },
    executionRouting: { stepAttemptLimits: {}, visits: { repeat: 1 }, recoveryCycles: {}, recoveryInvocations: {},
      disagreementEpisodes: {}, disagreementRounds: {}, attempts: { repeat: 1 } } } });
  store.close();
  store = await openAgentFlowRunState({ cwd });
  const result = await executeAgentFlowCommandPipeline(store, id, workflow);
  expect(result.message).toContain("max_recovery_cycles");
  expect(fs.readFileSync(file("trace"), "utf8")).toBe("ran\nran\n");
});

for (const policy of ["pause", "continue", "ignore", "fail"]) test("preflight excludes direct failure policy " + policy, async () => {
  const command = { id: "work", type: "command", command: "true", then: "complete", on_failure: { then: policy, allowed: true } };
  const split = { id: policy === "pause" ? "split" : policy, type: "parallel", strategy: "fail_fast",
    steps: [{ id: "worker", type: "command", command: "true" }] };
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition(policy === "pause" ? [command, split] : [command, done, split])));
  expect(validateAgentFlowWorkflow(workflow)).toEqual({ valid: true, errors: [] });
  expect(simulateAgentFlowWorkflow(workflow, {}).executionBlockers ?? []).toEqual([]);
  createAgentFlowLifecycleRun(store, { id, workflow });
  expect((await executeAgentFlowCommandPipeline(store, id, workflow)).status).toBe("completed");
});

for (const bound of [{ max_duration_seconds: 1 }, { max_duration_minutes: 0.5 }]) {
  test("simulation times out before an unavoidable interval " + JSON.stringify(bound), () => {
    const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
      { id: "repeat", type: "loop", ...bound, max_iterations: 2, every_seconds: 30, body: [
        { id: "work", type: "command", command: "true" }
      ] }, done
    ])));
    const result = simulateAgentFlowWorkflow(workflow, {});
    expect(result.status).toBe("timed_out");
    expect(result.visitedSteps.map(entry => entry.id)).toEqual(["repeat", "work"]);
    expect(result.terminalStates).toContainEqual({ stepId: "repeat", status: "max_duration" });
  });
}

for (const handoff of [true, false]) test("all shared evidence reads are bounded, handoff=" + handoff, async () => {
  const workflow = reviewCycle("cancel");
  workflow.steps = [handoff
    ? { id: "pass", type: "handoff", from: "author", to: "left", artifacts: ["patch.md"] }
    : workflow.steps[0]!];
  createAgentFlowLifecycleRun(store, { id, workflow });
  store.writeArtifact({ id: "patch", runId: id, path: "patch.md", kind: "fixture", contentType: "text/plain", content: "small" });
  const read = store.readArtifact.bind(store);
  const bounds: (number | undefined)[] = [];
  store.readArtifact = (run, name, options) => {
    if (name === "patch.md") bounds.push(options?.maxBytes);
    return read(run, name, options);
  };
  const providers = createAgentFlowSessionProviderRegistry().register("fixture", request => ({
    outputs: { [request.outputs[0]!]: JSON.stringify({ status: "approved", findings: [] }) }
  }));
  expect((await executeAgentFlowCommandPipeline(store, id, workflow, undefined, providers)).status).toBe("completed");
  expect(bounds.length).toBeGreaterThan(0);
  expect(new Set(bounds)).toEqual(new Set([10 * 1024 * 1024]));
});

for (const passes of [1, 2]) test("nested simulated waits consume enclosing deadlines, passes=" + passes, () => {
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "outer", type: "loop", max_iterations: passes, max_duration_seconds: passes === 1 ? 1 : 4, body: [
      { id: "inner", type: "loop", every_seconds: 2, max_iterations: 2, body: [{ id: "run", type: "command", command: "true" }] }
    ] }, done
  ])));
  const result = simulateAgentFlowWorkflow(workflow, {});
  expect(result.status).toBe("timed_out");
  expect(result.visitedSteps.filter(s => s.id === "run")).toHaveLength(2 * passes - 1);
  expect(result.visitedSteps.some(s => s.id === "done")).toBe(false);
});

test("inspector shows confirmed service identifiers without a receipt artifact", async () => {
  const { buildAgentFlowRunInspectionPage } = await import("../../src/runtime");
  const service = { id: "ABC-42", url: "https://example.org/item", meetUrl: "https://example.org/meet" };
  write("proof.json", { ...service, verified: true, report: "x".repeat(65536), channel: "x".repeat(65536) });
  expect((await delivery("message.md", "deny", "cat >> trace; cat proof.json", false, false, null)).code).toBe(3);
  const runtime = { config: { configPath: file("installer.yml") } };
  await executeAgentFlowRunAction(store, id, { guard: snapshot().guard, action: "provide_input", answer: "hello" }, runtime);
  expect((await executeAgentFlowRunAction(store, id, { guard: snapshot().guard, action: "approve" }, runtime)).status).toBe("completed");
  const page = buildAgentFlowRunInspectionPage(store, id, "steps", 0, 10);
  expect(page.items).toContainEqual(expect.objectContaining({ stepId: "send", output: expect.objectContaining({ service }) }));
  expect(JSON.stringify(page.items).length).toBeLessThan(10000);
  const event = store.listEvents(id).find(event => event.type === "step.completed" && event.stepId === "send");
  expect(event?.payload).not.toHaveProperty("service");
});

test("paused recovery child cannot outlive the loop that dispatched it", async () => {
  const parent = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "timer", type: "loop", max_iterations: 1, max_duration_seconds: 60, body: [
      { id: "check", type: "command", command: "exit 1", on_failure: {
        route_to: { workflow: "repair" }, on_remediated: { return_to: "check" }, on_unresolved: { then: "pause" }
      } }
    ] }
  ], { name: "parent", style: "recovery_pipeline", limits: { max_recovery_cycles: 1, max_step_attempts: { check: 2 } } })));
  const repair = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    gate("permit"), { id: "late", type: "command", command: "touch late" },
    { ...done, status: "remediated" }
  ], { name: "repair", style: "recovery_pipeline" })));
  const workflows = createAgentFlowWorkflowRegistry().register(parent.name, parent).register(repair.name, repair);
  createAgentFlowLifecycleRun(store, { id, workflow: parent });
  const result = await executeAgentFlowCommandPipeline(store, id, parent, undefined, undefined, undefined, undefined, workflows);
  expect(result.status).toBe("paused");
  const child = store.listRuns().find(run => run.recoveryOfRunId === id)!;
  expect(child.status).toBe("paused");
  store.upsertStep({ runId: id, stepId: "timer", attempt: 1, status: "running",
    input: { type: "loop" }, output: { iteration: 1, startedAt: Date.now() - 90_000 } });
  const guard = buildAgentFlowRunActionSnapshot(store, child.id).guard;
  await expect(executeAgentFlowRunAction(store, child.id, { action: "approve", guard }, { workflows })).rejects.toThrow(/loop.*deadline/i);
  expect(fs.existsSync(file("late"))).toBe(false);
  expect(store.getRun(child.id)?.status).toBe("paused");
});

for (const status of ["running", "paused"] as const)
test("resume reattaches a child with an abandoned parent attempt, status=" + status, async () => {
  const { childId, workflows } = await interruptParent();
  const { waiting: _waiting, ...context } = store.getRun(id)!.context;
  store.updateRun(id, { context });
  store.upsertStep({ runId: id, stepId: "call", attempt: 1, status,
    input: { attempt: 1, workflow: "child", inputs: {} }, output: status === "paused" ? { childRunId: childId } : null });
  store.acquireRunLock(id, "run", { ttlMs: 60_000 });
  store.close();
  store = await openAgentFlowRunState({ cwd });
  await executeAgentFlowRunAction(store, id, { action: "resume", guard: snapshot().guard }, { workflows });
  expect(snapshot().waiting?.childRunId).toBe(childId);
  expect(store.latestStepRecoveryState(childId, "save")?.status).toBe("waiting");
  expect(fs.readFileSync(file("trace"), "utf8")).toBe("first\n");
  expect(store.listRuns()).toHaveLength(2);
});

test("lease recovery records the reattached child and dispatches the next loop iteration", async () => {
  const child = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "first", type: "command", command: "echo ran >> trace; echo data > result.txt", outputs: ["result.txt"], overwrite: true }
  ], { name: "child" })));
  const parent = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "timer", type: "loop", max_iterations: 2, body: [
      { id: "call", type: "workflow", workflow: "child", inputs: {}, outputs: ["result.txt"], overwrite: true }
    ] }
  ], { name: "parent" })));
  const workflows = createAgentFlowWorkflowRegistry().register(parent.name, parent).register(child.name, child);
  createAgentFlowLifecycleRun(store, { id, workflow: parent });
  const upsert = store.upsertStep.bind(store);
  store.upsertStep = input => {
    if (input.runId === id && input.stepId === "call" && input.status === "completed") {
      throw Object.assign(new Error("interrupted"), { code: "AGENT_FLOW_RUN_LOCK_LOST" });
    }
    upsert(input);
  };
  await expect(executeAgentFlowCommandPipeline(store, id, parent, undefined, undefined, undefined, undefined, workflows))
    .rejects.toThrow("interrupted");
  store.acquireRunLock(id, "run", { ttlMs: 60_000 });
  store.close();
  store = await openAgentFlowRunState({ cwd });
  const result = await executeAgentFlowCommandPipeline(store, id, parent, undefined, undefined, undefined, undefined, workflows);
  expect(result.status).toBe("completed");
  expect(store.listSteps(id).filter(s => s.stepId === "call").map(s => s.status)).toEqual(["completed", "completed"]);
  const { inspectionPreview } = await import("../../src/runtime/run_inspection");
  expect(inspectionPreview(store, id, "result.txt", store.getArtifact(id, "result.txt")!.checksum!)?.text).toBe("data\n");
  expect(fs.readFileSync(file("trace"), "utf8")).toBe("ran\nran\n");
});

test("preview protects promoted and forwarded copies of human answers", async () => {
  const { workflows, childId } = await pausedChild([{ id: "save", type: "input_request", question: "Text?", save_as: "x.md" }]);
  const action = await executeAgentFlowRunAction(store, id, {
    action: "provide_input", guard: snapshot().guard, answer: "personal note"
  }, { workflows });
  expect(action.status).toBe("completed");
  const answer = store.getArtifact(id, "x.md")!;
  const receiving = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([done], { name: "receiving" })));
  createAgentFlowLifecycleRun(store, { id: "forwarded", workflow: receiving, parentRunId: id });
  store.writeArtifact({ id: "copy", runId: "forwarded", path: "copy.md", contentType: "text/plain", content: "personal note",
    kind: "recovery_input", metadata: { parentRunId: id, sourceArtifactId: answer.id, sourcePath: "x.md" } });
  const server = await startAgentFlowRunInspectionApi({ cwd, port: 0, readOnly: true });
  try {
    for (const [run, path] of [[childId, "x.md"], [id, "x.md"], ["forwarded", "copy.md"]] as const) {
      const checksum = store.getArtifact(run, path)!.checksum;
      const headers = { "x-agent-flow-token": server.token, "x-agent-flow-run-id": encodeURIComponent(run) };
      const response = await fetch(server.url + "/api/run?section=preview&path=" + path + "&checksum=" + checksum, { headers });
      expect(response.status, run).toBe(409);
      expect(await response.text()).not.toContain("personal note");
    }
  } finally {
    await server.close();
  }
});

for (const policy of [undefined, "pause", " pause ", "fail"]) test("review group and member failures agree for " + policy, () => {
  const workflow = reviewCycle("cancel");
  const group = workflow.steps[0]!;
  workflow.style = "pipeline";
  workflow.steps = [group, { ...done, id: "pause" }, { ...done, id: "fail" }];
  if (policy) group.on_failure = { then: policy };
  for (const target of ["reviews", "left"]) {
    const sim = simulateAgentFlowWorkflow(workflow, { artifacts: { "patch.md": "review" }, steps: { [target]: { outcome: "failed" } } });
    const status = policy?.trim() === "pause" ? "paused" : "failed";
    expect(sim.status).toBe(status);
    expect(sim.visitedSteps[0]).toMatchObject({ id: "reviews", outcome: "failed" });
    expect(sim.terminalStates).toEqual([{ stepId: "reviews", status }]);
    expect(sim.visitedSteps.some(visit => visit.id === "pause" || visit.id === "fail")).toBe(false);
  }
});

for (const sourcePath of [".ssh/config", "report.csv"]) test("preview enforces source policy for renamed " + sourcePath, async () => {
  const { inspectionPreview } = await import("../../src/runtime/run_inspection");
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([done], { policies: { sensitive_inputs: "allow" } })));
  createAgentFlowLifecycleRun(store, { id, workflow });
  const content = "column,value\nfirst,local";
  const original = store.writeArtifact({ runId: id, id: "source", kind: "fixture", path: sourcePath, contentType: "text/plain", content });
  const copy = store.writeArtifact({ runId: id, id: "copy", kind: "failure_attachment", path: "attachments/config",
    metadata: { sourcePath: original.declaredPath }, contentType: "text/plain", content });
  expect(inspectionPreview(store, id, original.declaredPath, original.checksum!)).toBeNull();
  expect(inspectionPreview(store, id, copy.declaredPath, copy.checksum!)).toBeNull();
});

test("injected recovery context cannot start a second call after expiry", async () => {
  const { injectAgentFlowRecoveryContext } = await import("../../src/runtime");
  fs.writeFileSync(file("prompt.md"), "Repair");
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "repeat", type: "loop", max_duration_seconds: 0.2, max_iterations: 1, body: [
      { id: "work", type: "command", command: "false", on_failure: {
        route_to: { session: "fixer", prompt: "prompt.md" },
        on_remediated: { then: "complete" }, on_unresolved: { then: "fail" } } }
    ] }
  ], { style: "recovery_pipeline", sessions: { fixer: { provider: "fixture", resume: true } }, limits: { max_recovery_cycles: 1 } })));
  createAgentFlowLifecycleRun(store, { id, workflow });
  let calls = 0;
  const providers = createAgentFlowSessionProviderRegistry().register("fixture", async () => {
    if (++calls === 1) {
      injectAgentFlowRecoveryContext(store, id, "fixer", "Additional evidence");
      await Bun.sleep(250);
    }
    return { outputs: {}, metadata: { recovery_status: "remediated" } };
  });
  const result = await executeAgentFlowCommandPipeline(store, id, workflow, undefined, providers);
  expect(calls).toBe(1);
  expect(result).toMatchObject({ status: "failed", timedOut: true });
  expect(store.listEvents(id).some(event => event.type === "recovery.context.rerun")).toBe(false);
});

test("a new iteration cannot borrow earlier review visits for a self-route", async () => {
  const workflow = reviewCycle("revise");
  const group = workflow.steps[0]!;
  const decide = { ...gate("again"), options: ["approve", "reject", "cancel"], on_approve: "continue", on_cancel: "reviews", on_reject: "again" };
  workflow.steps = [{ id: "timer", type: "loop", max_iterations: 2, body: [group, decide] }, done];
  workflow.collaboration = { enabled: true, max_review_cycles: 3, on_disagreement: { strategy: "fail" } };
  expect(validateAgentFlowWorkflow(workflow)).toEqual({ valid: true, errors: [] });
  createAgentFlowLifecycleRun(store, { id, workflow });
  store.writeArtifact({ id: "patch", runId: id, path: "patch.md", kind: "fixture", contentType: "text/plain", content: "diff" });
  const sessionProviders = createAgentFlowSessionProviderRegistry().register("fixture", request => ({
    outputs: { [request.outputs[0]!]: JSON.stringify({ status: "approved", findings: [] }) }
  }));
  await executeAgentFlowCommandPipeline(store, id, workflow, undefined, sessionProviders);
  await executeAgentFlowRunAction(store, id, { action: "approve", guard: snapshot().guard }, { sessionProviders });
  const result = await executeAgentFlowRunAction(store, id, { action: "reject", guard: snapshot().guard }, { sessionProviders });
  expect(store.latestStepRecoveryState(id, "reviews")?.attempt).toBe(2);
  expect(result.message).toContain("max_recovery_cycles");
  expect(store.latestStepRecoveryState(id, "again")?.attempt).toBe(2);
});

for (const reachable of [false, true]) test("non-live group isolation follows reachability=" + reachable, async () => {
  const workflow = reviewCycle("revise");
  workflow.steps = [{ id: "first", type: "command", command: "echo ran >> trace", then: reachable ? "reviews" : "done" },
    workflow.steps[0]!, done];
  workflow.limits = { max_frontier_calls: 2 };
  Object.assign(workflow.sessions!, { left: { ...reviewer, provider: "codex" } });
  expect(validateAgentFlowWorkflow(workflow)).toEqual({ valid: true, errors: [] });
  createAgentFlowLifecycleRun(store, { id, workflow });
  const execution = executeAgentFlowCommandPipeline(store, id, workflow);
  if (reachable) await expect(execution).rejects.toThrow(/Guarded models/);
  else expect((await execution).status).toBe("completed");
  expect(fs.existsSync(file("trace"))).toBe(!reachable);
});

test("publication contention pauses and reuses the confirmed delivery", async () => {
  const { AgentFlowRunStateError } = await import("../../src/runtime/run_state");
  expect((await delivery("message.md", "deny", "cat >/dev/null; echo post >> trace; echo '{\"id\":\"one\",\"verified\":true}'")).code).toBe(3);
  const runtime = { config: { configPath: file("installer.yml") } };
  await executeAgentFlowRunAction(store, id, { guard: snapshot().guard, action: "provide_input", answer: "hello" }, runtime);
  const finalize = store.withRunFinalizationTransaction.bind(store);
  let contention = false;
  store.withRunFinalizationTransaction = (run, callback) => {
    if (!contention && store.recentReceipts(run).some(r => r.status === "completed" && r.id.startsWith("external:"))) {
      contention = true;
      throw new AgentFlowRunStateError("Transient publication contention", "AGENT_FLOW_CONCURRENT_MUTATION");
    }
    return finalize(run, callback);
  };
  const result = await executeAgentFlowRunAction(store, id, { guard: snapshot().guard, action: "approve" }, runtime);
  expect(contention).toBe(true);
  expect(result.status).toBe("paused");
  expect(store.getArtifact(id, "sent.json")).toBeNull();
  expect((await executeAgentFlowRunAction(store, id, { guard: snapshot().guard, action: "resume" }, runtime)).status).toBe("completed");
  expect(JSON.parse(store.readArtifact(id, "sent.json").content.toString())).toMatchObject({ id: "one" });
  expect(fs.readFileSync(file("trace"), "utf8")).toBe("post\n");
});

test("rehearsal invalidates approvals when transferred evidence changes", () => {
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "pass", type: "handoff", from: "author", to: "reader", artifacts: ["audit.json"] },
    { id: "check", type: "approval", reviewer: "reader", artifacts: ["plan.md"], output: "decision.json" },
    { id: "revise", type: "command", command: "true", outputs: ["audit.json"], overwrite: true }, done
  ], { style: "collaborative", collaboration: { enabled: true }, sessions: { author, reader: reviewer } })));
  expect(validateAgentFlowWorkflow(workflow)).toEqual({ valid: true, errors: [] });
  for (const revision of [{ v: 1, x: 2 }, { v: 2, x: 2 }, { x: 2, v: 1 }]) {
    const original = { v: 1, x: 2 };
    const changed = JSON.stringify(original) !== JSON.stringify(revision);
    const sim = simulateAgentFlowWorkflow(workflow, { artifacts: { "audit.json": original, "plan.md": "original" }, steps: {
      check: { outputs: { "decision.json": { status: "approved", decision: "Approved both." } } },
      revise: { outputs: { "audit.json": revision } }
    } });
    expect(sim.status).toBe(changed ? "failed" : "completed");
    expect(sim.availableArtifacts.includes("decision.json")).toBe(!changed);
  }
});

for (const fallback of ["then", "goto"]) test("preflight skips overridden approval " + fallback, () => {
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "choose", type: "approval", reviewer: "human", artifacts: ["plan.md"], on_approve: "done",
      on_reject: "cancel", [fallback]: "split" },
    { id: "split", type: "parallel", strategy: "fail_fast", steps: [{ id: "worker", type: "command", command: "true" }] }, done
  ])));
  const simulate = () => simulateAgentFlowWorkflow(workflow, {
    artifacts: { "plan.md": "plan" }, steps: { choose: { input: "approve" } }
  });
  expect(validateAgentFlowWorkflow(workflow)).toEqual({ valid: true, errors: [] });
  expect(simulate().executionBlockers ?? []).toEqual([]);
  expect(simulate().visitedSteps.map(s => s.id)).toEqual(["choose", "done"]);
  delete workflow.steps[0]!.on_approve;
  expect(simulate().executionBlockers?.[0]).toContain("split");
  expect(simulate().visitedSteps.map(s => s.id)).toContain("split");
});

test("result return_to is caller metadata even when a local step has the same ID", async () => {
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { ...done, return_to: "split" },
    { id: "split", type: "parallel", strategy: "fail_fast", steps: [{ id: "worker", type: "command", command: "true" }] }
  ])));
  expect(validateAgentFlowWorkflow(workflow)).toEqual({ valid: true, errors: [] });
  expect(simulateAgentFlowWorkflow(workflow, {}).executionBlockers ?? []).toEqual([]);
  createAgentFlowLifecycleRun(store, { id, workflow });
  expect((await executeAgentFlowCommandPipeline(store, id, workflow)).status).toBe("completed");
  expect(store.listSteps(id).map(item => item.stepId)).toEqual(["done"]);
});


test("reviewer attempt preflight stops the whole simulated group before a second round", () => {
  const workflow = reviewCycle("cancel");
  workflow.style = "recovery_pipeline";
  workflow.limits = { max_step_attempts: { right: 1 } };
  workflow.steps = [{ id: "rounds", type: "loop", max_iterations: 2, body: [workflow.steps[0]!] }, done];
  Object.assign(workflow.collaboration!, { max_review_cycles: 3 });
  expect(validateAgentFlowWorkflow(workflow)).toEqual({ valid: true, errors: [] });
  const approved = { status: "approved", findings: [] };
  const simulation = simulateAgentFlowWorkflow(workflow, { artifacts: { "patch.md": "diff" }, steps: {
    rounds: { iterations: 2 }, left: { outputs: { "left.json": approved } }, right: { outputs: { "right.json": approved } }
  } });
  expect(simulation.status).toBe("paused");
  expect(simulation.visitedSteps.map(step => step.id)).toEqual(["rounds", "reviews", "left", "right"]);
  expect(simulation.terminalStates.at(-1)?.stepId).toBe("right");
});

test("a confirmed delivery survives contention while saving its receipt", async () => {
  const { AgentFlowRunStateError } = await import("../../src/runtime/run_state");
  expect((await delivery("message.md", "deny", "cat >/dev/null; echo post >> trace; echo '{\"id\":\"one\",\"verified\":true}'")).code).toBe(3);
  const runtime = { config: { configPath: file("installer.yml") } };
  await executeAgentFlowRunAction(store, id, { guard: snapshot().guard, action: "provide_input", answer: "hello" }, runtime);
  const finish = store.finishReceipt.bind(store);
  let writes = 0;
  store.finishReceipt = (run, key, status, result) => {
    if (key.startsWith("external:") && status === "completed" && ++writes === 1)
      throw new AgentFlowRunStateError("Receipt busy", "AGENT_FLOW_CONCURRENT_MUTATION");
    finish(run, key, status, result);
  };
  const result = await executeAgentFlowRunAction(store, id, { guard: snapshot().guard, action: "approve" }, runtime);
  expect(result.status).toBe("completed");
  expect(writes).toBe(2);
  expect(JSON.parse(store.readArtifact(id, "sent.json").content.toString())).toMatchObject({ id: "one" });
  expect(fs.readFileSync(file("trace"), "utf8")).toBe("post\n");
});

test.skipIf(process.platform === "win32")("interrupted integration stops a wrapper's descendants", async () => {
  const { program } = await import("../../src/runtime/integrations");
  fs.writeFileSync(file("wrapper"), "#!/bin/sh\ncat >/dev/null\n(sleep 0.3; echo orphan > trace) &\ntouch ready\nwait\n", { mode: 0o700 });
  const controller = new AbortController();
  const task = program(file("wrapper"), {}, cwd, controller.signal);
  for (let count = 0; count < 100 && !fs.existsSync(file("ready")); count++) await Bun.sleep(10);
  controller.abort();
  await expect(task).rejects.toThrow();
  expect(fs.existsSync(file("ready"))).toBe(true);
  await Bun.sleep(400);
  expect(fs.existsSync(file("trace"))).toBe(false);
});

test("model approval preflight excludes independent human cancellation", () => {
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "check", type: "approval", reviewer: "reader", artifacts: ["plan.md"], output: "decision.json",
      on_approve: "done", on_reject: "fail" },
    { id: "cancel", type: "parallel", strategy: "fail_fast", steps: [{ id: "worker", type: "command", command: "true" }] }, done
  ], { style: "collaborative", collaboration: { enabled: true }, sessions: { author, reader: reviewer } })));
  expect(validateAgentFlowWorkflow(workflow)).toEqual({ valid: true, errors: [] });
  expect(simulateAgentFlowWorkflow(workflow, {}).executionBlockers ?? []).toEqual([]);
  delete workflow.steps[0]!.on_reject;
  expect(simulateAgentFlowWorkflow(workflow, {}).executionBlockers?.[0]).toContain("cancel");
});

test("conditional rehearsal cannot skip a mandatory first iteration", () => {
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "repeat", type: "loop", until: "artifacts.ready.done == true", max_iterations: 2, body: [gate("human")] }, done
  ])));
  expect(validateAgentFlowWorkflow(workflow)).toEqual({ valid: true, errors: [] });
  expect(simulateAgentFlowWorkflow(workflow, { steps: { repeat: { iterations: 0 } } }).status).toBe("unresolved");
});

test("preview withholds copies after unregistered source edits and deletion", async () => {
  const { inspectionPreview } = await import("../../src/runtime/run_inspection");
  createAgentFlowLifecycleRun(store, { id, workflow: parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([done]))) });
  const content = "example";
  const original = store.writeArtifact({ runId: id, id: "source", kind: "fixture", path: "safe.md", contentType: "text/plain", content });
  const copy = store.writeArtifact({ runId: id, id: "copy", kind: "failure_attachment", path: "copy.md",
    metadata: { sourcePath: original.declaredPath }, contentType: "text/plain", content });
  const preview = () => inspectionPreview(store, id, copy.declaredPath, copy.checksum!);
  expect(preview()?.text).toBe(content);
  fs.writeFileSync(file(original.storagePath), "changed");
  expect(preview()).toBeNull();
  fs.renameSync(file(original.storagePath), file("missing"));
  expect(preview()).toBeNull();
  expect(store.getArtifactMetadataForInspection(id, "safe.md")).toEqual(original);
});

for (const policy of ["pause", "fail"]) test("mandatory waits count toward recovery limits, policy=" + policy, () => {
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "repeat", type: "loop", max_iterations: 2, every_seconds: 60, body: [
      { id: "work", type: "command", command: "true" }
    ] }, done
  ], { style: "recovery_pipeline", policies: { recovery_limits: policy },
    limits: policy === "pause" ? { max_duration_seconds: 2 } : { max_duration_minutes: 1 } })));
  expect(validateAgentFlowWorkflow(workflow)).toEqual({ valid: true, errors: [] });
  const result = simulateAgentFlowWorkflow(workflow, {});
  expect(result.status).toBe(policy === "pause" ? "paused" : "failed");
  expect(result.visitedSteps.map(entry => entry.id)).toEqual(["repeat", "work"]);
});

test("reattaching the last child retry does not allocate another retry", async () => {
  const child = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "work", type: "command", command: "echo ran >> trace; exit 1", outputs: ["out.md"], on_failure: { then: "fail" } }
  ], { name: "child" })));
  const parent = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "call", type: "workflow", workflow: "child", inputs: {}, outputs: ["out.md"], on_failure: { retry: 1, then: "fail" } }
  ], { name: "parent" })));
  expect(validateAgentFlowWorkflow(parent)).toEqual({ valid: true, errors: [] });
  const workflows = createAgentFlowWorkflowRegistry().register(parent.name, parent).register(child.name, child);
  createAgentFlowLifecycleRun(store, { id, workflow: parent });
  const record = store.recordFailure.bind(store);
  store.recordFailure = input => {
    if (input.runId === id && input.id?.endsWith("attempt-2"))
      throw Object.assign(new Error("interrupted"), { code: "AGENT_FLOW_RUN_LOCK_LOST" });
    record(input);
  };
  const run = () => executeAgentFlowCommandPipeline(store, id, parent, undefined, undefined, undefined, undefined, workflows);
  await expect(run()).rejects.toThrow("interrupted");
  store.acquireRunLock(id, "run", { ttlMs: 60_000 });
  store.close();
  store = await openAgentFlowRunState({ cwd });
  expect((await run()).status).toBe("failed");
  expect(fs.readFileSync(file("trace"), "utf8")).toBe("ran\nran\n");
  expect(store.listRuns()).toHaveLength(3);
});

for (const index of [1, 2]) for (const explicit of [false, true])
test("receipt paths exclude required approval " + index + ", explicit=" + explicit, () => {
  const workflow = stagingWorkflow();
  const gate = workflow.steps[index]!;
  if (explicit) gate.output = "consent.json";
  workflow.steps[3]!.output = explicit ? "consent.json" : "approvals/" + gate.id + ".json";
  workflow.steps[3]!.overwrite = true;
  expect(validateAgentFlowWorkflow(workflow).errors.map(issue => issue.code)).toContain("workflow.external.receipt_collision");
});

for (const fresh of [false, true]) test("receipt replay follows the approval instance, fresh=" + fresh, () => {
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "approve", type: "approval", reviewer: "human", artifacts: ["message.md"], on_approve: "send" },
    { id: "send", type: "external_action", integration: "post", artifacts: ["message.md"], approval: "approve", output: "sent.json" },
    { ...gate("again"), options: ["approve", "complete", "cancel"], on_approve: fresh ? "approve" : "send" }
  ], { style: "recovery_pipeline", limits: { max_recovery_cycles: 4, max_step_attempts: { send: fresh ? 2 : 1 } } })));
  expect(validateAgentFlowWorkflow(workflow)).toEqual({ valid: true, errors: [] });
  const sim = simulateAgentFlowWorkflow(workflow, { artifacts: { "message.md": "hello" }, steps: {
    approve: { input: "approve" }, send: { outputs: { "sent.json": "ok" }, outcome: ["succeeded", "failed"] },
    again: { choice: ["approve", "complete"] }
  } });
  expect(sim.status).toBe(fresh ? "unresolved" : "completed");
  expect(sim.visitedSteps.filter(step => step.id === "send").map(step => step.outcome))
    .toEqual(["succeeded", fresh ? "failed" : "succeeded"]);
});

for (const status of ["completed", "continue"]) test("preflight follows loop completion only when reachable, status=" + status, () => {
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "outer", type: "loop", max_iterations: 2, body: [
      { id: "inner", type: "loop", max_iterations: 1, body: [{ ...done, status }] }
    ] },
    { id: "split", type: "parallel", strategy: "fail_fast", steps: [{ id: "worker", type: "command", command: "true" }] }
  ])));
  expect(validateAgentFlowWorkflow(workflow)).toEqual({ valid: true, errors: [] });
  const result = simulateAgentFlowWorkflow(workflow, {});
  expect(result.visitedSteps.some(step => step.id === "split")).toBe(status === "continue");
  expect(!!result.executionBlockers?.length).toBe(status === "continue");
});

test("command return_to metadata cannot make an unreachable parallel step executable", async () => {
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "before", type: "command", command: "true", then: "complete", return_to: "split" },
    { id: "split", type: "parallel", strategy: "fail_fast", steps: [{ id: "worker", type: "command", command: "true" }] }
  ])));
  expect(validateAgentFlowWorkflow(workflow)).toEqual({ valid: true, errors: [] });
  expect(simulateAgentFlowWorkflow(workflow, {}).executionBlockers ?? []).toEqual([]);
  createAgentFlowLifecycleRun(store, { id, workflow });
  expect((await executeAgentFlowCommandPipeline(store, id, workflow)).status).toBe("completed");
});

for (const input of ["approve", "reject", "cancel"]) test("human rehearsal checks watched dependencies on " + input, () => {
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "review", type: "approval", reviewer: "human", artifacts: ["plan.md"], output: "decision.json" }, done
  ], { approvals: { review: { invalidated_by: ["watched.md"] } } })));
  expect(validateAgentFlowWorkflow(workflow)).toEqual({ valid: true, errors: [] });
  const simulate = (artifacts: Record<string, string>) => simulateAgentFlowWorkflow(workflow, {
    artifacts: { "plan.md": "plan", ...artifacts }, steps: { review: { input } }
  });
  const missing = simulate({});
  expect(missing.status).toBe(input === "cancel" ? "cancelled" : "unresolved");
  expect(missing.availableArtifacts).not.toContain("decision.json");
  if (input !== "cancel") expect(missing.missingArtifacts).toEqual([{ stepId: "review", artifact: "watched.md", kind: "input" }]);
  expect(simulate({ "watched.md": "available" }).availableArtifacts.includes("decision.json")).toBe(input !== "cancel");
});

for (const blocked of [false, true]) test("body jumps retain only active loop frames, blocked=" + blocked, async () => {
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "outer", type: "loop", max_iterations: 2, body: [
      { id: "jump", type: "command", command: "echo jump >> trace", then: "target" },
      { id: "skipped", type: "loop", max_iterations: 3, then: "complete", body: [
        { id: "target", type: "command", command: "echo target >> trace" }
      ] }
    ] },
    blocked ? { id: "split", type: "parallel", strategy: "fail_fast", steps: [
      { id: "worker", type: "command", command: "true" }
    ] } : { ...gate("finish") }
  ])));
  expect(validateAgentFlowWorkflow(workflow)).toEqual({ valid: true, errors: [] });
  const sim = simulateAgentFlowWorkflow(workflow, {});
  createAgentFlowLifecycleRun(store, { id, workflow });
  if (blocked) {
    expect(sim.executionBlockers?.[0]).toContain("split");
    await expect(executeAgentFlowCommandPipeline(store, id, workflow)).rejects.toMatchObject({ code: "AGENT_FLOW_EXECUTION_UNSUPPORTED" });
    expect(fs.existsSync(file("trace"))).toBe(false);
  } else {
    expect((await executeAgentFlowCommandPipeline(store, id, workflow)).status).toBe("paused");
    expect(fs.readFileSync(file("trace"), "utf8")).toBe("jump\ntarget\njump\ntarget\n");
    expect(sim.visitedSteps.map(step => step.id)).toEqual(["outer", "jump", "target", "jump", "target", "finish"]);
    expect(sim.status).toBe("unresolved");
  }
});

for (const policy of ["pause", "fail"]) test("oversized simulated transfer stops at handoff, policy=" + policy, () => {
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "transfer", type: "handoff", from: "author", to: "reader", artifacts: ["audit.md"], on_failure: { then: policy } },
    done
  ], { sessions: { author, reader: reviewer } })));
  expect(validateAgentFlowWorkflow(workflow)).toEqual({ valid: true, errors: [] });
  const limit = "é".repeat(5 * 1024 * 1024);
  const simulate = (value: string) => simulateAgentFlowWorkflow(workflow, { artifacts: { "audit.md": value } });
  expect(simulate(limit).status).toBe("completed");
  const failed = simulate(limit + "x");
  expect(failed.status).toBe(policy === "pause" ? "paused" : "failed");
  expect(failed.visitedSteps.map(step => step.id)).toEqual(["transfer"]);
});

test("review cycle detection follows the active loop when a jump skips a header", async () => {
  const workflow = reviewCycle("cancel");
  const member = (workflow.steps[0]!.steps as typeof workflow.steps)[0]!;
  workflow.steps = [
    { id: "outer", type: "loop", max_iterations: 1, body: [
      { id: "jump", type: "command", command: "true", then: "left" },
      { id: "inner", type: "loop", max_iterations: 1, then: "complete", body: [member] }
    ] },
    { id: "revise", type: "command", command: "true", then: "outer" }
  ];
  workflow.limits = { max_recovery_cycles: 4 };
  Object.assign(workflow.collaboration!, { on_disagreement: { strategy: "fail" } });
  expect(validateAgentFlowWorkflow(workflow)).toEqual({ valid: true, errors: [] });
  const approved = { status: "approved", findings: [] };
  const sim = simulateAgentFlowWorkflow(workflow, { artifacts: { "patch.md": "diff" }, steps: {
    left: { outputs: { "left.json": approved } }
  } });
  createAgentFlowLifecycleRun(store, { id, workflow });
  store.writeArtifact({ id: "patch", runId: id, path: "patch.md", kind: "fixture", contentType: "text/plain", content: "diff" });
  let calls = 0;
  const providers = createAgentFlowSessionProviderRegistry().register("fixture", () => {
    calls++;
    return { outputs: { "left.json": JSON.stringify(approved) } };
  });
  const result = await executeAgentFlowCommandPipeline(store, id, workflow, undefined, providers);
  expect(calls).toBe(1);
  expect(result.status).toBe("failed");
  expect(sim.status).toBe("failed");
  expect(sim.visitedSteps.filter(step => step.id === "left")).toHaveLength(1);
});

for (const route of ["then", "goto"]) test("successful reviewer preserves outputs and " + route + " in simulation", () => {
  const workflow = reviewCycle("cancel");
  const group = workflow.steps[0]!;
  Object.assign((group.steps as object[])[0]!, { [route]: "done" });
  workflow.steps = [group, { ...done, id: "skipped", status: "failed" }, done];
  expect(validateAgentFlowWorkflow(workflow)).toEqual({ valid: true, errors: [] });
  const approved = { status: "approved", findings: [] };
  const sim = simulateAgentFlowWorkflow(workflow, { artifacts: { "patch.md": "diff" }, steps: {
    left: { outputs: { "left.json": approved } }, right: { outputs: { "right.json": approved } }
  } });
  expect(sim.status).toBe("completed");
  expect(sim.visitedSteps.map(step => step.id)).toEqual(["reviews", "left", "right", "done"]);
  expect(sim.visitedSteps[0]?.outcome).toBe("succeeded");
  expect(sim.availableArtifacts).toContain("left.json");
  expect(sim.availableArtifacts).toContain("right.json");
});

for (const [choice, target] of [["failed", "fail"], ["completed", "complete"]] as const)
test("inspector shows the real named destination of " + choice, async () => {
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { ...gate("decide"), options: [choice, "cancel"] },
    { id: target, type: "command", command: "touch routed" }
  ])));
  expect(validateAgentFlowWorkflow(workflow)).toEqual({ valid: true, errors: [] });
  createAgentFlowLifecycleRun(store, { id, workflow });
  await executeAgentFlowCommandPipeline(store, id, workflow);
  expect(snapshot().waiting?.routes?.[choice]).toBe(target);
  await executeAgentFlowRunAction(store, id, { guard: snapshot().guard, action: "choose", outcome: choice });
  expect(fs.existsSync(file("routed"))).toBe(true);
});

test("delivery rehearsal includes the newline in persisted structured answers", () => {
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "ask", type: "input_request", question: "Details?", save_as: "message.json" },
    { id: "consent", type: "approval", reviewer: "human", artifacts: ["message.json"], on_approve: "send" },
    { id: "send", type: "external_action", integration: "post", artifacts: ["message.json"], approval: "consent" }, done
  ])));
  const simulate = (size: number) => simulateAgentFlowWorkflow(workflow, {
    steps: { ask: { input: ["x".repeat(size - 4)] }, consent: { input: "approve" } }
  });
  expect(simulate(2_097_151).status).toBe("completed");
  expect(simulate(2_097_152).status).toBe("unresolved");
});

test("expired lease recovery cancels the child even before the parent records its wait", async () => {
  const { workflows, childId } = await pausedChild([
    { id: "save", type: "input_request", question: "Text?", save_as: "x.md" },
    { id: "late", type: "command", command: "touch late" }
  ], true);
  const { waiting: _waiting, ...context } = store.getRun(id)!.context;
  store.transitionRunWithEvent(id, { status: "running", allowedFrom: ["paused"], event: { type: "run.resume" } });
  store.updateRun(id, { context });
  store.upsertStep({ runId: id, stepId: "call", attempt: 1, status: "running",
    input: { attempt: 1, workflow: "child", inputs: {} }, output: null });
  store.upsertStep({ runId: id, stepId: "timer", attempt: 1, status: "running",
    input: { type: "loop" }, output: { iteration: 1, startedAt: Date.now() - 90_000 } });
  store.acquireRunLock(id, "run", { ttlMs: 60_000 });
  store.close();
  store = await openAgentFlowRunState({ cwd });
  const result = await executeAgentFlowCommandPipeline(store, id, workflows.get("parent")!, undefined, undefined, undefined, undefined, workflows);
  expect(result.status).toBe("failed");
  expect(store.getRun(childId)?.status).toBe("cancelled");
  expect(store.latestStepRecoveryState(id, "call")?.status).toBe("cancelled");
  await expect(executeAgentFlowRunAction(store, childId, { action: "provide_input", answer: "late",
    guard: buildAgentFlowRunActionSnapshot(store, childId).guard }, { workflows })).rejects.toThrow();
  expect(fs.existsSync(file("late"))).toBe(false);
});

for (const field of ["from", "to"]) test("handoff preflight rejects dynamic " + field, () => {
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "before", type: "command", command: "touch ran" },
    { id: "pass", type: "handoff", from: "author", to: "reader", [field]: "{{ inputs.person }}", artifacts: ["plan.md"] },
    done
  ], { inputs: { person: {} }, sessions: { author, reader: reviewer } })));
  const sim = simulateAgentFlowWorkflow(workflow, { inputs: { person: "reader" }, artifacts: { "plan.md": "ok" } });
  expect(sim.executionBlockers?.[0]).toContain("pass");
  expect(sim.status).toBe("unresolved");
  expect(validateAgentFlowWorkflow(workflow).errors.map(issue => issue.code)).toContain("workflow.handoff.invalid");
});

for (const field of ["then", "goto"]) test("model approval preflight sees dynamic target fallback " + field, () => {
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "check", type: "approval", reviewer: "reader", artifacts: ["plan.md"], output: "decision.json",
      on_approve: "{{ inputs.next }}", [field]: "split", on_reject: "fail" },
    done,
    { id: "split", type: "parallel", strategy: "fail_fast", steps: [{ id: "worker", type: "command", command: "true" }] }
  ], { inputs: { next: {} }, style: "collaborative", collaboration: { enabled: true }, sessions: { author, reader: reviewer } })));
  expect(validateAgentFlowWorkflow(workflow)).toEqual({ valid: true, errors: [] });
  const sim = simulateAgentFlowWorkflow(workflow, { inputs: { next: "done" }, artifacts: { "plan.md": "plan" },
    steps: { check: { outputs: { "decision.json": { status: "approved", decision: "OK" } } } } });
  expect(sim.visitedSteps.map(step => step.id)).toContain("split");
  expect(sim.executionBlockers?.[0]).toContain("split");
});

test("counted loop branches simulate all passes and enforce the transition bound", () => {
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "split", type: "parallel", strategy: "fail_fast", steps: [
      { id: "repeat", type: "loop", max_iterations: 3, body: [{ id: "work", type: "command", command: "true" }] }
    ] }, done
  ])));
  expect(validateAgentFlowWorkflow(workflow)).toEqual({ valid: true, errors: [] });
  expect(simulateAgentFlowWorkflow(workflow, {}).visitedSteps.map(step => step.id))
    .toEqual(["split", "repeat", "work", "work", "work", "done"]);
  (workflow.steps[0]!.steps as typeof workflow.steps)[0]!.max_iterations = 11_000;
  expect(simulateAgentFlowWorkflow(workflow, {}).status).toBe("unresolved");
});

for (const reverse of [false, true]) test("parallel transfers stay pending across sibling requests, reverse=" + reverse, () => {
  const transfer = { id: "pass", type: "handoff", from: "author", to: "reader", artifacts: ["plan.md"] };
  const request = { id: "read", type: "session_request", session: "reader", prompt: "read.md", inputs: ["other.md"], outputs: ["out.md"] };
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "split", type: "parallel", strategy: "fail_fast", steps: reverse ? [request, transfer] : [transfer, request] },
    { ...transfer, id: "again" }, done
  ], { sessions: { reader: { provider: "fixture" }, author } })));
  expect(validateAgentFlowWorkflow(workflow)).toEqual({ valid: true, errors: [] });
  const sim = simulateAgentFlowWorkflow(workflow, { artifacts: { "plan.md": "plan", "other.md": "other" },
    steps: { read: { outputs: { "out.md": "result" } } } });
  expect(sim.status).toBe("failed");
  expect(sim.visitedSteps.at(-1)?.id).toBe("again");
});

test("host restoration honors registered direct MCP servers with config", async () => {
  const { createAgentFlowMcpCallRegistry } = await import("../../src/runtime/mcp_call");
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    gate("start"), { id: "fetch", type: "mcp_call", server: "sample", tool: "read", arguments: {}, outputs: ["out.json"] }, done
  ])));
  expect(validateAgentFlowWorkflow(workflow)).toEqual({ valid: true, errors: [] });
  createAgentFlowLifecycleRun(store, { id, workflow });
  const mcpCalls = createAgentFlowMcpCallRegistry().register("sample", () => ({ outputs: { "out.json": { ok: true } } }));
  await executeAgentFlowCommandPipeline(store, id, workflow, undefined, undefined, mcpCalls);
  const action = { guard: snapshot().guard, action: "approve" as const };
  for (const runtime of [{}, { sessionProviders: createAgentFlowSessionProviderRegistry() },
    { config: {}, mcpCalls: createAgentFlowMcpCallRegistry() }]) {
    await expect(executeAgentFlowRunAction(store, id, action, runtime)).rejects.toThrow(/direct MCP/);
    expect(store.listApprovals(id)[0]?.status).toBe("requested");
  }
  expect((await executeAgentFlowRunAction(store, id, action, { config: {}, mcpCalls })).status).toBe("completed");
  expect(store.getArtifact(id, "out.json")).not.toBeNull();
});

test("parallel graph ignores return_to metadata and joins the next sibling", () => {
  const workflow = reviewCycle("cancel");
  workflow.steps[0]!.return_to = "complete";
  expect(validateAgentFlowWorkflow(workflow)).toEqual({ valid: true, errors: [] });
  const graph = buildAgentFlowWorkflowGraph(workflow);
  expect(graph.edges.filter(edge => edge.kind === "join").map(edge => edge.to)).toEqual(["gate", "gate"]);
  expect(graph.edges.some(edge => edge.from === "reviews" && edge.to === "terminal:complete")).toBe(false);
});

test("parallel handoff conflicts leave neither branch's outputs behind", () => {
  const transfer = { type: "handoff", from: "author", to: "reader", artifacts: ["plan.md"] };
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "split", type: "parallel", strategy: "fail_fast", steps: [
      { ...transfer, id: "a" }, { ...transfer, id: "b" }
    ] }, done
  ], { sessions: { reader: reviewer, author } })));
  const sim = simulateAgentFlowWorkflow(workflow, { artifacts: { "plan.md": "plan" } });
  expect(sim.status).toBe("unresolved");
  expect(sim.unresolvedBranches[0]?.reason).toContain("handoff");
  expect(sim.availableArtifacts).toEqual(["plan.md"]);
});

for (const first of ["recovery", "loop"]) test("the first deadline governs an interval, first=" + first, async () => {
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "timer", type: "loop", max_iterations: 2, every_seconds: 3, max_duration_seconds: first === "recovery" ? 1.6 : 0.25,
      body: [{ id: "work", type: "command", command: "echo ran >> trace" }] }, done
  ], { style: "recovery_pipeline", limits: { max_duration_seconds: first === "recovery" ? 0.25 : 1.6 },
    policies: { recovery_limits: "pause" } })));
  expect(validateAgentFlowWorkflow(workflow)).toEqual({ valid: true, errors: [] });
  const sim = simulateAgentFlowWorkflow(workflow, {});
  createAgentFlowLifecycleRun(store, { id, workflow });
  const start = Date.now();
  const result = await executeAgentFlowCommandPipeline(store, id, workflow);
  expect(result.status).toBe(first === "recovery" ? "paused" : "failed");
  expect(Date.now() - start).toBeLessThan(1300);
  expect(sim.status).toBe(first === "recovery" ? "paused" : "timed_out");
  expect(store.listFailures(id).at(-1)?.classification).toBe(first === "recovery" ? "recovery_duration_limit" : "loop_limit");
  expect(fs.readFileSync(file("trace"), "utf8")).toBe("ran\n");
});

for (const concurrency of [1, 2]) test("parallel waits share elapsed time within concurrency " + concurrency, () => {
  const parallel = { id: "split", type: "parallel", strategy: "fail_fast", max_concurrency: concurrency,
    steps: ["a", "b"].map(name => ({ id: name, type: "loop", max_iterations: 2, every_seconds: 3,
      body: [{ id: name + "_child", type: "command", command: "true" }] })) };
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "outer", type: "loop", max_iterations: 1, max_duration_seconds: 5, body: [parallel] }, done
  ])));
  expect(validateAgentFlowWorkflow(workflow)).toEqual({ valid: true, errors: [] });
  expect(simulateAgentFlowWorkflow(workflow, {}).status).toBe(concurrency === 1 ? "timed_out" : "completed");
});

for (const field of ["steps", "branches"]) test("direct jump to parallel " + field + " retains loop progress", async () => {
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "repeat", type: "loop", max_iterations: 2, body: [
      { id: "select", type: "condition", if: "inputs.ok == true", then: "work", else: "fail" },
      { id: "split", type: "parallel", strategy: "fail_fast", [field]: [
        { id: "work", type: "command", command: "echo work >> trace", session: "worker" }
      ] }
    ] }, gate("finish")
  ], { inputs: { ok: { type: "boolean" } }, sessions: { worker: { provider: "fixture" } } })));
  expect(validateAgentFlowWorkflow(workflow)).toEqual({ valid: true, errors: [] });
  const inputs = { ok: true };
  createAgentFlowLifecycleRun(store, { id, workflow, inputs });
  expect((await executeAgentFlowCommandPipeline(store, id, workflow)).status).toBe("paused");
  expect(snapshot().waiting?.stepId).toBe("finish");
  expect(fs.readFileSync(file("trace"), "utf8")).toBe("work\nwork\n");
});

test("timeout settles a running child before clearing the waiting link", async () => {
  const { workflows, childId } = await pausedChild([gate("first")], true);
  store.upsertStep({ runId: id, stepId: "timer", attempt: 1, status: "running",
    input: { type: "loop" }, output: { iteration: 1, startedAt: Date.now() - 90_000 } });
  store.transitionRunWithEvent(childId, { status: "running", allowedFrom: ["paused"], event: { type: "run.resume" } });
  const result = await resumeAgentFlowCommandPipeline(store, id, workflows.get("parent")!, { outcome: "approve" },
    undefined, undefined, undefined, undefined, workflows);
  expect(result.status).toBe("failed");
  expect(store.getRun(childId)?.status).toBe("cancelled");
  expect(store.latestStepRecoveryState(id, "call")?.status).toBe("cancelled");
});

test("recovery pauses retry instead of reaching an unsupported sibling", async () => {
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "check", type: "command", command: "true", then: "complete", on_failure: {
      route_to: { session: "fixer", prompt: "prompt.md" },
      on_remediated: { then: "complete" }, on_unresolved: { then: "pause" }
    } },
    { id: "split", type: "parallel", strategy: "fail_fast", steps: [{ id: "worker", type: "command", command: "true" }] }
  ], { style: "recovery_pipeline", limits: { max_recovery_cycles: 1 }, sessions: { fixer: { provider: "fixture" } } })));
  expect(validateAgentFlowWorkflow(workflow)).toEqual({ valid: true, errors: [] });
  expect(simulateAgentFlowWorkflow(workflow, {}).executionBlockers ?? []).toEqual([]);
  createAgentFlowLifecycleRun(store, { id, workflow });
  const providers = createAgentFlowSessionProviderRegistry().register("fixture", () => ({ outputs: {} }));
  expect((await executeAgentFlowCommandPipeline(store, id, workflow, undefined, providers)).status).toBe("completed");
});

for (const crashAt of ["context", "transition", "after guard"])
  test("lease recovery restores a child's deliberate pause before the parent " + crashAt, async () => {
  const child = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "stop", type: "command", command: "echo before >> trace", then: "pause" },
    { id: "next", type: "command", command: "echo after >> trace; echo result > x.md", outputs: ["x.md"] }
  ], { name: "child" })));
  const parent = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "call", type: "workflow", workflow: "child", inputs: {}, outputs: ["x.md"] }
  ], { name: "parent" })));
  if (crashAt === "after guard") {
    parent.style = "recovery_pipeline";
    parent.steps[0]!.short_circuit_if = ["risk.high == true"];
    parent.limits = { max_step_attempts: { call: 1 } };
  }
  const workflows = createAgentFlowWorkflowRegistry().register(parent.name, parent).register(child.name, child);
  createAgentFlowLifecycleRun(store, { id, workflow: parent });
  const run = () => executeAgentFlowCommandPipeline(store, id, parent, undefined, undefined, undefined, undefined, workflows);
  if (crashAt === "after guard") {
    const risk = (high: boolean) => store.writeArtifact({ id: "risk", runId: id, path: "risk.json", kind: "fixture",
      contentType: "application/json", content: JSON.stringify({ high }), overwrite: true });
    risk(true);
    expect((await run()).status).toBe("paused");
    expect(store.listFailures(id)[0]).toMatchObject({ classification: "recovery_short_circuit", attempt: 1 });
    risk(false);
  }
  const update = store.updateRun.bind(store);
  store.updateRun = (runId, input) => {
    if (crashAt === "context" && runId === id && input.context?.waiting) {
      throw Object.assign(new Error("interrupted"), { code: "AGENT_FLOW_RUN_LOCK_LOST" });
    }
    return update(runId, input);
  };
  const transition = store.transitionRunWithEvent.bind(store);
  store.transitionRunWithEvent = (runId, input) => {
    if (crashAt !== "context" && runId === id && input.status === "paused") {
      throw Object.assign(new Error("interrupted"), { code: "AGENT_FLOW_RUN_LOCK_LOST" });
    }
    return transition(runId, input);
  };
  if (crashAt === "after guard") {
    await expect(executeAgentFlowRunAction(store, id, { action: "resume", guard: snapshot().guard }, { workflows }))
      .rejects.toThrow("interrupted");
  } else await expect(run()).rejects.toThrow("interrupted");
  store.acquireRunLock(id, "run", { ttlMs: 60_000 });
  store.close();
  store = await openAgentFlowRunState({ cwd });
  expect((await run()).status).toBe("paused");
  expect(snapshot().waiting?.stepId).toBe("call");
  expect(store.listRuns()).toHaveLength(2);
  expect(store.listSteps(id)).toHaveLength(1);
  expect(fs.readFileSync(file("trace"), "utf8")).toBe("before\n");
  expect((await executeAgentFlowRunAction(store, id, { action: "resume", guard: snapshot().guard }, { workflows })).status).toBe("completed");
  expect(fs.readFileSync(file("trace"), "utf8")).toBe("before\nafter\n");
});

test("review publication rolls back when transitions run out between members", () => {
  const workflow = reviewCycle("cancel");
  workflow.steps = [{ id: "loop", type: "loop", max_iterations: 9997,
    body: [{ id: "work", type: "command", command: "true" }] }, workflow.steps[0]!, done];
  expect(validateAgentFlowWorkflow(workflow)).toEqual({ valid: true, errors: [] });
  const approved = { status: "approved", findings: [] };
  const result = simulateAgentFlowWorkflow(workflow, { artifacts: { "patch.md": "diff" }, steps: {
    left: { outputs: { "left.json": approved } }, right: { outputs: { "right.json": approved } }
  } });
  expect(result.status).toBe("unresolved");
  expect(result.visitedSteps.at(-1)?.id).toBe("left");
  expect(result.availableArtifacts).toEqual(["patch.md"]);
  expect(result.visitedSteps.at(-2)).toMatchObject({ id: "reviews", outcome: "failed" });
});

test("workspace diff includes a gitlink hidden by submodule ignore settings", async () => {
  const { execFileSync } = await import("node:child_process");
  const { deliver } = await import("../../src/runtime/delivery");
  const git = (...args: string[]) => execFileSync("git", args, { cwd, encoding: "utf8" }).trim();
  git("init", "-q");
  fs.writeFileSync(file("file"), "old\n");
  fs.writeFileSync(file(".gitmodules"), '[submodule "lib"]\n\tpath = lib\n\turl = ./lib\n');
  git("add", "file", ".gitmodules");
  const before = "1".repeat(40);
  const after = "2".repeat(40);
  git("update-index", "--add", "--cacheinfo", "160000," + before + ",lib");
  git("-c", "user.name=test", "-c", "user.email=test@example.invalid", "commit", "-qm", "base");
  const base = git("rev-parse", "HEAD");
  git("update-index", "--cacheinfo", "160000," + after + ",lib");
  fs.writeFileSync(file("file"), "new\n");
  git("add", "file");
  const text = git("diff", "--cached", "--binary", "--ignore-submodules=none") + "\n";
  git("config", "submodule.lib.ignore", "all");
  fs.writeFileSync(file("check"), '#!/bin/sh\ncat >/dev/null\nprintf \'{"passed":true,"sha":"%s"}\\n\' "$(git rev-parse HEAD)"\n', { mode: 0o700 });
  try {
    const result = await deliver({ target: { driver: "workspace", settings: { base_sha: base, message: "test" }, program: file("check") },
      inputs: [{ path: "change.diff", text, checksum: "test" }], signal: new AbortController().signal,
      root: cwd, digest: "test", reconcile: false }) as { diff: string };
    expect(result.diff).toContain("+new");
    expect(result.diff).toContain("+Subproject commit " + after);
  } finally {
    for (const entry of git("worktree", "list", "--porcelain").split("\n")) {
      if (entry.startsWith("worktree " + os.tmpdir() + "/agent-flow-") && entry.endsWith("/checkout")) {
        git("worktree", "remove", "--force", entry.slice(9));
      }
    }
  }
});

function handoffInputs(to: string) {
  const ask = { id: "ask", type: "input_request", question: "Evidence?", save_as: "patch.md" };
  return [ask, { id: "pass", type: "handoff", from: "author", to, artifacts: ["patch.md"] },
    { ...ask, id: "edit", overwrite: true }];
}

test("parallel review handoffs compare serialized input bytes before the first member", () => {
  const workflow = reviewCycle("cancel");
  workflow.steps = [...handoffInputs("right"), workflow.steps[0]!, done];
  expect(validateAgentFlowWorkflow(workflow)).toEqual({ valid: true, errors: [] });
  const approved = { status: "approved", findings: [] };
  const result = simulateAgentFlowWorkflow(workflow, { steps: {
    ask: { input: { a: 1, b: 2 } }, edit: { input: { b: 2, a: 1 } },
    left: { outputs: { "left.json": approved } }, right: { outputs: { "right.json": approved } }
  } });
  expect(result.status).toBe("failed");
  expect(result.visitedSteps.at(-1)?.id).toBe("reviews");
});

for (const failed of [false, true]) test("Codex MCP checks handoff before model limits, failed=" + failed, () => {
  const call = { id: "fetch", type: "mcp_call", via: "codex", session: "agent", server: "sample", tool: "read",
    arguments: {}, outputs: ["out.json"] };
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { ...call, id: "prior", outputs: ["prior.json"] }, ...handoffInputs("agent"), call, done
  ], { style: "recovery_pipeline", sessions: { author, agent: { provider: "codex", resume: true } },
    limits: { max_frontier_calls: 1, max_recovery_cycles: 1 },
    policies: { recovery_limits: "fail" } })));
  expect(validateAgentFlowWorkflow(workflow)).toEqual({ valid: true, errors: [] });
  const simulate = (input: string | { a: number; b: number }) => simulateAgentFlowWorkflow(workflow, { steps: {
    prior: { outputs: { "prior.json": {} } }, ask: { input: { a: 1, b: 2 } }, edit: { input },
    fetch: failed ? { outcome: "failed" } : { outputs: { "out.json": {} } }
  } });
  expect(simulate({ a: 1, b: 2 }).status).toBe("failed");
  expect(simulate("changed").status).toBe("paused");
  expect(simulate({ b: 2, a: 1 }).status).toBe("paused");
});

for (const reason of ["  Looks fine  ", "  "]) test("parallel disagreement publishes the human summary " + reason, () => {
  const workflow = reviewCycle("cancel");
  const summary = reason.trim() || "User selected approve for review disagreement reviews.";
  workflow.steps = [workflow.steps[0]!,
    { id: "check", type: "condition", if: 'artifacts.left.status == "changes_requested"', then: "reviews", else: "verify" },
    { id: "verify", type: "condition", if: "artifacts.left.summary == " + JSON.stringify(summary), then: "complete", else: "fail" }];
  expect(validateAgentFlowWorkflow(workflow)).toEqual({ valid: true, errors: [] });
  const review = { status: "changes_requested", findings: [{ summary: "adjust" }] };
  const result = simulateAgentFlowWorkflow(workflow, { artifacts: { "patch.md": "diff" }, steps: {
    left: { outputs: { "left.json": review } }, right: { outputs: { "right.json": review } },
    reviews: { input: "approve", reason }
  } });
  expect(result.visitedSteps.at(-1)?.id).toBe("verify");
  expect(result.status).toBe("completed");
});

for (const duplicate of [true, false]) test("parallel review compares effective reviewer identities, duplicate=" + duplicate, () => {
  const workflow = reviewCycle("cancel");
  Object.assign(workflow.sessions!, { " left ": reviewer });
  const members = workflow.steps[0]!.steps as Array<{ reviewer: string }>;
  members[duplicate ? 1 : 0]!.reviewer = " left ";
  expect(validateAgentFlowWorkflow(workflow)).toEqual({ valid: true, errors: [] });
  const blockers = simulateAgentFlowWorkflow(workflow, {}).executionBlockers ?? [];
  expect(blockers.some(text => text.includes("reviews (parallel)"))).toBe(duplicate);
});

for (const changes of [true, false]) test("live development reaches human resolution after three rounds, findings=" + changes, () => {
  const workflow = parseAgentFlowWorkflowOrThrow(fs.readFileSync(path.resolve(import.meta.dir, "../../examples/dev-flow/live.yml"), "utf8"));
  const approval = { input: "approve" };
  const patch = { outputs: { "change.diff": "diff", "summary.md": "summary" } };
  const review = changes ? { status: "changes_requested", findings: [{ summary: "adjust" }] } : { status: "approved", findings: [] };
  const simulation = simulateAgentFlowWorkflow(workflow, { steps: {
    intake: { input: "ticket" }, ticket_consent: approval, ticket: { outputs: { "issue.json": {} } },
    context: { input: "source" }, plan: { outputs: { "plan.md": "plan" } }, plan_review: approval,
    implement: patch, check_consent: approval, checks: { outputs: { "checked.json": {} } },
    correctness: { outputs: { "logic.json": review } }, performance: { outputs: { "database.json": review } },
    complexity: { outputs: { "simplicity.json": review } }, idioms: { outputs: { "framework.json": review } },
    clarify: { input: "Revise." }, revise: patch, developer: { input: "reject", reason: "Revise." }, developer_revision: patch
  } }, undefined, () => ({ kind: "frontier" }));
  expect(simulation.status).toBe("paused");
  expect(simulation.visitedSteps.at(-1)?.id, JSON.stringify(simulation.terminalStates)).toBe("reviews:disagreement:user");
  expect(simulation.visitedSteps.filter(step => step.id === "checks")).toHaveLength(4);
});

test("invalid UTF-8 in a dispatched program response requires reconciliation", async () => {
  const program = String.raw`cat >/dev/null; printf '{"verified":true,"id":"bad\377"}'`;
  expect((await delivery("message.md", "deny", program)).code).toBe(3);
  const runtime = { config: { configPath: file("installer.yml") } };
  await executeAgentFlowRunAction(store, id, { action: "provide_input", guard: snapshot().guard, answer: "hello" }, runtime);
  const result = await executeAgentFlowRunAction(store, id, { action: "approve", guard: snapshot().guard }, runtime);
  expect(result.status).toBe("paused");
  expect(store.recentReceipts(id)[0]?.status).toBe("uncertain");
  expect(store.getArtifact(id, "sent.json")).toBeNull();
});

test("nested entry paths share reachability through optional loop headers", async () => {
  const { executionReachability } = await import("../../src/runtime/disagreement");
  const levels = 32;
  let body: { id: string; type: string; [key: string]: unknown }[] = [{ id: "leaf", type: "command", command: "true" }];
  for (let level = levels; level > 0; level--) {
    const id = "loop" + level;
    body = [
      { id: "route" + level, type: "condition", if: "inputs.enter == true", then: id, else: body[0]!.id },
      { id, type: "loop", max_iterations: 1, body }
    ];
  }
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([...body, done], {
    inputs: { enter: { type: "boolean" } }
  })));
  expect(validateAgentFlowWorkflow(workflow)).toEqual({ valid: true, errors: [] });
  const { reachable: reached } = executionReachability(workflow.steps);
  expect(reached.size).toBe(2 * levels + 2);
  expect(reached.has("done")).toBe(true);
});

test("preview retains the BOM of approved UTF-8 evidence", async () => {
  const { inspectionPreview } = await import("../../src/runtime/run_inspection");
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([done])));
  createAgentFlowLifecycleRun(store, { id, workflow });
  const text = "\uFEFFRésumé";
  const artifact = store.writeArtifact({ runId: id, id: "doc", path: "doc.md", kind: "fixture", contentType: "text/plain", content: text });
  expect(inspectionPreview(store, id, "doc.md", artifact.checksum!)).toMatchObject({ text, redacted: false });
});

for (const busyWrites of [1, 3]) test("uncertain receipt survives SQLite contention, retries=" + busyWrites, async () => {
  const program = `exec node -e '
    const fs = require("node:fs");
    const req = JSON.parse(fs.readFileSync(0, "utf8"));
    fs.appendFileSync("trace", req.mode + "\\n");
    if (req.mode === "execute") process.exit(1);
    console.log(JSON.stringify({ id: "ok", verified: true, idempotencyKey: req.idempotencyKey }));
  '`;
  expect((await delivery("message.md", "deny", program)).code).toBe(3);
  const runtime = { config: { configPath: file("installer.yml") } };
  await executeAgentFlowRunAction(store, id, { guard: snapshot().guard, action: "provide_input", answer: "hello" }, runtime);
  const finish = store.finishReceipt.bind(store);
  let writes = 0;
  store.finishReceipt = (run, key, status, result) => {
    if (key.startsWith("external:") && status === "uncertain" && ++writes <= busyWrites) {
      throw Object.assign(new Error("database is locked"), { code: "SQLITE_BUSY" });
    }
    finish(run, key, status, result);
  };
  expect((await executeAgentFlowRunAction(store, id, { guard: snapshot().guard, action: "approve" }, runtime)).status).toBe("paused");
  expect(writes).toBe(Math.min(busyWrites + 1, 3));
  expect(store.recentReceipts(id)[0]?.status).toBe(busyWrites === 1 ? "uncertain" : "running");
  expect((await executeAgentFlowRunAction(store, id, { guard: snapshot().guard, action: "resume" }, runtime)).status).toBe("completed");
  expect(fs.readFileSync(file("trace"), "utf8")).toBe("execute\nreconcile\n");
});

test("run summary search folds Unicode before applying page limits", () => {
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([done], { name: "École" })));
  const other = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([done], { name: "Other" })));
  for (const runId of ["Étude-1", "Étude-2"]) createAgentFlowLifecycleRun(store, { id: runId, workflow });
  for (let index = 0; index < 260; index++) store.createRun({ id: "遠-" + index, workflow: other });
  const first = store.runSummaries({ query: "école", limit: 1 });
  expect(first.map(run => run.id)).toEqual(["Étude-2"]);
  const second = store.runSummaries({ query: "éTuDe", limit: 1, before: [first[0]!.createdAt, first[0]!.id] });
  expect(second.map(run => run.id)).toEqual(["Étude-1"]);
});

test("lease recovery settles a resumed child after promotion without repeating it", async () => {
  const { workflows, childId } = await pausedChild([gate("consent"),
    { id: "record", type: "command", command: "echo once >> trace; echo data > x.md", outputs: ["x.md"] },
    { id: "finish", type: "input_request", question: "Last?", save_as: "x.md", overwrite: true }
  ]);
  await executeAgentFlowRunAction(store, id, { action: "approve", guard: snapshot().guard }, { workflows });
  const upsert = store.upsertStep.bind(store);
  store.upsertStep = input => {
    if (input.runId === id && input.stepId === "call" && input.status === "completed")
      throw Object.assign(new Error("interrupted"), { code: "AGENT_FLOW_RUN_LOCK_LOST" });
    upsert(input);
  };
  await expect(executeAgentFlowRunAction(store, id,
    { action: "provide_input", answer: "ready", guard: snapshot().guard }, { workflows })).rejects.toThrow("interrupted");
  expect(store.getRun(childId)?.status).toBe("completed");
  store.acquireRunLock(id, "run", { ttlMs: 60_000 });
  store.close();
  store = await openAgentFlowRunState({ cwd });
  const result = await executeAgentFlowCommandPipeline(store, id, workflows.get("parent")!,
    undefined, undefined, undefined, undefined, workflows);
  expect(result.status).toBe("completed");
  expect(store.listRuns()).toHaveLength(2);
  expect(store.listSteps(id)).toHaveLength(1);
  expect(store.readArtifact(id, "x.md").content.toString()).toBe("ready");
  expect(fs.readFileSync(file("trace"), "utf8")).toBe("once\n");
});

for (const type of ["loop", "condition"]) test("unsafe classifications pause and resume for " + type, async () => {
  const condition = 'artifacts.failure_classification.kind == "flake"';
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    type === "condition" ? { id: "route", type, if: condition, then: "done", else: "fail" } :
      { id: "repeat", type, max_iterations: 1, until: condition,
        body: [{ id: "work", type: "command", command: "echo once >> trace" }] }, done
  ], { style: "recovery_pipeline" })));
  createAgentFlowLifecycleRun(store, { id, workflow });
  const classify = (kind: string) => store.writeArtifact({
    id: "classification", runId: id, path: "failure-classification.json", kind: "fixture",
    contentType: "application/json", overwrite: true,
    content: JSON.stringify({ kind, confidence: "low", summary: "Triage", recommended_owner: "user",
      safe_to_retry: false, requires_user: true })
  });
  const resume = () => executeAgentFlowRunAction(store, id, { action: "resume", guard: snapshot().guard });
  classify("unknown");
  expect((await executeAgentFlowCommandPipeline(store, id, workflow)).status).toBe("paused");
  expect(store.listFailures(id)[0]?.classification).toBe("failure_classification_unknown");
  expect((await resume()).status).toBe("paused");
  expect(store.listFailures(id)).toHaveLength(2);
  classify("invalid");
  expect((await resume()).status).toBe("paused");
  expect(store.listFailures(id).map(f => f.classification)).toContain("failure_classification_invalid");
  classify("flake");
  expect((await resume()).status).toBe("completed");
  if (type === "loop") expect(fs.readFileSync(file("trace"), "utf8")).toBe("once\n");
});

for (const kind of ["command", "session"]) test.skipIf(process.platform !== "linux" || !fs.existsSync("/usr/bin/flock"))(
  "queued " + kind + " expires while the workspace lock is still held", async () => {
    const { withAgentFlowWorkspaceWriteLock } = await import("../../src/runtime/workspace_lock");
    const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
      { id: "timer", type: "loop", max_duration_seconds: 0.2, max_iterations: 1,
        body: [kind === "command" ? { id: "late", type: "command", command: "touch late" } :
          { id: "late", type: "session_request", session: "writer", prompt: "draft.md", context: { task: "Draft" },
            inputs: [], outputs: ["plan.md"] }] }, done
    ], { sessions: { writer: { provider: "fixture", authority: { can_modify_files: true }, file_scope: { include: ["late"] } } } })));
    fs.writeFileSync(file("draft.md"), "Draft a plan");
    const providers = createAgentFlowSessionProviderRegistry().register("fixture", () => {
      fs.writeFileSync(file("late"), "called");
      return { outputs: { "plan.md": "Draft" } };
    });
    createAgentFlowLifecycleRun(store, { id, workflow });
    const queued = await withAgentFlowWorkspaceWriteLock(cwd, new AbortController().signal, async () => {
      const pending = executeAgentFlowCommandPipeline(store, id, workflow, undefined, providers);
      const settled = await Promise.race([pending.then(() => true), Bun.sleep(800).then(() => false)]);
      return { pending, settled };
    });
    expect(await queued.pending).toMatchObject({ status: "failed", timedOut: true });
    expect(fs.existsSync(file("late"))).toBe(false);
    expect(queued.settled).toBe(true);
    expect(store.latestStepRecoveryState(id, "late")?.status).toBe(kind === "command" ? "failed" : "cancelled");
    expect(store.listFailures(id).some(f => f.classification === "loop_limit")).toBe(true);
  }
);

test("loop cannot succeed if its final evidence read exceeds the deadline", async () => {
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "timer", type: "loop", max_duration_seconds: 0.2, max_iterations: 1, until: "artifacts.check.ok == true",
      body: [{ id: "work", type: "command", command: "true" }] },
    { id: "late", type: "command", command: "touch late" }, done
  ])));
  createAgentFlowLifecycleRun(store, { id, workflow });
  store.writeArtifact({ runId: id, id: "report", path: "check.json", kind: "fixture",
    contentType: "application/json", content: '{"ok":true}' });
  const read = store.readArtifact.bind(store);
  store.readArtifact = (...args) => {
    if (args[1] === "check.json") Bun.sleepSync(250);
    return read(...args);
  };
  expect(await executeAgentFlowCommandPipeline(store, id, workflow)).toMatchObject({ status: "failed", timedOut: true });
  expect(store.listFailures(id).some(f => f.classification === "loop_limit")).toBe(true);
  expect(fs.existsSync(file("late"))).toBe(false);
});

test("deadline during parallel settlement rolls back the whole review group", async () => {
  const workflow = reviewCycle("cancel");
  workflow.steps = [{ id: "timer", type: "loop", max_duration_seconds: 0.2, max_iterations: 1,
    body: [workflow.steps[0]!] }, done];
  createAgentFlowLifecycleRun(store, { id, workflow });
  const patch = store.writeArtifact({ id: "patch", runId: id, path: "patch.md", kind: "fixture", contentType: "text/plain", content: "diff" });
  const handoffs = { left: { evidence: [{ path: "patch.md", checksum: patch.checksum }] } };
  store.updateRun(id, { context: { ...store.getRun(id)!.context, handoffs } });
  const append = store.appendRunEvent.bind(store);
  let publishing = false;
  store.appendRunEvent = (run, event) => {
    append(run, event);
    if (event.stepId === "reviews" && event.type === "step.completed") {
      publishing = true;
      Bun.sleepSync(250);
    }
  };
  const providers = createAgentFlowSessionProviderRegistry().register("fixture", request => ({
    outputs: { [request.outputs[0]!]: JSON.stringify({ status: "approved", findings: [] }) }
  }));
  const result = await executeAgentFlowCommandPipeline(store, id, workflow, undefined, providers);
  expect(publishing).toBe(true);
  expect(result).toMatchObject({ status: "failed", timedOut: true });
  expect(store.getRun(id)?.context.handoffs).toEqual(handoffs);
  expect(store.listEvents(id).filter(e => e.type === "step.completed")).toHaveLength(0);
  for (const name of ["reviews", "left", "right"]) {
    expect(store.latestStepRecoveryState(id, name)?.status).toBe("cancelled");
    expect(store.getArtifact(id, name + ".json")).toBeNull();
  }
});

test("expiry during session output publication rolls back the response", async () => {
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "timer", type: "loop", max_duration_seconds: 0.2, max_iterations: 1,
      body: [{ id: "draft", type: "session_request", session: "writer", prompt: "draft.md",
        context: { task: "Draft" }, inputs: [], outputs: ["plan.md"] }] }, done
  ], { sessions: { writer: { provider: "fixture" } } })));
  fs.writeFileSync(file("draft.md"), "Draft a plan");
  const providers = createAgentFlowSessionProviderRegistry().register("fixture", () => ({ outputs: { "plan.md": "Draft" } }));
  createAgentFlowLifecycleRun(store, { id, workflow });
  const publish = store.writeArtifactsAtomically.bind(store);
  store.writeArtifactsAtomically = inputs => {
    const result = publish(inputs);
    Bun.sleepSync(250);
    return result;
  };
  const result = await executeAgentFlowCommandPipeline(store, id, workflow, undefined, providers);
  expect(result).toMatchObject({ status: "failed", timedOut: true });
  expect(store.getArtifact(id, "plan.md")).toBeNull();
  expect(store.latestStepRecoveryState(id, "draft")?.status).toBe("cancelled");
  expect(store.getSession(id, "writer")?.status).toBe("cancelled");
});

for (const phase of ["direct", "codex", "publication"]) test("MCP respects loop expiry during " + phase, async () => {
  const { createAgentFlowMcpCallRegistry } = await import("../../src/runtime/mcp_call");
  const mediated = phase !== "direct";
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "timer", type: "loop", max_duration_seconds: 0.2, max_iterations: 1, body: [
      { id: "fetch", type: "mcp_call", server: "sample", tool: "read", arguments: {}, outputs: ["out.json"],
        ...(mediated ? { via: "codex", session: "agent" } : {}) }
    ] }, done
  ], { sessions: { agent: { provider: "codex", resume: true } }, limits: { max_frontier_calls: 1 } })));
  createAgentFlowLifecycleRun(store, { id, workflow });
  const patch = store.writeArtifact({ id: "patch", runId: id, path: "patch.md", kind: "fixture", contentType: "text/plain", content: "diff" });
  const handoffs = { agent: { evidence: [{ path: "patch.md", checksum: patch.checksum }] } };
  store.updateRun(id, { context: { ...store.getRun(id)!.context, handoffs } });
  let aborted = false;
  const adapter = async ({ signal }: { signal: AbortSignal }) => {
    if (phase !== "publication") await new Promise<void>(resolve => {
      const timer = setTimeout(resolve, 500);
      signal.addEventListener("abort", () => { clearTimeout(timer); aborted = true; resolve(); });
    });
    return { externalSessionId: "thread", outputs: { "out.json": "{}" }, metadata: { mcpCalls: [
      { server: "sample", tool: "read", arguments: {}, status: "completed", resultHash: "sha256:" + createHash("sha256").update("{}").digest("hex") }
    ] } };
  };
  const providers = createAgentFlowSessionProviderRegistry().register("codex", adapter);
  const mcp = createAgentFlowMcpCallRegistry().register("sample", adapter);
  const append = store.appendRunEvent.bind(store);
  let publishing = false;
  store.appendRunEvent = (run, event) => {
    append(run, event);
    if (phase === "publication" && event.type === "step.completed" && event.stepId === "fetch") {
      publishing = true;
      Bun.sleepSync(250);
    }
  };
  const result = await executeAgentFlowCommandPipeline(store, id, workflow, undefined, providers, mcp);
  expect(result).toMatchObject({ status: "failed", timedOut: true });
  expect(phase === "publication" ? publishing : aborted).toBe(true);
  expect(store.getArtifact(id, "out.json")).toBeNull();
  expect(store.getRun(id)?.context.handoffs).toEqual(handoffs);
  expect(store.latestStepRecoveryState(id, "fetch")?.status).toBe("cancelled");
  if (mediated) expect(store.getSession(id, "agent")?.status).toBe("cancelled");
});

test("simulated receipt evidence uses the live JSON size without a trailing newline", () => {
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "consent", type: "approval", reviewer: "human", artifacts: ["message.md"], on_approve: "send" },
    { id: "send", type: "external_action", integration: "post", artifacts: ["message.md"], approval: "consent", output: "sent.json" },
    { id: "review", type: "approval", reviewer: "human", artifacts: ["sent.json"], on_approve: "publish" },
    { id: "publish", type: "external_action", integration: "post", artifacts: ["sent.json"], approval: "review" }, done
  ])));
  const simulate = (size: number) => simulateAgentFlowWorkflow(workflow, {
    artifacts: { "message.md": "hello" }, steps: { consent: { input: "approve" }, review: { input: "approve" },
      send: { outputs: { "sent.json": { id: "x".repeat(size - 9) } } } }
  });
  expect(simulate(2_097_152).status).toBe("completed");
  expect(simulate(2_097_153).status).toBe("unresolved");
}, 15_000);

test("an isolated adapter cannot override an HTTP target in doctor or at run time", async () => {
  const program = file("wrapper");
  fs.writeFileSync(program, '#!/bin/sh\necho \'{"outputs":{"plan.md":"result"}}\'', { mode: 0o700 });
  const configPath = file("installer.yml");
  const select = (target: string) => write(".agent-flow.yml", { version: 1,
    providers: { writer: { kind: "frontier", target } }, integrations: { writer: "wrapper" } });
  write("installer.yml", { version: 1, targets: {
    native: { driver: "codex-cli", kind: "frontier", model: "base", enabled: true },
    remote: { driver: "openai-responses", kind: "frontier", model: "remote", api_key_env: "AF_EXAMPLE_MODEL", enabled: true }
  }, integration_targets: { wrapper: { driver: "isolated", program } } });
  select("remote");
  const doctor = await cli("providers", "doctor", "--config", configPath);
  expect(doctor.code, doctor.output).toBe(2);
  expect(doctor.output).toMatch(/isolated.*native/i);
  select("native");
  fs.writeFileSync(file("prompt.md"), "Write a plan.");
  write("flow.yml", definition([{ id: "draft", type: "session_request", session: "author",
    prompt: "prompt.md", context: { task: "Draft" }, inputs: [], outputs: ["plan.md"] }], { limits: { max_frontier_calls: 2 },
    sessions: { author: { provider: "writer" } } }));
  const run = await cli("run", "flow.yml", "--id", id, "--config", configPath, "--provider", "writer=remote");
  expect(run.code, run.output).toBe(1);
  expect(run.output).toMatch(/isolated.*native/i);
  expect(store.getRun(id)).toBeNull();
});

test("a paused fallthrough never repeats the allowed failure it consumed", async () => {
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "loop", type: "loop", max_iterations: 2, body: [
      { id: "first", type: "command", command: "echo once >> trace; exit 1", on_failure: { then: "continue", allowed: true } },
      { id: "second", type: "command", command: "true" }
    ] }, done
  ], { style: "recovery_pipeline", limits: { max_step_attempts: { second: 1 } } })));
  expect(validateAgentFlowWorkflow(workflow)).toEqual({ valid: true, errors: [] });
  createAgentFlowLifecycleRun(store, { id, workflow });
  expect((await executeAgentFlowCommandPipeline(store, id, workflow)).status).toBe("paused");
  expect(store.listFailures(id).at(-1)?.classification).toBe("routing_limit");
  for (let n = 0; n < 2; n++) {
    expect((await executeAgentFlowRunAction(store, id, { guard: snapshot().guard, action: "resume" })).status).toBe("paused");
    expect(fs.readFileSync(file("trace"), "utf8")).toBe("once\nonce\n");
    expect(store.latestStepRecoveryState(id, "first")?.attempt).toBe(2);
  }
});

test("retried blocking consultation does not replay a later completed command", async () => {
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "consult", type: "consult", from: "author", to: "designer", question: "Does this patch handle empty and failure states?", blocking: true,
      artifacts: ["patch.md"], output: "advice.json" },
    { id: "work", type: "command", command: "echo once >> trace" }, done
  ], { style: "collaborative", collaboration: { enabled: true }, sessions: {
    author, designer: { provider: "fixture", role: "designer", authority: { can_block: true } }
  } })));
  expect(validateAgentFlowWorkflow(workflow)).toEqual({ valid: true, errors: [] });
  createAgentFlowLifecycleRun(store, { id, workflow });
  store.writeArtifact({ id: "patch", runId: id, path: "patch.md", kind: "fixture", contentType: "text/plain", content: "diff" });
  let requests = 0;
  const sessionProviders = createAgentFlowSessionProviderRegistry().register("fixture", () => {
    const blocking = ++requests === 1;
    return { outputs: { "advice.json": JSON.stringify({
      status: blocking ? "blocked" : "advice", blocking, summary: "Check", recommendations: []
    }) } };
  });
  expect(await executeAgentFlowCommandPipeline(store, id, workflow, undefined, sessionProviders)).toMatchObject({ resultStatus: "blocked" });
  const append = store.appendRunEvent.bind(store);
  store.appendRunEvent = (run, event) => {
    append(run, event);
    if (event.type === "step.completed" && event.stepId === "work") {
      store.appendRunEvent = append;
      store.transitionRunWithEvent(run, { status: "paused", allowedFrom: ["running"], event: { type: "run.paused" } });
    }
  };
  const resume = () => executeAgentFlowRunAction(store, id, { guard: snapshot().guard, action: "resume" }, { sessionProviders });
  expect((await resume()).status).toBe("paused");
  expect(store.latestStepRecoveryState(id, "work")?.status).toBe("completed");
  expect((await resume()).status).toBe("completed");
  expect(requests).toBe(2);
  expect(fs.readFileSync(file("trace"), "utf8")).toBe("once\n");
});

test("overview prefers the current resolver over the declared reviewer", () => {
  const workflow = reviewCycle("cancel");
  workflow.steps = [{ id: " review ", type: "review", reviewer: " left ", subject: "author",
    artifacts: ["patch.md"], outputs: ["left.json"] }];
  createAgentFlowLifecycleRun(store, { id, workflow });
  store.transitionRunWithEvent(id, { status: "running", allowedFrom: ["pending"], event: { type: "run.started" } });
  store.updateRun(id, { currentStepId: "review" });
  expect(buildAgentFlowRunInspectionOverview(store, id).provider).toBe("fixture");
  store.claimSession({ runId: id, id: "arbiter", stepId: "review", provider: "decider", status: "running" });
  expect(buildAgentFlowRunInspectionOverview(store, id).provider).toBe("decider");
});

test("corrected reviewer guards leave the first provider attempt available", async () => {
  const workflow = reviewCycle("cancel");
  workflow.style = "recovery_pipeline";
  workflow.steps = [workflow.steps[0]!];
  Object.assign((workflow.steps[0]!.steps as object[])[1]!, {
    short_circuit_if: ["risk.high == true", "failures.right.attempts >= 1"]
  });
  expect(validateAgentFlowWorkflow(workflow)).toEqual({ valid: true, errors: [] });
  createAgentFlowLifecycleRun(store, { id, workflow });
  store.writeArtifact({ id: "patch", runId: id, path: "patch.md", kind: "fixture", contentType: "text/plain", content: "diff" });
  const risk = (high: boolean) => store.writeArtifact({ id: "risk", runId: id, path: "risk.json",
    kind: "fixture", contentType: "application/json", content: JSON.stringify({ high }), overwrite: true });
  const calls: string[] = [];
  const sessionProviders = createAgentFlowSessionProviderRegistry().register("fixture", request => {
    calls.push(request.sessionId);
    return { outputs: { [request.outputs[0]!]: JSON.stringify({ status: "approved", findings: [] }) } };
  });
  risk(true);
  expect((await executeAgentFlowCommandPipeline(store, id, workflow, undefined, sessionProviders)).status).toBe("paused");
  expect(calls).toEqual([]);
  risk(false);
  const result = await executeAgentFlowRunAction(store, id, { action: "resume", guard: snapshot().guard }, { sessionProviders });
  expect(result.status).toBe("completed");
  expect(calls.sort()).toEqual(["left", "right"]);
  expect(store.latestStepRecoveryState(id, "right")?.attempt).toBe(1);
});

test("isolated native wrappers receive recovery requests and return a structured decision", async () => {
  const program = file("wrapper");
  write(".agent-flow.yml", { version: 1, providers: { fixer: { target: "model", kind: "frontier" } }, integrations: { fixer: "wrapper" } });
  write("installer.yml", { version: 1, targets: { model: { driver: "codex-cli", kind: "frontier", model: "base", enabled: true } },
    integration_targets: { wrapper: { driver: "isolated", program } } });
  fs.writeFileSync(program, '#!/usr/bin/env node\nconst req=JSON.parse(require("node:fs").readFileSync(0,"utf8"));\n' +
    'console.log(JSON.stringify({outputs:{},recovery_status:req.kind==="recovery"?"remediated":"unresolved"}));', { mode: 0o700 });
  fs.writeFileSync(file("repair.md"), "Review the failure.");
  write("flow.yml", definition([{ id: "work", type: "command", command: "false", on_failure: {
    route_to: { session: "helper", prompt: "repair.md" },
    on_remediated: { then: "complete" }, on_unresolved: { then: "fail" } } }
  ], { style: "recovery_pipeline", sessions: { helper: { provider: "fixer", resume: false } },
    limits: { max_frontier_calls: 1, max_recovery_cycles: 1 } }));
  const run = await cli("run", "flow.yml", "--id", id, "--config", file("installer.yml"));
  expect(run.code, run.output).toBe(0);
  expect(store.getRun(id)?.status).toBe("completed");
});

test("parallel overview lists distinct running providers in member order", () => {
  const workflow = reviewCycle("cancel");
  createAgentFlowLifecycleRun(store, { id, workflow });
  store.transitionRunWithEvent(id, { status: "running", allowedFrom: ["pending"], event: { type: "run.started" } });
  store.updateRun(id, { currentStepId: "reviews" });
  for (const [name, provider] of [["right", "local"], ["left", "frontier"]] as const)
    store.claimSession({ runId: id, id: name, stepId: name, provider, status: "running" });
  expect(buildAgentFlowRunInspectionOverview(store, id).provider).toBe("frontier, local");
  store.upsertSession({ runId: id, id: "left", stepId: "left", provider: "frontier", status: "waiting" });
  expect(buildAgentFlowRunInspectionOverview(store, id).provider).toBe("local");
});

test("cycle validation follows successful pause continuations unless pause is a named target", async () => {
  const steps = [{ id: "one", type: "command", command: "touch ran", then: "pause" },
    { id: "two", type: "command", command: "touch late", then: "one" }];
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition(steps)));
  expect(validateAgentFlowWorkflow(workflow).errors.map(e => e.code)).toContain("workflow.control_flow.cycle.unbounded");
  write("flow.yml", definition(steps));
  expect((await cli("run", "flow.yml", "--id", id)).code).toBe(2);
  expect(fs.existsSync(file("ran"))).toBe(false);
  workflow.steps.push({ ...done, id: "pause" });
  expect(validateAgentFlowWorkflow(workflow)).toEqual({ valid: true, errors: [] });
});

test("serial reviewers awaiting atomic publication are excluded from active providers", async () => {
  const workflow = reviewCycle("cancel");
  workflow.steps = [{ ...workflow.steps[0]!, max_concurrency: 1 }];
  workflow.sessions!.left!.provider = "first";
  workflow.sessions!.right!.provider = "second";
  createAgentFlowLifecycleRun(store, { id, workflow });
  store.writeArtifact({ id: "patch", runId: id, path: "patch.md", kind: "fixture", contentType: "text/plain", content: "diff" });
  const observed: Array<string | null> = [];
  const providers = createAgentFlowSessionProviderRegistry();
  for (const provider of ["first", "second"]) providers.registerConfigured({
    name: provider, kind: "local", target: provider, driver: "openai-compatible", model: "test", fingerprint: provider
  }, request => {
    observed.push(buildAgentFlowRunInspectionOverview(store, id).provider);
    expect(store.getArtifact(id, "left.json")).toBeNull();
    return { outputs: { [request.outputs[0]!]: JSON.stringify({ status: "approved", findings: [] }) } };
  });
  expect((await executeAgentFlowCommandPipeline(store, id, workflow, undefined, providers)).status).toBe("completed");
  expect(observed).toEqual(["first", "second"]);
  expect(store.getArtifact(id, "left.json")).not.toBeNull();
});

test("plain resume recovers an abandoned delivery lease and rejects an active executor", async () => {
  const program = `exec node -e '
    const fs = require("node:fs");
    const {mode, idempotencyKey} = JSON.parse(fs.readFileSync(0, "utf8"));
    fs.appendFileSync("trace", mode + "\\n");
    console.log(JSON.stringify({ id: "one", verified: true, idempotencyKey }));
  '`;
  const configPath = file("installer.yml");
  expect((await delivery("message.md", "deny", program)).code).toBe(3);
  expect((await cli("resume", id, "--config", configPath, "--answer", "hello")).code).toBe(3);
  // Lose the executor between the remote effect and the local receipt commit.
  store.settleExternalReceipt = async () => {
    const lost = Object.assign(new Error("interrupted"), { code: "AGENT_FLOW_RUN_LOCK_LOST" });
    store.runLockInterruption = () => { throw lost; };
    throw lost;
  };
  await expect(executeAgentFlowRunAction(store, id, { action: "approve", guard: snapshot().guard },
    { config: { configPath } })).rejects.toThrow("interrupted");
  expect(store.getRun(id)?.status).toBe("running");
  expect(store.recentReceipts(id)[0]?.status).toBe("running");
  store.acquireRunLock(id, "run", { ttlMs: 60_000 });
  const resume = () => cli("resume", id, "--config", configPath);
  const blocked = await resume();
  expect(blocked.output).toContain("locked");
  expect(fs.readFileSync(file("trace"), "utf8")).toBe("execute\n");
  store.close();
  store = await openAgentFlowRunState({ cwd });
  const recovered = await resume();
  expect(recovered.code, recovered.output).toBe(0);
  expect(fs.readFileSync(file("trace"), "utf8")).toBe("execute\nreconcile\n");
  expect(store.recentReceipts(id)[0]?.status).toBe("completed");
  expect(store.getArtifact(id, "sent.json")).not.toBeNull();
});

for (const type of ["review", "approval"]) test("handoff evidence appears once in the generated " + type + " prompt", async () => {
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "pass", type: "handoff", from: "author", to: "reader", artifacts: ["plan.md", "audit.md"] },
    { id: "check", type, reviewer: "reader", artifacts: ["plan.md"],
      ...(type === "review" ? { subject: "author", outputs: ["decision.json"] } : { output: "decision.json" }) }, done
  ], { style: "collaborative", collaboration: { enabled: true }, sessions: { author, reader: reviewer } })));
  createAgentFlowLifecycleRun(store, { id, workflow });
  for (const name of ["plan.md", "audit.md"]) {
    store.writeArtifact({ id: name, runId: id, path: name, kind: "fixture", contentType: "text/plain", content: name });
  }
  let prompt = "";
  const providers = createAgentFlowSessionProviderRegistry().register("fixture", request => {
    prompt = request.prompt.content;
    expect(request.inputs.map(input => input.path)).toEqual(["plan.md", "audit.md"]);
    return { outputs: { "decision.json": JSON.stringify(type === "review"
      ? { status: "approved", findings: [] } : { status: "approved", decision: "Reviewed both." }) } };
  });
  expect((await executeAgentFlowCommandPipeline(store, id, workflow, undefined, providers)).status).toBe("completed");
  expect(prompt.match(/(?:plan|audit)\.md/g)).toEqual(["plan.md", "audit.md"]);
});

test("inspector returns a retryable conflict when the approval runtime is unavailable", async () => {
  const configPath = file("installer.yml");
  expect((await delivery("message.md")).code).toBe(3);
  expect((await cli("resume", id, "--config", configPath, "--answer", "hello")).code).toBe(3);
  const server = await startAgentFlowRunInspectionApi({ cwd, port: 0, actionRuntime: { config: { configPath } } });
  try {
    const headers = { "x-agent-flow-token": server.token, "x-agent-flow-run-id": id, "content-type": "application/json" };
    const url = server.url + "/api/run/actions";
    const { guard } = await (await fetch(url, { headers })).json();
    const approve = () => fetch(url, { method: "POST", headers, body: JSON.stringify({ action: "approve", guard }) });
    const config = fs.readFileSync(configPath);
    for (const fault of ["invalid", "missing"]) {
      if (fault === "invalid") fs.writeFileSync(configPath, "secret-config-marker: [");
      else fs.renameSync(file("post"), file("disabled"));
      const response = await approve();
      const body = await response.json();
      expect(response.status, JSON.stringify(body)).toBe(409);
      expect(body.code).toBe("AGENT_FLOW_ACTION_RUNTIME");
      expect(body.error).not.toContain("secret-config-marker");
      expect(body.error).not.toContain(cwd);
      expect(store.listApprovals(id)[0]?.status).toBe("requested");
      expect(fs.existsSync(file("trace"))).toBe(false);
      if (fault === "invalid") fs.writeFileSync(configPath, config);
      else fs.renameSync(file("disabled"), file("post"));
    }
    expect((await approve()).status).toBe(200);
    expect(store.getRun(id)?.status).toBe("completed");
  } finally {
    await server.close();
  }
});

test("preflight follows jumps into loops under nested parallel branches before any effects", async () => {
  const { executionBlockers } = await import("../../src/runtime/validation");
  const unsupported = { id: "split", type: "parallel", strategy: "fail_fast",
    steps: [{ id: "worker", type: "command", command: "true" }] };
  const loop = { id: "repeat", type: "loop", session: "worker", max_iterations: 1, body: [unsupported] };
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "start", type: "command", command: "touch first", then: "repeat" },
    { id: "outer", type: "parallel", strategy: "fail_fast", branches: [
      { id: "inner", type: "parallel", session: "worker", strategy: "fail_fast", branches: [loop] }
    ] }
  ], { sessions: { worker: { provider: "fixture" } } })));
  expect(validateAgentFlowWorkflow(workflow)).toEqual({ valid: true, errors: [] });
  expect(executionBlockers(workflow)).toEqual(["Workflow guard-check step split (parallel) is simulation-only."]);
  createAgentFlowLifecycleRun(store, { id, workflow });
  await expect(executeAgentFlowCommandPipeline(store, id, workflow)).rejects.toMatchObject({ code: "AGENT_FLOW_EXECUTION_UNSUPPORTED" });
  expect(fs.existsSync(file("first"))).toBe(false);
  workflow.steps[0]!.then = "complete";
  expect(executionBlockers(workflow)).toEqual([]);
});

test("expired successful pause settles the enclosing loop before charging the next step", async () => {
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "repeat", type: "loop", max_iterations: 2, max_duration_seconds: 60, body: [
      { id: "gate", type: "manual_gate", message: "Proceed?", options: ["yes", "cancel"], then: "pause" },
      { id: "again", type: "result", status: "continue" }
    ] }, done
  ], { style: "recovery_pipeline", limits: { max_step_attempts: { again: 1 } } })));
  createAgentFlowLifecycleRun(store, { id, workflow });
  expect((await executeAgentFlowCommandPipeline(store, id, workflow)).status).toBe("paused");
  const choose = () => executeAgentFlowRunAction(store, id, { action: "choose", outcome: "yes", guard: snapshot().guard });
  const resume = () => executeAgentFlowRunAction(store, id, { action: "resume", guard: snapshot().guard });
  expect((await choose()).status).toBe("paused");
  expect((await resume()).snapshot.waiting?.stepId).toBe("gate");
  expect((await choose()).status).toBe("paused");
  store.upsertStep({ runId: id, stepId: "repeat", attempt: 1, status: "running",
    input: { type: "loop" }, output: { iteration: 2, startedAt: Date.now() - 90_000 } });
  expect((await resume()).status).toBe("failed");
  expect(store.listFailures(id).map(entry => entry.classification)).toEqual(["loop_limit"]);
  expect(store.latestStepRecoveryState(id, "again")?.attempt).toBe(1);
});

for (const explicit of [false, true]) test("loop timeout precedes the next step limit, explicit=" + explicit, async () => {
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "repeat", type: "loop", max_iterations: 2, max_duration_seconds: 60, body: [
      { id: "work", type: "command", command: "true", ...(explicit ? { then: "again" } : {}) },
      { id: "again", type: "result", status: "continue" }
    ] }, done
  ], { style: "recovery_pipeline", limits: { max_step_attempts: { again: 1 } } })));
  createAgentFlowLifecycleRun(store, { id, workflow });
  const append = store.appendRunEvent.bind(store);
  let completed = 0;
  store.appendRunEvent = (runId, event) => {
    const result = append(runId, event);
    if (event.stepId === "work" && event.type === "step.completed" && ++completed === 2) {
      store.upsertStep({ runId, stepId: "repeat", attempt: 1, status: "running",
        input: { type: "loop" }, output: { iteration: 2, startedAt: Date.now() - 90_000 } });
    }
    return result;
  };
  expect((await executeAgentFlowCommandPipeline(store, id, workflow)).status).toBe("failed");
  expect(completed).toBe(2);
  expect(store.listFailures(id).map(entry => entry.classification)).toEqual(["loop_limit"]);
});

test("manual gate graph resolves implicit choices to named steps without spurious fallthrough", async () => {
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "gate", type: "manual_gate", message: "Which route?", options: ["failed", "completed", "cancel", "paused"] },
    { ...done, id: "unreachable" },
    ...["fail", "complete", "cancel", "paused"].map(id => ({ id, type: "command", command: "true", then: "done" })), done
  ])));
  expect(validateAgentFlowWorkflow(workflow)).toEqual({ valid: true, errors: [] });
  const edges = buildAgentFlowWorkflowGraph(workflow).edges.filter(edge => edge.from === "gate");
  expect(edges).toHaveLength(4);
  for (const [label, to] of [["failed", "fail"], ["completed", "complete"], ["cancel", "cancel"], ["paused", "terminal:paused"]]) {
    expect(edges).toContainEqual({ from: "gate", kind: "option", label, to });
  }
  createAgentFlowLifecycleRun(store, { id, workflow });
  expect((await executeAgentFlowCommandPipeline(store, id, workflow)).status).toBe("paused");
  const result = await executeAgentFlowRunAction(store, id, { action: "choose", outcome: "failed", guard: snapshot().guard });
  expect(result.status).toBe("completed");
  expect(result.completedSteps).toContain("fail");
});

test("preflight blocks fallthrough into an untyped parallel branch", async () => {
  const { executionBlockers } = await import("../../src/runtime/validation");
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "loop", type: "loop", max_iterations: 1, body: [
      { id: "first", type: "command", command: "touch first", then: "branch" },
      { id: "split", type: "parallel", strategy: "fail_fast", branches: [
        { id: "branch", type: "command", command: "touch branch", session: "s" },
        { id: "untyped", session: "s" }
      ] }
    ] }
  ], { sessions: { s: { provider: "fixture" } } })));
  expect(validateAgentFlowWorkflow(workflow)).toEqual({ valid: true, errors: [] });
  const blockers = executionBlockers(workflow);
  expect(blockers.join(" ")).toContain("untyped");
  expect(simulateAgentFlowWorkflow(workflow, {}).executionBlockers).toEqual(blockers);
  createAgentFlowLifecycleRun(store, { id, workflow });
  await expect(executeAgentFlowCommandPipeline(store, id, workflow)).rejects.toMatchObject({ code: "AGENT_FLOW_EXECUTION_UNSUPPORTED" });
  expect(fs.existsSync(file("first"))).toBe(false);
  expect(fs.existsSync(file("branch"))).toBe(false);
  const split = (workflow.steps[0]!.body as { branches?: object[] }[])[1]!;
  Object.assign(split.branches![0]!, { then: "complete" });
  expect(executionBlockers(workflow)).toEqual([]);
});

test("plain resume recovers a pending successful continuation without replaying the command", async () => {
  write("flow.yml", definition([
    { id: "first", type: "command", command: "echo first >> trace", then: "pause" },
    { id: "second", type: "command", command: "echo second >> trace" }
  ]));
  expect((await cli("run", "flow.yml", "--id", id)).code).toBe(3);
  store.acquireRunLock(id, "run", { ttlMs: 60_000 });
  const { run } = store.transitionRunWithEvent(id, { status: "pending", allowedFrom: ["paused"], event: { type: "run.resume" } });
  expect(run.currentStepId).toBeNull();
  store.close();
  store = await openAgentFlowRunState({ cwd });
  const result = await cli("resume", id);
  expect(result.code, result.output).toBe(0);
  expect(fs.readFileSync(file("trace"), "utf8")).toBe("first\nsecond\n");
});

test("isolated reviewers receive only losslessly decodable UTF-8 evidence", async () => {
  const { isolatedAdapter } = await import("../../src/runtime/integrations");
  const program = file("review");
  fs.writeFileSync(program, '#!/bin/sh\ncat > "' + file("trace") + '"\necho \'{"outputs":{}}\'\n', { mode: 0o700 });
  const adapter = isolatedAdapter({ driver: "isolated", program, settings: {} },
    { kind: "frontier", driver: "codex-cli", enabled: true, model: "test" });
  let serialized = false;
  const send = async (content: Buffer, assertActive?: () => void) => adapter({
    assertActive,
    runId: id, stepId: "review", sessionId: "reader", provider: "model", kind: "review", resume: false,
    prompt: { path: "review.md", content: "Check", checksum: "example" }, signal: new AbortController().signal,
    inputs: [{ path: "plan.md", content, checksum: createHash("sha256").update(content).digest("hex"), contentType: "text/plain" }],
    outputs: Object.assign([] as string[], { toJSON() { serialized = true; return []; } })
  });
  await expect(send(Buffer.from([0xc3, 0x28]))).rejects.toThrow();
  await expect(send(Buffer.from("valid"), () => {
    if (serialized) throw new Error("deadline expired");
  })).rejects.toThrow("deadline expired");
  expect(fs.existsSync(file("trace"))).toBe(false);
  const evidence = "\uFEFFcafé";
  await send(Buffer.from(evidence));
  expect(JSON.parse(fs.readFileSync(file("trace"), "utf8")).inputs[0].content).toBe(evidence);
});

test("cancellation summaries count a parallel group once after its members finish", async () => {
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([done])));
  createAgentFlowLifecycleRun(store, { id, workflow });
  store.transitionRunWithEvent(id, { status: "running", allowedFrom: ["pending"], event: { type: "run.started" } });
  for (const stepId of ["left", "right", "reviews"]) {
    store.appendRunEvent(id, { type: "step.completed", stepId, payload: stepId === "reviews" ? {} : { parentStepId: "reviews" } });
  }
  expect((await cli("cancel", id)).code).toBe(0);
  expect(store.readArtifact(id, "final-summary.md").content.toString().split("\n").filter(line => line.startsWith("- "))).toEqual(["- reviews"]);
});

for (const parallel of [false, true]) test("simulation detects overwritten unmaterialized handoff evidence, parallel=" + parallel, () => {
  const workflow = reviewCycle("cancel");
  const group = workflow.steps[0]!;
  const first = { id: "first", type: "command", command: "echo original > patch.md", outputs: ["patch.md"] };
  workflow.steps = [
    first, { id: "transfer", type: "handoff", from: "author", to: "left", artifacts: ["patch.md"] },
    { ...first, id: "edit", command: "echo revision > patch.md", overwrite: true },
    parallel ? group : (group.steps as typeof workflow.steps)[0]!, done
  ];
  expect(validateAgentFlowWorkflow(workflow)).toEqual({ valid: true, errors: [] });
  const approved = { status: "approved", findings: [] };
  const simulate = (outputs: string[] | Record<string, string>) => simulateAgentFlowWorkflow(workflow, { steps: {
    first: { outputs }, ...(workflow.steps.some(step => step.id === "edit") ? { edit: { outputs } } : {}),
    left: { outputs: { "left.json": approved } },
    ...(parallel ? { right: { outputs: { "right.json": approved } } } : {})
  } });
  const changed = simulate(["patch.md"]);
  expect(changed.status).not.toBe("completed");
  expect(changed.availableArtifacts).not.toContain("left.json");
  expect(changed.availableArtifacts).not.toContain("right.json");
  expect(simulate({ "patch.md": "same bytes" }).status).toBe("completed");
  workflow.steps.splice(2, 1);
  expect(simulate(["patch.md"]).status).toBe("completed");
});

test("simulation withholds sensitive external receipts before downstream use", () => {
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "approve", type: "approval", reviewer: "human", artifacts: ["message.md"], on_approve: "send" },
    { id: "send", type: "external_action", integration: "post", artifacts: ["message.md"], approval: "approve", output: "sent.json" },
    done
  ], { policies: { sensitive_inputs: "allow" } })));
  const receipt = { id: "one", verified: true, password: "hidden-value" };
  for (const value of [receipt, JSON.stringify(receipt)]) {
    const result = simulateAgentFlowWorkflow(workflow, { artifacts: { "message.md": "hello" },
      steps: { approve: { input: "approve" }, send: { outputs: { "sent.json": value } } } });
    expect(result.status).toBe("unresolved");
    expect(result.visitedSteps.at(-1)).toMatchObject({ id: "send", outcome: "failed" });
    expect(result.availableArtifacts).not.toContain("sent.json");
    expect(JSON.stringify(result)).not.toContain("hidden-value");
  }
});

for (const field of ["branches", "steps"]) test("normalized parallel review graph joins " + field, async () => {
  const workflow = reviewCycle("cancel");
  const group = workflow.steps[0]!;
  const members = group.steps as typeof workflow.steps;
  workflow.steps = [{ id: "reviews", type: " parallel ", strategy: "fail_fast",
    [field]: members.map(member => ({ ...member, session: member.reviewer, type: " review " })) }, done];
  expect(validateAgentFlowWorkflow(workflow)).toEqual({ valid: true, errors: [] });
  const graph = buildAgentFlowWorkflowGraph(workflow);
  expect((await import("../../src/runtime/validation")).executionBlockers(workflow)).toEqual([]);
  expect(graph.edges.filter(edge => edge.kind === "branch").map(edge => edge.to)).toEqual(["left", "right"]);
  expect(graph.edges.filter(edge => edge.kind === "join").map(edge => edge.to)).toEqual(["done", "done"]);
  expect(graph.edges.some(edge => edge.from === "left" && edge.to === "right")).toBe(false);
  const approved = { status: "approved", findings: [] };
  const simulation = simulateAgentFlowWorkflow(workflow, { artifacts: { "patch.md": "patch" }, steps: {
    left: { outputs: { "left.json": approved } }, right: { outputs: { "right.json": approved } }
  } });
  expect(simulation.status, JSON.stringify(simulation)).toBe("completed");
  createAgentFlowLifecycleRun(store, { id, workflow });
  store.writeArtifact({ id: "patch", runId: id, path: "patch.md", content: "patch", kind: "fixture", contentType: "text/plain" });
  const providers = createAgentFlowSessionProviderRegistry().register("fixture", request => ({
    outputs: { [request.outputs[0]!]: JSON.stringify({ status: "approved", findings: [] }) }
  }));
  expect((await executeAgentFlowCommandPipeline(store, id, workflow, undefined, providers)).status).toBe("completed");
});

test("standalone provider factory honors the isolated binding", async () => {
  const { loadAgentFlowProviderCatalog, createAgentFlowConfiguredProviderAdapter } = await import("../../src/runtime");
  const program = file("isolated");
  write(".agent-flow.yml", { version: 1, providers: { writer: { target: "model", kind: "frontier" } }, integrations: { writer: "wrap" } });
  write("installer.yml", { version: 1, targets: { model: { driver: "codex-cli", kind: "frontier", model: "test", enabled: true } },
    integration_targets: { wrap: { driver: "isolated", program } } });
  fs.writeFileSync(program, '#!/bin/sh\ncat > "' + file("trace") + '"\necho \'{"outputs":{"plan.md":"isolated"}}\'\n', { mode: 0o700 });
  const catalog = loadAgentFlowProviderCatalog({ cwd, configPath: file("installer.yml") });
  const adapter = createAgentFlowConfiguredProviderAdapter(catalog.bindings.writer!, { env: { PATH: file("empty") } });
  const request = { runId: id, stepId: "write", sessionId: "author", provider: "writer", resume: false,
    prompt: { path: "draft.md", content: "Write", checksum: "test" }, inputs: [], outputs: ["plan.md"],
    signal: new AbortController().signal };
  adapter.preflight?.(request);
  expect((await adapter(request)).outputs).toEqual({ "plan.md": "isolated" });
  expect(JSON.parse(fs.readFileSync(file("trace"), "utf8")).model).toBe("test");
});

for (const phase of ["receipt", "finalization"]) test("receipt recovery after a local write error in " + phase, async () => {
  const { AgentFlowRunStateError } = await import("../../src/runtime");
  const program = `exec node -e '
    const fs = require("node:fs");
    const { mode, idempotencyKey } = JSON.parse(fs.readFileSync(0, "utf8"));
    fs.appendFileSync("trace", mode + "\\n");
    console.log(JSON.stringify({ id: "one", verified: true, idempotencyKey }));
  '`;
  expect((await delivery("message.md", "deny", program)).code).toBe(3);
  const runtime = { config: { configPath: file("installer.yml") } };
  await executeAgentFlowRunAction(store, id, { action: "provide_input", guard: snapshot().guard, answer: "hello" }, runtime);
  const settle = store.settleExternalReceipt.bind(store);
  const append = store.appendRunEvent.bind(store);
  if (phase === "receipt") store.settleExternalReceipt = async () => { throw new Error("local I/O error"); };
  else store.appendRunEvent = (runId, event) => {
    if (event.type === "step.completed" && event.stepId === "send")
      throw new AgentFlowRunStateError("write failed", "AGENT_FLOW_RUN_STATE_WRITE");
    return append(runId, event);
  };
  const result = await executeAgentFlowRunAction(store, id, { action: "approve", guard: snapshot().guard }, runtime);
  store.settleExternalReceipt = settle;
  store.appendRunEvent = append;
  expect(result.status).toBe("paused");
  expect(store.getArtifact(id, "sent.json")).toBeNull();
  expect(store.recentReceipts(id)[0]?.status).toBe(phase === "receipt" ? "running" : "completed");
  expect((await executeAgentFlowRunAction(store, id, { action: "resume", guard: snapshot().guard }, runtime)).status).toBe("completed");
  expect(store.getArtifact(id, "sent.json")).not.toBeNull();
  expect(fs.readFileSync(file("trace"), "utf8")).toBe(phase === "receipt" ? "execute\nreconcile\n" : "execute\n");
});

for (const interrupted of [false, true, "running", "paused", "run", "inherited"]) test("parent restores the child fixture override, interrupted=" + interrupted, async () => {
  const writeStep = (id: string, output: string) => ({ id, type: "session_request", session: "writer",
    prompt: "prompt.md", inputs: [], context: { task: "write" }, outputs: [output] });
  const sessions = { writer: { provider: "fixture" } };
  const child = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    gate("a"), interrupted ? { id: "delay", type: "command", command: "true", then: "pause" } : gate("b"), writeStep("draft", "x.md")],
    { name: "child", sessions })));
  const parent = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "call", type: "workflow", workflow: "child", inputs: {}, outputs: ["x.md"] }, writeStep("finish", "y.md")
  ], { sessions })));
  const workflows = createAgentFlowWorkflowRegistry().register(parent.name, parent).register(child.name, child);
  for (const name of ["parent", "child"]) write(name + ".json", { steps: {
    draft: { outputs: { "x.md": name } }, finish: { outputs: { "y.md": name } }
  } });
  fs.writeFileSync(file("prompt.md"), "Write.");
  createAgentFlowLifecycleRun(store, { id, workflow: parent, context: { cliFixturePath: file("parent.json") } });
  await executeAgentFlowCommandPipeline(store, id, parent, undefined, undefined, undefined, undefined, workflows);
  const childId = snapshot().waiting!.childRunId!;
  const direct = await cli("resume", childId, "--outcome", "approve", "--fixture", file("child.json"));
  expect(direct.code, direct.output).toBe(3);
  expect(store.getRun(childId)?.context.cliFixturePath).toBe(file("child.json"));
  if (interrupted) {
    const { waiting: _waiting, ...context } = store.getRun(id)!.context;
    store.updateRun(id, { context, currentStepId: "call" });
    store.upsertStep({ runId: id, stepId: "call", attempt: 1, status: "paused", output: { childRunId: childId } });
    expect(store.getRun(childId)?.context.waiting).toBeUndefined();
    if (interrupted === "running" || interrupted === "paused" || interrupted === "run" || interrupted === "inherited") {
      store.acquireRunLock(childId, "run", { ttlMs: 60_000 });
      store.transitionRunWithEvent(childId, { status: "running", allowedFrom: ["paused"], event: { type: "run.resume" } });
      store.updateRun(childId, { currentStepId: "draft" });
      store.upsertStep({ runId: childId, stepId: "draft", attempt: 1, status: "running" });
      store.claimSession({ runId: childId, id: "writer", stepId: "draft", status: "running", provider: "fixture" });
      if (interrupted === "paused") {
        store.transitionRunWithEvent(childId, { status: "paused", allowedFrom: ["running"], event: { type: "run.pause" } });
      }
      store.close();
      store = await openAgentFlowRunState({ cwd });
    }
  }
  if (interrupted === "run" || interrupted === "inherited") {
    write("parent.yml", parent);
    store.acquireRunLock(id, "run", { ttlMs: 60_000 });
    store.transitionRunWithEvent(id, { status: "running", allowedFrom: ["paused"], event: { type: "run.resume" } });
    store.close();
    store = await openAgentFlowRunState({ cwd });
    const result = await cli("run", "parent.yml", "--id", id, ...(interrupted === "run" ? ["--fixture", "parent.json"] : []));
    expect(result.code, result.output).toBe(0);
  } else {
    const action = interrupted ? "resume" : "approve";
    expect((await executeAgentFlowRunAction(store, id, { action, guard: snapshot().guard })).status).toBe("completed");
  }
  expect(store.readArtifact(id, "x.md").content.toString().trim()).toBe("child");
  expect(store.readArtifact(id, "y.md").content.toString().trim()).toBe("parent");
});

test("offline approvals ignore providers behind a terminal result", async () => {
  const workflow = reviewCycle("cancel");
  const member = (workflow.steps[0]!.steps as typeof workflow.steps)[0]!;
  workflow.steps = [gate("check"), done, member];
  expect(validateAgentFlowWorkflow(workflow)).toEqual({ valid: true, errors: [] });
  createAgentFlowLifecycleRun(store, { id, workflow });
  expect((await executeAgentFlowCommandPipeline(store, id, workflow)).status).toBe("paused");
  expect((await executeAgentFlowRunAction(store, id, { action: "approve", guard: snapshot().guard })).status).toBe("completed");
});

for (const issue of ["duplicates", "rounding"]) test("program evidence rejects " + issue + " on execute and reconcile", async () => {
  const { deliver } = await import("../../src/runtime/delivery");
  const digest = "a".repeat(64);
  const evidence = issue === "duplicates" ? '"verified":false,"veri\\u0066ied":true' : '"verified":true,"job":9007199254740993';
  const program = file("echo-receipt");
  fs.writeFileSync(program, "#!/bin/sh\ncat >/dev/null\necho '" +
    '{"id":"one","idempotencyKey":"' + digest + '",' + evidence + "}'\n", { mode: 0o700 });
  for (const reconcile of [false, true]) {
    await expect(deliver({ target: { driver: "program", program, settings: {} },
      inputs: [{ path: "note", text: "hello", checksum: "test" }], signal: new AbortController().signal,
      root: cwd, digest, reconcile })).rejects.toThrow(/duplicate keys|change during serialization/);
  }
});

test("runtime skips unavailable adapters for unreachable recovery sessions", async () => {
  const command = { id: "later", type: "command", command: "false", on_failure: {
    route_to: { session: "fixer", prompt: "fix.md" },
    on_remediated: { return_to: "later" }, on_unresolved: { then: "pause" }
  } };
  const flow = definition([gate("choose"), done, command], { style: "recovery_pipeline",
    limits: { max_recovery_cycles: 1, max_step_attempts: { later: 2 } }, sessions: { fixer: { provider: "fixture" } } });
  expect(validateAgentFlowWorkflow(parseAgentFlowWorkflowOrThrow(JSON.stringify(flow)))).toEqual({ valid: true, errors: [] });
  write("flow.yml", flow);
  const start = await cli("run", "flow.yml", "--id", id);
  expect(start.code, start.output).toBe(3);
  expect((await executeAgentFlowRunAction(store, id, { action: "approve", guard: snapshot().guard })).status).toBe("completed");
  write("reachable.yml", { ...flow, steps: [gate("choose"), command, done] });
  const reachable = await cli("run", "reachable.yml", "--id", "other");
  expect(reachable.output).toContain("--fixture");
});

const simulationOnlyGroup = { id: "split", type: "parallel", strategy: "fail_fast",
  steps: [{ id: "worker", type: "command", command: "true" }] };

test("the CLI and runtime restrict child execution blockers to reachable calls", async () => {
  const child = definition([simulationOnlyGroup, { id: "emit", type: "command", command: "echo hi", outputs: ["result.md"] }, done], { name: "child" });
  const entry = { id: "start", type: "command", command: "echo ran >> trace", then: "complete" };
  const parent = definition([entry, { id: "call", type: "workflow", workflow: "child", inputs: {}, outputs: ["result.md"] }, done]);
  write("child.yml", child);
  write("parent.yml", parent);
  const start = await cli("run", "parent.yml", "--id", id);
  expect(start.code, start.output).toBe(0);
  expect(store.getRun(id)?.context.workflowRegistry).toHaveProperty("child");
  entry.then = "call";
  write("parent.yml", parent);
  const blocked = await cli("run", "parent.yml", "--id", "blocked");
  expect(blocked.output).toContain("split (parallel) is simulation-only");
  expect(fs.readFileSync(file("trace"), "utf8")).toBe("ran\n");
});

test("duration-only loop continuations need an explicit body exit", async () => {
  const { executionBlockers } = await import("../../src/runtime/validation");
  const loop = { id: "timer", type: "loop", max_duration_seconds: 2,
    body: [{ id: "work", type: "command", command: "true" }] };
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([loop, simulationOnlyGroup, done])));
  expect(validateAgentFlowWorkflow(workflow)).toEqual({ valid: true, errors: [] });
  expect(executionBlockers(workflow)).toEqual([]);
  const sim = simulateAgentFlowWorkflow(workflow, { steps: { timer: { iterations: 1, loop_termination: "max_duration" } } });
  expect(sim.status).toBe("timed_out");
  expect(sim.executionBlockers ?? []).toEqual([]);
  workflow.steps[0]!.body = [{ ...loop.body[0]!, then: "split" }];
  expect(executionBlockers(workflow).join(" ")).toContain("split (parallel) is simulation-only");
});

test("legacy unreachable child bindings still verify on resume", async () => {
  const { loadAgentFlowProviderCatalog, serializeAgentFlowProviderBindings } = await import("../../src/runtime");
  const configPath = file("installer.yml");
  const configure = (model: string) => write("installer.yml", { version: 1, targets: {
    localModel: { kind: "local", driver: "openai-compatible", model, base_url: "http://127.0.0.1:11434/v1", enabled: true }
  } });
  write(".agent-flow.yml", { version: 1, providers: { writer: { target: "localModel", kind: "local" } } });
  configure("pinned");
  const catalog = loadAgentFlowProviderCatalog({ cwd, configPath });
  const providerBindings = serializeAgentFlowProviderBindings([catalog.bindings.writer!]);
  write("child.yml", definition([{ id: "write", type: "session_request", session: "author",
    prompt: "prompt.md", inputs: [], outputs: ["report.md"], context: { task: "write" } }, done],
  { name: "child", sessions: { author: { provider: "writer" } } }));
  write("flow.yml", definition([{ ...gate("approve"), on_approve: "complete" },
    { id: "call", type: "workflow", workflow: "child", inputs: {}, outputs: ["report.md"] }, done]));
  const start = await cli("run", "flow.yml", "--id", id, "--config", configPath);
  expect(start.code, start.output).toBe(3);
  const context = store.getRun(id)!.context;
  expect(context.providerBindings).toBeUndefined();
  store.updateRun(id, { context: { ...context, providerBindings } });
  const approve = () => executeAgentFlowRunAction(store, id, { action: "approve", guard: snapshot().guard }, { config: { configPath } });
  configure("changed");
  await expect(approve()).rejects.toMatchObject({ code: "AGENT_FLOW_PROVIDER_CONFIG_DRIFT" });
  configure("pinned");
  expect((await approve()).status).toBe("completed");
});

for (const invalid of ["max_concurrency", "can_approve", "can_request_changes"])
test("registry-less review preflight rejects invalid " + invalid, async () => {
  const workflow = reviewCycle("cancel");
  workflow.steps = [workflow.steps[0]!, done];
  if (invalid === "max_concurrency") workflow.steps[0]!.max_concurrency = 0;
  else workflow.sessions!.right = { ...reviewer, authority: { ...reviewer.authority, [invalid]: false } };
  expect(validateAgentFlowWorkflow(workflow).valid).toBe(false);
  store.createRun({ id, workflow, context: { workflow: JSON.parse(JSON.stringify(workflow)) } });
  store.writeArtifact({ id: "patch", runId: id, path: "patch.md", content: "patch", kind: "fixture", contentType: "text/plain" });
  let calls = 0;
  const providers = createAgentFlowSessionProviderRegistry().register("fixture", request => {
    calls++;
    return { outputs: { [request.outputs[0]!]: JSON.stringify({ status: "approved", findings: [] }) } };
  });
  await expect(executeAgentFlowCommandPipeline(store, id, workflow, undefined, providers))
    .rejects.toMatchObject({ code: "AGENT_FLOW_EXECUTION_UNSUPPORTED" });
  expect(calls).toBe(0);
  expect(store.getArtifact(id, "left.json")).toBeNull();
});

for (const limit of ["count", "bytes"]) test("handoff enforces aggregate session " + limit + " before pinning", async () => {
  const content = limit === "count" ? "test" : "a".repeat(6 * 1024 * 1024);
  const paths = Array.from({ length: limit === "count" ? 65 : 2 }, (_, i) => "note-" + i + ".md");
  const handoff = { id: "pass", type: "handoff", from: "author", to: "reader", artifacts: paths, on_failure: { then: "pause" } };
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([handoff, done],
    { sessions: { author, reader: reviewer }, policies: { sensitive_inputs: "allow" } })));
  expect(validateAgentFlowWorkflow(workflow)).toEqual({ valid: true, errors: [] });
  createAgentFlowLifecycleRun(store, { id, workflow });
  for (const path of paths) store.writeArtifact({ id: path, runId: id, path, content, kind: "fixture", contentType: "text/plain" });
  const actual = await executeAgentFlowCommandPipeline(store, id, workflow);
  const simulated = simulateAgentFlowWorkflow(workflow, { artifacts: Object.fromEntries(paths.map(path => [path, content])) });
  expect([actual.status, simulated.status]).toEqual(["paused", "paused"]);
  expect(store.listFailures(id)[0]).toMatchObject({ classification: "handoff_failure", outcome: "pause" });
  expect(store.getRun(id)!.context.handoffs).toBeUndefined();
});

for (const mode of ["interrupted", "invalid", "rejected"]) test("reviewer guards count independent failures, sibling=" + mode, async () => {
  const workflow = reviewCycle("cancel");
  workflow.style = "recovery_pipeline";
  const group = workflow.steps[0]!;
  workflow.steps = [group];
  group.on_failure = { then: "pause" };
  Object.assign((group.steps as object[])[1]!, { short_circuit_if: ["failures.right.attempts >= 1"] });
  expect(validateAgentFlowWorkflow(workflow)).toEqual({ valid: true, errors: [] });
  createAgentFlowLifecycleRun(store, { id, workflow });
  store.writeArtifact({ id: "patch", runId: id, path: "patch.md", kind: "fixture", contentType: "text/plain", content: "diff" });
  const calls: string[] = [];
  const sessionProviders = createAgentFlowSessionProviderRegistry().register("fixture", async request => {
    calls.push(request.sessionId);
    if (mode === "invalid") return { outputs: { [request.outputs[0]!]: "invalid" } };
    if (mode === "rejected" || request.sessionId === "right") throw new Error("Review failed");
    await Bun.sleep(50);
    return { outputs: { "left.json": JSON.stringify({ status: "approved", findings: [] }) } };
  });
  expect((await executeAgentFlowCommandPipeline(store, id, workflow, undefined, sessionProviders)).status).toBe("paused");
  const failures = store.listFailureMetadata(id).map(row => row.stepId).sort();
  await executeAgentFlowRunAction(store, id, { action: "resume", guard: snapshot().guard }, { sessionProviders });
  expect(calls.sort()).toEqual(["left", "right"]);
  expect(failures).toEqual(mode === "interrupted" ? ["reviews", "right"] : ["left", "reviews", "right"]);
  expect(store.latestStepRecoveryState(id, "right")?.status).toBe("failed");
  expect(store.latestStepRecoveryState(id, "left")?.status).toBe(mode === "interrupted" ? "cancelled" : "failed");
});

for (const policy of ["fail", "pause", "continue", "ignore"]) test("loop failure policy precedes named " + policy, async () => {
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "once", type: "loop", max_iterations: 1, body: [
      { id: "check", type: "command", command: "false", on_failure: { then: policy, allowed: true } }
    ] }, done, { id: policy, type: "result", status: "completed" }
  ])));
  expect(validateAgentFlowWorkflow(workflow)).toEqual({ valid: true, errors: [] });
  createAgentFlowLifecycleRun(store, { id, workflow });
  const actual = await executeAgentFlowCommandPipeline(store, id, workflow);
  const sim = simulateAgentFlowWorkflow(workflow, { steps: { check: { outcome: "failed" } } });
  expect(sim.status).toBe(actual.status);
  expect(sim.visitedSteps.map(step => step.id)).not.toContain(policy);
  const edges = buildAgentFlowWorkflowGraph(workflow).edges.filter(edge => edge.from === "check");
  expect(edges.some(edge => edge.to === policy)).toBe(false);
  if (policy === "fail" || policy === "pause")
    expect(edges).toContainEqual({ from: "check", to: "terminal:" + policy, kind: "on_failure.then" });
});

for (const field of ["serial", "branches", "steps"]) test("review focus must be a nonempty string in " + field, () => {
  const workflow = reviewCycle("cancel");
  const group = workflow.steps[0]!;
  const members = group.steps as typeof workflow.steps;
  const member = members[0]!;
  workflow.steps = [field === "serial" ? member : { id: "reviews", type: "parallel", strategy: "fail_fast", [field]: members }, done];
  if (field === "branches") for (const review of members) review.session = review.reviewer;
  member.focus = "Check performance";
  expect(validateAgentFlowWorkflow(workflow)).toEqual({ valid: true, errors: [] });
  for (const invalid of ["", "  ", ["correctness", "performance"], 1, null]) {
    member.focus = invalid;
    expect(validateAgentFlowWorkflow(workflow).errors).toContainEqual(expect.objectContaining({
      code: "workflow.review.focus", path: field === "serial" ? "steps[0].focus" : "steps[0]." + field + "[0].focus"
    }));
  }
});

test("a recovery handler can still route to a step named fail", () => {
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "check", type: "command", command: "false", on_failure: {
      route_to: { session: "fixer", prompt: "fix.md" }, on_remediated: { then: "fail" }, on_unresolved: { then: "pause" } } },
    { id: "fail", type: "result", status: "completed" }
  ], { style: "recovery_pipeline", sessions: { fixer: { provider: "fixture" } } })));
  expect(validateAgentFlowWorkflow(workflow)).toEqual({ valid: true, errors: [] });
  const sim = simulateAgentFlowWorkflow(workflow, { steps: { check: { outcome: "failed", recovery: "remediated" } } });
  expect(sim.status).toBe("completed");
  expect(sim.visitedSteps.map(step => step.id)).toEqual(["check", "fail"]);
  expect(buildAgentFlowWorkflowGraph(workflow).edges).toContainEqual({
    from: "check", to: "fail", kind: "on_failure.on_remediated.then"
  });
});

for (const local of [true, false]) for (const concurrency of [1, 2])
test("queued simulation workers respect the loop deadline, local=" + local + ", concurrency=" + concurrency, () => {
  const split = { id: "split", type: "parallel", strategy: "fail_fast", max_concurrency: concurrency, steps: [
    { id: "wait", type: "loop", max_iterations: 2, every_seconds: 3, ...(local ? { max_duration_seconds: 2 } : {}),
      body: [{ id: "tick", type: "command", command: "true" }] },
    { id: "publish", type: "command", command: "true", outputs: ["report.md"] }
  ] };
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "outer", type: "loop", max_iterations: 1, max_duration_seconds: local ? 60 : 2, body: [split] }, done
  ])));
  expect(validateAgentFlowWorkflow(workflow)).toEqual({ valid: true, errors: [] });
  const sim = simulateAgentFlowWorkflow(workflow, { steps: { publish: { outputs: { "report.md": "ok" } } } });
  expect(sim.status).toBe("timed_out");
  expect(sim.visitedSteps.some(step => step.id === "publish")).toBe(concurrency === 2);
  expect(sim.availableArtifacts.includes("report.md")).toBe(concurrency === 2);
});

for (const bound of [{ max_duration_seconds: 1 }, { max_duration_minutes: 1 }])
test("graph limits duration-only exits to explicit body routes " + JSON.stringify(bound), () => {
  const loop = { id: "poll", type: "loop", ...bound, body: [{ id: "tick", type: "command", command: "true" }] };
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([loop, done])));
  const sources = () => buildAgentFlowWorkflowGraph(workflow).edges.filter(edge => edge.to === "done").map(edge => edge.from);
  expect(sources()).toEqual([]);
  workflow.steps[0]!.then = "done";
  expect(sources()).toEqual([]);
  workflow.steps[0]!.body = [{ ...loop.body[0]!, then: "done" }];
  expect(sources()).toEqual(["tick"]);
  workflow.steps[0]!.body = loop.body;
  workflow.steps[0]!.max_iterations = 2;
  expect(sources()).toEqual(["poll"]);
});

test("resume retries a blocked transition after a committed human disagreement", async () => {
  const workflow = reviewCycle("revise");
  workflow.limits = { max_step_attempts: { gate: 1 } };
  expect(validateAgentFlowWorkflow(workflow)).toEqual({ valid: true, errors: [] });
  createAgentFlowLifecycleRun(store, { id, workflow });
  store.writeArtifact({ id: "patch", runId: id, path: "patch.md", kind: "fixture", contentType: "text/plain", content: "diff" });
  const sessionProviders = createAgentFlowSessionProviderRegistry().register("fixture", request => ({
    outputs: { [request.outputs[0]!]: JSON.stringify({ status: "approved", findings: [] }) }
  }));
  const act = (action: "approve" | "reject" | "resume") =>
    executeAgentFlowRunAction(store, id, { action, guard: snapshot().guard, ...(action === "reject" ? { reason: "Revise" } : {}) }, { sessionProviders });
  expect((await executeAgentFlowCommandPipeline(store, id, workflow, undefined, sessionProviders)).status).toBe("paused");
  expect((await act("reject")).snapshot.waiting?.kind).toBe("disagreement");
  expect((await act("approve")).status).toBe("paused");
  for (let index = 0; index < 2; index++) {
    const retried = await act("resume");
    expect(retried.status).toBe("paused");
    expect(retried.snapshot.waiting?.kind).toBeUndefined();
  }
  expect(store.listEvents(id).filter(event => event.type === "collaboration.disagreement.resolved")).toHaveLength(1);
  expect(store.listEvents(id).filter(event => event.type === "collaboration.disagreement.waiting")).toHaveLength(1);
});

test("a simulated repeated gate inside a loop requires a routing budget", async () => {
  const choose = { ...gate("choose"), options: ["approve", "complete", "cancel"], on_approve: "choose" };
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "repeat", type: "loop", max_iterations: 1, body: [choose] }, done
  ], { style: "recovery_pipeline" })));
  expect(validateAgentFlowWorkflow(workflow)).toEqual({ valid: true, errors: [] });
  createAgentFlowLifecycleRun(store, { id, workflow });
  await executeAgentFlowCommandPipeline(store, id, workflow);
  expect((await executeAgentFlowRunAction(store, id, { action: "approve", guard: snapshot().guard })).status).toBe("paused");
  expect(snapshot().waiting?.kind).toBeUndefined();
  const sim = simulateAgentFlowWorkflow(workflow, { steps: { choose: { choice: ["approve", "complete"] } } });
  expect(sim.status).toBe("paused");
  expect(sim.visitedSteps.map(step => step.id)).toEqual(["repeat", "choose"]);
});

for (const first of ["success", "timeout"]) test("parallel timeout overrides success routes, first=" + first, () => {
  const wait = { id: "wait", type: "loop", max_iterations: 2, every_seconds: 3,
    body: [{ id: "tick", type: "command", command: "true" }] };
  const success = { id: "work", type: "command", command: "true", then: "done" };
  const parallel = { id: "split", type: "parallel", strategy: "fail_fast", max_concurrency: 2,
    steps: first === "success" ? [success, wait] : [wait, success] };
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "outer", type: "loop", max_iterations: 1, max_duration_seconds: 2, body: [parallel] }, done
  ])));
  expect(validateAgentFlowWorkflow(workflow)).toEqual({ valid: true, errors: [] });
  const sim = simulateAgentFlowWorkflow(workflow, {});
  expect(sim.status).toBe("timed_out");
  expect(sim.visitedSteps.map(step => step.id)).not.toContain("done");
});

test("a failed peer cancels the attempt but leaves the in-flight reviewer retryable", async () => {
  const workflow = reviewCycle("cancel");
  workflow.steps = [{ ...workflow.steps[0]!, on_failure: { then: "pause" } }, done];
  createAgentFlowLifecycleRun(store, { id, workflow });
  store.writeArtifact({ id: "patch", runId: id, path: "patch.md", kind: "fixture", contentType: "text/plain", content: "diff" });
  const calls: string[] = [];
  let repaired = false;
  let aborted = false;
  const sessionProviders = createAgentFlowSessionProviderRegistry().register("fixture", async request => {
    calls.push(request.sessionId);
    if (!repaired) {
      if (request.sessionId === "right") throw new Error("Review failed");
      await new Promise<void>(resolve => request.signal.addEventListener("abort", () => {
        aborted = true;
        resolve();
      }, { once: true }));
      request.signal.throwIfAborted();
    }
    return { outputs: { [request.outputs[0]!]: JSON.stringify({ status: "approved", findings: [] }) } };
  });
  expect((await executeAgentFlowCommandPipeline(store, id, workflow, undefined, sessionProviders)).status).toBe("paused");
  expect(aborted).toBe(true);
  expect(store.latestStepRecoveryState(id, "left")?.status).toBe("cancelled");
  expect(store.getSession(id, "left")).toMatchObject({ status: "paused", finishedAt: null });
  repaired = true;
  const retry = await executeAgentFlowRunAction(store, id, { action: "resume", guard: snapshot().guard }, { sessionProviders });
  expect(retry.status).toBe("completed");
  expect(calls.sort()).toEqual(["left", "left", "right", "right"]);
  expect(store.getArtifact(id, "left.json")).not.toBeNull();
  expect(store.getArtifact(id, "right.json")).not.toBeNull();
});

for (const human of [true, false]) test("preview follows transform provenance, human=" + human, async () => {
  const { inspectionPreview } = await import("../../src/runtime/run_inspection");
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    ...(human ? [{ id: "ask", type: "input_request", question: "Ticket?", save_as: "ticket.json" }] : []),
    { id: "render", type: "artifact_transform", input: "ticket.json", output: "ticket.md", transform: "jira_ticket_to_markdown" },
    done
  ])));
  const answer = { fields: { summary: "Ticket contents" } };
  createAgentFlowLifecycleRun(store, { id, workflow });
  if (!human) store.writeArtifact({ runId: id, id: "fixture", kind: "fixture", path: "ticket.json",
    contentType: "application/json", content: JSON.stringify(answer) });
  await executeAgentFlowCommandPipeline(store, id, workflow);
  if (human) await executeAgentFlowRunAction(store, id, { guard: snapshot().guard, action: "provide_input", answer });
  const output = store.readArtifact(id, "ticket.md");
  expect(output.content.toString()).toContain("Ticket contents");
  const preview = () => inspectionPreview(store, id, "ticket.md", output.artifact.checksum!);
  if (!human) {
    expect(preview()?.text).toContain("Ticket contents");
    fs.writeFileSync(file(store.getArtifact(id, "ticket.json")!.storagePath), "{}");
  }
  expect(preview()).toBeNull();
});

test("simulation uses JSON content types for human delivery evidence and receipts", async () => {
  const start = await delivery("message.csv", "deny", undefined, false, false, "sent.csv");
  expect(start.code, start.output).toBe(3);
  const runtime = { config: { configPath: file("installer.yml") } };
  const answer = { message: "hello" };
  await executeAgentFlowRunAction(store, id, { guard: snapshot().guard, action: "provide_input", answer }, runtime);
  expect((await executeAgentFlowRunAction(store, id, { guard: snapshot().guard, action: "approve" }, runtime)).status).toBe("completed");
  const receipt = store.readArtifact(id, "sent.csv").content.toString();
  const workflow = parseAgentFlowWorkflowOrThrow(fs.readFileSync(file("flow.yml"), "utf8"));
  workflow.steps.push(
    { id: "confirm", type: "approval", reviewer: "human", artifacts: ["sent.csv"], on_approve: "forward" },
    { id: "forward", type: "external_action", integration: "send", artifacts: ["sent.csv"], approval: "confirm", output: "final.json" }
  );
  expect(validateAgentFlowWorkflow(workflow)).toEqual({ valid: true, errors: [] });
  const simulate = (input: string | typeof answer) => simulateAgentFlowWorkflow(workflow, { steps: {
    ask: { input }, consent: { input: "approve" }, send: { outputs: { "sent.csv": receipt } },
    confirm: { input: "approve" }, forward: { outputs: { "final.json": receipt } }
  } });
  expect(simulate(answer).status).toBe("completed");
  expect(simulate(JSON.stringify(answer)).status).toBe("unresolved");
});

for (const seconds of [2, 10, 12]) test("fixture timeout schedules queued work until its deadline, wait=" + seconds, () => {
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "split", type: "parallel", strategy: "fail_fast", max_concurrency: 2, steps: [
      { id: "timer", type: "loop", max_duration_seconds: 10, body: [{ id: "tick", type: "command", command: "true" }] },
      { id: "wait", type: "loop", max_iterations: 2, every_seconds: seconds,
        body: [{ id: "work", type: "command", command: "true" }] },
      { id: "publish", type: "command", command: "true", outputs: ["report.md"] }
    ] }, done
  ])));
  expect(validateAgentFlowWorkflow(workflow)).toEqual({ valid: true, errors: [] });
  const sim = simulateAgentFlowWorkflow(workflow, { steps: {
    timer: { iterations: 1, loop_termination: "max_duration" }, publish: { outputs: { "report.md": "ok" } }
  } });
  expect(sim.status).toBe("timed_out");
  expect(sim.visitedSteps.some(step => step.id === "publish")).toBe(seconds < 10);
  expect(sim.availableArtifacts.includes("report.md")).toBe(seconds < 10);
});

test("fixture timeout respects an earlier recovery deadline", () => {
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "timer", type: "loop", max_duration_seconds: 10, body: [{ id: "tick", type: "command", command: "true" }] }, done
  ], { style: "recovery_pipeline", policies: { recovery_limits: "pause" }, limits: { max_duration_seconds: 2 } })));
  expect(validateAgentFlowWorkflow(workflow)).toEqual({ valid: true, errors: [] });
  const sim = simulateAgentFlowWorkflow(workflow, { steps: { timer: { iterations: 1, loop_termination: "max_duration" } } });
  expect(sim.status).toBe("paused");
  expect(sim.terminalStates).toEqual([{ stepId: "timer", status: "paused" }]);
});

for (const [concurrency, budget] of [[1, 1], [2, 1], [2, 2]] as const)
test("reviewer starts precede failure settlement, concurrency=" + concurrency + ", budget=" + budget, async () => {
  const workflow = group(budget, concurrency);
  expect(validateAgentFlowWorkflow(workflow)).toEqual({ valid: true, errors: [] });
  const approved = { status: "approved", findings: [] };
  const providers = createAgentFlowSessionProviderRegistry().register("fixture", async request => {
    if (request.sessionId === "logic") throw new Error("Review failed.");
    return { outputs: { [request.outputs[0]!]: JSON.stringify(approved) } };
  });
  const live = await executeAgentFlowCommandPipeline(store, id, workflow, undefined, providers);
  expect(live.status).toBe(concurrency > budget ? "paused" : "failed");
  const sim = simulateAgentFlowWorkflow(workflow, { artifacts: { "patch.md": "diff" }, steps: {
    logic: { outcome: "failed" }, database: { outputs: { "database.json": approved } }
  } });
  expect(sim.status).toBe(live.status);
  expect(sim.terminalStates).toEqual([{ stepId: concurrency > budget ? "database" : "reviews", status: live.status }]);
  expect(sim.visitedSteps.map(visit => visit.id)).toEqual(["reviews", "logic", "database"].slice(0, concurrency + 1));
  expect(sim.availableArtifacts).toEqual(["patch.md"]);
});

test("handoff and action missing artifact warnings identify the declared field", async () => {
  const { lintAgentFlowWorkflow } = await import("../../src/runtime");
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "pass", type: "handoff", from: "author", to: "reader", artifacts: ["missing.md"] },
    { id: "consent", type: "approval", reviewer: "human", artifacts: ["message.md"], on_approve: "send" },
    { id: "send", type: "external_action", integration: "send", artifacts: ["message.md"], approval: "consent" }
  ], { sessions: { author, reader: reviewer } })));
  expect(validateAgentFlowWorkflow(workflow)).toEqual({ valid: true, errors: [] });
  const warnings = lintAgentFlowWorkflow(workflow).warnings.filter(warning => warning.code === "workflow.lint.artifact.read_before_write");
  expect(warnings.map(warning => warning.path)).toEqual(["steps[0].artifacts", "steps[1].artifacts", "steps[2].artifacts"]);
});

for (const cliResume of [true, false]) test("operator pause before the first step allows resume, cli=" + cliResume, async () => {
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "start", type: "command", command: "echo ran >> trace" }, done
  ])));
  createAgentFlowLifecycleRun(store, { id, workflow });
  const transaction = store.withRunStateTransaction.bind(store);
  store.withRunStateTransaction = (runId, operation) => {
    const result = transaction(runId, operation);
    if (store.getRun(id)?.status === "running") {
      store.withRunStateTransaction = transaction;
      store.transitionRunWithEvent(id, { status: "paused", allowedFrom: ["running"], event: { type: "run.paused" } });
    }
    return result;
  };
  expect((await executeAgentFlowCommandPipeline(store, id, workflow)).status).toBe("paused");
  expect(store.listSteps(id)).toHaveLength(0);
  expect(fs.existsSync(file("trace"))).toBe(false);
  expect(snapshot().actions.find(item => item.action === "resume")?.enabled).toBe(true);
  if (cliResume) {
    const resumed = await cli("resume", id);
    expect(resumed.code, resumed.output).toBe(0);
  } else {
    expect((await executeAgentFlowRunAction(store, id, { action: "resume", guard: snapshot().guard })).status).toBe("completed");
  }
  expect(fs.readFileSync(file("trace"), "utf8")).toBe("ran\n");
});

for (const interrupted of [false, true]) test("routing pauses preserve completed remediation, interrupted=" + interrupted, async () => {
  fs.writeFileSync(file("fix.md"), "Try repair.");
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "loop", type: "loop", max_iterations: 2, body: [
      { id: "first", type: "command", command: "echo once >> trace; exit 1", on_failure: {
        route_to: { session: "fixer", prompt: "fix.md" }, on_remediated: { then: "continue" }, on_unresolved: { then: "pause" }
      } },
      { id: "second", type: "command", command: "true" }
    ] }, done
  ], { style: "recovery_pipeline", limits: { max_step_attempts: { second: 1 } }, sessions: { fixer: { provider: "fixture" } } })));
  expect(validateAgentFlowWorkflow(workflow)).toEqual({ valid: true, errors: [] });
  createAgentFlowLifecycleRun(store, { id, workflow });
  let calls = 0;
  const providers = createAgentFlowSessionProviderRegistry().register("fixture", () => {
    calls++;
    return { outputs: {}, metadata: { recovery_status: "remediated" } };
  });
  const run = () => executeAgentFlowCommandPipeline(store, id, workflow, undefined, providers);
  expect((await run()).status).toBe("paused");
  expect(store.listFailures(id).at(-1)?.classification).toBe("routing_limit");
  for (let n = 0; n < 2; n++) {
    if (interrupted) {
      store.acquireRunLock(id, "run", { ttlMs: 60_000 });
      store.transitionRunWithEvent(id, { status: "pending", allowedFrom: ["paused"], event: { type: "run.resume" } });
      store.close();
      store = await openAgentFlowRunState({ cwd });
      expect((await run()).status).toBe("paused");
    } else {
      expect((await executeAgentFlowRunAction(store, id, { guard: snapshot().guard, action: "resume" },
        { sessionProviders: providers })).status).toBe("paused");
    }
    expect(fs.readFileSync(file("trace"), "utf8")).toBe("once\nonce\n");
    expect(calls).toBe(2);
    expect(store.listEvents(id).filter(event => event.type === "recovery.completed")).toHaveLength(2);
  }
});

test("plain resume reclaims paused parallel reviewers after executor loss", async () => {
  const workflow = reviewCycle("cancel");
  workflow.steps = [workflow.steps[0]!, done];
  createAgentFlowLifecycleRun(store, { id, workflow });
  store.writeArtifact({ id: "patch", runId: id, path: "patch.md", kind: "fixture", contentType: "text/plain", content: "diff" });
  store.acquireRunLock(id, "run", { ttlMs: 60_000 });
  store.transitionRunWithEvent(id, { status: "running", allowedFrom: ["pending"], event: { type: "run.started" } });
  store.updateRun(id, { currentStepId: "reviews", context: { ...store.getRun(id)!.context,
    executionCheckpoint: { stepId: "reviews", visit: 1, completedAttempts: 0 },
    executionRouting: { stepAttemptLimits: {}, visits: { reviews: 1 }, recoveryCycles: {}, recoveryInvocations: {},
      disagreementEpisodes: {}, disagreementRounds: {}, attempts: {} } } });
  store.upsertStep({ runId: id, stepId: "reviews", attempt: 1, status: "running", input: { type: "parallel" } });
  for (const stepId of ["left", "right"]) {
    store.upsertStep({ runId: id, stepId, sessionId: stepId, attempt: 1, status: "running" });
    store.claimSession({ runId: id, id: stepId, stepId, provider: "fixture", status: "running" });
  }
  await executeAgentFlowRunAction(store, id, { guard: snapshot().guard, action: "pause" });
  store.close();
  store = await openAgentFlowRunState({ cwd });
  const sessionProviders = createAgentFlowSessionProviderRegistry().register("fixture", request => ({
    outputs: { [request.outputs[0]!]: JSON.stringify({ status: "approved", findings: [] }) }
  }));
  const resumed = await executeAgentFlowRunAction(store, id, { guard: snapshot().guard, action: "resume" }, { sessionProviders });
  expect(resumed.status).toBe("completed");
  for (const stepId of ["reviews", "left", "right"]) {
    expect(store.listSteps(id).filter(row => row.stepId === stepId).map(row => row.status)).toEqual(["cancelled", "completed"]);
  }
  expect(store.getRun(id)?.context.executionRouting).toMatchObject({ visits: { reviews: 1 } });
});

test("preview checks the child answer promoted over a transform", async () => {
  const { inspectionPreview } = await import("../../src/runtime/run_inspection");
  const child = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "ask", type: "input_request", question: "Text?", save_as: "x.md" }
  ], { name: "child" })));
  const parent = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "render", type: "artifact_transform", input: "ticket.json", output: "x.md", transform: "jira_ticket_to_markdown" },
    { id: "call", type: "workflow", workflow: "child", inputs: {}, outputs: ["x.md"], overwrite: true }
  ])));
  expect(validateAgentFlowWorkflow(parent)).toEqual({ valid: true, errors: [] });
  const workflows = createAgentFlowWorkflowRegistry().register(parent.name, parent).register(child.name, child);
  createAgentFlowLifecycleRun(store, { id, workflow: parent });
  store.writeArtifact({ id: "fixture", runId: id, path: "ticket.json", kind: "fixture", contentType: "application/json",
    content: JSON.stringify({ summary: "Public" }) });
  await executeAgentFlowCommandPipeline(store, id, parent, undefined, undefined, undefined, undefined, workflows);
  const preview = () => inspectionPreview(store, id, "x.md", store.getArtifact(id, "x.md")!.checksum!);
  expect(preview()?.text).toContain("Public");
  const action = await executeAgentFlowRunAction(store, id, {
    action: "provide_input", guard: snapshot().guard, answer: "personal note"
  }, { workflows });
  expect(action.status).toBe("completed");
  expect(store.readArtifact(id, "x.md").content.toString()).toContain("personal note");
  expect(preview()).toBeNull();
});

test("async resume keeps the new receipt running when reclaiming a stale lease", async () => {
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "before", type: "command", command: "true", then: "pause" },
    { id: "slow", type: "command", command: "sleep 0.4" }, done
  ])));
  createAgentFlowLifecycleRun(store, { id, workflow });
  expect((await executeAgentFlowCommandPipeline(store, id, workflow)).status).toBe("paused");
  store.acquireRunLock(id, "run", { ttlMs: 60_000 });
  store.beginReceipt(id, "abandoned", "resume", id);
  store.beginReceipt(id, "external:abandoned", "post");
  store.close();
  store = await openAgentFlowRunState({ cwd });
  const server = await startAgentFlowRunInspectionApi({ cwd, port: 0 });
  try {
    const response = await fetch(server.url + "/api/run/actions", { method: "POST",
      headers: { "x-agent-flow-token": server.token, "x-agent-flow-run-id": id, "content-type": "application/json", prefer: "respond-async" },
      body: JSON.stringify({ action: "resume", guard: snapshot().guard }) });
    expect(response.status).toBe(202);
    const { receiptId } = await response.json();
    expect(store.receipt(id, receiptId)?.status).toBe("running");
    expect(store.receipt(id, "abandoned")?.status).toBe("uncertain");
    expect(store.receipt(id, "external:abandoned")?.status).toBe("uncertain");
    for (let i = 0; i < 100 && store.receipt(id, receiptId)?.status === "running"; i++) await Bun.sleep(20);
    expect(store.receipt(id, receiptId)?.status).toBe("completed");
  } finally {
    await server.close();
  }
});

for (const limit of [1, 2]) test("simulated recovery invocations span loop iterations, limit=" + limit, async () => {
  fs.writeFileSync(file("fix.md"), "Try repair.");
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "repeat", type: "loop", max_iterations: 2, body: [
      { id: "check", type: "command", command: "false", on_failure: {
        route_to: { session: "fixer", prompt: "fix.md" }, on_remediated: { then: "continue" }, on_unresolved: { then: "pause" }
      } }
    ] }, done
  ], { style: "recovery_pipeline", limits: { max_recovery_cycles: limit }, sessions: { fixer: { provider: "fixture" } } })));
  expect(validateAgentFlowWorkflow(workflow)).toEqual({ valid: true, errors: [] });
  createAgentFlowLifecycleRun(store, { id, workflow });
  const providers = createAgentFlowSessionProviderRegistry().register("fixture", () => ({
    outputs: {}, metadata: { recovery_status: "remediated" }
  }));
  const run = await executeAgentFlowCommandPipeline(store, id, workflow, undefined, providers);
  expect(run.status).toBe(limit === 1 ? "paused" : "completed");
  expect(store.listEvents(id).filter(event => event.type === "recovery.completed")).toHaveLength(limit);
  const sim = simulateAgentFlowWorkflow(workflow, { steps: { check: { outcome: "failed", recovery: "remediated" } } });
  expect(sim.status).toBe(run.status);
  expect(sim.visitedSteps.filter(visit => visit.id === "check")).toHaveLength(2);
});

for (const owner of ["outer", "inner"]) test("nested wait attributes timeout to " + owner, async () => {
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "outer", type: "loop", max_iterations: 2, max_duration_seconds: owner === "outer" ? 0.15 : 5, body: [
      { id: "inner", type: "loop", every_seconds: 2, max_iterations: 2, ...(owner === "inner" ? { max_duration_seconds: 0.15 } : {}),
        body: [{ id: "tick", type: "command", command: "true" }] }
    ] }, done
  ])));
  expect(validateAgentFlowWorkflow(workflow)).toEqual({ valid: true, errors: [] });
  const sim = simulateAgentFlowWorkflow(workflow, {});
  expect(sim.terminalStates).toEqual([{ stepId: owner, status: "max_duration" }]);
  createAgentFlowLifecycleRun(store, { id, workflow });
  const live = await executeAgentFlowCommandPipeline(store, id, workflow);
  expect(live.failedStep).toBe(owner);
  expect(live.message).toContain("Loop " + owner + " exceeded");
  expect(store.listFailures(id)).toMatchObject([{ stepId: owner, classification: "loop_limit" }]);
});

for (const timerFirst of [true, false]) for (const delay of [1, 2, 10])
test("fail-fast interrupts nested waits, timerFirst=" + timerFirst + ", delay=" + delay, () => {
  const timer = { id: "timer", type: "loop", max_duration_seconds: 2, max_iterations: 2, every_seconds: 4,
    body: [{ id: "tick", type: "command", command: "true" }] };
  const worker = { id: "worker", type: "loop", max_iterations: 1, body: [
    { id: "wait", type: "loop", every_seconds: delay, max_iterations: 2,
      body: [{ id: "work", type: "command", command: "true" }] },
    { id: "publish", type: "command", command: "true", outputs: ["report.md"] }
  ] };
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "split", type: "parallel", strategy: "fail_fast", max_concurrency: 2,
      steps: timerFirst ? [timer, worker] : [worker, timer] }, done
  ])));
  expect(validateAgentFlowWorkflow(workflow)).toEqual({ valid: true, errors: [] });
  const sim = simulateAgentFlowWorkflow(workflow, { steps: { publish: { outputs: { "report.md": "ok" } } } });
  expect(sim.status).toBe("timed_out");
  expect(sim.terminalStates).toEqual([{ stepId: "timer", status: "max_duration" }]);
  expect(sim.visitedSteps.filter(visit => visit.id === "work")).toHaveLength(delay < 2 ? 2 : 1);
  expect(sim.availableArtifacts.includes("report.md")).toBe(delay < 2);
});

for (const phase of ["running", "pending", "expired"]) test("plain parent resume reclaims linked child, phase=" + phase, async () => {
  const { childId } = await pausedChild([
    { id: "start", type: "command", command: "echo once >> trace", then: "pause" }
  ], phase === "expired");
  store.acquireRunLock(childId, "resume", { ttlMs: 60_000 });
  store.transitionRunWithEvent(childId, { status: "pending", allowedFrom: ["paused"], event: { type: "run.resume" } });
  if (phase !== "pending") {
    store.transitionRunWithEvent(childId, { status: "running", allowedFrom: ["pending"], event: { type: "run.started" } });
  }
  if (phase === "expired") {
    store.upsertStep({ runId: id, stepId: "timer", attempt: 1, status: "running",
      input: { type: "loop" }, output: { iteration: 1, startedAt: Date.now() - 90_000 } });
  }
  const blocked = await cli("resume", id);
  expect(blocked.output).toContain("locked");
  expect(store.getRun(id)?.status).toBe("paused");
  store.close();
  store = await openAgentFlowRunState({ cwd });
  const result = await cli("resume", id);
  if (phase === "expired") {
    expect(result.output).toContain("Loop timer exceeded");
    expect(store.getRun(childId)?.status).toBe("cancelled");
  } else {
    expect(result.code, result.output).toBe(3);
    expect(snapshot().waiting).toMatchObject({ nestedKind: "input_request", childRunId: childId });
    expect((await cli("resume", id, "--answer", "response")).code).toBe(0);
  }
  expect(fs.readFileSync(file("trace"), "utf8")).toBe("once\n");
});

for (const signal of ["SIGINT", "SIGTERM"] as const) test("inspector CLI drains accepted work on " + signal, async () => {
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    gate("start"), { id: "slow", type: "command", command: "sleep 0.5; echo done > trace" }, done
  ])));
  createAgentFlowLifecycleRun(store, { id, workflow });
  expect((await executeAgentFlowCommandPipeline(store, id, workflow)).status).toBe("paused");
  const child = Bun.spawn([process.execPath, path.resolve(import.meta.dir, "../../src/cli/index.ts"),
    "inspect", "--port", "0", "--actions"], { cwd, stdout: "pipe", stderr: "pipe" });
  try {
    let output = "";
    for await (const chunk of child.stdout) {
      output += Buffer.from(chunk).toString();
      if (output.includes("#token=") && output.endsWith("\n")) break;
    }
    const ui = new URL(output.trim().split("\n").at(-1)!);
    const headers = { "x-agent-flow-token": new URLSearchParams(ui.hash.slice(1)).get("token")!,
      "x-agent-flow-run-id": id, "content-type": "application/json", prefer: "respond-async" };
    const response = await fetch(ui.origin + "/api/run/actions", { method: "POST", headers,
      body: JSON.stringify({ action: "approve", guard: snapshot().guard }) });
    expect(response.status).toBe(202);
    const { receiptId } = await response.json();
    child.kill(signal);
    expect(await child.exited).toBe(0);
    expect(store.receipt(id, receiptId)?.status).toBe("completed");
    expect(store.getRun(id)?.status).toBe("completed");
  } finally {
    if (child.exitCode === null) child.kill("SIGKILL");
    await child.exited;
  }
});

for (const then of ["pause", "back", undefined]) test("duration-only loop cannot create a cycle via " + then, () => {
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "start", type: "command", command: "true" },
    { id: "poll", type: "loop", max_duration_seconds: 1, then, body: [{ id: "tick", type: "command", command: "true" }] },
    { id: "back", type: "command", command: "true", then: "start" }
  ])));
  expect(validateAgentFlowWorkflow(workflow)).toEqual({ valid: true, errors: [] });
  workflow.steps[1]!.body = [{ id: "tick", type: "command", command: "true", then: "back" }];
  expect(validateAgentFlowWorkflow(workflow).errors.map(error => error.code)).toContain("workflow.control_flow.cycle.unbounded");
});

test("an operator pause during remediation resumes the same recovery invocation", async () => {
  fs.writeFileSync(file("fix.md"), "Repair.");
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "check", type: "command", command: "echo once >> trace; exit 1", on_failure: {
      route_to: { session: "fixer", prompt: "fix.md" }, on_remediated: { then: "complete" }, on_unresolved: { then: "fail" }
    } }
  ], { style: "recovery_pipeline", limits: { max_recovery_cycles: 1 }, sessions: { fixer: { provider: "fixture" } } })));
  createAgentFlowLifecycleRun(store, { id, workflow });
  let calls = 0;
  const started = Promise.withResolvers<void>();
  const sessionProviders = createAgentFlowSessionProviderRegistry().register("fixture", async request => {
    if (++calls === 1) {
      started.resolve();
      await new Promise<void>(resolve => request.signal.addEventListener("abort", () => resolve(), { once: true }));
    }
    return { outputs: {}, metadata: { recovery_status: "remediated" } };
  });
  const running = executeAgentFlowCommandPipeline(store, id, workflow, undefined, sessionProviders);
  await started.promise;
  await executeAgentFlowRunAction(store, id, { action: "pause", guard: snapshot().guard });
  expect((await running).status).toBe("paused");
  const result = await executeAgentFlowRunAction(store, id, { action: "resume", guard: snapshot().guard }, { sessionProviders });
  expect(fs.readFileSync(file("trace"), "utf8")).toBe("once\n");
  expect(result.status).toBe("completed");
  expect(calls).toBe(2);
  expect(store.listEvents(id).filter(event => event.type === "recovery.routed")).toHaveLength(1);
  expect(store.listEvents(id).filter(event => event.type === "recovery.completed")).toHaveLength(1);
});

test("operator interruption preserves the only arbitration round", async () => {
  const workflow = reviewCycle("cancel");
  workflow.steps = [workflow.steps[0]!, { id: "route", type: "condition",
    if: 'artifacts.left.status == "changes_requested"', then: "reviews", else: "complete" }];
  Object.assign(workflow.sessions!, { arbiter: { ...reviewer, role: "arbiter" } });
  Object.assign(workflow.collaboration!, { on_disagreement: { strategy: "arbiter", arbiter: "arbiter", max_rounds: 1 } });
  expect(validateAgentFlowWorkflow(workflow)).toEqual({ valid: true, errors: [] });
  createAgentFlowLifecycleRun(store, { id, workflow });
  store.writeArtifact({ id: "patch", runId: id, path: "patch.md", kind: "fixture", contentType: "text/plain", content: "diff" });
  const started = Promise.withResolvers<void>();
  let calls = 0;
  const sessionProviders = createAgentFlowSessionProviderRegistry().register("fixture", async request => {
    if (request.kind === "disagreement" && ++calls === 1) {
      started.resolve();
      await new Promise<void>(resolve => request.signal.addEventListener("abort", () => resolve(), { once: true }));
    }
    return { outputs: { [request.outputs[0]!]: JSON.stringify(request.kind === "disagreement"
      ? { status: "resolved", decision: "approved", rationale: "Looks good." }
      : { status: "changes_requested", findings: [{ summary: "Try again." }] }) } };
  });
  const running = executeAgentFlowCommandPipeline(store, id, workflow, undefined, sessionProviders);
  await started.promise;
  await executeAgentFlowRunAction(store, id, { action: "pause", guard: snapshot().guard });
  expect((await running).status).toBe("paused");
  expect(store.listEvents(id).map(event => event.type)).not.toContain("collaboration.disagreement.round_failed");
  const result = await executeAgentFlowRunAction(store, id, { action: "resume", guard: snapshot().guard }, { sessionProviders });
  expect(result.status).toBe("completed");
  expect(calls).toBe(2);
  expect(store.listEvents(id).filter(event => event.type === "collaboration.disagreement.resolved")).toHaveLength(1);
});

test("cancellation summary includes steps after a consumed pause", async () => {
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "first", type: "command", command: "true", then: "pause" },
    { id: "next", type: "command", command: "true" }, gate("confirm")
  ])));
  createAgentFlowLifecycleRun(store, { id, workflow });
  await executeAgentFlowCommandPipeline(store, id, workflow);
  await executeAgentFlowRunAction(store, id, { action: "resume", guard: snapshot().guard });
  expect(snapshot().waiting?.stepId).toBe("confirm");
  await executeAgentFlowRunAction(store, id, { action: "cancel", guard: snapshot().guard });
  expect(store.readArtifact(id, "final-summary.md").content.toString()).toContain("- first\n- next\n");
});

test("condition branch IDs cannot shadow inspector approval requirements or routes", async () => {
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "decide", type: "condition", branches: [{ id: "review", if: "inputs.ready == true", then: "review" }], else: "fail" },
    { id: "review", type: "approval", reviewer: "human", artifacts: ["patch.md"],
      on_approve: "complete", on_reject: "done", require_change_reason: true }, done
  ], { inputs: { ready: { type: "boolean" } } })));
  expect(validateAgentFlowWorkflow(workflow)).toEqual({ valid: true, errors: [] });
  createAgentFlowLifecycleRun(store, { id, workflow, inputs: { ready: true } });
  store.writeArtifact({ id: "patch", runId: id, path: "patch.md", kind: "fixture", contentType: "text/plain", content: "diff" });
  await executeAgentFlowCommandPipeline(store, id, workflow);
  expect(snapshot().waiting).toMatchObject({
    stepId: "review", requireChangeReason: true, routes: { approve: "complete", reject: "done" }
  });
  expect(snapshot().actions.find(item => item.action === "reject")).toMatchObject({
    label: "Reject", confirmation: 'Reject this gate and route to step "done"?'
  });
});

for (const abandoned of [true, false]) test("cancellation retires unconfirmed deliveries, abandoned=" + abandoned, async () => {
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([done])));
  createAgentFlowLifecycleRun(store, { id, workflow });
  const key = "external:send";
  store.acquireRunLock(id, "run", { ttlMs: 60_000 });
  store.updateRun(id, { status: "running" });
  store.claimExternalReceipt(id, key, "send");
  if (abandoned) {
    store.close();
    store = await openAgentFlowRunState({ cwd });
  }
  await executeAgentFlowRunAction(store, id, { action: "cancel", guard: snapshot().guard });
  expect(store.getRun(id)?.status).toBe("cancelled");
  if (abandoned) {
    expect(store.receipt(id, key)?.status).toBe("uncertain");
  } else {
    await store.settleExternalReceipt(id, key, "completed", "{}");
    expect(store.receipt(id, key)?.status).toBe("completed");
  }
});

test("parallel reviewer lookup ignores condition metadata with the reviewer ID", async () => {
  const workflow = reviewCycle("cancel");
  workflow.inputs = { ready: { type: "boolean" } };
  workflow.steps = [{ id: "route", type: "condition",
    branches: [{ id: "left", if: "inputs.ready == true", then: "reviews" }], else: "fail" }, workflow.steps[0]!];
  expect(validateAgentFlowWorkflow(workflow)).toEqual({ valid: true, errors: [] });
  createAgentFlowLifecycleRun(store, { id, workflow, inputs: { ready: true } });
  store.writeArtifact({ id: "patch", runId: id, path: "patch.md", kind: "fixture", contentType: "text/plain", content: "diff" });
  const providers = createAgentFlowSessionProviderRegistry().register("fixture", request => ({
    outputs: { [request.outputs[0]!]: JSON.stringify({ status: "approved", findings: [] }) }
  }));
  expect((await executeAgentFlowCommandPipeline(store, id, workflow, undefined, providers)).status).toBe("completed");
  expect(store.getArtifact(id, "left.json")).not.toBeNull();
});

test("live preflight distinguishes condition metadata from executable commands", () => {
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "route", type: "condition", branches: [{ type: "command", if: "inputs.ready == true", then: "done" }], else: "fail" }, done
  ], { inputs: { ready: { type: "boolean" } } })));
  expect(validateAgentFlowWorkflow(workflow)).toEqual({ valid: true, errors: [] });
  const providers = createAgentFlowSessionProviderRegistry();
  bindIntegrations(providers, {}, {}, new Map());
  const check = () => checkBoundaries(workflow, providers, integrationPin({}));
  expect(check).not.toThrow();
  workflow.steps.push({ id: "shell", type: "loop", body: [{ id: "work", type: "command", command: "true" }] });
  expect(check).toThrow(/unrestricted command/);
});

test("rejection confirmation explains default cancellation even with mandatory feedback", async () => {
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "gate", type: "approval", reviewer: "human", artifacts: ["patch.md"], require_change_reason: true, on_approve: "complete" }
  ])));
  expect(validateAgentFlowWorkflow(workflow)).toEqual({ valid: true, errors: [] });
  createAgentFlowLifecycleRun(store, { id, workflow });
  store.writeArtifact({ id: "patch", runId: id, path: "patch.md", kind: "fixture", contentType: "text/plain", content: "diff" });
  await executeAgentFlowCommandPipeline(store, id, workflow);
  const reject = snapshot().actions.find(item => item.action === "reject")!;
  expect(reject.confirmation).toContain("cancel");
  expect(reject.label).toBe("Reject");
  expect((await executeAgentFlowRunAction(store, id, { action: "reject", reason: "Stop", guard: snapshot().guard })).status).toBe("cancelled");
});

test("cancellation retires an abandoned inspector request while confirming the cancellation", async () => {
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([done])));
  createAgentFlowLifecycleRun(store, { id, workflow });
  store.acquireRunLock(id, "run", { ttlMs: 60_000 });
  store.actionRequest = { id: "pending", action: "resume", runId: id };
  store.transitionRunWithEvent(id, { status: "running", allowedFrom: ["pending"], event: { type: "run.resume" } });
  store.close();
  store = await openAgentFlowRunState({ cwd });
  store.actionRequest = { id: "stop", action: "cancel", runId: id };
  await executeAgentFlowRunAction(store, id, { action: "cancel", guard: snapshot().guard });
  expect(store.receipt(id, "stop")?.status).toBe("completed");
  expect(store.receipt(id, "pending")?.status).toBe("uncertain");
  store.finishReceipt(id, "pending", "completed");
  expect(store.receipt(id, "pending")?.status).toBe("completed");
});

for (const policy of ["continue", "ignore"]) test("session output failure bypasses success routing on " + policy, async () => {
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "draft", type: "session_request", session: "author", prompt: "prompt.md", inputs: [], context: { task: "draft" },
      outputs: ["plan.md"], then: "complete", on_failure: { then: policy, allowed: true } },
    { id: policy, type: "result", status: "failed" }
  ], { sessions: { author } })));
  expect(validateAgentFlowWorkflow(workflow)).toEqual({ valid: true, errors: [] });
  fs.writeFileSync(file("prompt.md"), "Draft.");
  createAgentFlowLifecycleRun(store, { id, workflow });
  const providers = createAgentFlowSessionProviderRegistry().register("fixture", () => ({ outputs: {} }));
  expect((await executeAgentFlowCommandPipeline(store, id, workflow, undefined, providers)).status).toBe("failed");
  expect(simulateAgentFlowWorkflow(workflow, { steps: { draft: { outputs: {} } } }).status).toBe("failed");
});

test("simulated provider outcomes advance only after input preflight", async () => {
  const data = definition([{ id: "loop", type: "loop", max_iterations: 2, body: [
    { id: "draft", type: "session_request", session: "author", prompt: "prompt.md", inputs: ["notes.md"], outputs: ["plan.md"],
      on_failure: { then: "continue", allowed: true } },
    { id: "supply", type: "command", command: "echo notes > notes.md", outputs: ["notes.md"], overwrite: true }
  ] }, done], { style: "recovery_pipeline", sessions: { author } });
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(data));
  expect(validateAgentFlowWorkflow(workflow)).toEqual({ valid: true, errors: [] });
  const fixture = { steps: { loop: { iterations: 2 }, supply: { outputs: { "notes.md": "notes" } },
    draft: { outcome: ["failed" as const, "succeeded" as const], outputs: { "plan.md": "ready" } } } };
  write("flow.yml", data);
  write("fixture.json", fixture);
  fs.writeFileSync(file("prompt.md"), "Draft.");
  const result = await cli("run", "flow.yml", "--id", id, "--fixture", "fixture.json");
  expect(result.code, result.output).toBe(0);
  expect(store.listEvents(id).filter(e => e.type === "fixture.invoked")).toHaveLength(1);
  expect(store.getArtifact(id, "plan.md")).toBeNull();
  const simulation = simulateAgentFlowWorkflow(workflow, fixture);
  expect(simulation.status).toBe("completed");
  expect(simulation.availableArtifacts).not.toContain("plan.md");
  expect(simulation.visitedSteps.filter(v => v.id === "draft").map(v => v.outcome)).toEqual(["failed", "failed"]);
});

test("parallel reviewers reject a second singular output", () => {
  const workflow = reviewCycle("cancel");
  const [group] = workflow.steps;
  Object.assign((group!.steps as object[])[0]!, { output: "extra.json" });
  expect(validateAgentFlowWorkflow(workflow).errors.map(issue => issue.code)).toContain("workflow.review.output.unsupported");
  expect(executableReviewGroup(workflow, group!)).toBe(false);
});

for (const style of ["pipeline", "recovery_pipeline"]) test("distinct actions cannot share a receipt in " + style, () => {
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "ask", type: "input_request", question: "Message?", save_as: "message.md" },
    ...["first", "second"].flatMap(name => [
      { id: name + "_gate", type: "approval", reviewer: "human", on_approve: name, artifacts: ["message.md"] },
      { id: name, type: "external_action", approval: name + "_gate", integration: "send", artifacts: ["message.md"],
        output: "sent.json", overwrite: true }
    ])
  ], { style })));
  expect(validateAgentFlowWorkflow(workflow).errors.map(issue => issue.code)).toContain("workflow.external.receipt_collision");
  workflow.steps[4]!.output = "other.json";
  expect(validateAgentFlowWorkflow(workflow)).toEqual({ valid: true, errors: [] });
});

test("mutually exclusive receipt producers are allowed until a route connects them", () => {
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "ask", type: "input_request", question: "Message?", save_as: "message.md" },
    { id: "route", type: "condition", if: "inputs.primary == true", then: "first_gate", else: "second_gate" },
    ...["first", "second"].flatMap(name => [
      { id: name + "_gate", type: "approval", reviewer: "human", on_approve: name, artifacts: ["message.md"] },
      { id: name, type: "external_action", approval: name + "_gate", integration: "send", artifacts: ["message.md"],
        output: "sent.json", overwrite: true, then: "complete" }
    ])
  ], { inputs: { primary: { type: "boolean" } } })));
  expect(validateAgentFlowWorkflow(workflow)).toEqual({ valid: true, errors: [] });
  workflow.steps[5]!.then = "first_gate";
  expect(validateAgentFlowWorkflow(workflow).errors.map(issue => issue.code)).toContain("workflow.external.receipt_collision");
});

for (const first of ["request", "action"]) test("receipt ownership follows reachable non-action producers, first=" + first, () => {
  const request = { id: "ask", type: "input_request", question: "Notes?", save_as: "sent.json", overwrite: true };
  const actions = [
    { id: "gate", type: "approval", reviewer: "human", on_approve: "send", artifacts: ["message.md"] },
    { id: "send", type: "external_action", approval: "gate", integration: "post", artifacts: ["message.md"],
      output: "sent.json", overwrite: true }
  ];
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "message", type: "input_request", question: "Message?", save_as: "message.md" },
    ...(first === "request" ? [request, ...actions] : [...actions, request])
  ])));
  const collisions = validateAgentFlowWorkflow(workflow).errors.filter(issue => issue.code === "workflow.external.receipt_collision");
  expect(collisions.length).toBe(first === "request" ? 1 : 0);
});

for (const wait of [0, 1]) test("parallel simulation keeps a failed branch when waiting for all, interval=" + wait, () => {
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "split", type: "parallel", max_concurrency: 2, steps: [
      { id: "retry", type: "loop", max_iterations: 2, every_seconds: wait,
        body: [{ id: "check", type: "command", command: "true", on_failure: { then: "fail" } }] },
      { id: "early", type: "command", command: "true", then: "complete" },
      { id: "last", type: "command", command: "true" }
    ] }, done
  ])));
  expect(validateAgentFlowWorkflow(workflow)).toEqual({ valid: true, errors: [] });
  const simulation = simulateAgentFlowWorkflow(workflow, { steps: { check: { outcome: ["succeeded", "failed"] } } });
  expect(simulation.visitedSteps.map(step => step.id)).toContain("last");
  expect(simulation.status).toBe("failed");
});

for (const passes of [1, 2]) test("receipt ownership considers previous loop passes, bound=" + passes, () => {
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "message", type: "input_request", question: "Message?", save_as: "message.md" },
    { id: "loop", type: "loop", max_iterations: passes, then: "complete", body: [
      { id: "ask", type: "input_request", question: "Ready?", save_as: "choice.json", overwrite: true },
      { id: "pick", type: "condition", if: "artifacts.choice.ready == true", then: "approval", else: "save" },
      { id: "save", type: "input_request", question: "Notes?", save_as: "sent.json" }
    ] },
    { id: "approval", type: "approval", reviewer: "human", on_approve: "send", artifacts: ["message.md"] },
    { id: "send", type: "external_action", approval: "approval", integration: "post", artifacts: ["message.md"],
      output: "sent.json", overwrite: true }
  ])));
  expect(validateAgentFlowWorkflow(workflow).errors.map(issue => issue.code))
    .toEqual(passes === 1 ? [] : ["workflow.external.receipt_collision"]);
});

function deploymentBranches() {
  const targets: Targets = {};
  const repository = "team/app";
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "source", type: "input_request", question: "Source?", save_as: "source.json" },
    { id: "choose", type: "condition", if: "inputs.primary == true", then: "check_a", else: "check_b" },
    ...["a", "b"].flatMap(name => {
      targets["check_" + name] = { driver: "program", program: process.execPath, settings: { repository, environment: name } };
      targets["deploy_" + name] = { driver: "github.deploy", token_env: "TOKEN", settings: { repository,
        from_environment: name, environment: "prod", revision_input: "sha", ref: "main", workflow: "deploy.yml" } };
      return [
        { id: "check_" + name, type: "approval", reviewer: "human", on_approve: "stage_" + name, artifacts: ["source.json"] },
        { id: "stage_" + name, type: "external_action", integration: "check_" + name, approval: "check_" + name,
          artifacts: ["source.json"], output: "stage.json", overwrite: true },
        { id: "release_" + name, type: "approval", reviewer: "human", on_approve: "deploy_" + name, artifacts: ["stage.json"] },
        { id: "deploy_" + name, type: "external_action", integration: "deploy_" + name, approval: "release_" + name,
          artifacts: ["stage.json"], then: "complete" }
      ];
    })
  ], { inputs: { primary: { type: "boolean" } } })));
  expect(validateAgentFlowWorkflow(workflow)).toEqual({ valid: true, errors: [] });
  const providers = createAgentFlowSessionProviderRegistry();
  bindIntegrations(providers, targets, { TOKEN: "test" }, new Map());
  return { workflow, providers, targets };
}

test("deployment preflight only considers verifier paths reaching that deployment", () => {
  const { workflow, providers, targets } = deploymentBranches();
  const check = () => checkBoundaries(workflow, providers, integrationPin(targets));
  expect(check).not.toThrow();
  workflow.steps[7]!.then = "release_a";
  expect(check).toThrow(/environment verifier/);
});

test("deployment proposals verify the actual staging receipt producer", () => {
  const { workflow, providers, targets } = deploymentBranches();
  createAgentFlowLifecycleRun(store, { id, workflow, inputs: { primary: true } });
  store.writeArtifact({ runId: id, stepId: "stage_b", id: "receipt:stage_b", path: "stage.json",
    kind: "action_receipt", contentType: "application/json", content: "{}" });
  expect(() => describeAction(store, id, workflow, workflow.steps[4]!, providers)).toThrow(/verifier/);
  expect(describeAction(store, id, workflow, workflow.steps[8]!, providers)).toContain("deploy_b");
  targets.check_b!.settings.repository = "team/other";
  expect(() => describeAction(store, id, workflow, workflow.steps[8]!, providers)).toThrow(/verifier/);
  targets.check_b!.settings = targets.check_a!.settings;
  expect(() => describeAction(store, id, workflow, workflow.steps[4]!, providers)).toThrow(/verifier/);
});

for (const watched of ["neither", "first", "second", "both"]) for (const skip of [false, true])
test("inspector renews sequential approvals over shared loop evidence, watched=" + watched + ", skip=" + skip, async () => {
  const names = ["first", "second"];
  const watches = (name: string) => watched === "both" || watched === name;
  const approvals = Object.fromEntries(names.filter(watches).map(name => [name, { invalidated_by: ["draft.md"] }]));
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "loop", type: "loop", max_iterations: 2, body: [
      { id: "write", type: "command", command: "echo draft >> draft.md", outputs: ["draft.md"], overwrite: true },
      ...names.map(name => ({ id: name, type: "approval", reviewer: "human",
        artifacts: [watches(name) ? name + ".md" : "draft.md"], on_reject: "complete" }))
    ] }, done
  ], { approvals })));
  expect(validateAgentFlowWorkflow(workflow)).toEqual({ valid: true, errors: [] });
  createAgentFlowLifecycleRun(store, { id, workflow });
  for (const name of names.filter(watches)) store.writeArtifact({ runId: id, id: name, path: name + ".md",
    content: "Summary", contentType: "text/plain", kind: "fixture" });
  await executeAgentFlowCommandPipeline(store, id, workflow);
  for (const name of [...names, ...names]) {
    const current = snapshot();
    expect(current.waiting?.stepId).toBe(name);
    if (name === "first" && current.waiting?.approvalId?.endsWith("attempt-2")) {
      expect(current.staleApprovals.map(row => row.stepId)).toEqual(["second"]);
      if (skip) {
        const result = await executeAgentFlowRunAction(store, id, { action: "reject", guard: current.guard });
        expect(result.status).toBe("failed");
        expect(store.getRun(id)?.error).toMatchObject({ code: "approval.stale", approvalStepIds: ["second"] });
        return;
      }
    }
    expect(current.actions.find(item => item.action === "approve")?.enabled).toBe(true);
    await executeAgentFlowRunAction(store, id, { action: "approve", guard: current.guard });
  }
  expect(store.getRun(id)?.status).toBe("completed");
  expect(store.listApprovals(id).filter(entry => entry.status === "approved")).toHaveLength(2);
  expect(snapshot().staleApprovals).toEqual([]);
});

test("missing shared review evidence fails before allocating reviewer attempts", async () => {
  const workflow = reviewCycle("cancel");
  createAgentFlowLifecycleRun(store, { id, workflow });
  const providers = createAgentFlowSessionProviderRegistry().register("fixture", () => ({ outputs: {} }));
  expect((await executeAgentFlowCommandPipeline(store, id, workflow, undefined, providers)).status).toBe("failed");
  expect(store.consumedAttempts(id)).toEqual({ reviews: 1 });
  const sim = simulateAgentFlowWorkflow(workflow, {});
  expect(sim.status).toBe("failed");
  expect(sim.visitedSteps.map(step => step.id)).toEqual(["reviews"]);
  expect(sim.missingArtifacts).toEqual([{ stepId: "reviews", artifact: "patch.md", kind: "input" }]);
});

test("bounded reviews revisit preparation once per completed round", async () => {
  const workflow = reviewCycle("prepare");
  workflow.collaboration!.max_review_cycles = 2;
  workflow.steps = [
    { id: "prepare", type: "command", command: "echo prepare >> trace" },
    workflow.steps[0]!,
    { ...gate("decide"), options: ["approve", "reject"], on_approve: "complete", on_reject: "prepare" }
  ];
  expect(validateAgentFlowWorkflow(workflow)).toEqual({ valid: true, errors: [] });
  const review = { status: "approved", findings: [] };
  createAgentFlowLifecycleRun(store, { id, workflow });
  store.writeArtifact({ id: "patch", runId: id, path: "patch.md", kind: "fixture", content: "diff", contentType: "text/plain" });
  const sessionProviders = createAgentFlowSessionProviderRegistry().register("fixture", request => ({
    outputs: { [request.outputs[0]!]: JSON.stringify(review) }
  }));
  await executeAgentFlowCommandPipeline(store, id, workflow, undefined, sessionProviders);
  const choose = (action: "approve" | "reject") => executeAgentFlowRunAction(store, id,
    { guard: snapshot().guard, action }, { sessionProviders });
  expect((await choose("reject")).snapshot.waiting?.stepId).toBe("decide");
  expect((await choose("approve")).status).toBe("completed");
  expect(fs.readFileSync(file("trace"), "utf8")).toBe("prepare\nprepare\n");
  const sim = simulateAgentFlowWorkflow(workflow, { artifacts: { "patch.md": "diff" }, steps: {
    left: { outputs: { "left.json": review } }, right: { outputs: { "right.json": review } },
    decide: { choice: ["reject", "approve"] }
  } });
  expect(sim.status).toBe("completed");
  expect(sim.visitedSteps.filter(step => step.id === "prepare")).toHaveLength(2);
});

for (const connected of [false, true]) test("workspace checks apply only to downstream programs, connected=" + connected, () => {
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "choose", type: "condition", if: "inputs.patch == true", then: "check", else: "ask" },
    { id: "check", type: "approval", reviewer: "human", on_approve: "verify", artifacts: ["change.diff"] },
    { id: "verify", type: "external_action", approval: "check", integration: "verify", artifacts: ["change.diff"],
      output: "report.json", then: connected ? "confirm" : "complete" },
    { id: "ask", type: "input_request", question: "Report?", save_as: "report.json", overwrite: true },
    { id: "confirm", type: "approval", reviewer: "human", on_approve: "send", artifacts: ["report.json"] },
    { id: "send", type: "external_action", approval: "confirm", integration: "post", artifacts: ["report.json"] }
  ], { inputs: { patch: { type: "boolean" } } })));
  expect(validateAgentFlowWorkflow(workflow)).toEqual({ valid: true, errors: [] });
  const providers = createAgentFlowSessionProviderRegistry();
  const targets: Targets = { post: { driver: "program", program: process.execPath, settings: {} },
    verify: { driver: "workspace", program: process.execPath, settings: { base_sha: "a".repeat(40), message: "check" } } };
  bindIntegrations(providers, targets, {}, new Map());
  checkBoundaries(workflow, providers, integrationPin(targets));
  createAgentFlowLifecycleRun(store, { id, workflow, inputs: { patch: false } });
  store.writeArtifact({ runId: id, id: "answer", stepId: "ask", path: "report.json", kind: "input",
    contentType: "application/json", content: "{}" });
  const proposal = () => describeAction(store, id, workflow, workflow.steps[4]!, providers);
  if (connected) expect(proposal).toThrow(/original verification receipt/);
  else expect(proposal()).toContain("send");
});

for (const field of ["max_duration_minutes", "max_duration_seconds", "every_seconds"])
test("loop bounds reject millisecond overflow in " + field, () => {
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "loop", type: "loop", ...(field === "every_seconds" ? { max_iterations: 2 } : {}),
      [field]: 0.025, body: [{ id: "work", type: "command", command: "true" }] }
  ])));
  expect(validateAgentFlowWorkflow(workflow)).toEqual({ valid: true, errors: [] });
  // Programmatic callers can supply numbers outside the YAML parser's range.
  workflow.steps[0]![field] = 1e308;
  expect(validateAgentFlowWorkflow(workflow).errors.map(issue => issue.code)).toContain("workflow.loop.bound.invalid");
  const sim = simulateAgentFlowWorkflow(workflow, { steps: { loop: { iterations: 2 } } });
  expect(sim.status).toBe("unresolved");
  expect(sim.visitedSteps.map(step => step.id)).toEqual(["loop"]);
});

for (const branch of ["chain", "fork", "root", "watched", "unrelated"]) test("inspector renewal follows approval outputs, " + branch, async () => {
  const names = ["first", "second", "third"];
  const artifacts = ["draft.md", "approvals/first.json", branch === "fork" ? "approvals/first.json" :
    branch === "chain" ? "decisions/second.json" : branch === "root" ? "draft.md" : "extra.md"];
  const approvals = branch === "watched" ? { third: { invalidated_by: ["decisions/second.json"] } } : {};
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "loop", type: "loop", max_iterations: 2, body: [
      { id: "write", type: "command", command: "echo draft >> draft.md; echo extra >> extra.md",
        outputs: ["draft.md", "extra.md"], overwrite: true },
      ...names.map((name, index) => ({ id: name, type: "approval", reviewer: "human",
        artifacts: [artifacts[index]], ...(index === 1 ? { output: "decisions/second.json" } : {}) }))
    ] }, done
  ], { approvals })));
  expect(validateAgentFlowWorkflow(workflow)).toEqual({ valid: true, errors: [] });
  createAgentFlowLifecycleRun(store, { id, workflow });
  await executeAgentFlowCommandPipeline(store, id, workflow);
  for (const [index, name] of [...names, ...names].entries()) {
    const current = snapshot();
    expect(current.waiting?.stepId).toBe(name);
    const enabled = current.actions.filter(action => action.enabled).map(action => action.action);
    if (index === 3) {
      expect(current.staleApprovals.map(item => item.stepId).sort()).toEqual(["second", "third"]);
      if (branch === "unrelated") {
        expect(enabled).not.toContain("approve");
        expect(enabled).not.toContain("reject");
        return;
      }
    }
    expect(enabled).toContain("approve");
    expect(enabled).toContain("reject");
    await executeAgentFlowRunAction(store, id, { action: "approve", guard: current.guard });
  }
  expect(store.getRun(id)?.status).toBe("completed");
  expect(snapshot().staleApprovals).toEqual([]);
});

for (const stage of ["pause", "input", "manual"]) test("plain resume reaches a replacement approval after a loop overwrites evidence, stage=" + stage, async () => {
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "loop", type: "loop", max_iterations: 2, body: [
      { id: "write", type: "command", command: "echo draft >> draft.md", outputs: ["draft.md"], overwrite: true,
        ...(stage === "pause" ? { then: "pause" } : {}) },
      ...(stage === "input" ? [{ id: "ask", type: "input_request", question: "Comment?", save_as: "note.md", overwrite: true }]
        : stage === "manual" ? [gate("proceed")] : []),
      { id: "confirm", type: "approval", reviewer: "human", artifacts: ["draft.md"] }
    ] }, done
  ])));
  createAgentFlowLifecycleRun(store, { id, workflow });
  await executeAgentFlowCommandPipeline(store, id, workflow);
  for (const iteration of [1, 2]) {
    expect(snapshot().staleApprovals).toHaveLength(iteration - 1);
    if (stage === "pause") {
      const result = await cli("resume", id);
      expect(result.code, result.output).toBe(3);
    } else {
      const response = stage === "input" ? { action: "provide_input" as const, answer: "ok" } : { action: "approve" as const };
      await executeAgentFlowRunAction(store, id, { ...response, guard: snapshot().guard });
    }
    expect(snapshot().waiting?.stepId).toBe("confirm");
    await executeAgentFlowRunAction(store, id, { action: "approve", guard: snapshot().guard });
  }
  expect(store.getRun(id)?.status).toBe("completed");
});

test("a persisted gate pause invalidates the action guard at a fixed timestamp", async () => {
  store.close();
  store = await openAgentFlowRunState({ cwd, now: () => "2026-01-01T00:00:00.000Z" });
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { ...gate("review"), options: ["proceed", "pause"] }, done
  ])));
  createAgentFlowLifecycleRun(store, { id, workflow });
  await executeAgentFlowCommandPipeline(store, id, workflow);
  const choice = { action: "choose" as const, outcome: "pause", guard: snapshot().guard };
  await executeAgentFlowRunAction(store, id, choice);
  await expect(executeAgentFlowRunAction(store, id, choice)).rejects.toMatchObject({ code: "AGENT_FLOW_ACTION_STALE" });
  expect(store.listEvents(id).filter(event => event.type === "manual_gate.paused")).toHaveLength(1);
});

test("fixture adapters use the persisted run ID for padded CLI input", async () => {
  write("flow.yml", definition([
    { id: "draft", type: "session_request", session: "writer", prompt: "prompt.md",
      inputs: [], context: { task: "write" }, outputs: ["x.md"] }
  ], { sessions: { writer: { provider: "fixture" } } }));
  fs.writeFileSync(file("prompt.md"), "Write.");
  write("fixture.json", { steps: { draft: { outputs: { "x.md": "ok" } } } });
  const execution = await cli("run", "flow.yml", "--id", " check ", "--fixture", "fixture.json");
  expect(execution.code, execution.output).toBe(0);
  expect(store.readArtifact(id, "x.md").content.toString()).toBe("ok");
});

test("offline parallel isolation is checked before reserving a run ID", async () => {
  const workflow = reviewCycle("cancel");
  workflow.steps = [gate("begin"), workflow.steps[0]!];
  workflow.limits = { max_frontier_calls: 4 };
  workflow.sessions = { author, left: { ...reviewer, provider: "native" }, right: reviewer };
  write("flow.yml", workflow);
  write("fixture.json", { artifacts: { "patch.md": "patch" } });
  const providers = { native: { target: "model", kind: "frontier" } };
  write(".agent-flow.yml", { version: 1, providers });
  const program = file("isolated");
  fs.writeFileSync(program, "#!/bin/sh\nexit 1\n", { mode: 0o700 });
  write("installer.yml", { version: 1, targets: { model: { driver: "codex-cli", kind: "frontier", model: "test", enabled: true } },
    integration_targets: { wrap: { driver: "isolated", program } } });
  const start = () => cli("run", "flow.yml", "--id", id, "--config", "installer.yml", "--fixture", "fixture.json");
  const denied = await start();
  expect(denied.output).toContain("isolation");
  expect(store.getRun(id)).toBeNull();
  write(".agent-flow.yml", { version: 1, providers, integrations: { native: "wrap" } });
  const retry = await start();
  expect(retry.code, retry.output).toBe(3);
  expect(snapshot().waiting?.stepId).toBe("begin");
});

for (const stage of ["gate", "plain", "interrupted", "run"]) test("resume pins the replacement fixture before executing, stage=" + stage, async () => {
  write("flow.yml", definition([
    stage === "gate" ? gate("begin") : { id: "begin", type: "command", command: "true", then: "pause" },
    { id: "hold", type: "command", command: "while [ ! -e ready ]; do sleep .02; done", timeout_seconds: 3 },
    { id: "draft", type: "session_request", session: "writer", prompt: "prompt.md",
      inputs: [], context: { task: "write" }, outputs: ["x.md"] }
  ], { sessions: { writer: { provider: "fixture" } } }));
  fs.writeFileSync(file("prompt.md"), "Write.");
  for (const name of ["previous", "replacement"]) write(name + ".json", { steps: { draft: { outputs: { "x.md": name } } } });
  const begin = await cli("run", "flow.yml", "--id", id, "--fixture", "previous.json");
  expect(begin.code, begin.output).toBe(3);
  const resume = (...args: string[]) => cli("resume", id, ...args, "--fixture", "replacement.json");
  if (stage === "gate") {
    expect((await resume("--outcome", "unknown")).code).not.toBe(0);
    expect(store.getRun(id)?.context.cliFixturePath).toBe(file("previous.json"));
  }
  if (stage === "interrupted" || stage === "run") {
    store.acquireRunLock(id, "run", { ttlMs: 60_000 });
    store.transitionRunWithEvent(id, { status: "running", allowedFrom: ["paused"], event: { type: "run.resume" } });
    store.updateRun(id, { currentStepId: "hold" });
    store.close();
    store = await openAgentFlowRunState({ cwd });
  }
  const execution = stage === "gate" ? resume("--outcome", "approve")
    : stage === "run" ? cli("run", "flow.yml", "--id", id, "--fixture", "replacement.json") : resume();
  try {
    for (let n = 0; n < 150 && !store.latestStepRecoveryState(id, "hold"); n++) await Bun.sleep(10);
    expect(store.getRun(id)?.currentStepId).toBe("hold");
    expect(store.getRun(id)?.context.cliFixturePath).toBe(file("replacement.json"));
  } finally {
    fs.writeFileSync(file("ready"), "");
    const result = await execution;
    expect(result.code, result.output).toBe(0);
  }
  expect(store.readArtifact(id, "x.md").content.toString()).toBe("replacement");
});

for (const variant of ["simple", "nested", "skip", "continue"]) test("handoff lint follows loop body exits, " + variant, async () => {
  const { lintAgentFlowWorkflow } = await import("../../src/runtime");
  const write = { id: "write", type: "command", command: "echo draft > temp.md", outputs: ["temp.md"] };
  const body = variant === "nested" ? [{ id: "inner", type: "loop", max_iterations: 1, body: [write] }]
    : variant === "skip" ? [{ id: "choose", type: "condition", if: "inputs.ok == true", then: "write", else: "pass" }, write]
    : variant === "continue" ? [write, { id: "end", type: "result", status: "continue" }] : [write];
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "repeat", type: "loop", max_iterations: 1, body },
    { id: "pass", type: "handoff", from: "author", to: "reader", artifacts: ["temp.md"] }
  ], { inputs: { ok: { type: "boolean" } }, sessions: { author, reader: reviewer } })));
  expect(validateAgentFlowWorkflow(workflow)).toEqual({ valid: true, errors: [] });
  const warnings = lintAgentFlowWorkflow(workflow).warnings.filter(warning => warning.code === "workflow.lint.artifact.read_before_write");
  expect(warnings.map(warning => warning.stepId)).toEqual(variant === "skip" ? ["pass"] : []);
});

for (const terminal of [true, false]) test("cycle validation follows only possible paused loop exits, terminal=" + terminal, () => {
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "choice", type: "condition", if: "inputs.ok == true", then: "loop", else: "after" },
    { id: "loop", type: "loop", max_iterations: 1, then: "pause", body: [
      terminal ? done : { id: "pass", type: "command", command: "true" }
    ] },
    { id: "after", type: "command", command: "true", then: "loop" }
  ], { inputs: { ok: { type: "boolean" } } })));
  const result = validateAgentFlowWorkflow(workflow);
  expect(result.errors.map(error => error.code)).toEqual(terminal ? [] : ["workflow.control_flow.cycle.unbounded"]);
  const edges = buildAgentFlowWorkflowGraph(workflow).edges.filter(edge => edge.from === "loop");
  expect(edges.some(edge => edge.to === "after")).toBe(!terminal);
  expect(edges.some(edge => edge.to === "terminal:pause")).toBe(!terminal);
  expect(edges.some(edge => edge.to === (terminal ? "done" : "pass"))).toBe(true);
});

for (const mode of ["unreachable", "reachable", "live"]) test("isolated sessions sharing an alias respect offline reachability, " + mode, async () => {
  const program = file("wrapper");
  fs.writeFileSync(program, "#!/bin/sh\nexit 1\n", { mode: 0o700 });
  write(".agent-flow.yml", { version: 1, providers: { writer: { target: "model", kind: "frontier" } },
    integrations: { writer: "wrapper" } });
  write("installer.yml", { version: 1, targets: { model: { driver: "codex-cli", kind: "frontier", model: "test", enabled: true } },
    integration_targets: { wrapper: { driver: "isolated", program } } });
  const draft = (session: string) => ({ id: session, type: "session_request", session,
    prompt: "prompt.md", inputs: [], context: { task: "write" }, outputs: [session + ".md"] });
  write("flow.yml", definition([
    gate("start"), draft("fresh"), ...(mode === "reachable" ? [] : [done]), draft("continued")
  ], { sessions: { fresh: { provider: "writer" }, continued: { provider: "writer", resume: true } },
    limits: { max_frontier_calls: 3 } }));
  const result = await cli("run", "flow.yml", "--id", id, "--config", "installer.yml", ...(mode === "live" ? ["--live"] : []));
  if (mode === "unreachable") {
    expect(result.code, result.output).toBe(3);
    expect(snapshot().waiting?.stepId).toBe("start");
  } else {
    expect(result.output).toContain("An isolated model requires a fresh session: continued");
    expect(store.getRun(id)).toBeNull();
  }
});

for (const strategy of ["arbiter", "owner_decides"]) for (const mode of ["group", "member", "recovery"])
test("resolver fixture ownership follows the executing boundary, " + strategy + ", " + mode, () => {
  const entries = ["a", "b"].flatMap(registryName => {
    const workflow = reviewCycle("revise");
    const group = workflow.steps[0]!;
    const groupId = mode === "member" ? "reviews_" + registryName : "reviews";
    group.id = groupId;
    workflow.steps[2]!.then = groupId;
    workflow.collaboration = { enabled: true, max_review_cycles: 1, on_disagreement: strategy === "arbiter"
      ? { strategy, arbiter: "judge", max_rounds: 1 } : { strategy } };
    workflow.sessions = { author, judge: { role: "arbiter", provider: "fixture" },
      left: { ...reviewer, provider: "configured" }, right: { ...reviewer, provider: "configured" } };
    if (mode === "recovery") {
      workflow.style = "recovery_pipeline";
      workflow.steps = [{ id: "loop", type: "loop", max_iterations: 2, body: [group] }];
    }
    expect(collectRequiredWorkflowProviders(workflow).includes("fixture")).toBe(mode !== "recovery");
    return collectSessionRequestSteps(workflow.steps).map(step => ({ workflow, registryName, step }));
  });
  expect(duplicateFixtureSessionStep(entries)).toEqual(mode === "group" ? { stepId: "reviews", workflows: ["a", "b"] } : undefined);
});

for (const field of ["steps", "branches"]) for (const cycle of [false, true])
test("direct review sequence preserves fallthrough and cycle limits, " + field + ", cycle=" + cycle, async () => {
  const workflow = reviewCycle("cancel");
  const members = workflow.steps[0]!.steps as typeof workflow.steps;
  const resumable = { ...reviewer, resume: true };
  workflow.sessions = { author, left: resumable, right: resumable };
  workflow.steps = [
    { id: "start", type: "command", command: "true", then: "left" },
    { id: "reviews", type: "parallel", strategy: "fail_fast", [field]: members.map(member => ({
      ...member, session: member.reviewer, ...(cycle && member.id === "right" ? { then: "left" } : {})
    })) },
    { id: "unreached", type: "result", status: "failed" }
  ];
  workflow.limits = { max_recovery_cycles: 3 };
  workflow.collaboration = { enabled: true, max_review_cycles: 1, on_disagreement: { strategy: "fail" } };
  expect(validateAgentFlowWorkflow(workflow)).toEqual({ valid: true, errors: [] });
  const approved = { status: "approved", findings: [] };
  const simulation = simulateAgentFlowWorkflow(workflow, { artifacts: { "patch.md": "diff" }, steps: {
    left: { outputs: { "left.json": approved } }, right: { outputs: { "right.json": approved } }
  } });
  createAgentFlowLifecycleRun(store, { id, workflow });
  store.writeArtifact({ id: "patch", runId: id, path: "patch.md", kind: "fixture", contentType: "text/plain", content: "diff" });
  const calls: string[] = [];
  const providers = createAgentFlowSessionProviderRegistry().register("fixture", request => {
    calls.push(request.stepId);
    return { outputs: { [request.outputs[0]!]: JSON.stringify(approved) } };
  });
  const result = await executeAgentFlowCommandPipeline(store, id, workflow, undefined, providers);
  expect(simulation.visitedSteps.map(step => step.id)).toEqual(["start", "left", "right"]);
  expect(calls).toEqual(["left", "right"]);
  expect(result.status).toBe(cycle ? "failed" : "completed");
  expect(simulation.status).toBe(result.status);
  const { edges } = buildAgentFlowWorkflowGraph(workflow);
  expect(edges).toContainEqual({ from: "left", to: "right", kind: "next" });
  expect(edges.some(edge => edge.kind === "join" || edge.kind === "branch")).toBe(false);
  expect(edges.some(edge => edge.from === "right" && edge.to === "left")).toBe(cycle);
});
