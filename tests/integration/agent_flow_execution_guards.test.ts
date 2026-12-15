import { afterEach, beforeEach, expect, test } from "bun:test";
import fs from "node:fs";
import { createHash } from "node:crypto";
import os from "node:os";
import path from "node:path";
import { runCli } from "../../src/cli/router";
import {
  buildAgentFlowRunActionSnapshot, createAgentFlowLifecycleRun, createAgentFlowSessionProviderRegistry,
  executeAgentFlowCommandPipeline, executeAgentFlowRunAction, openAgentFlowRunState,
  parseAgentFlowWorkflowOrThrow, simulateAgentFlowWorkflow, validateAgentFlowWorkflow,
  type AgentFlowRunStateStore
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
  const repository = { version: 1, providers, integrations: { writer: "isolated" } };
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

function delivery(evidence: string, mode = "deny", program = "cat >> trace; echo '{\"verified\":true,\"id\":\"one\"}'", repeat = false, overwrite = false) {
  fs.writeFileSync(file("post"), "#!/bin/sh\n" + program + "\n", { mode: 0o700 });
  write(".agent-flow.yml", { version: 1, integrations: { send: "adapter" } });
  write("installer.yml", { version: 1, integration_targets: { adapter: { driver: "program", program: file("post") } } });
  write("flow.yml", definition([
    { id: "ask", type: "input_request", question: "Message?", save_as: evidence },
    { id: "consent", type: "approval", reviewer: "human", artifacts: [evidence], on_approve: "send" },
    { id: "send", type: "external_action", integration: "send", artifacts: [evidence], approval: "consent", output: "sent.json", overwrite,
      ...(repeat ? { then: "consent" } : {}) }
  ], { policies: { sensitive_inputs: mode }, ...(repeat ? { style: "recovery_pipeline", limits: { max_recovery_cycles: 2 } } : {}) }));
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

test("a file created during dispatch is preserved when publishing the receipt", async () => {
  const program = "cat >> trace; printf unrelated > \"$(cat receipt-path)\"; echo '{\"verified\":true,\"id\":\"sent\"}'";
  expect((await delivery("message.md", "deny", program, false, true)).code).toBe(3);
  const runtime = { config: { configPath: file("installer.yml") } };
  await executeAgentFlowRunAction(store, id, { guard: snapshot().guard, action: "provide_input", answer: "hello" }, runtime);
  fs.writeFileSync(file("receipt-path"), receiptPath());
  const result = await executeAgentFlowRunAction(store, id, { guard: snapshot().guard, action: "approve" }, runtime);
  expect(result.status).toBe("paused");
  expect(store.recentReceipts(id)[0]?.status).toBe("completed");
  expect(store.getArtifact(id, "sent.json")).toBeNull();
  expect(fs.readFileSync(receiptPath(), "utf8")).toBe("unrelated");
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
  for (const invalid of ["", "0".repeat(64)]) {
    fs.writeFileSync(file("proof"), invalid);
    expect((await cli("resume", id, ...config)).code).toBe(3);
    expect(store.recentReceipts(id)[0]?.status).toBe("uncertain");
    expect(store.getArtifact(id, "sent.json")).toBeNull();
  }
  fs.writeFileSync(file("proof"), original);
  const result = await cli("resume", id, ...config);
  expect(result.code, result.output).toBe(0);
  const requests = fs.readFileSync(file("trace"), "utf8").trim().split("\n").map(line => JSON.parse(line));
  expect(requests.map(r => r.mode)).toEqual(["execute", "reconcile", "reconcile", "reconcile"]);
  expect(requests.every(r => r.idempotencyKey === original)).toBe(true);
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

function group(maxCalls: number) {
  const names = ["logic", "database"];
  const workflow = parseAgentFlowWorkflowOrThrow(JSON.stringify(definition([
    { id: "reviews", type: "parallel", strategy: "fail_fast", max_concurrency: 2,
      steps: names.map(name => ({ id: name, type: "review", reviewer: name, subject: "author",
        artifacts: ["patch.md"], outputs: [name + ".json"] })) }
  ], {
    style: "collaborative", limits: { max_model_calls: maxCalls }, collaboration: { enabled: true },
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
