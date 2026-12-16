import { executionReachability, reachableFrom } from "./disagreement";
import { reachableProviderSessions } from "./provider_sessions";
import { nestedExecutionFields } from "./step_traversal";
import { isUtf8 } from "node:buffer";
import { createHash } from "node:crypto";
import { spawn } from "node:child_process";
import fs from "node:fs";
import path from "node:path";
import type { AgentFlowRunStateStore, AgentFlowRunStateValue, WriteAgentFlowArtifactInput } from "./run_state";
import type { AgentFlowWorkflow, AgentFlowWorkflowStep } from "./workflow";
import type { AgentFlowSessionProviderRegistry, AgentFlowSessionProviderAdapter } from "./session_request";
import { checkExternalEvidence, isSafeIntegrationJson, MAX_EXTERNAL_EVIDENCE_BYTES } from "./execution_security";
import { compareApprovalRecency, latestStaleApprovalStepIds } from "./approval_state";
import type { AgentFlowConfiguredTarget } from "./provider_config";
import { deliver, WorkspaceVerificationFailure } from "./delivery";

function stepRef(value: unknown): string {
  return typeof value === "string" ? value.trim() : "";
}

export const drivers = [
  "program",
  "isolated",
  "workspace",
  "slack",
  "gmail",
  "calendar",
  "jira.create",
  "jira.comment",
  "jira.update",
  "github.pr",
  "github.merge",
  "github.deploy"
] as const;
export interface Target {
  driver: (typeof drivers)[number];
  program?: string;
  reconcile_program?: string;
  token_env?: string;
  endpoint?: string;
  settings: Record<string, string>;
}
export type Targets = Record<string, Target>;
type Environment = Readonly<Record<string, string | undefined>>;
const record = (v: unknown): v is Record<string, unknown> => !!v && typeof v === "object" && !Array.isArray(v);
const legacyHash = (value: unknown) => createHash("sha256").update(JSON.stringify(value)).digest("hex");

function canonicalMapping(value: Record<string, unknown>) {
  return Object.fromEntries(Object.keys(value).sort().map(key => [key, value[key]]));
}

export function hash(value: unknown): string {
  const json = JSON.stringify(value, (_, item) => record(item) ? canonicalMapping(item) : item);
  return createHash("sha256").update(json).digest("hex");
}

// Pre-versioned runs used the original insertion order for pins, gate
// summaries and operation keys. Keep that entire protocol for their lifetime.
export const integrationPin = (targets: Targets) => "v2:" + hash(targets);
const versionedPin = (pin: unknown) => typeof pin === "string" && pin.startsWith("v2:");

function calendarInstant(value: unknown) {
  if (typeof value !== "string") throw new Error("Calendar timestamps must be strings.");
  const match = /^(\d{4}-\d\d-\d\d)(T(?:[01]\d|2[0-3]):[0-5]\d:[0-5]\d)(?:\.(\d+))?(Z|[+-](?:[01]\d|2[0-3]):[0-5]\d)$/i.exec(value);
  // Parse only whole seconds. Date.parse truncates longer fractions to milliseconds.
  const time = match ? Date.parse(match[1] + match[2] + match[4]) : NaN;
  if (!match || !Number.isFinite(time) || new Date(match[1]!).toISOString().slice(0, 10) !== match[1])
    throw new Error("Calendar start and end require RFC 3339 timestamps with an explicit offset.");
  return { time, fraction: match[3] ?? "" };
}

export function compareCalendarInstants(left: unknown, right: unknown): number {
  const a = calendarInstant(left);
  const b = calendarInstant(right);
  if (a.time !== b.time) return a.time - b.time;
  const digits = Math.max(a.fraction.length, b.fraction.length);
  const x = a.fraction.padEnd(digits, "0");
  const y = b.fraction.padEnd(digits, "0");
  return x === y ? 0 : x < y ? -1 : 1;
}

// Compare the approved decimal with the decimal sent on the wire, allowing
// equivalent spellings (e.g. 0.10 and 1e-1) without rounding either one.
function decimalValue(token: string): string {
  const [mantissa, exponent] = token.toLowerCase().split("e");
  const [whole, fraction = ""] = mantissa.replace("-", "").split(".");
  const digits = (whole + fraction).replace(/^0+/, "");
  if (!digits) return token.startsWith("-") ? "-0" : "0";
  let end = digits.length;
  while (digits[end - 1] === "0") end--;
  const significant = digits.slice(0, end);
  const power = Number(exponent ?? 0) - fraction.length + (digits.length - significant.length);
  return (token.startsWith("-") ? "-" : "") + significant + "e" + power;
}

export function parseIntegrationJson(source: string) {
  const result = JSON.parse(source);
  checkIntegrationTokens(source);
  return result;
}

function checkIntegrationTokens(source: string): void {
  // JSON.parse has already checked the grammar. Inspect the original keys
  // and numbers before duplicate keys and rounded values can be hidden.
  const objects: Set<string>[] = [];
  for (const [token, string, colon] of source.matchAll(/("(?:[^"\\]|\\.)*")\s*(:)?|[{}]|-?\d+(?:\.\d+)?(?:[eE][+-]?\d+)?/g)) {
    if (token === "{") objects.push(new Set());
    else if (token === "}") objects.pop();
    else if (colon) {
      const key = JSON.parse(string);
      const keys = objects.at(-1)!;
      if (keys.has(key)) throw new Error("Integration JSON cannot contain duplicate keys.");
      keys.add(key);
    } else if (!string) {
      const value = Number(token);
      if (!Number.isFinite(value) || decimalValue(token) !== decimalValue(String(value)))
        throw new Error("Integration JSON number would change during serialization.");
    }
  }
}

export function validateDeliverySettings(target: Target): void {
  if (target.endpoint !== undefined) {
    if (typeof target.endpoint !== "string") throw new Error("Expected HTTPS integration base URL.");
    const url = new URL(target.endpoint);
    if (url.protocol !== "https:" || url.username || url.password || /[?#]/.test(target.endpoint))
      throw new Error("Expected HTTPS integration base URL.");
  }
  const { driver, settings } = target;
  if (driver === "calendar") {
    if (typeof settings.to !== "string" || settings.to.split(",").some(email => !email.trim()))
      throw new Error("Calendar requires a non-empty email for every attendee.");
    if (compareCalendarInstants(settings.end, settings.start) <= 0)
      throw new Error("Calendar end must be later than start.");
    if (settings.meet !== undefined && settings.meet !== "true" && settings.meet !== "false")
      throw new Error('Calendar meet must be "true" or "false".');
  }
  if (driver === "workspace" && !/^[a-f0-9]{40}$/.test(settings.base_sha ?? ""))
    throw new Error("Workspace base_sha requires a full commit SHA.");
  if (driver.startsWith("github.") && !/^[\w.-]+\/[\w.-]+$/.test(settings.repository ?? ""))
    throw new Error("Invalid GitHub repository.");
  if (driver === "github.deploy" && settings.revision_input === "environment")
    throw new Error("Deployment revision_input must be distinct from environment.");
  if (driver === "github.merge" && !["merge", "squash", "rebase"].includes(settings.method ?? ""))
    throw new Error("Invalid GitHub merge method.");
  if (driver === "jira.create" && settings.fields !== undefined) {
    let fields: unknown;
    try { fields = JSON.parse(settings.fields); } catch { throw new Error("Invalid Jira fields JSON."); }
    if (!record(fields)) throw new Error("Jira fields must be a JSON object.");
    checkIntegrationTokens(settings.fields);
    if (["project", "issuetype", "summary", "description"].some(key => Object.hasOwn(fields, key)))
      throw new Error("Jira fields cannot override project, issuetype, summary or description.");
    if (!isSafeIntegrationJson(fields, settings.fields)) throw new Error("Sensitive Jira fields are not allowed.");
  }
  validateReconciliation(target);
}

function validateReconciliation(target: Target): void {
  const { driver, settings, reconcile_program } = target;
  const correlation = settings.correlation_input;
  if (driver === "github.deploy" && correlation !== undefined &&
      (!correlation.trim() || correlation === "environment" || correlation === settings.revision_input))
    throw new Error("Deployment correlation requires a distinct workflow input.");
  if (reconcile_program && driver !== "program" && !(driver === "github.deploy" && correlation))
    throw new Error("A reconciliation program requires a program driver or a deployment with correlation_input.");
}

export function integrationTargets(global: unknown = {}, repo: unknown = {}, aliases?: ReadonlySet<string>): Targets {
  if (!record(global) || !record(repo)) throw new Error("Expected integration mappings.");
  const entries = Object.entries(repo).filter(([alias]) => !aliases || aliases.has(alias));
  const selected = aliases && new Set(entries.map(([, name]) => name));
  const targets: Targets = Object.create(null);
  for (const [name, value] of Object.entries(global)) {
    if (selected && !selected.has(name)) continue;
    if (
      !record(value) ||
      !drivers.some((driver) => driver === value.driver) ||
      Object.keys(value).some(
        (k) => !["driver", "program", "reconcile_program", "token_env", "settings", "endpoint"].includes(k)
      )
    )
      throw new Error("Invalid integration target " + name);
    const settings = value.settings ?? {};
    if (
      !record(settings) ||
      Object.entries(settings).some(
        ([k, v]) =>
          /secret|token|password|authorization|api_key/i.test(k) || typeof v !== "string" || /[\r\n]/.test(v)
      )
    )
      throw new Error("Integration settings must be non-secret single-line strings.");
    const target = { ...value, settings } as Target;
    if (!isSafeIntegrationJson(settings, JSON.stringify(settings)))
      throw new Error("Sensitive integration settings are not allowed.");
    if (target.reconcile_program !== undefined && !path.isAbsolute(target.reconcile_program))
      throw new Error("Reconciliation requires an absolute installer program.");
    validateDeliverySettings(target);
    const local = ["isolated", "workspace", "program"].includes(target.driver);
    if (local && (typeof target.program !== "string" || !path.isAbsolute(target.program)))
      throw new Error("Expected absolute installer program for " + name);
    if (
      (!local || target.token_env !== undefined) &&
      (typeof target.token_env !== "string" || !/^[A-Za-z_][A-Za-z0-9_]*$/.test(target.token_env))
    )
      throw new Error("Expected credential environment name for " + name);
    if (target.driver !== "program" && local && target.token_env)
      throw new Error("Isolated tools cannot receive integration credentials.");
    const required: Partial<Record<Target["driver"], string[]>> = {
      program: target.settings.environment === undefined ? [] : ["repository", "environment"],
      "jira.create": ["project", "type", "summary"],
      "jira.update": ["issue"],
      "jira.comment": ["issue"],
      "github.pr": ["repository", "base", "head", "title"],
      "github.merge": ["repository", "base", "method"],
      "github.deploy": ["repository", "ref", "workflow", "environment", "from_environment", "revision_input"],
      slack: ["channel"],
      gmail: ["to", "subject"],
      calendar: ["calendar", "subject", "start", "end", "to"],
      workspace: ["base_sha", "message"]
    };
    if (
      (target.driver.startsWith("jira.") && !target.endpoint) ||
      required[target.driver]?.some((field) => !target.settings[field]?.trim())
    )
      throw new Error("Missing integration settings for " + name);
    targets[name] = target;
  }
  const resolved: Targets = Object.create(null);
  for (const [alias, key] of entries) {
    if (typeof key !== "string" || !targets[key]) throw new Error("Unknown integration target for " + alias);
    resolved[alias] = targets[key];
  }
  return resolved;
}

export function ready(t: Target, env: Environment) {
  try {
    for (const executable of [t.program, t.reconcile_program]) {
      if (executable === undefined) continue;
      if (!fs.statSync(executable).isFile()) return false;
      fs.accessSync(executable, fs.constants.X_OK);
    }
    return !t.token_env || !!env[t.token_env]?.trim();
  } catch {
    return false;
  }
}

export const MAX_INTEGRATION_RESPONSE_BYTES = 8 * 1024 * 1024;

export function program(
  executable: string,
  input: unknown,
  cwd: string,
  signal: AbortSignal,
  token?: string,
  assertActive?: () => void
): Promise<string> {
  return new Promise((resolve, reject) => {
    signal.throwIfAborted();
    const payload = JSON.stringify(input);
    const detached = process.platform !== "win32";
    assertActive?.();
    signal.throwIfAborted();
    const child = spawn(executable, [], {
      cwd,
      detached,
      stdio: ["pipe", "pipe", "ignore"],
      env: { PATH: process.env.PATH, ...(token ? { AGENT_FLOW_CREDENTIAL: token } : {}) }
    });
    const chunks: Buffer[] = [];
    let size = 0;
    const failed = () => reject(new Error("Integration program failed or was interrupted."));
    let interrupted = false;
    const interrupt = () => {
      if (interrupted) return;
      interrupted = true;
      // A wrapper may already have exited while a descendant holds stdout.
      try {
        if (detached && child.pid) process.kill(-child.pid, "SIGKILL");
        else child.kill("SIGKILL");
      } catch (error) {
        if ((error as NodeJS.ErrnoException).code !== "ESRCH") child.kill("SIGKILL");
      }
      child.stdin.destroy();
      child.stdout.destroy();
      failed();
    };
    const timeout = setTimeout(interrupt, 600_000);
    signal.addEventListener("abort", interrupt, { once: true });
    child.on("error", interrupt);
    child.stdin.on("error", interrupt);
    child.stdout.on("error", interrupt);
    child.stdout.on("data", (buf: Buffer) => {
      if ((size += buf.length) > MAX_INTEGRATION_RESPONSE_BYTES) interrupt();
      else chunks.push(buf);
    });
    child.on("close", (code) => {
      clearTimeout(timeout);
      signal.removeEventListener("abort", interrupt);
      if (code !== 0 || interrupted) return failed();
      try {
        resolve(new TextDecoder("utf-8", { fatal: true }).decode(Buffer.concat(chunks)));
      } catch {
        failed();
      }
    });
    child.stdin.end(payload);
  });
}

const isolated = new WeakMap<AgentFlowSessionProviderAdapter, Target>();
export function isolatedAdapter(target: Target, config: AgentFlowConfiguredTarget): AgentFlowSessionProviderAdapter {
  const adapter: AgentFlowSessionProviderAdapter = async (request) => {
    const inputs = request.inputs.map((item) => ({
      path: item.path,
      checksum: item.checksum,
      content: new TextDecoder("utf-8", { fatal: true, ignoreBOM: true }).decode(item.content)
    }));
    const options = config.driver === "codex-cli" ? request.codexOptions : undefined;
    const raw = await program(
      target.program!,
      {
        kind: request.kind ?? "session_request",
        model: options?.model ?? config.model,
        profile: options?.profile ?? config.profile,
        reasoningEffort: options?.reasoningEffort ?? config.reasoning_effort,
        driver: request.providerDriver,
        prompt: request.prompt.content,
        inputs,
        outputs: request.outputs,
        settings: target.settings
      },
      "/",
      request.signal,
      undefined,
      request.assertActive
    );
    const response = parseIntegrationJson(raw);
    if (request.kind === "recovery" && record(response) && Object.hasOwn(response, "recovery_status")) {
      const status = response.recovery_status;
      const metadata = response.metadata ?? {};
      if ((status !== "remediated" && status !== "unresolved") || !record(metadata) ||
          (Object.hasOwn(metadata, "recovery_status") && metadata.recovery_status !== status))
        throw new Error("Invalid isolated recovery status.");
      return { ...response, metadata: { ...metadata, recovery_status: status } };
    }
    return response;
  };
  adapter.preflight = request => {
    if (request.inputs.some(item => !isUtf8(item.content))) throw new Error("Isolated provider inputs require valid UTF-8.");
  };
  isolated.set(adapter, target);
  return adapter;
}

interface IntegrationRuntime {
  targets: Targets;
  env: Environment;
  apiKeys: Map<string, string>;
}

const runtimes = new WeakMap<AgentFlowSessionProviderRegistry, IntegrationRuntime>();
export function bindIntegrations(
  registry: AgentFlowSessionProviderRegistry, targets: Targets, env: Environment, apiKeys: Map<string, string>
) {
  runtimes.set(registry, { targets, env, apiKeys });
}

function feedsAction(
  routes: ReturnType<typeof executionReachability>, producer: AgentFlowWorkflowStep, action: AgentFlowWorkflowStep
) {
  const source = stepRef(producer.id);
  return routes.reachable.has(source) && reachableFrom(source, routes.graph).has(stepRef(action.id));
}

function matchesDeploymentVerifier(verifier: Target | undefined, deployment: Target) {
  return verifier?.driver === "program" && !!verifier.settings.environment &&
    verifier.settings.repository === deployment.settings.repository &&
    verifier.settings.environment === deployment.settings.from_environment;
}

export function checkBoundaries(
  workflow: AgentFlowWorkflow,
  registry: AgentFlowSessionProviderRegistry,
  pin: unknown,
  reachableGroups?: ReadonlySet<string>
) {
  const runtime = runtimes.get(registry);
  const live = pin !== undefined;
  const groups = new Set<string>();
  let routes: ReturnType<typeof executionReachability> | undefined;
  function scan(steps: AgentFlowWorkflowStep[], nested = false) {
    for (const step of steps) {
      if (!record(step)) continue;
      const type = String(step.type).trim();
      if (live && record(step.on_failure) && step.on_failure.route_to)
        throw new Error("Guarded workflows cannot invoke recovery adapters.");
      if (type === "external_action") {
        if (!live || nested) throw new Error("External actions require --live and top-level execution.");
        if (step.on_failure !== undefined) throw new Error("External actions cannot declare on_failure.");
        if (step.outputs !== undefined) throw new Error("External actions use a single output receipt.");
        const t = runtime?.targets[String(step.integration)];
        if (!runtime || !t || t.driver === "isolated" || !ready(t, runtime.env))
          throw new Error("Integration unavailable: " + step.integration);
        validateDeliverySettings(t);
        if (t.driver === "github.deploy") {
          const paths = routes ??= executionReachability(workflow.steps);
          if (paths.reachable.has(stepRef(step.id))) {
            const producers = steps.filter(s => stepRef(s.type) === "external_action" && Array.isArray(step.artifacts) &&
              s.output === step.artifacts[0] && feedsAction(paths, s, step));
            if (!producers.length || !producers.every(s => matchesDeploymentVerifier(runtime.targets[String(s.integration)], t)))
              throw new Error("Deployment requires a configured environment verifier receipt.");
          }
        }
        if (t.driver === "github.merge" || step.staging_consent !== undefined) {
          const consent = steps.find((s) => stepRef(s.id) === stepRef(step.staging_consent));
          if (
            consent?.type !== "approval" ||
            consent.reviewer !== "human" ||
            stepRef(consent.id) === stepRef(step.approval) ||
            stepRef(consent.on_approve) !== stepRef(step.approval) ||
            JSON.stringify(consent.artifacts) !== JSON.stringify(step.artifacts)
          )
            throw new Error("Merge requires separate pre-merge staging consent on the PR evidence.");
        }
        const gate = steps.find((s) => stepRef(s.id) === stepRef(step.approval));
        if (
          !gate ||
          gate.type !== "approval" ||
          gate.reviewer !== "human" ||
          stepRef(gate.on_approve) !== stepRef(step.id) ||
          steps.filter((s) => stepRef(s.type) === "external_action" && stepRef(s.approval) === stepRef(gate.id)).length !== 1 ||
          !Array.isArray(gate.artifacts) ||
          JSON.stringify(gate.artifacts) !== JSON.stringify(step.artifacts)
        )
          throw new Error("Each external action needs its own human approval over the same ordered artifacts.");
      }
      if (live && ["workflow", "command", "mcp_call", "artifact_transform"].includes(type))
        throw new Error("Guarded runs cannot execute unrestricted command, MCP, transform or child workflow steps.");
      for (const field of nestedExecutionFields(step)) {
        const children = step[field];
        if (!Array.isArray(children)) continue;
        if (type === "parallel" && (live || !reachableGroups || reachableGroups.has(String(step.id).trim())))
          for (const member of children as AgentFlowWorkflowStep[])
            if (record(member) && String(member.type).trim() === "review") groups.add(String(member.reviewer).trim());
        scan(children as AgentFlowWorkflowStep[], true);
      }
    }
  }
  scan(workflow.steps);
  const pinFor = versionedPin(pin) ? integrationPin : legacyHash;
  if (live && (!runtime || pin !== pinFor(runtime.targets) || workflow.notify?.length))
    throw new Error("Integration bindings changed or workflow enables unguarded notifications.");
  let offlineSessions: Set<string> | undefined;
  for (const [name, session] of Object.entries(workflow.sessions ?? {})) {
    if (!record(session)) continue;
    const alias = String(session.provider).trim();
    const target = isolated.get(registry.get(alias)!);
    if (target) {
      // Several sessions may share this alias, including unused ones.
      if (!live && !groups.has(name)) {
        offlineSessions ??= reachableProviderSessions(workflow);
        if (!offlineSessions.has(name)) continue;
      }
      if (session.resume === true) throw new Error("An isolated model requires a fresh session: " + name);
      if (!runtime || !ready(target, runtime.env)) throw new Error("Unavailable isolated model program: " + alias);
      continue;
    }
    if (!live && !groups.has(name)) continue;
    const descriptor = registry.describe(alias);
    if (!live && descriptor?.kind === "fixture") continue;
    if (["openai-compatible", "openai-responses", "anthropic-messages"].includes(descriptor?.driver ?? "")) {
      const key = runtime?.apiKeys.get(alias);
      if (key && (!runtime || !Object.hasOwn(runtime.env, key) || !runtime.env[key]?.trim()))
        throw new Error(`Credential environment variable ${key} is not set for ${alias}.`);
      if (session.resume === true || (record(session.authority) && session.authority.can_modify_files === true))
        throw new Error(`HTTP model session ${name} cannot resume conversations or modify files.`);
      continue;
    }
    throw new Error("Guarded models need an artifact-only HTTP provider or installer isolation program: " + alias);
  }
}

function proposal(
  store: AgentFlowRunStateStore,
  runId: string,
  step: AgentFlowWorkflowStep,
  registry: AgentFlowSessionProviderRegistry
) {
  const runtime = runtimes.get(registry)!;
  const target = runtime.targets[String(step.integration)]!;
  const context = store.getRun(runId)!.context;
  const workflow = context.workflow as unknown as AgentFlowWorkflow;
  const canonical = versionedPin(context.livePin);
  let total = 0;
  let publication = false;
  const inputs = (step.artifacts as string[]).map((path, index) => {
    const { artifact, content } = store.readArtifact(runId, path, { maxBytes: MAX_EXTERNAL_EVIDENCE_BYTES });
    if (!artifact.checksum) throw new Error("Unverified action evidence.");
    const text = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true }).decode(content);
    total = checkExternalEvidence(workflow, artifact.declaredPath, text, total, artifact.contentType);
    if (index === 0 && (target.driver === "program" || target.driver === "github.deploy")) {
      const producers = workflow.steps.filter(s => stepRef(s.type) === "external_action" && s.output === path);
      const producer = producers.find(s => stepRef(s.id) === artifact.producerStepId);
      const workspace = (s: AgentFlowWorkflowStep) => runtime.targets[String(s.integration)]?.driver === "workspace";
      let routes: ReturnType<typeof executionReachability> | undefined;
      const upstream = (s: AgentFlowWorkflowStep) => feedsAction(routes ??= executionReachability(workflow.steps), s, step);
      if ((target.driver === "github.deploy" || producers.some(s => workspace(s) && upstream(s))) &&
          (!producer || artifact.kind !== "action_receipt" || artifact.id !== "receipt:" + stepRef(producer.id)))
        throw new Error("Expected the original verification receipt.");
      if (target.driver === "github.deploy" && (!producer ||
          !matchesDeploymentVerifier(runtime.targets[String(producer.integration)], target) ||
          !upstream(producer)))
        throw new Error("Expected a receipt from the configured environment verifier for this deployment.");
      publication = target.driver === "program" && !!producer && workspace(producer);
    }
    return { path, checksum: artifact.checksum, text };
  });
  const digest = (canonical ? hash : legacyHash)([store.repoRoot, runId, step.id, target, inputs]);
  const summary = JSON.stringify(
    {
      action: step.id,
      driver: target.driver,
      destination: canonical ? canonicalMapping(target.settings) : target.settings,
      endpoint: target.endpoint,
      program: target.program,
      digest
    },
    null,
    2
  );
  return { target, inputs, digest, summary, publication, token: target.token_env ? runtime.env[target.token_env] : undefined };
}

export function describeAction(
  store: AgentFlowRunStateStore,
  runId: string,
  workflow: AgentFlowWorkflow,
  gate: AgentFlowWorkflowStep,
  registry: AgentFlowSessionProviderRegistry
) {
  const step = workflow.steps.find(
    (s) => stepRef(s.type) === "external_action" && (stepRef(s.approval) === stepRef(gate.id) || stepRef(s.staging_consent) === stepRef(gate.id))
  );
  return step ? proposal(store, runId, step, registry).summary : undefined;
}

export class UncertainDelivery extends Error {}

function receiptDestination(
  store: AgentFlowRunStateStore, runId: string, step: AgentFlowWorkflowStep, replayingCompleted = false
) {
  if (typeof step.output !== "string") return undefined;
  const receiptId = "receipt:" + stepRef(step.id);
  const owner = store.getArtifact(runId, step.output);
  const backing = store.getArtifactBackingSnapshot(runId, step.output);
  const occupied = owner
    ? owner.id !== receiptId || owner.producerStepId !== stepRef(step.id) || owner.kind !== "action_receipt" ||
      (!replayingCompleted && step.overwrite !== true) || (backing.exists && owner.checksum !== backing.checksum)
    : backing.exists || store.getArtifactById(runId, receiptId) !== null;
  if (occupied) {
    throw new UncertainDelivery("Receipt destination is already occupied. No receipt was written.");
  }
  // Pin both ownership and bytes until publication, including an initially empty destination.
  return { artifact: owner, backingExists: backing.exists, backingChecksum: backing.checksum };
}

// Lookup and publication use the same approval key as the original dispatch.
export function externalOperation(store: AgentFlowRunStateStore, runId: string, step: AgentFlowWorkflowStep) {
  const approvals = store.listApprovals(runId).sort(compareApprovalRecency);
  const gate = approvals.filter(a => a.stepId === stepRef(step.approval)).at(-1);
  if (!gate) return undefined;
  const approvalKey = hash([step.id, gate.id]);
  const legacyKey = "external:" + approvalKey;
  const legacy = store.receipt(runId, legacyKey);
  const key = legacy ? legacyKey : "external:v2:" + approvalKey;
  return { approvals, gate, key, existing: legacy ?? store.receipt(runId, key), legacy: !!legacy };
}

export async function executeExternal(
  store: AgentFlowRunStateStore,
  runId: string,
  step: AgentFlowWorkflowStep,
  registry: AgentFlowSessionProviderRegistry,
  operation: ReturnType<typeof externalOperation>
): Promise<{ result: AgentFlowRunStateValue; destination: WriteAgentFlowArtifactInput["requiredCurrentArtifact"] }> {
  const { target, inputs, digest, summary, publication, token } = proposal(store, runId, step, registry);
  if (!operation) throw new Error("No matching human approval for this operation.");
  const { approvals, gate, key, existing, legacy } = operation;
  if (target.driver === "github.merge" || step.staging_consent !== undefined) {
    const staging = approvals.filter((a) => a.stepId === stepRef(step.staging_consent)).at(-1);
    if (
      staging?.status !== "approved" || staging.id === gate.id ||
      staging.requestedBy !== "human" ||
      !String(staging.context.message).endsWith(summary)
    )
      throw new Error("Staging consent is missing or stale.");
  }
  if (gate.status !== "approved" || gate.requestedBy !== "human" || !String(gate.context.message).endsWith(summary))
    throw new Error("No matching human approval for this exact operation.");
  if (latestStaleApprovalStepIds(store, runId).length)
    throw new Error("Refresh stale approvals before external actions.");

  // The proposal is shared by related gates. Only the dispatching approval identifies a send.
  // Older in-flight deliveries used the proposal digest itself, so keep their original lookup key.
  const operationKey = legacy ? digest : hash([digest, gate.id]);
  let destination = existing ? receiptDestination(store, runId, step, existing.status === "completed") : undefined;
  if (existing?.status === "completed") return { result: JSON.parse(existing.result!), destination };
  if (existing?.status === "failed") throw new Error("The approved workspace check failed. Review the receipt before starting a new run.");
  const controller = new AbortController();
  const stop = () => store.runLockInterruption() || store.getRun(runId)?.status !== "running";
  if (stop()) throw new Error("Executor stopped.");
  // A clean lease release can also leave a running claim if receipt settlement failed.
  // Only the current lease owner can reclaim a local check. Remote effects must reconcile.
  const restartWorkspace = target.driver === "workspace" &&
    (existing?.status === "interrupted" || existing?.status === "uncertain" || existing?.status === "running")
    ? existing.status : undefined;
  let dispatched = !!existing && !restartWorkspace;
  const beforeDispatch = () => {
    if (
      dispatched ||
      controller.signal.aborted ||
      stop() ||
      latestStaleApprovalStepIds(store, runId).length ||
      proposal(store, runId, step, registry).digest !== digest
    )
      throw new Error("Delivery interrupted or evidence changed.");
    destination = receiptDestination(store, runId, step);
    store.claimExternalReceipt(runId, key, stepRef(step.id), restartWorkspace);
    dispatched = true;
  };
  const timer = setInterval(() => {
    try {
      if (stop()) controller.abort();
    } catch {
      // Lost visibility into the run. Abort and settle through the same
      // receipt path as cancellation, even if the next read succeeds.
      controller.abort();
    }
  }, 100);
  let result: AgentFlowRunStateValue;
  let json: string;
  try {
    result = await deliver({
      target,
      inputs,
      publication,
      digest: operationKey,
      token,
      root: store.repoRoot,
      signal: AbortSignal.any([controller.signal, AbortSignal.timeout(600_000)]),
      reconcile: !!existing && !restartWorkspace,
      beforeDispatch
    });
    json = JSON.stringify(result);
    if (target.driver === "workspace") {
      // Publication receives the encoded receipt as a single input artifact.
      const bytes = Buffer.byteLength(json);
      if (bytes > MAX_EXTERNAL_EVIDENCE_BYTES) {
        throw new WorkspaceVerificationFailure("Workspace receipt exceeds the 2 MiB publication limit.", {
          stage: "oversized", bytes, limit: MAX_EXTERNAL_EVIDENCE_BYTES,
          ...(record(result) ? { tree: result.tree, base: result.base, sha: result.sha } : {})
        });
      }
    }
    if (!isSafeIntegrationJson(result, json)) throw new Error("Sensitive receipt.");
  } catch (error) {
    if (error instanceof UncertainDelivery) throw error;
    if (!dispatched)
      throw new UncertainDelivery(
        "Preflight did not pass. No dispatch attempted. Recheck configuration, revision and required reviews before resuming."
      );
    // Workspace checks are local and cannot publish. A failed check cannot
    // be reconciled as a remote delivery, and never produces a success artifact.
    if (target.driver === "workspace") {
      if (controller.signal.aborted && !store.runLockInterruption() && store.getRun(runId)?.status === "paused") {
        await store.settleExternalReceipt(runId, key, "interrupted");
        throw new UncertainDelivery("Workspace check interrupted. Resume to rerun the approved local check.");
      }
      const failure = error instanceof WorkspaceVerificationFailure ? error :
        new WorkspaceVerificationFailure("Workspace check did not complete.", { stage: "workspace" });
      if (!store.runLockInterruption()) {
        const json = JSON.stringify(failure.evidence);
        const safe = isSafeIntegrationJson(failure.evidence, json)
          ? json : JSON.stringify({ stage: "workspace", withheld: true });
        await store.settleExternalReceipt(runId, key, "failed", safe);
      }
      throw failure;
    }
    if (!store.runLockInterruption()) await store.settleExternalReceipt(runId, key, "uncertain");
    throw new UncertainDelivery(
      "Delivery unconfirmed. Reconcile with the destination before continuing. Resume only checks existing delivery."
    );
  } finally {
    clearInterval(timer);
  }
  // The adapter confirmed delivery. Local persistence failures must never
  // enter transport error handling or downgrade the result to uncertain.
  await store.settleExternalReceipt(runId, key, "completed", json);
  return { result, destination };
}
