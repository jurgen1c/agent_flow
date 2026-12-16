import fs from "node:fs";
import { hasInterruptedExecution, interruptedWorkflowChild, reachableProviderBindingWorkflows } from "./command_execution";
import type { AgentFlowMcpCallRegistry } from "./mcp_call";
import path from "node:path";
import { AgentFlowRunStateError, normalizeAgentFlowArtifactPath, type AgentFlowRunRecord, type AgentFlowRunStateStore, type AgentFlowRunStateValue } from "./run_state";
import { parseAgentFlowSimulationFixture } from "./simulation";
import type { AgentFlowWorkflow, AgentFlowWorkflowStep } from "./workflow";
import { createAgentFlowFixtureSessionProvider, type AgentFlowSessionProviderResponse } from "./session_request";
import { createAgentFlowConfiguredProviderRegistry } from "./provider_drivers";
import { loadAgentFlowProviderCatalog } from "./provider_config";
import { createAgentFlowWorkflowRegistry, createAgentFlowWorkflowRegistryFromSnapshot, type AgentFlowWorkflowRegistry } from "./recovery";
import { executionReachability, reviewMembers, disagreementReview, isReviewBoundary, workflowReviewCycleStepIds, parseAgentFlowDisagreementPolicy, type AgentFlowDisagreementDecision } from "./disagreement";

interface ResolutionError { exitCode: number; stderr?: string }

export interface ResumeOptions {
  cwd?: string;
  homeDir?: string;
  env?: Readonly<Record<string, string | undefined>>;
  fixturePath?: string;
  configPath?: string;
}

// Keep one source of truth for a CLI fixture. A later explicit override
// belongs to that run and its descendants, including existing paused children.
function inheritedFixturePath(run: AgentFlowRunRecord, store: AgentFlowRunStateStore): string | undefined {
  const visited = new Set<string>();
  let current: AgentFlowRunRecord | null = run;
  while (current && !visited.has(current.id)) {
    if (typeof current.context.cliFixturePath === "string") return current.context.cliFixturePath;
    visited.add(current.id);
    current = current.parentRunId ? store.getRun(current.parentRunId) : null;
  }
  return undefined;
}

export function missingDirectMcp(workflows: AgentFlowWorkflow[], mcpCalls?: AgentFlowMcpCallRegistry) {
  for (const workflow of workflows) {
    const missing = collectWorkflowSteps(workflow.steps).filter(step =>
      String(step.type ?? "").trim() === "mcp_call"
      && (step.via === undefined || String(step.via).trim() === "direct")
      && !(typeof step.server === "string" && step.server.trim() && mcpCalls?.get(step.server.trim())));
    if (!missing.length) continue;
    const { reachable } = executionReachability(workflow.steps);
    const step = missing.find(step => reachable.has(String(step.id).trim()));
    if (step) return { workflow, step };
  }
  return undefined;
}

export function resolveResumeRuntime(
  run: AgentFlowRunRecord, options: ResumeOptions, store: AgentFlowRunStateStore, mcpCalls?: AgentFlowMcpCallRegistry
) {
  const runId = run.id;
  const workflow = run.context.workflow;
  const fixturePath = options.fixturePath ?? inheritedFixturePath(run, store);
  if (run.context.livePin !== undefined && fixturePath !== undefined) return { exitCode: 2, stderr: "Live runs cannot use fixtures." };
  const fixture = fixturePath === undefined ? null : readRunFixture(fixturePath, options.cwd);
  if (fixture !== null && "exitCode" in fixture) return fixture;
  const persistedWorkflow = workflow as unknown as AgentFlowWorkflow;
  const workflowRegistryName = typeof run.context.workflowRegistryName === "string"
    && run.context.workflowRegistryName.trim().length > 0
    ? run.context.workflowRegistryName.trim()
    : persistedWorkflow.name;
  const workflows = reachableWorkflowRegistry(
    createAgentFlowWorkflowRegistryFromSnapshot(
      run.context.workflowRegistry ?? { [workflowRegistryName]: persistedWorkflow } as unknown as AgentFlowRunStateValue
    ),
    workflowRegistryName
  );
  const registeredWorkflows = reachableProviderBindingWorkflows(workflows.get(workflowRegistryName)!, workflows);
  const directMcp = missingDirectMcp(registeredWorkflows, mcpCalls);
  if (directMcp !== undefined) {
    return {
      exitCode: 1,
      stderr: `Stock Agent Flow CLI cannot execute direct MCP step ${String(directMcp.step.id)} in workflow ${directMcp.workflow.name}; use via: codex with a named Codex session or run through a host that registers MCP adapters.`
    };
  }
  const fixtures = new Map<string, Exclude<ReturnType<typeof readRunFixture>, ResolutionError>>();
  if (fixture !== null) {
    fixtures.set(runId, fixture);
    const childArrays = new Map<string, Set<string>>();
    // A child can be resumed directly with a different fixture and pause
    // again. Validate those overrides before consuming a parent decision.
    let current = run;
    const visited = new Set<string>();
    while (!visited.has(current.id)) {
      visited.add(current.id);
      const waiting = current.context.waiting;
      let childId: string | undefined;
      if (waiting && typeof waiting === "object" && !Array.isArray(waiting) &&
          waiting.kind === "workflow" && typeof waiting.childRunId === "string") {
        childId = waiting.childRunId;
      } else if (waiting === undefined && current.currentStepId) {
        // A pause during a child call can precede creation of the parent wait.
        const definition = current.context.workflow as unknown as AgentFlowWorkflow;
        const cursor = collectWorkflowSteps(definition.steps).find(step =>
          String(step.id).trim() === current.currentStepId && String(step.type).trim() === "workflow");
        if (cursor) childId = interruptedWorkflowChild(store, current.id, current.currentStepId)?.childRunId;
      }
      if (!childId) break;
      const child = store.getRun(childId);
      if (!child || child.parentRunId !== current.id ||
          (child.status !== "paused" && !hasInterruptedExecution(child))) break;
      current = child;
      if (typeof child.context.cliFixturePath !== "string") continue;
      const override = readRunFixture(child.context.cliFixturePath, options.cwd);
      if ("exitCode" in override) return override;
      fixtures.set(child.id, override);
      if (override.arrayOutputSteps.size) {
        const entry = String(child.context.workflowRegistryName ?? child.workflowName);
        for (const name of reachableWorkflowRegistry(workflows, entry).names()) {
          const steps = childArrays.get(name) ?? new Set<string>();
          for (const stepId of override.arrayOutputSteps) steps.add(stepId);
          childArrays.set(name, steps);
        }
      }
    }
    const sessionRequestSteps = fixtureSessionSteps(workflows, registeredWorkflows);
    const duplicateFixtureStep = duplicateFixtureSessionStep(sessionRequestSteps);
    if (duplicateFixtureStep !== undefined) {
      return {
        exitCode: 2,
        stderr: `Run fixture step ID ${JSON.stringify(duplicateFixtureStep.stepId)} is used by multiple reachable workflows (${duplicateFixtureStep.workflows.join(", ")}); fixture-backed session step IDs must be unique across the reachable workflow registry.`
      };
    }
    const unsupportedOutputStep = sessionRequestSteps.find(({ registryName, workflow: registeredWorkflow, step }) => {
      const id = String(step.id ?? "").trim();
      return (fixture.arrayOutputSteps.has(id) || childArrays.get(registryName)?.has(id))
        && providerForSessionRequestStep(registeredWorkflow, step) === "fixture";
    });
    if (unsupportedOutputStep !== undefined) {
      return {
        exitCode: 2,
        stderr: `Run fixture step ${String(unsupportedOutputStep.step.id).trim()}.outputs must be an object with materializable output values; array-form outputs are simulation-only.`
      };
    }
  }
  const usesFixtureProvider = registeredWorkflows.some((registeredWorkflow) =>
    collectRequiredWorkflowProviders(registeredWorkflow).includes("fixture")
  );
  const pinnedOverrides = persistedProviderOverrides(run.context.providerBindings, runId);
  const catalog = loadAgentFlowProviderCatalog({
    cwd: options.cwd,
    env: options.env,
    homeDir: options.homeDir,
    ...(options.configPath === undefined ? {} : { configPath: options.configPath }),
    overrides: pinnedOverrides,
    allIntegrations: run.context.livePin !== undefined,
    aliases: pinnedOverrides.map((override) => override.slice(0, override.indexOf("=")))
  });
  const providers = createAgentFlowConfiguredProviderRegistry(catalog, { env: options.env });
  if (fixture !== null) {
    const adapters = new Map(Array.from(fixtures, ([id, source]) => [id, createAgentFlowFixtureSessionProvider(
      source.responses, source.outcomes, source.disagreements, store
    )]));
    providers.register("fixture", request => {
      // Descendants started during this continuation inherit the nearest override.
      let id: string | null | undefined = request.runId;
      const visited = new Set<string>();
      while (id && !visited.has(id)) {
        const adapter = adapters.get(id);
        if (adapter) return adapter(request);
        visited.add(id);
        id = store.getRun(id)?.parentRunId;
      }
      throw new Error("Cannot resolve fixture for run " + request.runId);
    });
  }
  return { providers, workflows, persistedWorkflow, usesFixtureProvider };
}

export function persistedProviderOverrides(
  value: AgentFlowRunStateValue | undefined,
  runId: string
): string[] {
  if (value === undefined) return [];
  if (value === null || typeof value !== "object" || Array.isArray(value)) {
    throw new AgentFlowRunStateError(
      `Agent Flow run ${runId} has invalid pinned provider configuration.`,
      "AGENT_FLOW_PROVIDER_CONFIG_STATE"
    );
  }
  return Object.entries(value).sort(([left], [right]) => left.localeCompare(right)).map(([alias, binding]) => {
    if (binding === null || typeof binding !== "object" || Array.isArray(binding)
        || typeof binding.target !== "string") {
      throw new AgentFlowRunStateError(
        `Agent Flow run ${runId} has invalid pinned provider configuration for alias ${JSON.stringify(alias)}.`,
        "AGENT_FLOW_PROVIDER_CONFIG_STATE"
      );
    }
    return `${alias}=${binding.target}`;
  });
}

export function readRunFixture(
  fixturePath: string,
  cwd?: string
): {
  inputs: Record<string, AgentFlowRunStateValue>;
  artifacts: Record<string, AgentFlowRunStateValue>;
  responses: Record<string, AgentFlowSessionProviderResponse>;
  outcomes: Record<string, "succeeded" | "failed" | Array<"succeeded" | "failed">>;
  disagreements: Record<
    string,
    AgentFlowDisagreementDecision | "unresolved" | "failed"
      | Array<AgentFlowDisagreementDecision | "unresolved" | "failed">
  >;
  arrayOutputSteps: Set<string>;
} | ResolutionError {
  const resolvedPath = cwd === undefined ? fixturePath : path.resolve(cwd, fixturePath);
  let source: string;
  try {
    source = fs.readFileSync(resolvedPath, "utf8");
  } catch (error) {
    return { exitCode: 1, stderr: `Could not read Agent Flow run fixture ${fixturePath}: ${error instanceof Error ? error.message : String(error)}` };
  }
  const parsed = parseAgentFlowSimulationFixture(source);
  if (!parsed.ok) return { exitCode: 2, stderr: `Could not parse Agent Flow run fixture ${fixturePath}: ${parsed.error}` };
  const responses: Record<string, AgentFlowSessionProviderResponse> = {};
  const outcomes: Record<string, "succeeded" | "failed" | Array<"succeeded" | "failed">> = {};
  const disagreements: Record<
    string,
    AgentFlowDisagreementDecision | "unresolved" | "failed"
      | Array<AgentFlowDisagreementDecision | "unresolved" | "failed">
  > = {};
  const arrayOutputSteps = new Set<string>();
  for (const [stepId, fixture] of Object.entries(parsed.fixture.steps ?? {})) {
    if (fixture.outcome !== undefined) outcomes[stepId] = fixture.outcome;
    if (fixture.disagreement !== undefined) disagreements[stepId] = fixture.disagreement;
    if (Array.isArray(fixture.outputs)) {
      arrayOutputSteps.add(stepId);
      continue;
    }
    if (fixture.outputs === undefined) continue;
    const outputs: Record<string, string> = {};
    for (const [declaredPath, value] of Object.entries(fixture.outputs)) {
      let canonicalPath: string;
      try {
        canonicalPath = normalizeAgentFlowArtifactPath(declaredPath);
      } catch (error) {
        return { exitCode: 2, stderr: `Run fixture step ${stepId} output ${JSON.stringify(declaredPath)} is invalid: ${error instanceof Error ? error.message : String(error)}` };
      }
      if (Object.hasOwn(outputs, canonicalPath)) {
        return { exitCode: 2, stderr: `Run fixture step ${stepId} output keys collide at canonical path ${canonicalPath}.` };
      }
      outputs[canonicalPath] = typeof value === "string" ? value : `${JSON.stringify(value)}\n`;
    }
    responses[stepId] = {
      outputs
    };
  }
  const artifacts: Record<string, AgentFlowRunStateValue> = {};
  for (const [declaredPath, value] of Object.entries(parsed.fixture.artifacts ?? {})) {
    let canonicalPath: string;
    try {
      canonicalPath = normalizeAgentFlowArtifactPath(declaredPath);
    } catch (error) {
      return { exitCode: 2, stderr: `Run fixture artifact ${JSON.stringify(declaredPath)} is invalid: ${error instanceof Error ? error.message : String(error)}` };
    }
    if (Object.hasOwn(artifacts, canonicalPath)) {
      return { exitCode: 2, stderr: `Run fixture artifact keys collide at canonical path ${canonicalPath}.` };
    }
    artifacts[canonicalPath] = value as AgentFlowRunStateValue;
  }
  return {
    inputs: (parsed.fixture.inputs ?? {}) as unknown as Record<string, AgentFlowRunStateValue>,
    artifacts,
    responses,
    outcomes,
    disagreements,
    arrayOutputSteps
  };
}

function reachableProviderSteps(steps: AgentFlowWorkflowStep[]): AgentFlowWorkflowStep[] {
  const { reachable } = executionReachability(steps);
  const all = collectWorkflowSteps(steps);
  // Parallel members run as part of the group and have no independent entry edge.
  for (const step of all) {
    if (String(step.type).trim() !== "parallel" || !reachable.has(String(step.id).trim()) || !isReviewBoundary(step)) continue;
    for (const member of reviewMembers(step)) reachable.add(String(member.id).trim());
  }
  return all.filter(step => reachable.has(String(step.id).trim()));
}

function isSessionRequestStep(step: AgentFlowWorkflowStep): boolean {
  const type = String(step.type ?? "").trim();
  return ["challenge", "consult", "review", "session_request"].includes(type)
    || (type === "parallel" && isReviewBoundary(step))
    || (type === "approval" && String(step.reviewer ?? "").trim() !== "human");
}

export function collectSessionRequestSteps(steps: AgentFlowWorkflowStep[]): AgentFlowWorkflowStep[] {
  return reachableProviderSteps(steps).filter(isSessionRequestStep);
}

export function fixtureSessionSteps(workflows: AgentFlowWorkflowRegistry, registeredWorkflows: AgentFlowWorkflow[]) {
  const executable = new Set(registeredWorkflows);
  return workflows.names().flatMap(registryName => {
    const workflow = workflows.get(registryName)!;
    if (!executable.has(workflow)) return [];
    return collectSessionRequestSteps(workflow.steps).map(step => ({ registryName, workflow, step }));
  });
}

export function collectRequiredWorkflowProviders(workflow: AgentFlowWorkflow): string[] {
  const reachable = reachableProviderSteps(workflow.steps);
  const sessionRequestSteps = reachable.filter(isSessionRequestStep);
  const configuredSessionNames = [
    ...sessionRequestSteps.map((step) => {
      const type = typeof step.type === "string" ? step.type.trim() : "";
      return type === "review" || type === "approval" ? step.reviewer
        : type === "consult" || type === "challenge" ? step.to : step.session;
    })
      .filter((session): session is string => typeof session === "string"),
    ...collectDisagreementResolverSessions(workflow, sessionRequestSteps),
    ...collectRecoveryRouteSessions(reachable),
    ...reachable
      .filter((step) => String(step.type ?? "").trim() === "mcp_call" && String(step.via ?? "direct").trim() === "codex")
      .flatMap((step) => typeof step.session === "string" ? [step.session] : [])
  ];
  return configuredSessionNames
    .map((session) => workflow.sessions?.[session.trim()])
    .flatMap((session) => session !== null && typeof session === "object" && !Array.isArray(session)
      ? [String((session as Record<string, unknown>).provider ?? "").trim()]
      : []);
}

export function duplicateFixtureSessionStep(
  entries: Array<{
    registryName: string;
    workflow: AgentFlowWorkflow;
    step: AgentFlowWorkflowStep;
  }>
): { stepId: string; workflows: string[] } | undefined {
  const workflowsByStep = new Map<string, Set<string>>();
  for (const { registryName, workflow, step } of entries) {
    if (!fixtureProviderHandlesSessionStep(workflow, step)) continue;
    const stepId = String(step.id ?? "").trim();
    if (stepId.length === 0) continue;
    const workflows = workflowsByStep.get(stepId) ?? new Set<string>();
    workflows.add(registryName);
    workflowsByStep.set(stepId, workflows);
  }
  for (const [stepId, workflows] of [...workflowsByStep].sort(([left], [right]) => left.localeCompare(right))) {
    if (workflows.size > 1) return { stepId, workflows: [...workflows].sort() };
  }
  return undefined;
}

function fixtureProviderHandlesSessionStep(
  workflow: AgentFlowWorkflow,
  step: AgentFlowWorkflowStep
): boolean {
  if (providerForSessionRequestStep(workflow, step) === "fixture") return true;
  if (!isReviewBoundary(step)) return false;
  const stepId = String(step.id ?? "").trim();
  if (!workflowReviewCycleStepIds(workflow).has(stepId)) return false;
  const collaboration = workflow.collaboration;
  if (collaboration === null || typeof collaboration !== "object" || Array.isArray(collaboration)
      || collaboration.on_disagreement === undefined) return false;
  const policy = parseAgentFlowDisagreementPolicy(collaboration.on_disagreement);
  const resolver = policy.arbiter
    ?? (policy.strategy === "owner_decides" ? String(disagreementReview(step).subject ?? "").trim() : "");
  if (resolver.length === 0) return false;
  const session = workflow.sessions?.[resolver];
  return session !== null && typeof session === "object" && !Array.isArray(session)
    && String((session as Record<string, unknown>).provider ?? "").trim() === "fixture";
}

export function collectWorkflowSteps(
  steps: AgentFlowWorkflowStep[]
): AgentFlowWorkflowStep[] {
  const collected: AgentFlowWorkflowStep[] = [];
  const visit = (step: AgentFlowWorkflowStep): void => {
    const type = String(step.type ?? "").trim();
    if (type) collected.push(step);
    for (const field of ["body", "steps", "branches"] as const) {
      // Only parallel branches are steps. Condition branches describe routes.
      if (field === "branches" && type !== "parallel") continue;
      const nested = step[field];
      if (!Array.isArray(nested)) continue;
      for (const candidate of nested) {
        if (candidate !== null && typeof candidate === "object" && !Array.isArray(candidate)) {
          visit(candidate as AgentFlowWorkflowStep);
        }
      }
    }
  };
  steps.forEach(visit);
  return collected;
}

export function reachableWorkflowRegistry(
  available: AgentFlowWorkflowRegistry,
  entryName: string
): AgentFlowWorkflowRegistry {
  const reachable = createAgentFlowWorkflowRegistry();
  const visit = (name: string): void => {
    if (reachable.get(name) !== undefined) return;
    const workflow = available.get(name);
    if (workflow === undefined) throw new Error(`Referenced workflow ${name} is not registered.`);
    reachable.register(name, workflow);
    for (const referenced of referencedWorkflowNames(workflow.steps)) visit(referenced);
  };
  visit(entryName);
  return reachable;
}

function referencedWorkflowNames(
  steps: AgentFlowWorkflowStep[]
): string[] {
  const names = new Set<string>();
  for (const step of collectWorkflowSteps(steps)) {
    if (String(step.type ?? "").trim() === "workflow" && typeof step.workflow === "string"
        && step.workflow.trim().length > 0) {
      names.add(step.workflow.trim());
    }
    const onFailure = step.on_failure;
    if (onFailure === null || typeof onFailure !== "object" || Array.isArray(onFailure)) continue;
    const route = onFailure.route_to;
    if (route === null || typeof route !== "object" || Array.isArray(route)) continue;
    if (typeof route.workflow === "string" && route.workflow.trim().length > 0) {
      names.add(route.workflow.trim());
    }
  }
  return [...names].sort();
}

export function providerForSessionRequestStep(
  workflow: AgentFlowWorkflow,
  step: AgentFlowWorkflowStep
): string | undefined {
  const type = typeof step.type === "string" ? step.type.trim() : "";
  const sessionName = type === "review" || type === "approval" ? step.reviewer
    : type === "consult" || type === "challenge" ? step.to : step.session;
  if (typeof sessionName !== "string") return undefined;
  const session = workflow.sessions?.[sessionName.trim()];
  if (session === null || typeof session !== "object" || Array.isArray(session)) return undefined;
  const provider = (session as Record<string, unknown>).provider;
  return typeof provider === "string" ? provider.trim() : undefined;
}

function collectDisagreementResolverSessions(
  workflow: AgentFlowWorkflow,
  sessionRequestSteps: AgentFlowWorkflowStep[]
): string[] {
  const collaboration = workflow.collaboration;
  if (collaboration === null || typeof collaboration !== "object" || Array.isArray(collaboration)
      || collaboration.on_disagreement === undefined) return [];
  const policy = parseAgentFlowDisagreementPolicy(collaboration.on_disagreement);
  if (policy.arbiter === undefined && policy.strategy !== "owner_decides") return [];
  const reviewCycleIds = workflowReviewCycleStepIds(workflow);
  const reviews = sessionRequestSteps.filter(step =>
    isReviewBoundary(step) && reviewCycleIds.has(String(step.id ?? "").trim()));
  if (policy.arbiter !== undefined) return reviews.length ? [policy.arbiter] : [];
  return reviews.map((step) => String(disagreementReview(step).subject ?? "").trim())
    .filter((session) => session.length > 0);
}

function collectRecoveryRouteSessions(
  steps: AgentFlowWorkflowStep[]
): string[] {
  const sessions: string[] = [];
  for (const step of steps) {
    const onFailure = step.on_failure;
    if (onFailure !== null && typeof onFailure === "object" && !Array.isArray(onFailure)) {
      const route = (onFailure as Record<string, unknown>).route_to;
      if (route !== null && typeof route === "object" && !Array.isArray(route)) {
        const session = (route as Record<string, unknown>).session;
        if (typeof session === "string" && session.trim().length > 0) sessions.push(session.trim());
      }
    }
  }
  return sessions;
}
