import { recoveryDuration } from "./recovery";
import { executionBlockers, validHandoffSessions } from "./validation";
import { isDeepStrictEqual } from "node:util";
import { createHash } from "node:crypto";
import type {
  AgentFlowWorkflow,
  AgentFlowWorkflowStep,
  AgentFlowYamlMapping,
  AgentFlowYamlValue
} from "./workflow";
import {
  AgentFlowArtifactTransformError,
  type AgentFlowArtifactTransformRegistry,
  createAgentFlowArtifactTransformRegistry,
  transformAgentFlowFixtureArtifact
} from "./artifact_transform";
import {
  isNormalizedStaticAgentFlowArtifactPath,
  normalizeAgentFlowArtifactPath,
  type AgentFlowRunStateValue
} from "./run_state";
import { prepareAgentFlowMcpArguments } from "./mcp_call";
import {
  assertAgentFlowAdapterStringSafe,
  checkExternalEvidence,
  isSafeIntegrationJson,
  preflightAgentFlowTextInputPath,
  secureAgentFlowReferencedByteInput,
  secureAgentFlowJsonInput,
  secureAgentFlowSensitiveJsonInputValue,
  secureAgentFlowTextInput
} from "./execution_security";
import { agentFlowInputKeyLooksSensitive, redactAgentFlowSensitiveText } from "./failure_payload";
import {
  isAgentFlowFrontierProvider,
  type AgentFlowProviderKindResolver
} from "./policy_utils";
import {
  MAX_AGENT_FLOW_SESSION_INPUT_BYTES,
  MAX_AGENT_FLOW_SESSION_INPUTS,
  MAX_AGENT_FLOW_SESSION_PROMPT_BYTES,
  MAX_AGENT_FLOW_SESSION_TOTAL_INPUT_BYTES,
  appendAgentFlowSessionContext,
  prepareAgentFlowSessionContext
} from "./session_request";
import {
  AgentFlowConditionError,
  agentFlowConditionArtifactAlias,
  agentFlowConditionDeclaredArtifactPaths,
  evaluateAgentFlowConditionWithResolver,
  preflightAgentFlowFailureClassificationReferences,
  resolveAgentFlowConditionReferenceFromValues,
  selectAgentFlowConditionTargetFromValues,
  type AgentFlowConditionReferenceResolver
} from "./condition";
import { AgentFlowFailureClassificationError } from "./failure_classification";
import { createAgentFlowReviewPrompt, reviewFocus, parseAgentFlowReviewResult } from "./review";
import {
  createAgentFlowApprovalPrompt,
  defaultAgentFlowApprovalOutputPath,
  parseAgentFlowApprovalResult
} from "./approval";
import { defaultAgentFlowDecisionRecordPath, resolveAgentFlowDecisionRecordContract } from "./decision_record";
import {
  createAgentFlowChallengePrompt,
  createAgentFlowConsultPrompt,
  parseAgentFlowChallengeResult,
  parseAgentFlowConsultResult
} from "./collaboration";
import {
  canReplaceReviewOutput,
  disagreementReview,
  isReviewBoundary,
  reviewMembers,
  manualGateOutcomeTarget,
  collectAgentFlowReviewCyclePathReviewIds,
  workflowReviewCycleStepIds,
  disagreementEpisodeLimit,
  defaultAgentFlowDisagreementOutputPath,
  parseAgentFlowDisagreementPolicy,
  userDisagreementSummary,
  type AgentFlowDisagreementDecision
} from "./disagreement";
import {
  normalizedTarget as staticTarget,
  agentFlowAmbiguousSuccessTargetMessage,
  collectAgentFlowAmbiguousSuccessTargets
} from "./success_routing";

export type AgentFlowSimulationStatus = "completed" | "failed" | "paused" | "cancelled" | "timed_out" | "unresolved";
export type AgentFlowSimulationStepOutcome = "succeeded" | "failed";
export type AgentFlowSimulationVisitedOutcome = AgentFlowSimulationStepOutcome | "selected";

export interface AgentFlowSimulationStepFixture {
  outcome?: AgentFlowSimulationStepOutcome | AgentFlowSimulationStepOutcome[];
  outputs?: string[] | Record<string, AgentFlowYamlValue>;
  choice?: string | string[];
  iterations?: number;
  loop_termination?: "condition_met" | "max_iterations" | "max_duration";
  input?: AgentFlowYamlValue;
  reason?: string;
  recovery?: "remediated" | "unresolved";
  disagreement?: AgentFlowDisagreementDecision | "unresolved" | "failed"
    | Array<AgentFlowDisagreementDecision | "unresolved" | "failed">;
}

export interface AgentFlowSimulationFixture {
  inputs?: Record<string, AgentFlowYamlValue>;
  artifacts?: Record<string, AgentFlowYamlValue>;
  steps?: Record<string, AgentFlowSimulationStepFixture>;
}

export interface AgentFlowSimulationVisitedStep {
  id: string;
  type: string;
  outcome: AgentFlowSimulationVisitedOutcome;
}

export interface AgentFlowSimulationMissingArtifact {
  stepId: string;
  artifact: string;
  kind: "input" | "output";
}

export interface AgentFlowSimulationUnresolvedBranch {
  stepId: string;
  reason: string;
}

export interface AgentFlowSimulationTerminalState {
  stepId: string;
  status: string;
}

export interface AgentFlowSimulationResult {
  workflow: {
    name: string;
    version: number;
    style: AgentFlowWorkflow["style"];
  };
  status: AgentFlowSimulationStatus;
  executionBlockers?: string[];
  visitedSteps: AgentFlowSimulationVisitedStep[];
  missingInputs: string[];
  availableArtifacts: string[];
  artifactValues: Record<string, AgentFlowYamlValue>;
  missingArtifacts: AgentFlowSimulationMissingArtifact[];
  unresolvedBranches: AgentFlowSimulationUnresolvedBranch[];
  terminalStates: AgentFlowSimulationTerminalState[];
}

export type AgentFlowSimulationFixtureParseResult =
  | { ok: true; fixture: AgentFlowSimulationFixture }
  | { ok: false; error: string };

interface SimulationState {
  elapsedMs: number;
  loopDeadlineMs: number;
  loopDeadlineOwner?: string;
  workflow: AgentFlowWorkflow;
  workflowStyle: AgentFlowWorkflow["style"];
  fixture: AgentFlowSimulationFixture;
  artifacts: Set<string>;
  declaredArtifacts: Set<string>;
  artifactValues: Map<string, AgentFlowYamlValue>;
  producedArtifacts: Map<string, number>;
  artifactProducers: Map<string, string>;
  handoffs: Map<string, Map<string, string>>;
  deliveries: Map<string, { approvalVisit: number; dispatches: number }>;
  approvalStatuses: Map<string, "approved" | "stale">;
  approvalInvalidations: Map<string, number>;
  approvalEvidence: Map<string, readonly string[]>;
  transforms: AgentFlowArtifactTransformRegistry;
  providerKind: AgentFlowProviderKindResolver | undefined;
  visitedSteps: AgentFlowSimulationVisitedStep[];
  missingArtifacts: AgentFlowSimulationMissingArtifact[];
  handledMissingArtifacts: Set<string>;
  unresolvedBranches: AgentFlowSimulationUnresolvedBranch[];
  terminalStates: AgentFlowSimulationTerminalState[];
  missingInputs: string[];
  visits: Map<string, number>;
  providerInvocations: Map<string, number>;
  routingVisits: Map<string, number>;
  retryAttempts: Map<string, number>;
  immediateRetries: Set<string>;
  failureAttempts: Map<string, number>;
  modelBudgetUsage: Map<string, number>;
  recoveryCycles: Map<string, number>;
  recoveryInvocations: Map<string, number>;
  maxRecoveryCycles?: number;
  maxReviewCycles?: number;
  reviewCyclePathReviewIds: Map<string, Set<string>>;
  reviewCycleStepIds: Set<string>;
  disagreementEpisodes: Map<string, number>;
  disagreementFixturePositions: Map<string, number>;
  disagreementRounds: Map<string, number>;
  stepAttemptLimits: Map<string, number>;
  stepLocations: Map<string, SimulationStepLocation>;
  transitions: { count: number };
  status?: AgentFlowSimulationStatus;
}

interface SimulationStepLocation {
  steps: AgentFlowWorkflowStep[];
  index: number;
}

// A worker yields only when simulated time must advance. A parent can
// interrupt that wait before another iteration spends shared budgets.
type SimulationWake = { at: number; deadline: boolean };
type SimulationWorker = Generator<SimulationWake, SequenceControl, boolean>;

function finishSimulation(worker: SimulationWorker): SequenceControl {
  let result = worker.next();
  while (!result.done) result = worker.next(false);
  return result.value;
}

type SequenceControl =
  | { kind: "interrupted" }
  | { kind: "done" }
  | { kind: "target"; target: string; budgetChecked?: boolean; reviewCycleSource?: string }
  | { kind: "break_loop" }
  | { kind: "terminal"; status: AgentFlowSimulationStatus };

const TERMINAL_TARGETS = new Set([
  "cancel", "cancelled", "complete", "completed", "fail", "failed", "pause", "paused", "unresolved"
]);
const MAX_SIMULATION_TRANSITIONS = 10_000;

export function parseAgentFlowSimulationFixture(source: string): AgentFlowSimulationFixtureParseResult {
  let value: unknown;

  try {
    value = JSON.parse(source);
  } catch (error) {
    return { ok: false, error: error instanceof Error ? error.message : String(error) };
  }

  if (!isRecord(value)) {
    return { ok: false, error: "Simulation fixture must be a JSON object." };
  }

  const topLevelFields = new Set(["inputs", "artifacts", "steps"]);
  const unknownTopLevel = Object.keys(value).find((field) => !topLevelFields.has(field));
  if (unknownTopLevel !== undefined) {
    return { ok: false, error: `Unknown simulation fixture field ${unknownTopLevel}.` };
  }

  for (const field of ["inputs", "artifacts", "steps"] as const) {
    if (value[field] !== undefined && !isRecord(value[field])) {
      return { ok: false, error: `Simulation fixture field ${field} must be an object.` };
    }
    if (isRecord(value[field]) && Object.keys(value[field]).some((key) => key.trim().length === 0)) {
      return { ok: false, error: `Simulation fixture field ${field} keys must be non-empty strings.` };
    }
  }

  if (isRecord(value.steps)) {
    for (const [stepId, stepFixture] of Object.entries(value.steps)) {
      if (!isRecord(stepFixture)) {
        return { ok: false, error: `Simulation fixture step ${stepId} must be an object.` };
      }
      const stepFields = new Set(["outcome", "outputs", "choice", "iterations", "loop_termination", "input", "reason", "recovery", "disagreement"]);
      const unknownStepField = Object.keys(stepFixture).find((field) => !stepFields.has(field));
      if (unknownStepField !== undefined) {
        return { ok: false, error: `Unknown simulation fixture field steps.${stepId}.${unknownStepField}.` };
      }
      if (!validOutcome(stepFixture.outcome)) {
        return { ok: false, error: `Simulation fixture step ${stepId}.outcome must be succeeded, failed, or a non-empty list of those values.` };
      }
      if (!validOutputs(stepFixture.outputs)) {
        return { ok: false, error: `Simulation fixture step ${stepId}.outputs must be a list of non-empty artifact names or an object.` };
      }
      if (stepFixture.reason !== undefined && (typeof stepFixture.reason !== "string" || stepFixture.reason.length > 4096)) {
        return { ok: false, error: `Simulation fixture step ${stepId} reason must be a string of at most 4096 characters.` };
      }
      if (!validChoice(stepFixture.choice)) {
        return { ok: false, error: `Simulation fixture step ${stepId}.choice must be a non-empty string or list of non-empty strings.` };
      }
      if (stepFixture.iterations !== undefined && (!Number.isSafeInteger(stepFixture.iterations) || Number(stepFixture.iterations) < 0)) {
        return { ok: false, error: `Simulation fixture step ${stepId}.iterations must be a non-negative integer.` };
      }
      if (stepFixture.loop_termination !== undefined &&
          !["condition_met", "max_iterations", "max_duration"].includes(String(stepFixture.loop_termination))) {
        return { ok: false, error: `Simulation fixture step ${stepId}.loop_termination must be condition_met, max_iterations, or max_duration.` };
      }
      if (stepFixture.recovery !== undefined && !["remediated", "unresolved"].includes(String(stepFixture.recovery))) {
        return { ok: false, error: `Simulation fixture step ${stepId}.recovery must be remediated or unresolved.` };
      }
      if (!validDisagreement(stepFixture.disagreement)) {
        return { ok: false, error: `Simulation fixture step ${stepId}.disagreement must be approved, changes_requested, unresolved, failed, or a non-empty list of those values.` };
      }
    }
  }

  return { ok: true, fixture: value as AgentFlowSimulationFixture };
}

export function simulateAgentFlowWorkflow(
  workflow: AgentFlowWorkflow,
  fixture: AgentFlowSimulationFixture,
  transforms: AgentFlowArtifactTransformRegistry = createAgentFlowArtifactTransformRegistry(),
  providerKind?: AgentFlowProviderKindResolver
): AgentFlowSimulationResult {
  const fixtureArtifacts = canonicalFixtureArtifacts(fixture.artifacts ?? {});
  const state: SimulationState = {
    elapsedMs: 0,
    loopDeadlineMs: Infinity,
    workflow,
    workflowStyle: workflow.style,
    fixture,
    artifacts: new Set([...fixtureArtifacts.values.keys(), ...fixtureArtifacts.collisions]),
    declaredArtifacts: new Set(agentFlowConditionDeclaredArtifactPaths(workflow.steps)),
    artifactValues: fixtureArtifacts.values,
    producedArtifacts: new Map(),
    artifactProducers: new Map(),
    handoffs: new Map(),
    deliveries: new Map(),
    approvalStatuses: new Map(),
    approvalInvalidations: new Map(),
    approvalEvidence: new Map(),
    transforms,
    providerKind,
    visitedSteps: [],
    missingArtifacts: [],
    handledMissingArtifacts: new Set(),
    unresolvedBranches: [],
    terminalStates: [],
    missingInputs: requiredWorkflowInputs(workflow).filter((name) => !Object.hasOwn(fixture.inputs ?? {}, name)),
    visits: new Map(),
    providerInvocations: new Map(),
    routingVisits: new Map(),
    retryAttempts: new Map(),
    immediateRetries: new Set(),
    failureAttempts: new Map(),
    modelBudgetUsage: new Map(),
    recoveryCycles: new Map(),
    recoveryInvocations: new Map(),
    maxRecoveryCycles: workflowRecoveryLimit(workflow),
    maxReviewCycles: workflowReviewLimit(workflow),
    reviewCyclePathReviewIds: collectAgentFlowReviewCyclePathReviewIds(workflow.steps),
    reviewCycleStepIds: workflowReviewCycleStepIds(workflow),
    disagreementEpisodes: new Map(),
    disagreementFixturePositions: new Map(),
    disagreementRounds: new Map(),
    stepAttemptLimits: workflowStepAttemptLimits(workflow),
    stepLocations: collectSimulationStepLocations(workflow.steps),
    transitions: { count: 0 }
  };
  for (const artifact of fixtureArtifacts.collisions) {
    addUnresolved(state, "(fixture)", `Fixture artifact keys collide at canonical path ${artifact}.`);
  }

  const workflowStepIdCounts = collectSimulationStepIdCounts(workflow.steps);
  const workflowStepIds = new Set(workflowStepIdCounts.keys());
  const ambiguousSuccessTargets = collectAgentFlowAmbiguousSuccessTargets(workflow.steps);
  const ambiguousStepIds = [...workflowStepIdCounts]
    .filter(([, count]) => count > 1)
    .map(([id]) => id)
    .sort();
  for (const stepId of ambiguousStepIds) {
    addUnresolved(state, stepId, "Workflow step ID is ambiguous in simulation fixtures and targets.");
  }
  for (const conflict of ambiguousSuccessTargets) {
    addUnresolved(
      state,
      conflict.stepId ?? "(workflow)",
      agentFlowAmbiguousSuccessTargetMessage(conflict.stepId)
    );
  }
  for (const stepId of Object.keys(fixture.steps ?? {}).sort()) {
    if (!workflowStepIds.has(stepId)) {
      addUnresolved(state, stepId, "Fixture references an unknown workflow step ID.");
    }
  }

  let control: SequenceControl = ambiguousStepIds.length > 0 || ambiguousSuccessTargets.length > 0
    ? { kind: "terminal", status: "unresolved" }
    : finishSimulation(runSequence(workflow.steps, state, false));
  while (control.kind === "target") {
    const location = state.stepLocations.get(control.target);
    if (location === undefined) {
      addUnresolved(state, control.target, `Target "${control.target}" does not identify a workflow step.`);
      control = { kind: "terminal", status: "unresolved" };
      break;
    }
    control = finishSimulation(runSequence(location.steps, state, false, location.index));
  }
  if (control.kind === "terminal") {
    state.status = control.status;
  }
  if ((state.status ?? "completed") === "completed" && staleSimulationApprovalIds(state).length > 0) {
    state.status = "failed";
    const terminal = [...state.terminalStates].reverse().find((entry) => entry.status === "completed");
    if (terminal === undefined) state.terminalStates.push({ stepId: "(workflow)", status: "failed" });
    else terminal.status = "failed";
  }

  const hasUnhandledMissingArtifacts = state.missingArtifacts.some((artifact) =>
    !state.handledMissingArtifacts.has(missingArtifactKey(artifact))
  );
  const status = state.unresolvedBranches.length > 0 || hasUnhandledMissingArtifacts || state.missingInputs.length > 0
    ? "unresolved"
    : state.status ?? "completed";

  const blockers = executionBlockers(workflow);
  return {
    ...(blockers.length ? { executionBlockers: blockers } : {}),
    workflow: { name: workflow.name, version: workflow.version, style: workflow.style },
    status,
    visitedSteps: state.visitedSteps,
    missingInputs: state.missingInputs,
    availableArtifacts: [...state.artifacts].sort(),
    artifactValues: Object.fromEntries([...state.artifactValues].sort(([left], [right]) => left.localeCompare(right))),
    missingArtifacts: state.missingArtifacts,
    unresolvedBranches: state.unresolvedBranches,
    terminalStates: state.terminalStates
  };
}

export function renderAgentFlowSimulationSummary(result: AgentFlowSimulationResult): string {
  const lines = [
    `Agent Flow simulation: ${result.workflow.name} (version ${result.workflow.version})`,
    `Style: ${result.workflow.style}`,
    `Status: ${result.status}`,
    ...(result.executionBlockers ?? []).map((message) => `Execution blocked: ${message}`),
    "",
    "Visited steps:"
  ];

  if (result.visitedSteps.length === 0) {
    lines.push("  (none)");
  } else {
    for (const step of result.visitedSteps) {
      lines.push(`  - ${step.id} [${step.type}]: ${step.outcome}`);
    }
  }

  lines.push("", "Available artifacts:");
  lines.push(...(result.availableArtifacts.length > 0
    ? result.availableArtifacts.map((artifact) => `  - ${artifact}`)
    : ["  (none)"]));

  lines.push("", "Missing inputs:");
  lines.push(...(result.missingInputs.length > 0
    ? result.missingInputs.map((input) => `  - ${input}`)
    : ["  (none)"]));

  lines.push("", "Missing artifacts:");
  lines.push(...(result.missingArtifacts.length > 0
    ? result.missingArtifacts.map((entry) => `  - ${entry.stepId}: missing ${entry.kind} artifact ${entry.artifact}`)
    : ["  (none)"]));

  lines.push("", "Unresolved branches:");
  lines.push(...(result.unresolvedBranches.length > 0
    ? result.unresolvedBranches.map((entry) => `  - ${entry.stepId}: ${entry.reason}`)
    : ["  (none)"]));

  lines.push("", "Terminal states:");
  lines.push(...(result.terminalStates.length > 0
    ? result.terminalStates.map((entry) => `  - ${entry.stepId}: ${entry.status}`)
    : ["  (none)"]));

  return lines.join("\n");
}

function* runSequence(
  steps: AgentFlowWorkflowStep[],
  state: SimulationState,
  insideLoop: boolean,
  startIndex = 0
): SimulationWorker {
  const ids = new Map<string, number>();
  steps.forEach((step, index) => {
    const id = nonEmptyString(step.id);
    if (id !== undefined) ids.set(id, index);
  });

  let index = startIndex;
  while (index < steps.length) {
    if (!takeTransition(state, nonEmptyString(steps[index]?.id) ?? "workflow")) {
      return { kind: "terminal", status: "unresolved" };
    }

    let control = yield* runStep(steps[index], state, insideLoop);
    if (control.kind === "done") {
      const fallthroughTarget = nonEmptyString(steps[index + 1]?.id);
      if (fallthroughTarget !== undefined) {
        const fallthroughControl = controlForTarget(
          fallthroughTarget,
          nonEmptyString(steps[index]?.id) ?? "workflow",
          state
        );
        if (fallthroughControl.kind !== "target") return fallthroughControl;
        control = checkTargetBudget(fallthroughControl, state);
        if (control.kind !== "target") return control;
      }
      index += 1;
      continue;
    }
    if (control.kind === "target") {
      control = checkTargetBudget(control, state);
      if (control.kind !== "target") return control;
      const targetIndex = ids.get(control.target);
      if (targetIndex === undefined) return control;
      index = targetIndex;
      continue;
    }
    return control;
  }

  return { kind: "done" };
}

function simulatedProducerType(state: SimulationState, artifact: string) {
  const producer = state.artifactProducers.get(artifact);
  const location = producer === undefined ? undefined : state.stepLocations.get(producer);
  return location && nonEmptyString(location.steps[location.index]?.type);
}

function simulatedContentType(state: SimulationState, artifact: string, value: AgentFlowYamlValue | undefined) {
  switch (simulatedProducerType(state, artifact)) {
    case "input_request": return typeof value === "string" ? "text/plain" : "application/json";
    case "approval":
    case "decision_record":
    case "external_action": return "application/json";
    default: return undefined;
  }
}

function simulatedInputText(state: SimulationState, artifact: string, value: AgentFlowYamlValue): string {
  if (typeof value === "string") return value;
  const receipt = simulatedProducerType(state, artifact) === "external_action";
  return JSON.stringify(value) + (receipt ? "" : "\n");
}

function simulatedArtifactIdentity(state: SimulationState, artifact: string): string {
  const value = state.artifactValues.get(artifact);
  // A filename-only fixture cannot prove that a replacement has identical bytes.
  if (value === undefined) return "generation:" + (state.producedArtifacts.get(artifact) ?? 0);
  return createHash("sha256").update(simulatedInputText(state, artifact, value)).digest("hex");
}

function* runStep(step: AgentFlowWorkflowStep, state: SimulationState, insideLoop: boolean): SimulationWorker {
  const id = nonEmptyString(step.id) ?? "(unnamed)";
  const type = nonEmptyString(step.type) ?? "unknown";
  // All simulation helpers must see the same step kind as the executor.
  if (step.type !== type) step = { ...step, type };
  const priorVisits = state.visits.get(id) ?? 0;
  const stepFixture = state.fixture.steps?.[id] ?? {};
  if (state.reviewCycleStepIds.has(id) && isReviewBoundary(step)
      && state.maxReviewCycles !== undefined && priorVisits >= state.maxReviewCycles) {
    return simulateReviewDisagreement(disagreementReview(step), stepFixture, id, state);
  }
  if (type !== "approval" && type !== "review" && simulationStepCanMerge(step, state)) {
    const staleApprovalIds = staleSimulationApprovalIds(state);
    if (staleApprovalIds.length > 0) {
      state.terminalStates.push({ stepId: id, status: "failed" });
      return { kind: "terminal", status: "failed" };
    }
  }
  const immediateRetry = state.immediateRetries.delete(id);
  if (!immediateRetry) {
    const guardControl = simulationRecoveryGuard(step, id, state);
    if (guardControl !== undefined) return guardControl;
  }
  // The executor checks every reviewer before allocating the group attempt.
  // Each queued reviewer also rechecks when it actually starts.
  if (type === "parallel" && isReviewBoundary(step)) {
    for (const member of reviewMembers(step)) {
      const memberId = nonEmptyString(member.id)!;
      if (member.short_circuit_if !== undefined) {
        const guard = simulationRecoveryGuard(member, memberId, state);
        if (guard) return guard;
      }
      const blocked = simulationAttemptLimit(memberId, state);
      if (blocked) return blocked;
    }
  }
  const priorDelivery = type === "external_action" ? state.deliveries.get(id) : undefined;
  const approvalVisit = state.visits.get(nonEmptyString(step.approval) ?? "") ?? 0;
  const replay = priorDelivery?.approvalVisit === approvalVisit;
  const blocked = replay ? undefined : simulationAttemptLimit(id, state);
  if (blocked) return blocked;
  const visit = priorVisits;
  state.visits.set(id, visit + 1);
  state.routingVisits.set(id, (state.routingVisits.get(id) ?? 0) + 1);
  const sessionStep = ["challenge", "consult", "review", "session_request"].includes(type)
    || (type === "approval" && nonEmptyString(step.reviewer) !== "human");
  // Session fixtures are consumed only when preflight permits a provider call.
  const outcome = replay || sessionStep ? "succeeded" : pickAt(stepFixture.outcome, priorDelivery?.dispatches ?? visit) ?? "succeeded";

  state.visitedSteps.push({ id, type, outcome: type === "condition" && outcome === "succeeded" ? "selected" : outcome });
  if (type === "approval") {
    if (!Array.isArray(step.artifacts)
        || step.artifacts.length === 0
        || !step.artifacts.every(isNormalizedStaticAgentFlowArtifactPath)) {
      return simulatedSessionFailure(
        step,
        stepFixture,
        id,
        state,
        "Approval simulation artifacts must use normalized static artifact paths."
      );
    }
    if (step.output !== undefined && !isNormalizedStaticAgentFlowArtifactPath(step.output)) {
      return simulatedSessionFailure(
        step,
        stepFixture,
        id,
        state,
        "Approval simulation output must use a normalized static artifact path."
      );
    }
  }
  const external = type === "approval" && step.reviewer === "human"
    ? state.workflow.steps.find(candidate => nonEmptyString(candidate.type) === "external_action" &&
        (nonEmptyString(candidate.approval) === id || nonEmptyString(candidate.staging_consent) === id))
    : type === "external_action" ? step : undefined;
  if (external && Array.isArray(external.artifacts)) {
    let total = 0;
    try {
      for (const entry of external.artifacts) {
        const path = canonicalArtifactName(String(entry));
        const value = state.artifactValues.get(path);
        const contentType = simulatedContentType(state, path, value);
        if (value === undefined) preflightAgentFlowTextInputPath(state.workflow, "External action evidence", path, contentType);
        else total = checkExternalEvidence(state.workflow, path, simulatedInputText(state, path, value), total, contentType);
      }
    } catch {
      state.visitedSteps.at(-1)!.outcome = "failed";
      addUnresolved(state, id, "External action evidence does not meet input safety or size requirements.");
      return { kind: "terminal", status: "unresolved" };
    }
  }
  if (type === "external_action" && step.staging_consent !== undefined &&
      (nonEmptyString(step.staging_consent) === nonEmptyString(step.approval) ||
       state.approvalStatuses.get(String(step.staging_consent).trim()) !== "approved")) {
    addUnresolved(state, id, "External action requires current, separate staging consent.");
    return { kind: "terminal", status: "unresolved" };
  }
  if (type === "external_action" && state.approvalStatuses.get(String(step.approval).trim()) !== "approved") {
    addUnresolved(state, id, "External action requires a successful human decision in this fixture.");
    return { kind: "terminal", status: "unresolved" };
  }
  if (type === "external_action" && staleSimulationApprovalIds(state).length > 0) {
    state.visitedSteps.at(-1)!.outcome = "failed";
    state.terminalStates.push({ stepId: id, status: "failed" });
    return { kind: "terminal", status: "failed" };
  }
  if ((type === "loop" || (type === "parallel" && isReviewBoundary(step))) &&
      (step.output !== undefined || step.outputs !== undefined)) {
    addUnresolved(state, id, "Declare outputs on the steps inside this container.");
    return { kind: "terminal", status: "unresolved" };
  }
  if (type === "external_action" && typeof step.output === "string") {
    const receipt = canonicalArtifactName(step.output);
    if (state.artifacts.has(receipt) && (state.artifactProducers.get(receipt) !== id || (!replay && step.overwrite !== true))) {
      state.visitedSteps.at(-1)!.outcome = "failed";
      addUnresolved(state, id, `Receipt ${receipt} already exists. Only its producer can replace it with overwrite: true.`);
      return { kind: "terminal", status: "unresolved" };
    }
  }
  const unresolvedBeforeInputs = state.unresolvedBranches.length;
  const missingStepInputs = checkInputs(step, id, state);
  if (type === "workflow"
      && (state.unresolvedBranches.length > unresolvedBeforeInputs || missingStepInputs.length > 0)) {
    const inputDiagnostics = state.unresolvedBranches.splice(unresolvedBeforeInputs);
    missingStepInputs.forEach((entry) => state.handledMissingArtifacts.add(missingArtifactKey(entry)));
    const message = inputDiagnostics[0]?.reason
      ?? `Fixture does not provide declared workflow input ${missingStepInputs[0]!.artifact}.`;
    return simulatedTransformFailure(step, stepFixture, id, state, message);
  }
  const evidenceCollision = evidenceBoundOutputCollision(step, id);
  if (evidenceCollision !== undefined) {
    state.visitedSteps.at(-1)!.outcome = "failed";
    addUnresolved(state, id, `${type === "approval" ? "Approval" : "Decision record"} output must not overwrite evidence artifact ${evidenceCollision}.`);
    return { kind: "terminal", status: "unresolved" };
  }

  if (replay) {
    // A completed operation only follows its success route. The original
    // receipt and dispatch budget belong to the approving gate visit.
    const target = staticTarget(step.then) ?? staticTarget(step.goto);
    return target === undefined ? { kind: "done" } : controlForTarget(target, id, state);
  }

  if (type === "parallel_branch" && nonEmptyString(step.session) !== undefined) {
    const budgetControl = simulationModelBudgetControl(step, id, state);
    if (budgetControl !== undefined) {
      state.visitedSteps.at(-1)!.outcome = "failed";
      return budgetControl;
    }
  }

  if (type === "handoff") {
    if (step.output !== undefined || step.outputs !== undefined) {
      addUnresolved(state, id, "Handoffs cannot declare outputs.");
      return { kind: "terminal", status: "unresolved" };
    }
    const recipient = nonEmptyString(step.to);
    if (!recipient || !validHandoffSessions(state.workflow, step) || !Array.isArray(step.artifacts) || !step.artifacts.length) {
      addUnresolved(state, id, "Handoff requires two declared static sessions and evidence.");
      return { kind: "terminal", status: "unresolved" };
    }
    const paths = [...new Set(step.artifacts.flatMap(item => artifactName(item, state)))];
    let failed = outcome === "failed" || missingStepInputs.length > 0 || state.handoffs.has(recipient);
    if (!failed) {
      try { preflightSessionEvidence(state, id, recipient, paths); }
      catch { failed = true; }
    }
    if (failed) {
      missingStepInputs.forEach(entry => state.handledMissingArtifacts.add(missingArtifactKey(entry)));
      state.visitedSteps.at(-1)!.outcome = "failed";
      const status = isRecord(step.on_failure) && nonEmptyString(step.on_failure.then) === "pause" ? "paused" : "failed";
      state.terminalStates.push({ stepId: id, status });
      return { kind: "terminal", status };
    }
    state.handoffs.set(recipient, new Map(paths.map(path => [path, simulatedArtifactIdentity(state, path)])));
  }

  if (outcome === "failed" && type !== "mcp_call") {
    recordSimulationFailure(state, id);
    if (type === "parallel" && isReviewBoundary(step)) return reviewGroupFailure(step, id, state);
    if (type === "external_action") {
      state.terminalStates.push({ stepId: id, status: "paused" });
      return { kind: "terminal", status: "paused" };
    }
    return failureControl(step, stepFixture, id, state);
  }

  if (type === "artifact_transform" || sessionStep || type === "mcp_call") {
    // Only success returns no control. A handled failure may explicitly
    // fall through ("done") and must bypass the step's success target.
    const control = sessionStep ? simulateSessionRequestStep(step, stepFixture, id, state)
      : type === "mcp_call" ? simulateMcpCallStep(step, stepFixture, id, state, outcome === "failed")
      : simulateTransformStep(step, stepFixture, id, state);
    if (control !== undefined) return control;
    state.retryAttempts.delete(id);
  } else if (type === "workflow") {
    const collision = declaredOutputArtifacts(step).find((artifact) =>
      state.artifacts.has(artifact)
      && state.artifactProducers.get(artifact) !== id
      && step.overwrite !== true
    );
    if (collision !== undefined) {
      state.visitedSteps.at(-1)!.outcome = "failed";
      addUnresolved(state, id, `Artifact ${collision} already exists; declare overwrite: true to replace it during simulation.`);
      return { kind: "terminal", status: "unresolved" };
    }
    state.retryAttempts.delete(id);
    recordOutputs(step, stepFixture, id, state);
  } else if (type === "command") {
    const fixtureOutputs = canonicalFixtureOutputValues(stepFixture);
    const collision = declaredOutputArtifacts(step).find((artifact) =>
      state.artifacts.has(artifact)
      && state.artifactProducers.get(artifact) !== id
      && !sameCommandOutputArtifact(state, artifact, fixtureOutputs.get(artifact))
      && step.overwrite !== true
    );
    if (collision !== undefined) {
      const visitRecord = state.visitedSteps.at(-1);
      if (visitRecord?.id === id && visitRecord.outcome === "succeeded") visitRecord.outcome = "failed";
      addUnresolved(state, id, `Artifact ${collision} already exists; declare overwrite: true to replace it during simulation.`);
      return { kind: "terminal", status: "unresolved" };
    }
    state.retryAttempts.delete(id);
    recordOutputs(step, stepFixture, id, state);
  } else if (type !== "condition" && type !== "decision_record" && type !== "handoff"
      && !(type === "approval" && nonEmptyString(step.reviewer) === "human")) {
    if (type === "external_action" && isRecord(stepFixture.outputs) &&
        Object.values(stepFixture.outputs).some(value => !isSafeIntegrationJson(value, JSON.stringify(value)))) {
      state.visitedSteps.at(-1)!.outcome = "failed";
      addUnresolved(state, id, "External receipt does not meet delivery safety requirements.");
      return { kind: "terminal", status: "unresolved" };
    }
    state.retryAttempts.delete(id);
    recordOutputs(step, stepFixture, id, state);
  }

  if (type === "external_action") {
    state.deliveries.set(id, { approvalVisit, dispatches: (priorDelivery?.dispatches ?? 0) + 1 });
  }
  if (type === "condition") return conditionControl(step, id, state);
  if (type === "approval") {
    if (nonEmptyString(step.reviewer) === "human") {
      if (hasMissingDeclaredArtifacts(step, state)) {
        state.visitedSteps.at(-1)!.outcome = "failed";
        return { kind: "terminal", status: "unresolved" };
      }
      const outcome = typeof stepFixture.input === "string" ? stepFixture.input.trim() : undefined;
      if (outcome === undefined) {
        state.terminalStates.push({ stepId: id, status: "paused" });
        return { kind: "terminal", status: "paused" };
      }
      if (outcome !== "approve" && outcome !== "reject" && outcome !== "cancel") {
        addUnresolved(state, id, "Approval fixture input must be one of: approve, reject, cancel.");
        return { kind: "terminal", status: "unresolved" };
      }
      const reason = stepFixture.reason?.trim();
      if (outcome === "reject" && step.require_change_reason === true && !reason) {
        addUnresolved(state, id, "Approval fixture requires a reason when requesting changes.");
        return { kind: "terminal", status: "unresolved" };
      }
      const target = outcome === "approve" ? staticTarget(step.on_approve) ?? staticTarget(step.then) ?? staticTarget(step.goto)
        : outcome === "reject" ? staticTarget(step.on_reject) ?? "cancel"
          : staticTarget(step.on_cancel) ?? "cancel";
      if (outcome === "approve" || outcome === "reject") {
        const missing = simulationApprovalDependencies(state, id).filter(path => !state.artifacts.has(path));
        if (missing.length) {
          for (const artifact of missing) addMissingArtifact(state, { stepId: id, artifact, kind: "input" });
          state.visitedSteps.at(-1)!.outcome = "failed";
          return { kind: "terminal", status: "unresolved" };
        }
        const output = canonicalArtifactName(nonEmptyString(step.output) ?? defaultAgentFlowApprovalOutputPath(id));
        if (state.artifacts.has(output) && state.artifactProducers.get(output) !== id && step.overwrite !== true) {
          const visitRecord = state.visitedSteps.at(-1);
          if (visitRecord?.id === id && visitRecord.outcome === "succeeded") visitRecord.outcome = "failed";
          addUnresolved(state, id, `Artifact ${output} already exists; declare overwrite: true to replace it during simulation.`);
          return { kind: "terminal", status: "unresolved" };
        }
        state.approvalStatuses.delete(id);
        markArtifactProduced(state, output, id, {
          status: outcome === "approve" ? "approved" : "rejected",
          decision: reason ? redactAgentFlowSensitiveText(reason) : outcome
        }, true);
        if (outcome === "approve") state.approvalStatuses.set(id, "approved");
        else state.approvalStatuses.delete(id);
      }
      return target === undefined ? { kind: "done" } : controlForTarget(target, id, state);
    }
    const output = canonicalArtifactName(nonEmptyString(step.output) ?? defaultAgentFlowApprovalOutputPath(id));
    const value = state.artifactValues.get(output);
    const approval = parseAgentFlowApprovalResult(typeof value === "string" ? value : `${JSON.stringify(value)}\n`, output);
    const target = approval.status === "approved" ? staticTarget(step.on_approve)
      : staticTarget(step.on_reject) ?? "cancel";
    if (target !== undefined) return controlForTarget(target, id, state);
  }
  if (type === "manual_gate") return gateControl(step, stepFixture, id, visit, state);
  if (type === "input_request") {
    if (stepFixture.input === undefined) {
      state.terminalStates.push({ stepId: id, status: "paused" });
      return { kind: "terminal", status: "paused" };
    }
    const saved = nonEmptyString(step.save_as);
    if (saved !== undefined) {
      const artifact = canonicalArtifactName(saved);
      markArtifactProduced(state, artifact, id, stepFixture.input, true);
    }
  }
  if (type === "decision_record") {
    let contract: ReturnType<typeof resolveAgentFlowDecisionRecordContract>;
    try {
      contract = resolveAgentFlowDecisionRecordContract(state.workflow, step);
    } catch {
      state.visitedSteps.at(-1)!.outcome = "failed";
      state.terminalStates.push({ stepId: id, status: "failed" });
      return { kind: "terminal", status: "failed" };
    }
    if (hasMissingDeclaredArtifacts(step, state)) {
      state.visitedSteps.at(-1)!.outcome = "failed";
      return { kind: "terminal", status: "unresolved" };
    }
    const output = canonicalArtifactName(contract.output);
    if (state.artifacts.has(output) && state.artifactProducers.get(output) !== id && step.overwrite !== true) {
      const visitRecord = state.visitedSteps.at(-1);
      if (visitRecord?.id === id && visitRecord.outcome === "succeeded") visitRecord.outcome = "failed";
      addUnresolved(state, id, `Artifact ${output} already exists; declare overwrite: true to replace it during simulation.`);
      return { kind: "terminal", status: "unresolved" };
    }
    markArtifactProduced(state, output, id, {
      decision_id: contract.decision_id,
      owner: contract.owner,
      topic: contract.topic,
      rationale_summary: contract.rationale_summary,
      consulted: contract.consulted,
      approved_by: contract.approved_by,
      artifacts: contract.artifacts,
      created_at: "1970-01-01T00:00:00.000Z"
    }, true);
  }
  if (type === "loop" || type === "parallel") {
    const control = yield* (type === "loop" ? loopControl(step, stepFixture, id, state) : parallelControl(step, state, insideLoop));
    if (control.kind !== "done") return control;
  }
  if (type === "result") {
    const resultStatus = nonEmptyString(step.status) ?? "completed";
    state.terminalStates.push({ stepId: id, status: resultStatus });
    if (insideLoop && resultStatus === "continue") return { kind: "break_loop" };
    return { kind: "terminal", status: statusFromTerminal(resultStatus) };
  }

  const target = staticTarget(step.then) ?? staticTarget(step.goto);
  return target === undefined ? { kind: "done" } : controlForTarget(target, id, state);
}

function simulateReviewDisagreement(
  step: AgentFlowWorkflowStep,
  fixture: AgentFlowSimulationStepFixture,
  stepId: string,
  state: SimulationState
): SequenceControl {
  const collaboration = isRecord(state.workflow.collaboration) ? state.workflow.collaboration : undefined;
  let policy;
  try {
    policy = parseAgentFlowDisagreementPolicy(collaboration?.on_disagreement);
  } catch (error) {
    addUnresolved(state, stepId, error instanceof Error ? error.message : String(error));
    return { kind: "terminal", status: "unresolved" };
  }
  if (policy.strategy === "fail") {
    state.terminalStates.push({ stepId, status: "failed" });
    return { kind: "terminal", status: "failed" };
  }
  if (policy.strategy === "ask_user") return simulateUserDisagreement(step, fixture, stepId, state);

  const resolver = policy.strategy === "owner_decides"
    ? nonEmptyString(step.subject) ?? "owner"
    : policy.arbiter!;
  const maxRounds = policy.strategy === "owner_decides" ? 1 : policy.maxRounds!;
  const episode = (state.disagreementEpisodes.get(stepId) ?? 0) + 1;
  if (episode > disagreementEpisodeLimit(state.maxRecoveryCycles)) {
    const status = simulationRecoveryLimitStatus(state);
    state.terminalStates.push({ stepId, status });
    return { kind: "terminal", status };
  }
  state.disagreementEpisodes.set(stepId, episode);
  let round = state.disagreementRounds.get(stepId) ?? 0;
  while (round < maxRounds) {
    round += 1;
    state.disagreementRounds.set(stepId, round);
    const disagreementStepId = `${stepId}:disagreement:${resolver}:episode-${episode}:round-${round}`;
    state.visitedSteps.push({
      id: disagreementStepId,
      type: "disagreement",
      outcome: "selected"
    });
    try {
      preflightSimulationSessionAdapterIdentity(state, disagreementStepId, resolver);
      preflightSimulationDisagreementInputs(step, disagreementStepId, state, resolver);
    } catch {
      state.visitedSteps.at(-1)!.outcome = "failed";
      continue;
    }
    const budgetControl = simulationSessionBudgetControl(resolver, disagreementStepId, state);
    if (budgetControl !== undefined) {
      state.visitedSteps.at(-1)!.outcome = "failed";
      return budgetControl;
    }
    const fixturePosition = state.disagreementFixturePositions.get(stepId) ?? 0;
    state.disagreementFixturePositions.set(stepId, fixturePosition + 1);
    const decision = pickAt(fixture.disagreement, fixturePosition) ?? "unresolved";
    if (decision === "failed") {
      state.visitedSteps.at(-1)!.outcome = "failed";
      continue;
    }
    state.handoffs.delete(resolver);
    const rationale = decision === "unresolved"
      ? `${resolver} left round ${round} unresolved.`
      : `${resolver} resolved round ${round}.`;
    const outputPath = defaultAgentFlowDisagreementOutputPath(stepId, round, episode);
    if (state.artifacts.has(outputPath)
        && state.artifactProducers.get(outputPath) !== stepId
        && step.overwrite !== true) {
      state.visitedSteps.at(-1)!.outcome = "failed";
      addUnresolved(
        state,
        stepId,
        `Artifact ${outputPath} already exists; declare overwrite: true to replace it during simulation.`
      );
      return { kind: "terminal", status: "unresolved" };
    }
    markArtifactProduced(
      state,
      outputPath,
      stepId,
      {
        status: decision === "unresolved" ? "unresolved" : "resolved",
        ...(decision === "unresolved" ? {} : { decision }),
        rationale
      },
      true
    );
    if (decision === "unresolved") continue;
    if (!publishSimulationReviewDecision(step, stepId, decision, state, rationale)) {
      return { kind: "terminal", status: "unresolved" };
    }
    state.disagreementRounds.set(stepId, 0);
    return controlAfterResolvedDisagreement(step, stepId, state);
  }
  if (policy.strategy === "arbiter_then_user") return simulateUserDisagreement(step, fixture, stepId, state);
  state.terminalStates.push({ stepId, status: "failed" });
  return { kind: "terminal", status: "failed" };
}

function preflightSimulationDisagreementInputs(
  step: AgentFlowWorkflowStep,
  disagreementStepId: string,
  state: SimulationState,
  resolver: string
): void {
  const inputs = new Set<string>();
  const artifacts = Array.isArray(step.artifacts) ? step.artifacts : [];
  const outputs = Array.isArray(step.outputs) ? step.outputs : [];
  for (const value of [...artifacts, ...outputs]) {
    const name = nonEmptyString(value);
    if (name !== undefined) inputs.add(canonicalArtifactName(name));
  }
  preflightSessionEvidence(state, disagreementStepId, resolver, [...inputs]);
}

function preflightSessionEvidence(state: SimulationState, stepId: string, session: string, evidence: string[]) {
  let totalSourceInputBytes = 0;
  let totalProviderInputBytes = 0;
  addHandoffInputs(state, session, evidence);
  if (evidence.length > MAX_AGENT_FLOW_SESSION_INPUTS) throw new Error("Too many session inputs.");
  for (const artifact of evidence) {
    const sizes = preflightSimulationSessionInput(state, stepId, artifact);
    totalSourceInputBytes += sizes.sourceBytes;
    if (totalSourceInputBytes > MAX_AGENT_FLOW_SESSION_TOTAL_INPUT_BYTES) {
      throw new Error(
        `Session request ${stepId} inputs exceed the ${MAX_AGENT_FLOW_SESSION_TOTAL_INPUT_BYTES}-byte aggregate limit.`
      );
    }
    totalProviderInputBytes += sizes.securedBytes;
    if (totalProviderInputBytes > MAX_AGENT_FLOW_SESSION_TOTAL_INPUT_BYTES) {
      throw new Error(
        `Session request ${stepId} provider inputs exceed the ${MAX_AGENT_FLOW_SESSION_TOTAL_INPUT_BYTES}-byte aggregate limit after sensitive-data handling.`
      );
    }
  }
}

function simulateUserDisagreement(
  step: AgentFlowWorkflowStep,
  fixture: AgentFlowSimulationStepFixture,
  stepId: string,
  state: SimulationState
): SequenceControl {
  const outcome = typeof fixture.input === "string" ? fixture.input.trim() : undefined;
  state.visitedSteps.push({ id: `${stepId}:disagreement:user`, type: "disagreement", outcome: "selected" });
  if (outcome === undefined) {
    state.terminalStates.push({ stepId, status: "paused" });
    return { kind: "terminal", status: "paused" };
  }
  if (outcome === "approve" || outcome === "request_changes") {
    if (!publishSimulationReviewDecision(
      step,
      stepId,
      outcome === "approve" ? "approved" : "changes_requested",
      state,
      userDisagreementSummary(stepId, outcome, fixture.reason)
    )) return { kind: "terminal", status: "unresolved" };
    state.disagreementRounds.set(stepId, 0);
    return controlAfterResolvedDisagreement(step, stepId, state);
  }
  if (outcome === "fail" || outcome === "cancel") {
    const status = outcome === "fail" ? "failed" : "cancelled";
    state.terminalStates.push({ stepId, status });
    return { kind: "terminal", status };
  }
  addUnresolved(state, stepId, "Disagreement fixture input must be one of: approve, request_changes, fail, cancel.");
  return { kind: "terminal", status: "unresolved" };
}

function controlAfterResolvedDisagreement(
  step: AgentFlowWorkflowStep,
  stepId: string,
  state: SimulationState
): SequenceControl {
  const target = staticTarget(step.then) ?? staticTarget(step.goto);
  return target === undefined ? { kind: "done" } : controlForTarget(target, stepId, state);
}

function publishSimulationReviewDecision(
  step: AgentFlowWorkflowStep,
  stepId: string,
  decision: AgentFlowDisagreementDecision,
  state: SimulationState,
  summary: string
): boolean {
  const collision = declaredOutputArtifacts(step).find((output) =>
    state.artifacts.has(output)
    && !canReplaceReviewOutput(step, output, state.artifactProducers.get(output))
  );
  if (collision !== undefined) {
    const visit = state.visitedSteps.at(-1);
    if (visit?.type === "disagreement") visit.outcome = "failed";
    addUnresolved(
      state,
      stepId,
      `Artifact ${collision} already exists; declare overwrite: true to replace it during simulation.`
    );
    return false;
  }
  state.visits.set(stepId, (state.visits.get(stepId) ?? 0) + 1);
  state.routingVisits.set(stepId, (state.routingVisits.get(stepId) ?? 0) + 1);
  for (const output of declaredOutputArtifacts(step)) {
    markArtifactProduced(state, output, stepId, {
      status: decision,
      findings: decision === "changes_requested" ? [{ summary }] : [],
      summary
    }, true);
  }
  return true;
}

function simulationAttemptLimit(id: string, state: SimulationState): SequenceControl | undefined {
  const limit = state.stepAttemptLimits.get(id);
  const attempts = state.deliveries.get(id)?.dispatches ?? state.visits.get(id) ?? 0;
  if (limit === undefined || attempts + 1 <= limit) return undefined;
  const status = simulationRecoveryLimitStatus(state);
  state.terminalStates.push({ stepId: id, status });
  return { kind: "terminal", status };
}

function simulationRecoveryGuard(
  step: AgentFlowWorkflowStep,
  stepId: string,
  state: SimulationState
): SequenceControl | undefined {
  if (state.workflowStyle !== "recovery_pipeline") return undefined;
  if (state.elapsedMs >= (recoveryDuration(state.workflow)?.milliseconds ?? Infinity)) {
    const status = simulationRecoveryLimitStatus(state);
    state.terminalStates.push({ stepId, status });
    return { kind: "terminal", status };
  }
  const expressions = [state.workflow.short_circuit_if, step.short_circuit_if]
    .flatMap((value) => Array.isArray(value) ? value : [])
    .filter((value): value is string => typeof value === "string");
  for (const expression of expressions) {
    let matched: boolean;
    try {
      const artifactCache = new Map<string, AgentFlowYamlValue>();
      const resolve: AgentFlowConditionReferenceResolver = (scope, segments) => {
        if (scope === "artifacts" && segments[0] === "budget") {
          return simulationBudgetReference(state, segments.slice(1));
        }
        if (scope === "artifacts" && segments[0] === "failures") {
          return segments.length >= 3 && segments.at(-1) === "attempts"
            ? state.failureAttempts.get(segments.slice(1, -1).join("."))
            : undefined;
        }
        assertSimulationArtifactValueAvailable(state, scope, segments);
        return resolveAgentFlowConditionReferenceFromValues(
          state.fixture.inputs ?? {}, state.artifactValues, scope, segments, artifactCache
        );
      };
      preflightAgentFlowFailureClassificationReferences(
        [expression],
        resolve,
        new Set([...state.artifacts, ...state.declaredArtifacts])
      );
      matched = evaluateAgentFlowConditionWithResolver(expression, resolve, { missingReferences: "false" });
    } catch (error) {
      if (error instanceof AgentFlowConditionError &&
          (error.message.includes("does not match a published JSON artifact") ||
           error.message.includes("did not resolve to a value"))) {
        continue;
      }
      state.terminalStates.push({ stepId, status: "paused" });
      return { kind: "terminal", status: "paused" };
    }
    if (matched) {
      state.terminalStates.push({ stepId, status: "paused" });
      return { kind: "terminal", status: "paused" };
    }
  }
  return undefined;
}

function simulationModelBudgetControl(
  step: AgentFlowWorkflowStep,
  stepId: string,
  state: SimulationState
): SequenceControl | undefined {
  const actor = nonEmptyString(step.session)
    ?? (step.type === "review" || step.type === "approval" ? nonEmptyString(step.reviewer) : undefined)
    ?? (step.type === "consult" || step.type === "challenge" ? nonEmptyString(step.to) : undefined);
  return simulationSessionBudgetControl(actor, stepId, state);
}

function simulationSessionBudgetControl(
  sessionId: string | undefined,
  stepId: string,
  state: SimulationState
): SequenceControl | undefined {
  const session = sessionId === undefined || !isRecord(state.workflow.sessions?.[sessionId])
    ? undefined
    : state.workflow.sessions[sessionId];
  const provider = isRecord(session) ? nonEmptyString(session.provider) : undefined;
  const kinds = [
    "model_calls",
    ...(isAgentFlowFrontierProvider(provider, state.providerKind) ? ["frontier_calls"] : [])
  ];
  const limits = isRecord(state.workflow.limits) ? state.workflow.limits : undefined;
  for (const kind of kinds) {
    const limit = limits?.[`max_${kind}`];
    if (limit === undefined && kind !== "frontier_calls") continue;
    if (typeof limit !== "number" || (state.modelBudgetUsage.get(kind) ?? 0) + 1 > limit) {
      const status = simulationRecoveryLimitStatus(state);
      state.terminalStates.push({ stepId, status });
      return { kind: "terminal", status };
    }
  }
  for (const kind of kinds) {
    const limit = limits?.[`max_${kind}`];
    if (typeof limit === "number") state.modelBudgetUsage.set(kind, (state.modelBudgetUsage.get(kind) ?? 0) + 1);
  }
  return undefined;
}

function preflightSimulationSessionAdapterIdentity(
  state: SimulationState,
  stepId: string,
  sessionId: string
): void {
  const session = state.workflow.sessions?.[sessionId];
  const provider = isRecord(session) ? nonEmptyString(session.provider) : undefined;
  assertAgentFlowAdapterStringSafe(state.workflow, "Session adapter step ID", stepId);
  assertAgentFlowAdapterStringSafe(state.workflow, "Session adapter session ID", sessionId);
  if (provider !== undefined) {
    assertAgentFlowAdapterStringSafe(state.workflow, "Session adapter provider", provider);
  }
}

function simulationBudgetReference(state: SimulationState, segments: string[]): AgentFlowYamlValue | undefined {
  if (segments.length !== 1 || !segments[0]!.endsWith("_remaining")) return undefined;
  const kind = segments[0]!.slice(0, -"_remaining".length);
  const limits = isRecord(state.workflow.limits) ? state.workflow.limits : undefined;
  const limit = limits?.[`max_${kind}`];
  return typeof limit === "number" ? Math.max(0, limit - (state.modelBudgetUsage.get(kind) ?? 0)) : undefined;
}

function canonicalFixtureOutputValues(
  fixture: AgentFlowSimulationStepFixture
): Map<string, AgentFlowYamlValue | undefined> {
  if (Array.isArray(fixture.outputs)) {
    return new Map(fixture.outputs.map((artifact) => [canonicalArtifactName(artifact), undefined]));
  }
  return new Map(canonicalFixtureArtifacts(fixture.outputs ?? {}).values);
}

function sameCommandOutputArtifact(
  state: SimulationState,
  artifact: string,
  proposed: AgentFlowYamlValue | undefined
): boolean {
  const producerId = state.artifactProducers.get(artifact);
  const location = producerId === undefined ? undefined : state.stepLocations.get(producerId);
  const producer = location === undefined ? undefined : location.steps[location.index];
  const existing = state.artifactValues.get(artifact);
  return nonEmptyString(producer?.type) === "command"
    && existing !== undefined
    && proposed !== undefined
    && isDeepEqualArtifactValue(existing, proposed);
}

function declaredOutputArtifacts(step: AgentFlowWorkflowStep): string[] {
  const outputs = [...(Array.isArray(step.outputs) ? step.outputs : []), step.output];
  const declared = outputs.flatMap((value) => {
    const name = nonEmptyString(value);
    return name === undefined ? [] : [canonicalArtifactName(name)];
  });
  const id = nonEmptyString(step.id);
  if (declared.length === 0 && id !== undefined && step.type === "approval") declared.push(defaultAgentFlowApprovalOutputPath(id));
  if (declared.length === 0 && id !== undefined && step.type === "decision_record") declared.push(defaultAgentFlowDecisionRecordPath(id));
  return declared;
}

function simulateMcpCallStep(
  step: AgentFlowWorkflowStep,
  fixture: AgentFlowSimulationStepFixture,
  stepId: string,
  state: SimulationState,
  failed: boolean
): SequenceControl | undefined {
  const contractError = simulationMcpContractError(step, stepId, state);
  if (contractError !== undefined) {
    return simulatedMcpContractFailure(
      step,
      fixture,
      stepId,
      state,
      contractError
    );
  }
  const collisionError = simulationMcpOutputCollisionError(step, stepId, state);
  if (collisionError !== undefined) {
    return simulatedMcpContractFailure(step, fixture, stepId, state, collisionError);
  }
  const session = nonEmptyString(step.via) === "codex" ? nonEmptyString(step.session) : undefined;
  if (session !== undefined) {
    try {
      preflightSessionEvidence(state, stepId, session, []);
    } catch (error) {
      return simulatedMcpContractFailure(step, fixture, stepId, state, error instanceof Error ? error.message : String(error));
    }
    const budgetControl = simulationModelBudgetControl(step, stepId, state);
    if (budgetControl !== undefined) {
      const visit = state.visitedSteps.at(-1);
      if (visit?.id === stepId && visit.outcome === "succeeded") visit.outcome = "failed";
      return budgetControl;
    }
  }
  if (failed) return simulatedSessionFailure(step, fixture, stepId, state, "Fixture marks the MCP call as failed.");
  const declaredOutputs = new Set(
    (Array.isArray(step.outputs) ? step.outputs : [])
      .flatMap((output) => nonEmptyString(output) ?? [])
      .map(canonicalArtifactName)
  );
  const providedOutputs = Array.isArray(fixture.outputs)
    ? exactFixtureArtifactNames(fixture.outputs)
    : exactFixtureArtifacts(fixture.outputs ?? {});
  const invalidOutput = providedOutputs.collisions.values().next().value
    ?? [...declaredOutputs].find((output) => !providedOutputs.values.has(output))
    ?? [...providedOutputs.values.keys()].find((output) => !declaredOutputs.has(output));
  if (invalidOutput !== undefined) {
    return simulatedMcpContractFailure(
      step,
      fixture,
      stepId,
      state,
      `MCP fixture outputs must match declared outputs exactly; invalid output ${invalidOutput}.`
    );
  }
  recordOutputs(step, fixture, stepId, state);
  if (session) state.handoffs.delete(session);
  return undefined;
}

function simulationMcpOutputCollisionError(
  step: AgentFlowWorkflowStep,
  stepId: string,
  state: SimulationState
): string | undefined {
  for (const output of Array.isArray(step.outputs) ? step.outputs : []) {
    const name = nonEmptyString(output);
    if (name === undefined) continue;
    const artifact = canonicalArtifactName(name);
    if (state.artifacts.has(artifact)
        && state.artifactProducers.get(artifact) !== stepId
        && step.overwrite !== true) {
      return `Artifact ${artifact} already exists; declare overwrite: true to replace it during simulation.`;
    }
  }
  return undefined;
}

function simulationMcpContractError(
  step: AgentFlowWorkflowStep,
  stepId: string,
  state: SimulationState
): string | undefined {
  try {
    const server = requiredSimulationPromptField(step.server, `MCP call ${stepId} server`);
    const tool = requiredSimulationPromptField(step.tool, `MCP call ${stepId} tool`);
    assertAgentFlowAdapterStringSafe(state.workflow, "MCP adapter step ID", stepId);
    assertAgentFlowAdapterStringSafe(state.workflow, "MCP adapter server", server);
    assertAgentFlowAdapterStringSafe(state.workflow, "MCP adapter tool", tool);
    for (const output of Array.isArray(step.outputs) ? step.outputs : []) {
      const outputPath = requiredSimulationPromptField(output, `MCP call ${stepId} output`);
      assertAgentFlowAdapterStringSafe(state.workflow, "MCP adapter output path", outputPath);
    }
    prepareAgentFlowMcpArguments(
      state.workflow,
      step.arguments,
      (state.fixture.inputs ?? {}) as Record<string, AgentFlowRunStateValue>,
      stepId
    );
    return undefined;
  } catch (error) {
    return error instanceof Error ? error.message : String(error);
  }
}

function simulatedMcpContractFailure(
  step: AgentFlowWorkflowStep,
  fixture: AgentFlowSimulationStepFixture,
  stepId: string,
  state: SimulationState,
  _message: string
): SequenceControl {
  const visit = state.visitedSteps.at(-1);
  if (visit?.id === stepId && visit.outcome === "succeeded") visit.outcome = "failed";
  recordSimulationFailure(state, stepId);
  if (!isRecord(step.on_failure)) {
    state.terminalStates.push({ stepId, status: "paused" });
    return { kind: "terminal", status: "paused" };
  }
  const control = failureControl(step, fixture, stepId, state, false);
  const hasExplicitTarget = nonEmptyString(step.on_failure.then) !== undefined
    || nonEmptyString(step.on_failure.goto) !== undefined
    || step.on_failure.route_to !== undefined
    || step.on_failure.on_unresolved !== undefined;
  if (control.kind === "terminal" && control.status === "failed" && !hasExplicitTarget) {
    const terminal = state.terminalStates.at(-1);
    if (terminal?.stepId === stepId && terminal.status === "failed") terminal.status = "paused";
    return { kind: "terminal", status: "paused" };
  }
  return control;
}

function addHandoffInputs(state: SimulationState, sessionId: string, inputs: string[]): void {
  const handoff = state.handoffs.get(sessionId);
  if (!handoff) return;
  for (const [path, identity] of handoff) {
    if (!state.artifacts.has(path) || simulatedArtifactIdentity(state, path) !== identity)
      throw new Error(`Handoff evidence changed: ${path}.`);
    if (!inputs.includes(path)) inputs.push(path);
  }
  if (inputs.length > MAX_AGENT_FLOW_SESSION_INPUTS) throw new Error("Too many handoff inputs.");
}

function simulateSessionRequestStep(
  step: AgentFlowWorkflowStep,
  fixture: AgentFlowSimulationStepFixture,
  stepId: string,
  state: SimulationState
): SequenceControl | undefined {
  const isReview = step.type === "review";
  const isApproval = step.type === "approval";
  const isExchange = step.type === "consult" || step.type === "challenge";
  let approvalApproved = false;
  const sessionId = isReview || isApproval
    ? nonEmptyString(step.reviewer)
    : isExchange ? nonEmptyString(step.to) : nonEmptyString(step.session);
  const session = sessionId === undefined || !isRecord(state.workflow.sessions?.[sessionId])
    ? undefined
    : state.workflow.sessions[sessionId];
  const provider = isRecord(session) ? nonEmptyString(session.provider) : undefined;
  try {
    assertAgentFlowAdapterStringSafe(state.workflow, "Session adapter step ID", stepId);
    if (sessionId !== undefined) {
      assertAgentFlowAdapterStringSafe(state.workflow, "Session adapter session ID", sessionId);
    }
    if (provider !== undefined) {
      assertAgentFlowAdapterStringSafe(state.workflow, "Session adapter provider", provider);
    }
  } catch (error) {
    return simulatedSessionFailure(step, fixture, stepId, state, error instanceof Error ? error.message : String(error));
  }
  if (isApproval) {
    const reviewer = nonEmptyString(step.reviewer);
    const session = reviewer === undefined ? undefined : state.workflow.sessions?.[reviewer];
    const authority = isRecord(session) && isRecord(session.authority) ? session.authority : undefined;
    if (authority?.can_approve !== true) {
      return simulatedSessionFailure(
        step,
        fixture,
        stepId,
        state,
        "Approval simulation reviewers must explicitly declare can_approve authority."
      );
    }
  }
  if (step.type === "consult" && step.blocking === true) {
    const target = nonEmptyString(step.to);
    const session = target === undefined ? undefined : state.workflow.sessions?.[target];
    const authority = isRecord(session) && isRecord(session.authority) ? session.authority : undefined;
    if (authority?.can_block !== true) {
      return simulatedSessionFailure(
        step,
        fixture,
        stepId,
        state,
        "Blocking consult simulation targets must explicitly declare can_block authority."
      );
    }
  }
  if (step.type === "session_request") {
    const promptPath = nonEmptyString(step.prompt);
    if (promptPath !== undefined) {
      try {
        preflightAgentFlowTextInputPath(state.workflow, `Session request ${stepId} prompt`, promptPath);
      } catch (error) {
        return simulatedSessionFailure(step, fixture, stepId, state, error instanceof Error ? error.message : String(error));
      }
    }
  }
  const declaredInputs = isApproval || isReview || isExchange ? step.artifacts : step.inputs;
  const resolvedInputs: string[] = [];
  const sensitiveInputPaths = new Set<string>();
  for (const value of Array.isArray(declaredInputs) ? declaredInputs as AgentFlowYamlValue[] : []) {
    const name = nonEmptyString(value);
    const reference = name === undefined ? null : /^\{\{\s*inputs\.([A-Za-z0-9_-]+)\s*}}$/.exec(name);
    if (reference === null) {
      resolvedInputs.push(...artifactName(value, state));
      continue;
    }
    const resolved = state.fixture.inputs?.[reference[1]!];
    const normalized = typeof resolved === "string" ? tryNormalizeArtifactPath(resolved.trim()) : undefined;
    if (normalized === undefined) {
      return simulatedSessionFailure(
        step,
        fixture,
        stepId,
        state,
        `Session input ${name} must resolve to a non-empty normalized artifact path.`
      );
    }
    resolvedInputs.push(normalized);
    if (agentFlowInputKeyLooksSensitive(reference[1]!)) sensitiveInputPaths.add(normalized);
  }
  try {
    if (sessionId) addHandoffInputs(state, sessionId, resolvedInputs);
  } catch (error) {
    return simulatedSessionFailure(step, fixture, stepId, state, error instanceof Error ? error.message : String(error));
  }
  const missingInputs = resolvedInputs.filter((artifact) => !state.artifacts.has(artifact));
  if (missingInputs.length > 0) {
    for (const artifact of missingInputs) {
      state.handledMissingArtifacts.add(missingArtifactKey({ stepId, artifact, kind: "input" }));
    }
    return simulatedSessionFailure(
      step,
      fixture,
      stepId,
      state,
      `Fixture does not provide declared session input ${missingInputs[0]}.`
    );
  }
  let totalSourceInputBytes = 0;
  let totalProviderInputBytes = 0;
  for (const artifact of resolvedInputs) {
    try {
      const sizes = preflightSimulationSessionInput(
        state,
        stepId,
        artifact,
        sensitiveInputPaths.has(artifact)
      );
      totalSourceInputBytes += sizes.sourceBytes;
      if (totalSourceInputBytes > MAX_AGENT_FLOW_SESSION_TOTAL_INPUT_BYTES) {
        throw new Error(
          `Session request ${stepId} inputs exceed the ${MAX_AGENT_FLOW_SESSION_TOTAL_INPUT_BYTES}-byte aggregate limit.`
        );
      }
      totalProviderInputBytes += sizes.securedBytes;
      if (totalProviderInputBytes > MAX_AGENT_FLOW_SESSION_TOTAL_INPUT_BYTES) {
        throw new Error(
          `Session request ${stepId} provider inputs exceed the ${MAX_AGENT_FLOW_SESSION_TOTAL_INPUT_BYTES}-byte aggregate limit after sensitive-data handling.`
        );
      }
    } catch (error) {
      return simulatedSessionFailure(step, fixture, stepId, state, error instanceof Error ? error.message : String(error));
    }
  }

  const rawOutputs = isExchange ? [step.output]
    : isApproval ? [nonEmptyString(step.output) ?? defaultAgentFlowApprovalOutputPath(stepId)]
      : Array.isArray(step.outputs) ? step.outputs : [];
  const declaredOutputs = new Set(
    rawOutputs
      .flatMap((output) => nonEmptyString(output) ?? [])
      .map(canonicalArtifactName)
  );
  try {
    for (const output of declaredOutputs) {
      assertAgentFlowAdapterStringSafe(state.workflow, "Session adapter output path", output);
    }
  } catch (error) {
    return simulatedSessionFailure(step, fixture, stepId, state, error instanceof Error ? error.message : String(error));
  }
  if (isExchange && declaredOutputs.size !== 1) {
    return simulatedSessionFailure(
      step,
      fixture,
      stepId,
      state,
      `${step.type === "consult" ? "Consult" : "Challenge"} simulation requires one declared output artifact.`
    );
  }
  for (const output of rawOutputs) {
    const name = nonEmptyString(output);
    if (name === undefined) continue;
    const artifact = canonicalArtifactName(name);
    if (isApproval && resolvedInputs.includes(artifact)) {
      return simulatedSessionFailure(step, fixture, stepId, state, `Approval must not overwrite evidence artifact ${artifact}.`);
    }
    if (state.artifacts.has(artifact) && state.artifactProducers.get(artifact) !== stepId && step.overwrite !== true) {
      return simulatedSessionFailure(
        step,
        fixture,
        stepId,
        state,
        `Artifact ${artifact} already exists; declare overwrite: true to replace it during simulation.`
      );
    }
  }
  try {
    preflightSimulationGeneratedSessionPrompt(step, stepId, resolvedInputs, [...declaredOutputs], state);
  } catch (error) {
    return simulatedSessionFailure(step, fixture, stepId, state, error instanceof Error ? error.message : String(error));
  }
  const budgetControl = simulationModelBudgetControl(step, stepId, state);
  if (budgetControl !== undefined) {
    state.visitedSteps.at(-1)!.outcome = "failed";
    return budgetControl;
  }
  const invocation = state.providerInvocations.get(stepId) ?? 0;
  state.providerInvocations.set(stepId, invocation + 1);
  if (pickAt(fixture.outcome, invocation) === "failed") {
    return simulatedSessionFailure(
      step,
      fixture,
      stepId,
      state,
      `Fixture marks the ${isReview ? "review" : isExchange ? String(step.type) : "session request"} as failed.`
    );
  }
  const providedOutputs = Array.isArray(fixture.outputs)
    ? canonicalFixtureArtifactNames(fixture.outputs)
    : canonicalFixtureArtifacts(fixture.outputs ?? {});
  const invalidOutput = providedOutputs.collisions.values().next().value
    ?? [...declaredOutputs].find((output) => !providedOutputs.values.has(output))
    ?? [...providedOutputs.values.keys()].find((output) => !declaredOutputs.has(output));
  if (invalidOutput !== undefined) {
    return simulatedSessionFailure(
      step,
      fixture,
      stepId,
      state,
      `Session fixture outputs must match declared outputs exactly; invalid output ${invalidOutput}.`
    );
  }
  if (isReview) {
    for (const output of declaredOutputs) {
      const value = providedOutputs.values.get(output);
      try {
        parseAgentFlowReviewResult(typeof value === "string" ? value : `${JSON.stringify(value)}\n`, output);
      } catch (error) {
        return simulatedSessionFailure(
          step,
          fixture,
          stepId,
          state,
          error instanceof Error ? error.message : String(error)
        );
      }
    }
  } else if (isApproval) {
    const output = [...declaredOutputs][0]!;
    const value = providedOutputs.values.get(output);
    try {
      approvalApproved = parseAgentFlowApprovalResult(
        typeof value === "string" ? value : `${JSON.stringify(value)}\n`, output
      ).status === "approved";
    } catch (error) {
      return simulatedSessionFailure(step, fixture, stepId, state, error instanceof Error ? error.message : String(error));
    }
  } else if (step.type === "consult") {
    const output = [...declaredOutputs][0]!;
    const value = providedOutputs.values.get(output);
    let consultResult;
    try {
      consultResult = parseAgentFlowConsultResult(
        typeof value === "string" ? value : `${JSON.stringify(value)}\n`,
        output,
        step.blocking === true
      );
    } catch (error) {
      return simulatedSessionFailure(step, fixture, stepId, state, error instanceof Error ? error.message : String(error));
    }
    if (consultResult.status === "blocked") {
      recordOutputs(step, fixture, stepId, state);
      state.terminalStates.push({ stepId, status: "paused" });
      return { kind: "terminal", status: "paused" };
    }
  } else if (step.type === "challenge") {
    const output = [...declaredOutputs][0]!;
    const value = providedOutputs.values.get(output);
    try {
      parseAgentFlowChallengeResult(typeof value === "string" ? value : `${JSON.stringify(value)}\n`, output);
    } catch (error) {
      return simulatedSessionFailure(step, fixture, stepId, state, error instanceof Error ? error.message : String(error));
    }
  }
  if (sessionId) state.handoffs.delete(sessionId);
  if (isApproval) state.approvalStatuses.delete(stepId);
  recordOutputs(step, fixture, stepId, state);
  if (isApproval) {
    if (approvalApproved) {
      state.approvalStatuses.set(stepId, "approved");
      state.approvalEvidence.set(stepId, resolvedInputs);
    } else {
      state.approvalEvidence.delete(stepId);
    }
  }
  return undefined;
}

function preflightSimulationGeneratedSessionPrompt(
  step: AgentFlowWorkflowStep,
  stepId: string,
  inputs: string[],
  outputs: string[],
  state: SimulationState
): void {
  const type = nonEmptyString(step.type);
  if (type === "session_request") {
    const preparedContext = prepareAgentFlowSessionContext(
      state.workflow,
      step.context,
      (state.fixture.inputs ?? {}) as Record<string, AgentFlowRunStateValue>,
      stepId
    );
    if (preparedContext === undefined) return;
    for (const [phase, context] of [
      ["before", preparedContext.source],
      ["after", preparedContext.value]
    ] as const) {
      const rendered = appendAgentFlowSessionContext(
        { path: String(step.prompt), content: "", checksum: "sha256:simulation" },
        context
      );
      if (Buffer.byteLength(rendered.content, "utf8") > MAX_AGENT_FLOW_SESSION_PROMPT_BYTES) {
        throw new Error(
          `Session request ${stepId} context exceeds the ${MAX_AGENT_FLOW_SESSION_PROMPT_BYTES}-byte session prompt limit ${phase} sensitive-data handling.`
        );
      }
    }
    return;
  }
  if (!["approval", "review", "consult", "challenge"].includes(type ?? "")) return;
  const secureGeneratedField = (value: string, field: string): string =>
    secureAgentFlowTextInput(state.workflow, `${type} ${stepId} ${field}`, value).value;
  const reviewer = state.workflow.sessions?.[nonEmptyString(step.reviewer) ?? ""];
  const createGeneratedPrompt = (transformField: (value: string, field: string) => string) => type === "approval"
    ? createAgentFlowApprovalPrompt(
      stepId,
      requiredSimulationPromptField(step.reviewer, `Approval ${stepId} reviewer`),
      inputs,
      outputs[0]!,
      typeof step.message === "string" ? transformField(step.message.trim(), "message") : undefined
    )
    : type === "review"
      ? createAgentFlowReviewPrompt(
        stepId,
        requiredSimulationPromptField(step.reviewer, `Review ${stepId} reviewer`),
        transformField(requiredSimulationPromptField(step.subject, `Review ${stepId} subject`), "subject"),
        inputs,
        outputs,
        reviewFocus(isRecord(reviewer) ? reviewer.role : undefined, step.focus, transformField)
      )
      : type === "consult"
        ? createAgentFlowConsultPrompt(
          stepId,
          requiredSimulationPromptField(step.from, `Consult ${stepId} from`),
          requiredSimulationPromptField(step.to, `Consult ${stepId} to`),
          transformField(requiredSimulationPromptField(step.question, `Consult ${stepId} question`), "question"),
          inputs,
          outputs[0]!,
          step.blocking === true
        )
        : createAgentFlowChallengePrompt(
          stepId,
          requiredSimulationPromptField(step.from, `Challenge ${stepId} from`),
          requiredSimulationPromptField(step.to, `Challenge ${stepId} to`),
          transformField(requiredSimulationPromptField(step.question, `Challenge ${stepId} question`), "question"),
          inputs,
          outputs[0]!
        );
  const sourcePrompt = createGeneratedPrompt((value) => value);
  if (Buffer.byteLength(sourcePrompt.content, "utf8") > MAX_AGENT_FLOW_SESSION_PROMPT_BYTES) {
    throw new Error(
      `${type} ${stepId} prompt exceeds the ${MAX_AGENT_FLOW_SESSION_PROMPT_BYTES}-byte session prompt limit before sensitive-data handling.`
    );
  }
  const prompt = createGeneratedPrompt(secureGeneratedField);
  const securedPrompt = secureAgentFlowTextInput(state.workflow, `${type} ${stepId} prompt`, prompt.content);
  if (Buffer.byteLength(securedPrompt.value, "utf8") > MAX_AGENT_FLOW_SESSION_PROMPT_BYTES) {
    throw new Error(
      `${type} ${stepId} prompt exceeds the ${MAX_AGENT_FLOW_SESSION_PROMPT_BYTES}-byte session prompt limit after sensitive-data handling.`
    );
  }
}

function requiredSimulationPromptField(value: AgentFlowYamlValue | undefined, label: string): string {
  const normalized = nonEmptyString(value);
  if (normalized === undefined) throw new Error(`${label} must be a non-empty string.`);
  return normalized;
}

function preflightSimulationSessionInput(
  state: SimulationState,
  stepId: string,
  artifact: string,
  sensitiveProvenance = false,
  enforceSizeLimits = true
): { sourceBytes: number; securedBytes: number } {
  const value = state.artifactValues.get(artifact);
  const label = `Session request ${stepId} input ${artifact}`;
  if (value === undefined) {
    if (!sensitiveProvenance) {
      preflightAgentFlowTextInputPath(state.workflow, label, artifact);
      return { sourceBytes: 0, securedBytes: 0 };
    }
    const secured = secureAgentFlowReferencedByteInput(
      state.workflow,
      label,
      new Uint8Array(),
      artifact,
      undefined,
      sensitiveProvenance
    );
    return { sourceBytes: 0, securedBytes: secured.value.byteLength };
  }
  const source = Buffer.from(simulatedInputText(state, artifact, value), "utf8");
  if (enforceSizeLimits && source.byteLength > MAX_AGENT_FLOW_SESSION_INPUT_BYTES) {
    throw new Error(
      `Session request ${stepId} input ${artifact} exceeds the ${MAX_AGENT_FLOW_SESSION_INPUT_BYTES}-byte input limit.`
    );
  }
  const secured = secureAgentFlowReferencedByteInput(
    state.workflow,
    label,
    source,
    artifact,
    typeof value === "string" ? undefined : "application/json",
    sensitiveProvenance
  );
  if (enforceSizeLimits && secured.value.byteLength > MAX_AGENT_FLOW_SESSION_INPUT_BYTES) {
    throw new Error(
      `Session request ${stepId} input ${artifact} exceeds the ${MAX_AGENT_FLOW_SESSION_INPUT_BYTES}-byte input limit after sensitive-data handling.`
    );
  }
  return { sourceBytes: source.byteLength, securedBytes: secured.value.byteLength };
}

function simulatedSessionFailure(
  step: AgentFlowWorkflowStep,
  fixture: AgentFlowSimulationStepFixture,
  stepId: string,
  state: SimulationState,
  message: string
): SequenceControl {
  recordSimulationFailure(state, stepId);
  if (isRecord(step.on_failure)) return simulatedTransformFailure(step, fixture, stepId, state, message);
  const visit = state.visitedSteps.at(-1);
  if (visit?.id === stepId && visit.outcome === "succeeded") visit.outcome = "failed";
  state.terminalStates.push({ stepId, status: "paused" });
  return { kind: "terminal", status: "paused" };
}

function conditionControl(
  step: AgentFlowWorkflowStep,
  id: string,
  state: SimulationState
): SequenceControl {
  const missingRequired = state.missingInputs[0];
  if (missingRequired !== undefined) {
    markConditionVisitFailed(state, id);
    addUnresolved(state, id, `Required condition input ${missingRequired} is missing from the simulation fixture.`);
    return { kind: "terminal", status: "unresolved" };
  }
  let target: string | undefined;
  try {
    target = selectAgentFlowConditionTargetFromValues(
      step,
      state.fixture.inputs ?? {},
      state.artifactValues,
      new Set([...state.artifacts, ...state.declaredArtifacts])
    ).target;
  } catch (error) {
    markConditionVisitFailed(state, id);
    if (error instanceof AgentFlowFailureClassificationError) {
      state.terminalStates.push({ stepId: id, status: "paused" });
      return { kind: "terminal", status: "paused" };
    }
    addUnresolved(state, id, error instanceof Error ? error.message : String(error));
    return { kind: "terminal", status: "unresolved" };
  }

  if (target === undefined) return { kind: "done" };

  const allowed = conditionTargets(step);
  if (!allowed.has(target)) {
    addUnresolved(state, id, `Condition target "${target}" is not declared by this step.`);
    return { kind: "terminal", status: "unresolved" };
  }

  return controlForTarget(target, id, state);
}

function markConditionVisitFailed(state: SimulationState, stepId: string): void {
  const visit = state.visitedSteps.at(-1);
  if (visit?.id === stepId && visit.outcome === "selected") visit.outcome = "failed";
}

function gateControl(
  step: AgentFlowWorkflowStep,
  stepFixture: AgentFlowSimulationStepFixture,
  id: string,
  visit: number,
  state: SimulationState
): SequenceControl {
  const choice = pickAt(stepFixture.choice, visit);
  if (choice === undefined) {
    addUnresolved(state, id, "Fixture does not select a manual gate choice.");
    return { kind: "terminal", status: "unresolved" };
  }

  const options = Array.isArray(step.options) ? step.options.flatMap((value) => nonEmptyString(value) ?? []) : [];
  if (!options.includes(choice)) {
    addUnresolved(state, id, `Fixture gate choice "${choice}" is not declared by this step.`);
    return { kind: "terminal", status: "unresolved" };
  }

  if (choice === "pause" || choice === "paused") {
    state.terminalStates.push({ stepId: id, status: "paused" });
    return { kind: "terminal", status: "paused" };
  }
  const target = manualGateOutcomeTarget(step, choice) ?? staticTarget(step.then) ?? staticTarget(step.goto);
  return target === undefined ? { kind: "done" } : controlForTarget(target, id, state);
}

function* loopControl(
  step: AgentFlowWorkflowStep,
  stepFixture: AgentFlowSimulationStepFixture,
  id: string,
  state: SimulationState
): SimulationWorker {
  // Only a condition or an earlier duration timeout can shorten a counted loop.
  const counted = step.until === undefined && typeof step.max_iterations === "number"
    && stepFixture.loop_termination !== "max_duration";
  const iterations = counted ? Math.max(Number(step.max_iterations), stepFixture.iterations ?? 0) : stepFixture.iterations;
  if (iterations === undefined) {
    addUnresolved(state, id, "Fixture does not declare a loop iteration count.");
    return { kind: "terminal", status: "unresolved" };
  }

  const maxIterations = typeof step.max_iterations === "number" ? step.max_iterations : iterations;
  if (iterations > maxIterations) {
    addUnresolved(state, id, `Fixture requests ${iterations} loop iterations, exceeding max_iterations ${maxIterations}.`);
    return { kind: "terminal", status: "unresolved" };
  }

  const termination = counted ? "condition_met" : stepFixture.loop_termination ?? "condition_met";
  if (termination === "condition_met" && iterations < 1) {
    addUnresolved(state, id, "Loop conditions are evaluated after the first iteration.");
    return { kind: "terminal", status: "unresolved" };
  }
  if (termination === "max_iterations" && typeof step.max_iterations !== "number") {
    addUnresolved(state, id, "Fixture selects max_iterations termination for a loop without max_iterations.");
    return { kind: "terminal", status: "unresolved" };
  }
  if (termination === "max_iterations" && iterations !== step.max_iterations) {
    addUnresolved(state, id, `Fixture selects max_iterations termination but requests ${iterations} of ${step.max_iterations} iterations.`);
    return { kind: "terminal", status: "unresolved" };
  }
  if (termination === "max_duration" &&
      typeof step.max_duration_seconds !== "number" && typeof step.max_duration_minutes !== "number") {
    addUnresolved(state, id, "Fixture selects max_duration termination for a loop without a duration bound.");
    return { kind: "terminal", status: "unresolved" };
  }

  const body = Array.isArray(step.body) ? step.body.filter(isRecord) as AgentFlowWorkflowStep[] : [];
  if (body.length === 0) {
    addUnresolved(state, id, "Loop simulation requires a non-empty body.");
    return { kind: "terminal", status: "unresolved" };
  }
  const bodyLocations = collectSimulationStepLocations(body);
  const interval = Number(step.every_seconds ?? 0) * 1000;
  const duration = Math.min(Number(step.max_duration_seconds ?? Infinity) * 1000,
    Number(step.max_duration_minutes ?? Infinity) * 60_000);
  const enclosingDeadline = state.loopDeadlineMs;
  const enclosingOwner = state.loopDeadlineOwner;
  const localDeadline = state.elapsedMs + duration;
  const deadline = Math.min(enclosingDeadline, localDeadline);
  const owner = enclosingDeadline < localDeadline ? enclosingOwner ?? id : id;
  const recoveryDeadline = state.workflowStyle === "recovery_pipeline"
    ? recoveryDuration(state.workflow)?.milliseconds ?? Infinity : Infinity;
  for (let iteration = 0; iteration < iterations; iteration += 1) {
    // Every enclosing loop shares the same minimum elapsed time. Only
    // mandatory waits advance this clock, never guessed execution times.
    if (iteration > 0 && interval > 0) {
      const at = Math.min(state.elapsedMs + interval, deadline, recoveryDeadline);
      if (yield { at, deadline: at === deadline || at === recoveryDeadline }) return { kind: "interrupted" };
      state.elapsedMs = at;
    }
    if (state.elapsedMs >= deadline) {
      state.terminalStates.push({ stepId: owner, status: "max_duration" });
      return { kind: "terminal", status: "timed_out" };
    }
    // Iterations start fresh routing paths, but still consume attempts and fixtures.
    for (const bodyId of bodyLocations.keys()) state.routingVisits.delete(bodyId);
    if (iteration > 0) {
      const guardControl = simulationRecoveryGuard(step, id, state);
      if (guardControl !== undefined) return guardControl;
    }
    state.loopDeadlineMs = deadline;
    state.loopDeadlineOwner = owner;
    let control = yield* runSequence(body, state, true);
    // Resolve jumps inside this active frame before returning to an outer
    // sequence. A skipped nested header never starts its own timer or loop.
    while (control.kind === "target") {
      const target = bodyLocations.get(control.target);
      if (!target) break;
      control = yield* runSequence(target.steps, state, true, target.index);
    }
    state.loopDeadlineMs = enclosingDeadline;
    state.loopDeadlineOwner = enclosingOwner;
    if (control.kind === "break_loop") continue;
    if (control.kind !== "done") return control;
  }
  if (termination === "condition_met" && step.until === undefined && step.max_iterations === undefined) {
    addUnresolved(state, id, "A duration-only loop needs a body exit or max_duration termination.");
    return { kind: "terminal", status: "unresolved" };
  }
  if (termination === "max_duration") {
    // An explicit timeout accounts for elapsed work not represented by
    // mandatory waits. The first applicable deadline stops this worker.
    const at = Math.min(deadline, recoveryDeadline);
    if (yield { at, deadline: true }) return { kind: "interrupted" };
    state.elapsedMs = at;
    if (recoveryDeadline < deadline) return simulationRecoveryGuard(step, id, state)!;
  }
  if (termination !== "condition_met") {
    state.terminalStates.push({ stepId: termination === "max_duration" ? owner : id, status: termination });
    return { kind: "terminal", status: "timed_out" };
  }
  return { kind: "done" };
}

function reviewGroupFailure(step: AgentFlowWorkflowStep, stepId: string, state: SimulationState): SequenceControl {
  const status = isRecord(step.on_failure) && nonEmptyString(step.on_failure.then) === "pause" ? "paused" : "failed";
  state.terminalStates.push({ stepId, status });
  return { kind: "terminal", status };
}

function* parallelControl(step: AgentFlowWorkflowStep, state: SimulationState, insideLoop: boolean): SimulationWorker {
  const reviews = isReviewBoundary(step);
  if (reviews) {
    // The executor reads a bounded, shared snapshot before starting any
    // reviewer. Per-session policy checks still happen inside each worker.
    const groupId = nonEmptyString(step.id)!;
    const members = reviewMembers(step);
    const paths = members[0]!.artifacts;
    for (const entry of Array.isArray(paths) ? paths : []) {
      if (typeof entry !== "string") continue;
      const path = canonicalArtifactName(entry);
      const value = state.artifactValues.get(path);
      if (!state.artifacts.has(path)) {
        const missing = { stepId: groupId, kind: "input" as const, artifact: path };
        addMissingArtifact(state, missing);
        state.handledMissingArtifacts.add(missingArtifactKey(missing));
      } else if (value === undefined || Buffer.byteLength(simulatedInputText(state, path, value)) <= MAX_AGENT_FLOW_SESSION_INPUT_BYTES) {
        continue;
      }
      state.visitedSteps.at(-1)!.outcome = "failed";
      return reviewGroupFailure(step, groupId, state);
    }
    for (const member of members) {
      const pending = state.handoffs.get(nonEmptyString(member.reviewer) ?? "");
      const evidence = Array.isArray(member.artifacts) ? member.artifacts : [];
      if (pending && [...pending].some(([path, identity]) => !evidence.includes(path) || !state.artifacts.has(path)
          || simulatedArtifactIdentity(state, path) !== identity)) {
        state.visitedSteps.at(-1)!.outcome = "failed";
        return reviewGroupFailure(step, nonEmptyString(step.id)!, state);
      }
    }
  }
  const initialHandoffs = new Map(state.handoffs);
  const mergedHandoffs = new Map(initialHandoffs);
  const changedHandoffs = new Set<string>();
  const initialArtifacts = new Set(state.artifacts);
  const mergedArtifacts = new Set(initialArtifacts);
  const initialArtifactValues = new Map(state.artifactValues);
  const mergedArtifactValues = new Map(initialArtifactValues);
  const initialProducedArtifacts = new Map(state.producedArtifacts);
  const mergedProducedArtifacts = new Map(initialProducedArtifacts);
  const initialArtifactProducers = new Map(state.artifactProducers);
  const mergedArtifactProducers = new Map(initialArtifactProducers);
  const groupVisit = state.visitedSteps.at(-1)!;
  const initialApprovalEvidence = new Map(state.approvalEvidence);
  const mergedApprovalEvidence = new Map(initialApprovalEvidence);
  const initialApprovalStatuses = new Map(state.approvalStatuses);
  const initialApprovalInvalidations = new Map(state.approvalInvalidations);
  const mergedApprovalInvalidations = new Map(initialApprovalInvalidations);
  const mergedApprovalChanges = new Map<string, "approved" | "stale" | undefined>();
  const parallelArtifactValues = new Map<string, AgentFlowYamlValue | undefined>();
  const conflictedArtifacts = new Set<string>();
  const parallelId = nonEmptyString(step.id) ?? "(unnamed)";
  function rollbackBranches() {
    state.artifacts = initialArtifacts;
    state.artifactValues = initialArtifactValues;
    state.producedArtifacts = initialProducedArtifacts;
    state.artifactProducers = initialArtifactProducers;
    state.approvalEvidence = initialApprovalEvidence;
    state.approvalStatuses = initialApprovalStatuses;
    state.approvalInvalidations = initialApprovalInvalidations;
    state.handoffs = initialHandoffs;
    groupVisit.outcome = "failed";
  }
  let finalControl: SequenceControl = { kind: "done" };
  function* runBranch(entry: AgentFlowWorkflowStep, branchId: string, state: SimulationState): SimulationWorker {
    const type = nonEmptyString(entry.type) ?? "parallel_branch";
    // Typed containers execute their own children, including their budgets.
    const container = type === "loop" || type === "parallel";
    const nestedLists = container ? [] : [entry.body, entry.steps].filter(Array.isArray) as AgentFlowYamlValue[][];
    const branch = container ? entry : { ...entry, body: undefined, steps: undefined, type };
    const branchControl = yield* runStep(branch, state, insideLoop);
    let resolvedBranchControl = branchControl;
    while (resolvedBranchControl.kind === "target" && resolvedBranchControl.target === branchId) {
      resolvedBranchControl = checkTargetBudget(resolvedBranchControl, state);
      if (resolvedBranchControl.kind !== "target") break;
      if (!takeTransition(state, branchId)) {
        resolvedBranchControl = { kind: "terminal", status: "unresolved" };
        break;
      }
      resolvedBranchControl = yield* runStep(branch, state, insideLoop);
    }
    let control = resolvedBranchControl;
    for (const nested of control.kind === "done" ? nestedLists : []) {
      control = yield* runSequence(nested.filter(isRecord) as AgentFlowWorkflowStep[], state, insideLoop);
      if (control.kind !== "done") break;
    }
    return control;
  }

  // Workers share budgets and trace records. Each sees its own copy of
  // the evidence at entry until the group joins.
  const entries = [step.branches, step.body, step.steps].flatMap(list =>
    Array.isArray(list) ? list.filter(isRecord) as AgentFlowWorkflowStep[] : []);
  const concurrency = Math.max(1, Number(step.max_concurrency ?? 2));
  const waiting: Array<{ id: string; state: SimulationState; worker: SimulationWorker; wake: SimulationWake }> = [];
  const group = state;
  let next = 0;
  let stopped = false;
  let interrupted = false;
  let reviewerFailed = false;
  let reviewBlocker: SequenceControl | undefined;
  while (waiting.length || next < entries.length) {
    // Process deadline expirations before ordinary wakes at the same time.
    const earliest = waiting.reduce((best, item, index) => {
      const previous = waiting[best]?.wake;
      return !previous || item.wake.at < previous.at ||
        (item.wake.at === previous.at && item.wake.deadline && !previous.deadline) ? index : best;
    }, -1);
    const wake = waiting[earliest]?.wake;
    const canStart = !interrupted && (!stopped || next < concurrency) &&
      next < entries.length && waiting.length < concurrency && group.elapsedMs < group.loopDeadlineMs;
    let state: SimulationState;
    let branchId: string;
    let worker: SimulationWorker;
    let abort = false;
    if (canStart && (!wake || wake.at > group.elapsedMs)) {
      const entry = entries[next++]!;
      branchId = nonEmptyString(entry.id) ?? "(unnamed)";
      if (!takeTransition(group, branchId)) {
        rollbackBranches();
        return { kind: "terminal", status: "unresolved" };
      }
      state = {
        ...group,
        handoffs: new Map(initialHandoffs),
        artifacts: new Set(initialArtifacts),
        artifactValues: new Map(initialArtifactValues),
        producedArtifacts: new Map(initialProducedArtifacts),
        artifactProducers: new Map(initialArtifactProducers),
        approvalEvidence: new Map(initialApprovalEvidence),
        approvalStatuses: new Map(initialApprovalStatuses),
        approvalInvalidations: new Map(initialApprovalInvalidations)
      };
      worker = runBranch(entry, branchId, state);
    } else {
      if (!wake) break;
      if (!stopped && !interrupted && wake.at > group.elapsedMs) {
        interrupted = yield wake;
        if (!interrupted) group.elapsedMs = wake.at;
      }
      abort = stopped || interrupted;
      ({ id: branchId, state, worker } = waiting.splice(earliest, 1)[0]!);
    }

    const priorTerminals = state.terminalStates.length;
    const priorFailure = state.failureAttempts.get(branchId);
    const progress = worker.next(abort);
    if (!progress.done) {
      waiting.push({ id: branchId, state, worker, wake: progress.value });
      continue;
    }
    const control = progress.value;
    if ((reviews || step.strategy === "fail_fast") && control.kind === "terminal" && control.status !== "completed") {
      stopped = true;
    }
    if (reviews && control.kind === "terminal" && control.status !== "completed") {
      // All active workers start before any provider result settles.
      // A start-time limit takes precedence over a failed response.
      if (control.status === "paused" && state.failureAttempts.get(branchId) !== priorFailure) {
        reviewerFailed = true;
        // Concurrent guards cannot see this provider failure yet.
        if (priorFailure === undefined) state.failureAttempts.delete(branchId);
        else state.failureAttempts.set(branchId, priorFailure);
        state.terminalStates.length = priorTerminals;
      } else if (reviewBlocker) {
        state.terminalStates.length = priorTerminals;
      } else {
        reviewBlocker = control;
      }
      continue;
    }
    if (reviewerFailed || reviewBlocker) continue;
    // Branches see only transfers pending at entry. Merge their changes
    // at the join so a sibling cannot consume a newly produced handoff.
    for (const recipient of new Set([...initialHandoffs.keys(), ...state.handoffs.keys()])) {
      const pending = state.handoffs.get(recipient);
      if (pending === initialHandoffs.get(recipient)) continue;
      if (changedHandoffs.has(recipient)) {
        addUnresolved(state, parallelId, `Parallel branches conflict on the handoff for ${recipient}.`);
        rollbackBranches();
        return { kind: "terminal", status: "unresolved" };
      }
      changedHandoffs.add(recipient);
      if (pending) mergedHandoffs.set(recipient, pending);
      else mergedHandoffs.delete(recipient);
    }
    for (const artifact of state.artifacts) mergedArtifacts.add(artifact);
    for (const [artifact, producedCount] of state.producedArtifacts) {
      const initialCount = initialProducedArtifacts.get(artifact) ?? 0;
      if (producedCount <= initialCount) continue;
      mergedProducedArtifacts.set(artifact, Math.max(mergedProducedArtifacts.get(artifact) ?? 0, producedCount));
      const producer = state.artifactProducers.get(artifact);
      if (producer !== undefined) mergedArtifactProducers.set(artifact, producer);
      if (conflictedArtifacts.has(artifact)) continue;
      const hasValue = state.artifactValues.has(artifact);
      const value = state.artifactValues.get(artifact);
      const previous = parallelArtifactValues.get(artifact);
      const valuesConflict = parallelArtifactValues.has(artifact)
        && (!hasValue || previous === undefined || !isDeepEqualArtifactValue(previous, value!));
      if (valuesConflict) {
        addUnresolved(state, parallelId, `Parallel branches produced conflicting values for artifact ${artifact}; fixture simulation cannot apply the declared conflict policy.`);
        mergedArtifactValues.delete(artifact);
        mergedArtifactProducers.delete(artifact);
        conflictedArtifacts.add(artifact);
        finalControl = { kind: "terminal", status: "unresolved" };
        continue;
      }
      parallelArtifactValues.set(artifact, value);
      if (hasValue) mergedArtifactValues.set(artifact, value!);
      else mergedArtifactValues.delete(artifact);
    }
    const approvalIds = new Set([
      ...initialApprovalStatuses.keys(),
      ...state.approvalStatuses.keys(),
      ...state.approvalInvalidations.keys()
    ]);
    for (const approvalId of approvalIds) {
      const output = simulationApprovalOutputPath(state, approvalId);
      const outputProduced = (state.producedArtifacts.get(output) ?? 0)
        > (initialProducedArtifacts.get(output) ?? 0);
      const initialInvalidations = initialApprovalInvalidations.get(approvalId) ?? 0;
      const branchInvalidations = state.approvalInvalidations.get(approvalId) ?? 0;
      const invalidated = branchInvalidations > initialInvalidations;
      if (invalidated) {
        mergedApprovalInvalidations.set(
          approvalId,
          (mergedApprovalInvalidations.get(approvalId) ?? initialInvalidations)
            + branchInvalidations - initialInvalidations
        );
      }
      const approvalStatus = state.approvalStatuses.get(approvalId);
      if (!outputProduced && !invalidated && approvalStatus === initialApprovalStatuses.get(approvalId)) continue;
      const branchStatus = invalidated && !(outputProduced && approvalStatus === "approved")
        ? "stale"
        : approvalStatus;
      if (branchStatus === "stale" || mergedApprovalChanges.get(approvalId) !== "stale") {
        mergedApprovalChanges.set(approvalId, branchStatus);
        const evidence = state.approvalEvidence.get(approvalId);
        if (evidence) mergedApprovalEvidence.set(approvalId, evidence);
        else mergedApprovalEvidence.delete(approvalId);
      }
    }
    // Strategy controls whether to stop scheduling. At the join, deadlines
    // take precedence and no successful sibling can mask a failed branch.
    const failed = control.kind === "terminal" && control.status !== "completed";
    const succeeded = finalControl.kind !== "terminal" || finalControl.status === "completed";
    if (control.kind !== "interrupted" && (finalControl.kind === "done" ||
        (control.kind === "terminal" && control.status === "timed_out") || (failed && succeeded))) {
      finalControl = control;
    }
  }

  if (reviewerFailed || reviewBlocker) {
    // Review outputs and consumed transfers are committed as one unit.
    rollbackBranches();
    return reviewBlocker ?? reviewGroupFailure(step, parallelId, state);
  }
  state.handoffs = mergedHandoffs;
  state.artifacts = mergedArtifacts;
  state.artifactValues = mergedArtifactValues;
  state.producedArtifacts = mergedProducedArtifacts;
  state.artifactProducers = mergedArtifactProducers;
  state.approvalStatuses = new Map(initialApprovalStatuses);
  state.approvalEvidence = mergedApprovalEvidence;
  state.approvalInvalidations = mergedApprovalInvalidations;
  for (const [approvalId, status] of mergedApprovalChanges) {
    if (status === undefined) state.approvalStatuses.delete(approvalId);
    else state.approvalStatuses.set(approvalId, status);
  }
  for (const [approvalId, status] of state.approvalStatuses) {
    if (status !== "stale") continue;
    const output = simulationApprovalOutputPath(state, approvalId);
    state.artifacts.delete(output);
    state.artifactValues.delete(output);
  }
  return interrupted ? { kind: "interrupted" } : finalControl;
}

function failureControl(
  step: AgentFlowWorkflowStep,
  stepFixture: AgentFlowSimulationStepFixture,
  id: string,
  state: SimulationState,
  allowRetry = true
): SequenceControl {
  const onFailure = isRecord(step.on_failure) ? step.on_failure : undefined;
  const retries = allowRetry && typeof onFailure?.retry === "number" && Number.isSafeInteger(onFailure.retry) && onFailure.retry > 0
    ? onFailure.retry
    : 0;
  const retryAttempt = state.retryAttempts.get(id) ?? 0;
  if (retryAttempt < retries) {
    state.retryAttempts.set(id, retryAttempt + 1);
    state.immediateRetries.add(id);
    return { kind: "target", target: id, budgetChecked: true };
  }
  state.retryAttempts.delete(id);

  // Direct failure policies are instructions, even when a step has the same
  // name. Routed recovery handlers below resolve named destinations first.
  const policy = nonEmptyString(onFailure?.then);
  if (policy === "continue" || policy === "ignore") return { kind: "done" };
  if (policy === "pause" || policy === "fail") {
    const status = statusFromTerminal(policy);
    state.terminalStates.push({ stepId: id, status });
    return { kind: "terminal", status };
  }
  const target = policy ?? nonEmptyString(onFailure?.goto);
  if (target !== undefined) return controlForTarget(target, id, state);

  if (onFailure?.route_to !== undefined) {
    const guardControl = simulationRecoveryGuard(step, id, state);
    if (guardControl !== undefined) return guardControl;
    const route = isRecord(onFailure.route_to) ? onFailure.route_to : undefined;
    const routeSession = nonEmptyString(route?.session);
    if (routeSession !== undefined && simulationSessionCanMerge(state, routeSession) && staleSimulationApprovalIds(state).length > 0) {
      state.terminalStates.push({ stepId: id, status: "failed" });
      return { kind: "terminal", status: "failed" };
    }
    // Recovery calls accumulate across iterations, even on fallthrough
    // routes that never revisit a target within an iteration.
    const invocations = state.recoveryInvocations.get(id) ?? 0;
    if (state.maxRecoveryCycles !== undefined && invocations >= state.maxRecoveryCycles) {
      const status = simulationRecoveryLimitStatus(state);
      state.terminalStates.push({ stepId: id, status });
      return { kind: "terminal", status };
    }
    state.recoveryInvocations.set(id, invocations + 1);
    try {
      preflightSimulationRecoveryInputs(state, id, route, routeSession !== undefined);
      if (routeSession !== undefined) {
        const promptPath = nonEmptyString(route?.prompt);
        preflightSimulationSessionAdapterIdentity(state, `${id}:recovery`, routeSession);
        if (promptPath !== undefined) {
          preflightAgentFlowTextInputPath(state.workflow, `Recovery session ${id} prompt`, promptPath);
        }
      }
    } catch (error) {
      const message = error instanceof Error ? error.message : String(error);
      const unresolved = isRecord(onFailure?.on_unresolved) ? onFailure.on_unresolved : undefined;
      const target = nonEmptyString(unresolved?.then);
      if (target !== undefined) return controlForTarget(target, id, state);
      addUnresolved(state, id, message);
      return { kind: "terminal", status: "unresolved" };
    }
    if (routeSession !== undefined) {
      const budgetControl = simulationSessionBudgetControl(routeSession, id, state);
      if (budgetControl !== undefined) return budgetControl;
    }
    if (stepFixture.recovery === undefined) {
      addUnresolved(state, id, "Fixture does not select a routed recovery outcome.");
      return { kind: "terminal", status: "unresolved" };
    }

    if (routeSession !== undefined) state.handoffs.delete(routeSession);
    const handlerName = stepFixture.recovery === "remediated" ? "on_remediated" : "on_unresolved";
    const handler = isRecord(onFailure?.[handlerName]) ? onFailure[handlerName] : undefined;
    const recoveryTarget = nonEmptyString(handler?.then) ?? nonEmptyString(handler?.return_to);
    if (recoveryTarget !== undefined) return controlForTarget(recoveryTarget, id, state);

    addUnresolved(state, id, `Routed recovery outcome ${stepFixture.recovery} has no declared target.`);
    return { kind: "terminal", status: "unresolved" };
  }

  const unresolved = isRecord(onFailure?.on_unresolved) ? onFailure.on_unresolved : undefined;
  const unresolvedTarget = nonEmptyString(unresolved?.then);
  if (unresolvedTarget !== undefined) return controlForTarget(unresolvedTarget, id, state);

  const defaultStatus = state.workflowStyle === "pipeline" && nonEmptyString(step.type) !== "condition"
    ? "paused"
    : "failed";
  state.terminalStates.push({ stepId: id, status: defaultStatus });
  return { kind: "terminal", status: defaultStatus };
}

function preflightSimulationRecoveryInputs(
  state: SimulationState,
  stepId: string,
  route: AgentFlowYamlMapping | undefined,
  sessionRoute: boolean
): void {
  const recipient = nonEmptyString(route?.session);
  const declared = isRecord(route?.inputs) ? route.inputs : {};
  if (!Object.keys(declared).length && (!recipient || !state.handoffs.has(recipient))) return;
  const resolved = Object.fromEntries(Object.entries(declared).map(([key, value]) => [
    key,
    resolveSimulationRecoveryInputValue(value, state, stepId)
  ])) as Record<string, AgentFlowRunStateValue>;
  const provenanceSecured = secureSimulationRecoveryReferencedInputValues(
    state,
    `Recovery ${stepId} inputs`,
    declared,
    resolved
  );
  const securedManifest = secureAgentFlowJsonInput(
    state.workflow,
    `Recovery ${stepId} inputs`,
    provenanceSecured
  ).value;

  const artifactPaths = new Set<string>();
  const sensitiveArtifactPaths = new Set<string>();
  collectSimulationRecoveryArtifactPaths(resolved, state, artifactPaths, sensitiveArtifactPaths);
  collectSimulationReferencedSensitiveArtifactPaths(
    declared,
    resolved,
    state,
    sensitiveArtifactPaths
  );
  if (recipient) {
    const evidence = [...artifactPaths];
    addHandoffInputs(state, recipient, evidence);
    for (const path of evidence) artifactPaths.add(path);
  }
  const hasInputManifest = Object.keys(resolved).length > 0;
  if (sessionRoute && artifactPaths.size + (hasInputManifest ? 1 : 0) > MAX_AGENT_FLOW_SESSION_INPUTS) {
    throw new Error(
      `Recovery session ${stepId}:recovery declares ${artifactPaths.size + (hasInputManifest ? 1 : 0)} inputs; at most ${MAX_AGENT_FLOW_SESSION_INPUTS} are allowed.`
    );
  }
  let totalSourceInputBytes = hasInputManifest
    ? Buffer.byteLength(`${JSON.stringify(resolved, null, 2)}\n`, "utf8")
    : 0;
  let totalProviderInputBytes = hasInputManifest
    ? Buffer.byteLength(`${JSON.stringify(securedManifest, null, 2)}\n`, "utf8")
    : 0;
  if (sessionRoute && totalSourceInputBytes > MAX_AGENT_FLOW_SESSION_TOTAL_INPUT_BYTES) {
    throw new Error(
      `Recovery session ${stepId}:recovery inputs exceed the ${MAX_AGENT_FLOW_SESSION_TOTAL_INPUT_BYTES}-byte aggregate limit.`
    );
  }
  if (sessionRoute && totalProviderInputBytes > MAX_AGENT_FLOW_SESSION_TOTAL_INPUT_BYTES) {
    throw new Error(
      `Recovery session ${stepId}:recovery provider inputs exceed the ${MAX_AGENT_FLOW_SESSION_TOTAL_INPUT_BYTES}-byte aggregate limit after sensitive-data handling.`
    );
  }
  for (const artifact of artifactPaths) {
    const sizes = preflightSimulationSessionInput(
      state,
      `${stepId}:recovery`,
      artifact,
      sensitiveArtifactPaths.has(artifact),
      sessionRoute
    );
    if (!sessionRoute) continue;
    totalSourceInputBytes += sizes.sourceBytes;
    if (totalSourceInputBytes > MAX_AGENT_FLOW_SESSION_TOTAL_INPUT_BYTES) {
      throw new Error(
        `Recovery session ${stepId}:recovery inputs exceed the ${MAX_AGENT_FLOW_SESSION_TOTAL_INPUT_BYTES}-byte aggregate limit.`
      );
    }
    totalProviderInputBytes += sizes.securedBytes;
    if (totalProviderInputBytes > MAX_AGENT_FLOW_SESSION_TOTAL_INPUT_BYTES) {
      throw new Error(
        `Recovery session ${stepId}:recovery provider inputs exceed the ${MAX_AGENT_FLOW_SESSION_TOTAL_INPUT_BYTES}-byte aggregate limit after sensitive-data handling.`
      );
    }
  }
}

function secureSimulationRecoveryReferencedInputValues(
  state: SimulationState,
  label: string,
  declared: Record<string, AgentFlowYamlValue | undefined>,
  resolved: Record<string, AgentFlowRunStateValue>
): Record<string, AgentFlowRunStateValue> {
  return Object.fromEntries(Object.entries(resolved).map(([name, value]) => [
    name,
    secureSimulationRecoveryReferencedInputValue(state, `${label}.${name}`, declared[name], value)
  ]));
}

function secureSimulationRecoveryReferencedInputValue(
  state: SimulationState,
  label: string,
  declared: AgentFlowYamlValue | undefined,
  resolved: AgentFlowRunStateValue
): AgentFlowRunStateValue {
  if (typeof declared === "string") {
    const reference = /^\{\{\s*inputs\.([A-Za-z_][A-Za-z0-9_-]*)\s*}}$/.exec(declared);
    if (reference !== null && agentFlowInputKeyLooksSensitive(reference[1]!)) {
      return secureAgentFlowSensitiveJsonInputValue(state.workflow, label, resolved).value;
    }
  }
  if (Array.isArray(declared) && Array.isArray(resolved)) {
    return resolved.map((value, index) =>
      secureSimulationRecoveryReferencedInputValue(state, `${label}[${index}]`, declared[index], value)
    );
  }
  if (isRecord(declared) && isRecord(resolved)) {
    return Object.fromEntries(Object.entries(resolved).map(([name, value]) => [
      name,
      secureSimulationRecoveryReferencedInputValue(
        state,
        `${label}.${name}`,
        declared[name],
        simulationRunStateValue(value)
      )
    ]));
  }
  return resolved;
}

function resolveSimulationRecoveryInputValue(
  value: AgentFlowYamlValue | undefined,
  state: SimulationState,
  stepId: string
): AgentFlowRunStateValue {
  if (typeof value === "string") {
    const expression = /^\{\{\s*([^}]+?)\s*}}$/.exec(value);
    if (expression?.[1] === "step.id") return stepId;
    const input = /^inputs\.([A-Za-z_][A-Za-z0-9_-]*)$/.exec(expression?.[1] ?? "");
    const resolved = input === null ? undefined : state.fixture.inputs?.[input[1]!];
    return resolved === undefined ? value : simulationRunStateValue(resolved);
  }
  if (Array.isArray(value)) {
    return value.map((entry) => resolveSimulationRecoveryInputValue(entry, state, stepId));
  }
  if (isRecord(value)) {
    return Object.fromEntries(Object.entries(value).map(([key, entry]) => [
      key,
      resolveSimulationRecoveryInputValue(entry, state, stepId)
    ]));
  }
  return value ?? null;
}

function simulationRunStateValue(value: AgentFlowYamlValue | undefined): AgentFlowRunStateValue {
  if (Array.isArray(value)) return value.map(simulationRunStateValue);
  if (isRecord(value)) {
    return Object.fromEntries(Object.entries(value).map(([key, entry]) => [
      key,
      simulationRunStateValue(entry)
    ]));
  }
  return value ?? null;
}

function collectSimulationRecoveryArtifactPaths(
  value: AgentFlowRunStateValue,
  state: SimulationState,
  paths: Set<string>,
  sensitivePaths?: Set<string>,
  sensitive = false
): void {
  if (typeof value === "string") {
    const normalized = tryNormalizeArtifactPath(value.trim());
    if (normalized !== undefined && state.artifacts.has(normalized)) {
      paths.add(normalized);
      if (sensitive) sensitivePaths?.add(normalized);
    }
    return;
  }
  if (Array.isArray(value)) {
    value.forEach((entry) => collectSimulationRecoveryArtifactPaths(entry, state, paths, sensitivePaths, sensitive));
    return;
  }
  if (value !== null && typeof value === "object") {
    Object.entries(value).forEach(([key, entry]) => collectSimulationRecoveryArtifactPaths(
      entry,
      state,
      paths,
      sensitivePaths,
      sensitive || agentFlowInputKeyLooksSensitive(key)
    ));
  }
}

function collectSimulationReferencedSensitiveArtifactPaths(
  declared: AgentFlowYamlValue | undefined,
  resolved: AgentFlowRunStateValue,
  state: SimulationState,
  sensitivePaths: Set<string>,
  sensitive = false
): void {
  if (typeof declared === "string") {
    const expression = /^\{\{\s*inputs\.([A-Za-z_][A-Za-z0-9_-]*)\s*}}$/.exec(declared);
    const referencedSensitiveInput = expression !== null && agentFlowInputKeyLooksSensitive(expression[1]!);
    if (expression !== null || sensitive) {
      collectSimulationRecoveryArtifactPaths(
        resolved,
        state,
        new Set(),
        sensitivePaths,
        sensitive || referencedSensitiveInput
      );
    }
    return;
  }
  if (Array.isArray(declared) && Array.isArray(resolved)) {
    declared.forEach((entry, index) => collectSimulationReferencedSensitiveArtifactPaths(
      entry,
      resolved[index] ?? null,
      state,
      sensitivePaths,
      sensitive
    ));
    return;
  }
  if (isRecord(declared) && resolved !== null && typeof resolved === "object" && !Array.isArray(resolved)) {
    Object.entries(declared).forEach(([key, entry]) => collectSimulationReferencedSensitiveArtifactPaths(
      entry,
      resolved[key] ?? null,
      state,
      sensitivePaths,
      sensitive || agentFlowInputKeyLooksSensitive(key)
    ));
  }
}

function checkInputs(
  step: AgentFlowWorkflowStep,
  stepId: string,
  state: SimulationState
): AgentFlowSimulationMissingArtifact[] {
  const values: string[] = [];
  if (Array.isArray(step.inputs)) values.push(...step.inputs.flatMap((value) => artifactName(value, state)));
  if (isRecord(step.inputs)) {
    values.push(...(nonEmptyString(step.type) === "workflow"
      ? workflowInputArtifactNames(step.inputs, state, stepId)
      : nestedArtifactNames(step.inputs, state)));
  }
  if (Array.isArray(step.artifacts)) values.push(...step.artifacts.flatMap((value) => artifactName(value, state)));
  if (step.type === "artifact_transform") values.push(...transformArtifactName(step.input, state));

  const missing = values
    .filter((artifact) => !state.artifacts.has(artifact))
    .map((artifact): AgentFlowSimulationMissingArtifact => ({ stepId, artifact, kind: "input" }));
  missing.forEach((entry) => addMissingArtifact(state, entry));
  return missing;
}

function hasMissingDeclaredArtifacts(step: AgentFlowWorkflowStep, state: SimulationState): boolean {
  return Array.isArray(step.artifacts) && step.artifacts
    .flatMap((value) => artifactName(value, state))
    .some((artifact) => !state.artifacts.has(artifact));
}

function evidenceBoundOutputCollision(step: AgentFlowWorkflowStep, stepId: string): string | undefined {
  const type = nonEmptyString(step.type);
  if (type !== "approval" && type !== "decision_record") return undefined;
  const output = canonicalArtifactName(nonEmptyString(step.output)
    ?? (type === "approval" ? defaultAgentFlowApprovalOutputPath(stepId) : defaultAgentFlowDecisionRecordPath(stepId)));
  return Array.isArray(step.artifacts)
    ? step.artifacts.flatMap((value) => typeof value === "string" ? [canonicalArtifactName(value)] : [])
      .find((artifact) => artifact === output)
    : undefined;
}

function recordOutputs(
  step: AgentFlowWorkflowStep,
  fixture: AgentFlowSimulationStepFixture,
  stepId: string,
  state: SimulationState
): void {
  const declared = new Set(declaredOutputArtifacts(step));

  let provided: Map<string, AgentFlowYamlValue | undefined>;
  if (Array.isArray(fixture.outputs)) {
    provided = new Map(fixture.outputs.map((artifact) => [canonicalArtifactName(artifact), undefined]));
  } else {
    const canonical = canonicalFixtureArtifacts(fixture.outputs ?? {});
    provided = new Map(canonical.values);
    for (const artifact of canonical.collisions) {
      provided.set(artifact, undefined);
      addUnresolved(state, stepId, `Fixture output keys collide at canonical path ${artifact}.`);
    }
  }
  for (const artifact of declared) {
    if (provided.has(artifact)) {
      const value = provided.get(artifact);
      markArtifactProduced(state, artifact, stepId, value, value !== undefined);
    }
    else addMissingArtifact(state, { stepId, artifact, kind: "output" });
  }
  for (const artifact of provided.keys()) {
    if (!declared.has(artifact)) {
      addUnresolved(state, stepId, `Fixture provides undeclared output artifact ${artifact}.`);
    }
  }
}

function simulateTransformStep(
  step: AgentFlowWorkflowStep,
  stepFixture: AgentFlowSimulationStepFixture,
  stepId: string,
  state: SimulationState
): SequenceControl | undefined {
  const inputPath = transformArtifactName(step.input, state)[0];
  const outputPath = transformArtifactName(step.output, state)[0];
  const transform = nonEmptyString(step.transform);
  if (inputPath === undefined || outputPath === undefined || transform === undefined) {
    return simulatedTransformFailure(step, stepFixture, stepId, state, "Artifact transform paths and transform name must resolve before simulation.");
  }
  if (!state.artifacts.has(inputPath)) {
    const control = simulatedTransformFailure(step, stepFixture, stepId, state, `Fixture does not provide declared transform input ${inputPath}.`);
    if (!(control.kind === "terminal" && control.status === "unresolved")) {
      state.handledMissingArtifacts.add(missingArtifactKey({ stepId, artifact: inputPath, kind: "input" }));
    }
    return control;
  }

  const input = state.artifactValues.get(inputPath);
  if (input === undefined) {
    return simulatedTransformFailure(step, stepFixture, stepId, state, `Fixture artifact ${inputPath} must include a value to simulate transform ${transform}.`);
  }
  try {
    const output = transformAgentFlowFixtureArtifact(
      transform,
      input,
      { inputPath, outputPath },
      state.transforms
    );
    const existing = state.artifactValues.get(outputPath);
    if (state.artifacts.has(outputPath)
        && state.artifactProducers.get(outputPath) !== stepId
        && !isDeepEqualArtifactValue(existing, output)
        && step.overwrite !== true) {
      return simulatedTransformFailure(step, stepFixture, stepId, state, `Artifact ${outputPath} already exists; declare overwrite: true to replace it during simulation.`);
    }
    markArtifactProduced(state, outputPath, stepId, output, true);
    return undefined;
  } catch (error) {
    const message = error instanceof AgentFlowArtifactTransformError
      ? error.message
      : error instanceof Error ? error.message : String(error);
    return simulatedTransformFailure(step, stepFixture, stepId, state, message);
  }
}

function simulatedTransformFailure(
  step: AgentFlowWorkflowStep,
  stepFixture: AgentFlowSimulationStepFixture,
  stepId: string,
  state: SimulationState,
  message: string
): SequenceControl {
  const visit = state.visitedSteps.at(-1);
  if (visit?.id === stepId && visit.outcome === "succeeded") visit.outcome = "failed";
  recordSimulationFailure(state, stepId);
  if (isRecord(step.on_failure)) {
    const control = failureControl(step, stepFixture, stepId, state);
    const hasExplicitTarget = nonEmptyString(step.on_failure.then) !== undefined
      || nonEmptyString(step.on_failure.goto) !== undefined
      || step.on_failure.route_to !== undefined
      || step.on_failure.on_unresolved !== undefined;
    if (control.kind === "terminal" && control.status === "failed" && !hasExplicitTarget) {
      const terminal = state.terminalStates.at(-1);
      if (terminal?.stepId === stepId && terminal.status === "failed") terminal.status = "paused";
      return { kind: "terminal", status: "paused" };
    }
    return control;
  }
  addUnresolved(state, stepId, message);
  return { kind: "terminal", status: "unresolved" };
}

function isDeepEqualArtifactValue(left: AgentFlowYamlValue | undefined, right: AgentFlowYamlValue): boolean {
  return left !== undefined && isDeepStrictEqual(left, right);
}

function conditionTargets(step: AgentFlowWorkflowStep): Set<string> {
  const targets = new Set<string>();
  for (const value of [step.then, step.else]) {
    const target = nonEmptyString(value);
    if (target !== undefined) targets.add(target);
  }
  if (Array.isArray(step.branches)) {
    for (const branch of step.branches) {
      if (!isRecord(branch)) continue;
      const target = nonEmptyString(branch.then);
      if (target !== undefined) targets.add(target);
    }
  }
  return targets;
}

function controlForTarget(target: string, stepId: string, state: SimulationState): SequenceControl {
  if (state.stepLocations.has(target)) {
    return {
      kind: "target",
      target,
      ...(state.reviewCyclePathReviewIds.has(stepId) && state.reviewCyclePathReviewIds.has(target)
        ? { reviewCycleSource: stepId }
        : {})
    };
  }
  if (target === "continue" || target === "ignore") return { kind: "done" };
  if (!TERMINAL_TARGETS.has(target)) return { kind: "target", target };
  const status = statusFromTerminal(target);
  state.terminalStates.push({ stepId, status });
  return { kind: "terminal", status };
}

function statusFromTerminal(status: string): AgentFlowSimulationStatus {
  if (["fail", "failed"].includes(status)) return "failed";
  if (["pause", "paused", "unresolved"].includes(status)) return status === "unresolved" ? "unresolved" : "paused";
  if (["cancel", "cancelled"].includes(status)) return "cancelled";
  return "completed";
}

function artifactName(value: AgentFlowYamlValue | undefined, state: SimulationState): string[] {
  const name = nonEmptyString(value);
  if (name === undefined) return [];
  const inputReference = /^\{\{\s*inputs\.([A-Za-z0-9_-]+)\s*}}$/.exec(name);
  if (inputReference !== null) {
    const resolved = state.fixture.inputs?.[inputReference[1]];
    return typeof resolved === "string" ? artifactName(resolved, state) : [];
  }
  if (name.includes("{{")) return [];
  return [canonicalArtifactName(name)];
}

function transformArtifactName(value: AgentFlowYamlValue | undefined, state: SimulationState): string[] {
  return artifactName(value, state).flatMap((artifact) => tryNormalizeArtifactPath(artifact) ?? []);
}

function canonicalFixtureArtifacts(artifacts: Record<string, AgentFlowYamlValue>): {
  values: Map<string, AgentFlowYamlValue>;
  collisions: Set<string>;
} {
  const values = new Map<string, AgentFlowYamlValue>();
  const collisions = new Set<string>();
  for (const [artifact, value] of Object.entries(artifacts)) {
    const canonical = canonicalArtifactName(artifact);
    if (values.has(canonical) || collisions.has(canonical)) {
      values.delete(canonical);
      collisions.add(canonical);
    } else {
      values.set(canonical, value);
    }
  }
  return { values, collisions };
}

function exactFixtureArtifacts(artifacts: Record<string, AgentFlowYamlValue>): {
  values: Map<string, AgentFlowYamlValue>;
  collisions: Set<string>;
} {
  return { values: new Map(Object.entries(artifacts)), collisions: new Set() };
}

function exactFixtureArtifactNames(artifacts: string[]): {
  values: Map<string, AgentFlowYamlValue>;
  collisions: Set<string>;
} {
  const values = new Map<string, AgentFlowYamlValue>();
  const collisions = new Set<string>();
  for (const artifact of artifacts) {
    if (values.has(artifact)) collisions.add(artifact);
    else values.set(artifact, null);
  }
  return { values, collisions };
}

function canonicalFixtureArtifactNames(artifacts: string[]): {
  values: Map<string, AgentFlowYamlValue>;
  collisions: Set<string>;
} {
  const values = new Map<string, AgentFlowYamlValue>();
  const collisions = new Set<string>();
  for (const artifact of artifacts) {
    const canonical = canonicalArtifactName(artifact);
    if (values.has(canonical) || collisions.has(canonical)) {
      values.delete(canonical);
      collisions.add(canonical);
    } else {
      values.set(canonical, null);
    }
  }
  return { values, collisions };
}

function canonicalArtifactName(artifact: string): string {
  return tryNormalizeArtifactPath(artifact) ?? artifact;
}

function tryNormalizeArtifactPath(artifact: string): string | undefined {
  try {
    return normalizeAgentFlowArtifactPath(artifact);
  } catch {
    return undefined;
  }
}

function nestedArtifactNames(value: AgentFlowYamlValue | undefined, state: SimulationState): string[] {
  if (value === undefined) return [];
  if (Array.isArray(value)) return value.flatMap((entry) => nestedArtifactNames(entry, state));
  if (isRecord(value)) return Object.values(value).flatMap((entry) => nestedArtifactNames(entry, state));
  return artifactName(value, state);
}

function workflowInputArtifactNames(
  value: AgentFlowYamlValue | undefined,
  state: SimulationState,
  stepId: string
): string[] {
  if (typeof value === "string") {
    const reference = /^\{\{\s*artifacts\.([A-Za-z0-9_.-]+)\s*}}$/.exec(value);
    if (reference === null) return [];
    const segments = reference[1]!.split(".");
    const published = [...state.artifacts]
      .map((artifact) => ({ artifact, alias: agentFlowConditionArtifactAlias(artifact) }))
      .filter(({ alias }) => alias.length <= segments.length
        && alias.every((segment, index) => segment === segments[index]))
      .sort((left, right) => right.alias.length - left.alias.length);
    if (published[0] === undefined) return [segments.join("/")];
    const best = published.filter(({ alias }) => alias.length === published[0]!.alias.length);
    if (best.length > 1) {
      addUnresolved(
        state,
        stepId,
        `Workflow input artifact reference ${value} matches multiple published artifacts: ${best.map(({ artifact }) => artifact).sort().join(", ")}.`
      );
      return [];
    }
    if (state.artifactValues.has(published[0].artifact)
        && !workflowInputArtifactValueResolves(
          state.artifactValues.get(published[0].artifact)!,
          segments.slice(published[0].alias.length)
        )) {
      addUnresolved(
        state,
        stepId,
        `Workflow step input expression ${value} does not resolve a published artifact value.`
      );
      return [];
    }
    return [published[0].artifact];
  }
  if (Array.isArray(value)) return value.flatMap((entry) => workflowInputArtifactNames(entry, state, stepId));
  if (isRecord(value)) return Object.values(value).flatMap((entry) => workflowInputArtifactNames(entry, state, stepId));
  return [];
}

function workflowInputArtifactValueResolves(value: AgentFlowYamlValue, segments: string[]): boolean {
  if (segments.length === 0) return true;
  let resolved: AgentFlowYamlValue | undefined = value;
  if (typeof resolved === "string") {
    try {
      resolved = JSON.parse(resolved) as AgentFlowYamlValue;
    } catch {
      return false;
    }
  }
  for (const segment of segments) {
    if (Array.isArray(resolved)) {
      const index = /^(?:0|[1-9][0-9]*)$/.test(segment) ? Number(segment) : -1;
      resolved = index >= 0 && index < resolved.length ? resolved[index] : undefined;
    } else {
      resolved = isRecord(resolved) && Object.hasOwn(resolved, segment) ? resolved[segment] : undefined;
    }
    if (resolved === undefined) return false;
  }
  return true;
}

function checkTargetBudget(control: Extract<SequenceControl, { kind: "target" }>, state: SimulationState): SequenceControl {
  const entersDisagreement = state.reviewCycleStepIds.has(control.target)
    && state.maxReviewCycles !== undefined
    && (state.visits.get(control.target) ?? 0) >= state.maxReviewCycles;
  const attemptLimit = state.stepAttemptLimits.get(control.target);
  // Check external dispatch limits at step entry, once the approval is known.
  if (!entersDisagreement && !state.deliveries.has(control.target)
      && attemptLimit !== undefined && (state.visits.get(control.target) ?? 0) + 1 > attemptLimit) {
    const status = simulationRecoveryLimitStatus(state);
    state.terminalStates.push({ stepId: control.target, status });
    return { kind: "terminal", status };
  }
  const staysWithinBoundedReviewCycle = state.maxReviewCycles !== undefined
    && control.reviewCycleSource !== undefined
    && advancesSimulatedReviewCycle(control.reviewCycleSource, control.target, state);
  if (staysWithinBoundedReviewCycle) {
    return { ...control, budgetChecked: true };
  }
  if (control.budgetChecked || (state.routingVisits.get(control.target) ?? 0) === 0) {
    return { ...control, budgetChecked: true };
  }

  if (state.maxRecoveryCycles === undefined) {
    const status = simulationRecoveryLimitStatus(state);
    state.terminalStates.push({ stepId: control.target, status });
    return { kind: "terminal", status };
  }

  const cycles = (state.recoveryCycles.get(control.target) ?? 0) + 1;
  state.recoveryCycles.set(control.target, cycles);
  if (cycles <= state.maxRecoveryCycles) return { ...control, budgetChecked: true };

  const status = simulationRecoveryLimitStatus(state);
  state.terminalStates.push({ stepId: control.target, status });
  return { kind: "terminal", status };
}

function advancesSimulatedReviewCycle(stepId: string, target: string, state: SimulationState): boolean {
  const sourceReviewIds = state.reviewCyclePathReviewIds.get(stepId);
  const targetReviewIds = state.reviewCyclePathReviewIds.get(target);
  if (sourceReviewIds === undefined || targetReviewIds === undefined) return false;
  return [...sourceReviewIds].some((reviewId) => targetReviewIds.has(reviewId)
    && (target === reviewId
      || (state.routingVisits.get(target) ?? 0) < (state.routingVisits.get(reviewId) ?? 0)));
}

function simulationRecoveryLimitStatus(state: SimulationState): "failed" | "paused" {
  return state.workflowStyle === "recovery_pipeline"
    && isRecord(state.workflow.policies) && state.workflow.policies.recovery_limits === "fail"
    ? "failed"
    : "paused";
}

function recordSimulationFailure(state: SimulationState, stepId: string): void {
  state.failureAttempts.set(stepId, Math.max(state.failureAttempts.get(stepId) ?? 0, state.visits.get(stepId) ?? 1));
}

function assertSimulationArtifactValueAvailable(
  state: SimulationState,
  scope: "inputs" | "artifacts",
  segments: string[]
): void {
  if (scope !== "artifacts") return;
  const published = [...state.artifacts]
    .map((artifact) => ({ artifact, alias: agentFlowConditionArtifactAlias(artifact) }))
    .filter(({ alias }) => {
      return segments.slice(0, alias.length).join(".") === alias.join(".");
    })
    .sort((left, right) => right.alias.length - left.alias.length);
  const selectedAliasLength = published[0]?.alias.length;
  const selected = published.filter(({ alias }) => alias.length === selectedAliasLength);
  if (selected.some(({ artifact }) => !state.artifactValues.has(artifact))) {
    throw new AgentFlowConditionError(
      `Condition artifact reference artifacts.${segments.join(".")} matches a published artifact without an evaluable fixture value.`
    );
  }
}

function workflowStepAttemptLimits(workflow: AgentFlowWorkflow): Map<string, number> {
  const limits = isRecord(workflow.limits) ? workflow.limits : undefined;
  const configured = isRecord(limits?.max_step_attempts) ? limits.max_step_attempts : undefined;
  return new Map(Object.entries(configured ?? {}).flatMap(([stepId, value]) =>
    typeof value === "number" && Number.isFinite(value) && value > 0 ? [[stepId, value] as const] : []
  ));
}

function workflowRecoveryLimit(workflow: AgentFlowWorkflow): number | undefined {
  const limits = isRecord(workflow.limits) ? workflow.limits : undefined;
  return workflow.style !== "pipeline" && typeof limits?.max_recovery_cycles === "number"
    && Number.isSafeInteger(limits.max_recovery_cycles) && limits.max_recovery_cycles > 0
    ? limits.max_recovery_cycles
    : undefined;
}

function workflowReviewLimit(workflow: AgentFlowWorkflow): number | undefined {
  const collaboration = isRecord(workflow.collaboration) ? workflow.collaboration : undefined;
  return workflow.style === "collaborative" && typeof collaboration?.max_review_cycles === "number"
    && Number.isSafeInteger(collaboration.max_review_cycles) && collaboration.max_review_cycles > 0
    ? collaboration.max_review_cycles
    : undefined;
}

function addMissingArtifact(state: SimulationState, entry: AgentFlowSimulationMissingArtifact): void {
  if (!state.missingArtifacts.some((candidate) => candidate.stepId === entry.stepId && candidate.artifact === entry.artifact && candidate.kind === entry.kind)) {
    state.missingArtifacts.push(entry);
  }
}

function markArtifactProduced(
  state: SimulationState,
  artifact: string,
  stepId: string,
  value: AgentFlowYamlValue | undefined,
  hasValue: boolean
): void {
  const existed = state.artifacts.has(artifact);
  const previousIdentity = existed ? simulatedArtifactIdentity(state, artifact) : undefined;
  state.artifacts.add(artifact);
  if (hasValue) state.artifactValues.set(artifact, value!);
  else state.artifactValues.delete(artifact);
  state.producedArtifacts.set(artifact, (state.producedArtifacts.get(artifact) ?? 0) + 1);
  state.artifactProducers.set(artifact, stepId);
  if (!existed || previousIdentity !== simulatedArtifactIdentity(state, artifact))
    invalidateSimulationApprovals(state, artifact);
}

function invalidateSimulationApprovals(state: SimulationState, changedArtifact: string): void {
  const pending = [changedArtifact];
  const visited = new Set<string>();
  while (pending.length > 0) {
    const artifact = pending.shift()!;
    if (visited.has(artifact)) continue;
    visited.add(artifact);
    for (const [approvalId, status] of state.approvalStatuses) {
      if (!simulationApprovalWatchedPaths(state, approvalId).includes(artifact)) continue;
      state.approvalInvalidations.set(approvalId, (state.approvalInvalidations.get(approvalId) ?? 0) + 1);
      const output = simulationApprovalOutputPath(state, approvalId);
      if (status === "approved") {
        state.approvalStatuses.set(approvalId, "stale");
        state.artifacts.delete(output);
        state.artifactValues.delete(output);
      }
      pending.push(output);
    }
  }
}

function simulationApprovalOutputPath(state: SimulationState, approvalId: string): string {
  const location = state.stepLocations.get(approvalId);
  return location === undefined
    ? defaultAgentFlowApprovalOutputPath(approvalId)
    : canonicalArtifactName(nonEmptyString(location.steps[location.index]?.output)
      ?? defaultAgentFlowApprovalOutputPath(approvalId));
}

function simulationApprovalWatchedPaths(state: SimulationState, approvalId: string): string[] {
  return [...simulationApprovalDependencies(state, approvalId), simulationApprovalOutputPath(state, approvalId)];
}

function simulationApprovalDependencies(state: SimulationState, approvalId: string): string[] {
  const location = state.stepLocations.get(approvalId);
  const step = location?.steps[location.index];
  const evidence = state.approvalEvidence.get(approvalId) ?? (Array.isArray(step?.artifacts)
    ? step.artifacts.flatMap((value) => nonEmptyString(value) ?? []).map(canonicalArtifactName)
    : []);
  const declaration = isRecord(state.workflow.approvals?.[approvalId])
    ? state.workflow.approvals[approvalId]
    : undefined;
  const configured = isRecord(declaration) && Array.isArray(declaration.invalidated_by)
    ? declaration.invalidated_by.flatMap((value) => nonEmptyString(value) ?? []).map(canonicalArtifactName)
    : [];
  return [...new Set([...evidence, ...configured])];
}

function staleSimulationApprovalIds(state: SimulationState): string[] {
  return [...state.approvalStatuses]
    .filter(([, status]) => status === "stale")
    .map(([approvalId]) => approvalId)
    .sort();
}

function simulationStepCanMerge(step: AgentFlowWorkflowStep, state: SimulationState): boolean {
  const type = nonEmptyString(step.type);
  const actor = type === "session_request"
    ? nonEmptyString(step.session)
    : type === "consult" || type === "challenge" ? nonEmptyString(step.to) : undefined;
  return actor !== undefined && simulationSessionCanMerge(state, actor);
}

function simulationSessionCanMerge(state: SimulationState, sessionId: string): boolean {
  const session = state.workflow.sessions?.[sessionId];
  return isRecord(session) && isRecord(session.authority) && session.authority.can_merge === true;
}

function missingArtifactKey(entry: AgentFlowSimulationMissingArtifact): string {
  return `${entry.stepId}\0${entry.kind}\0${entry.artifact}`;
}

function addUnresolved(state: SimulationState, stepId: string, reason: string): void {
  state.unresolvedBranches.push({ stepId, reason });
}

function takeTransition(state: SimulationState, stepId: string): boolean {
  state.transitions.count += 1;
  if (state.transitions.count <= MAX_SIMULATION_TRANSITIONS) return true;
  addUnresolved(state, stepId, "Simulation exceeded its deterministic transition limit.");
  return false;
}

function pickAt<T>(value: T | T[] | undefined, index: number): T | undefined {
  if (!Array.isArray(value)) return value;
  return value[Math.min(index, value.length - 1)];
}

function nonEmptyString(value: AgentFlowYamlValue | undefined): string | undefined {
  return typeof value === "string" && value.trim().length > 0 ? value.trim() : undefined;
}

function isRecord(value: unknown): value is AgentFlowYamlMapping {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function requiredWorkflowInputs(workflow: AgentFlowWorkflow): string[] {
  return Object.entries(workflow.inputs ?? {})
    .filter(([, definition]) => isRecord(definition) && definition.required === true)
    .map(([name]) => name)
    .sort();
}

function validOutcome(value: AgentFlowYamlValue | undefined): boolean {
  if (value === undefined) return true;
  const valid = (entry: unknown) => entry === "succeeded" || entry === "failed";
  return Array.isArray(value) ? value.length > 0 && value.every(valid) : valid(value);
}

function validOutputs(value: AgentFlowYamlValue | undefined): boolean {
  if (value === undefined) return true;
  return (isRecord(value) && Object.keys(value).every((key) => key.trim().length > 0))
    || (Array.isArray(value) && value.every((entry) => nonEmptyString(entry) !== undefined));
}

function validChoice(value: AgentFlowYamlValue | undefined): boolean {
  if (value === undefined) return true;
  return Array.isArray(value)
    ? value.length > 0 && value.every((entry) => nonEmptyString(entry) !== undefined)
    : nonEmptyString(value) !== undefined;
}

function validDisagreement(value: AgentFlowYamlValue | undefined): boolean {
  if (value === undefined) return true;
  const valid = (entry: unknown) => entry === "approved" || entry === "changes_requested"
    || entry === "unresolved" || entry === "failed";
  return Array.isArray(value) ? value.length > 0 && value.every(valid) : valid(value);
}

function collectSimulationStepIdCounts(
  steps: AgentFlowWorkflowStep[],
  counts = new Map<string, number>()
): Map<string, number> {
  for (const step of steps) {
    const id = nonEmptyString(step.id);
    if (id !== undefined) counts.set(id, (counts.get(id) ?? 0) + 1);

    for (const field of ["body", "steps"] as const) {
      const nested = step[field];
      if (Array.isArray(nested)) {
        collectSimulationStepIdCounts(nested.filter(isRecord) as AgentFlowWorkflowStep[], counts);
      }
    }

    if (nonEmptyString(step.type) === "parallel" && Array.isArray(step.branches)) {
      collectSimulationStepIdCounts(step.branches.filter(isRecord) as AgentFlowWorkflowStep[], counts);
    }
  }
  return counts;
}

function collectSimulationStepLocations(
  steps: AgentFlowWorkflowStep[],
  locations = new Map<string, SimulationStepLocation>()
): Map<string, SimulationStepLocation> {
  steps.forEach((step, index) => {
    const id = nonEmptyString(step.id);
    if (id !== undefined && nonEmptyString(step.type) !== undefined) {
      locations.set(id, { steps, index });
    }

    for (const field of ["body", "steps"] as const) {
      const nested = step[field];
      if (Array.isArray(nested)) {
        collectSimulationStepLocations(
          nested.filter(isRecord) as AgentFlowWorkflowStep[],
          locations
        );
      }
    }

    if (nonEmptyString(step.type) === "parallel" && Array.isArray(step.branches)) {
      const branches = step.branches.filter(isRecord) as AgentFlowWorkflowStep[];
      collectSimulationStepLocations(branches, locations);
    }
  });

  return locations;
}
