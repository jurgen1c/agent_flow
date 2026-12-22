import { findWorkflowStep } from "./step_traversal";
import { normalizedTarget } from "./success_routing";
import { executionReachability, manualGateOutcomeTarget, reachableFrom } from "./disagreement";
import { approvalAttempt, compareApprovalRecency } from "./approval_state";
import { missingDirectMcp, collectRequiredWorkflowProviders, resolveResumeRuntime, type ResumeOptions } from "./resume_runtime";
import crypto from "node:crypto";
import { isDeepStrictEqual } from "node:util";
import { lintAgentFlowWorkflow, validateAgentFlowWorkflow } from "./validation";
import {
  assertAncestorLoopDeadlines,
  executeAgentFlowCommandPipeline,
  hasInterruptedExecution,
  hasPlainResumeCursor,
  pausedRouteStepId,
  preflightExecutionBindings,
  reachableProviderBindingWorkflows,
  resumeAgentFlowCommandPipeline,
  validateAgentFlowPipelineWaitingState
} from "./command_execution";
import {
  createAgentFlowArtifactTransformRegistry,
  type AgentFlowArtifactTransformRegistry
} from "./artifact_transform";
import {
  createAgentFlowMcpCallRegistry,
  type AgentFlowMcpCallRegistry
} from "./mcp_call";
import {
  createAgentFlowNotificationRegistry,
  type AgentFlowNotificationRegistry
} from "./notifications";
import {
  createAgentFlowSessionProviderRegistry,
  type AgentFlowSessionProviderRegistry
} from "./session_request";
import {
  createAgentFlowWorkflowRegistryFromSnapshot,
  createAgentFlowWorkflowRegistry,
  type AgentFlowWorkflowRegistry
} from "./recovery";
import { transitionAgentFlowLifecycleRun } from "./lifecycle";
import {
  AgentFlowRunStateError,
  type AgentFlowApprovalRecord,
  type AgentFlowRunRecord,
  type AgentFlowRunStateStore,
  type AgentFlowRunStateValue
} from "./run_state";
import type { AgentFlowWorkflow } from "./workflow";

export const AGENT_FLOW_RUN_ACTIONS = [
  "approve", "reject", "provide_input", "resume", "pause", "cancel", "choose", "refresh_approval"
] as const;
export const MAX_AGENT_FLOW_RUN_ACTION_ANSWER_DEPTH = 50;

export type AgentFlowRunAction = typeof AGENT_FLOW_RUN_ACTIONS[number];

export interface AgentFlowRunActionRuntime {
  config?: Pick<ResumeOptions, "env" | "homeDir" | "configPath">;
  transforms?: AgentFlowArtifactTransformRegistry;
  sessionProviders?: AgentFlowSessionProviderRegistry;
  mcpCalls?: AgentFlowMcpCallRegistry;
  notifications?: AgentFlowNotificationRegistry;
  workflows?: AgentFlowWorkflowRegistry;
}

export interface AgentFlowRunActionWarning {
  code: string;
  message: string;
  severity: "warning" | "danger";
}

export interface AgentFlowRunActionAvailability {
  action: AgentFlowRunAction;
  label: string;
  enabled: boolean;
  reason: string | null;
  confirmation: string | null;
  outcome?: string;
}

export interface AgentFlowRunActionWaitingState {
  kind: "approval" | "manual_gate" | "input_request" | "disagreement" | "provider_session" | "workflow";
  stepId: string;
  prompt: string;
  validOutcomes: string[];
  saveAs: string | null;
  approvalId: string | null;
  routes?: Record<string, string>;
  requireChangeReason?: boolean;
  evidence?: Array<{ path: string; checksum: string }>;
  sessionId?: string;
  childRunId?: string;
  childStatus?: "paused" | "completed" | "failed" | "cancelled" | "running" | "pending";
  nestedKind?: Exclude<AgentFlowRunActionWaitingState["kind"], "workflow">;
}

export interface AgentFlowRunActionSnapshot {
  runId: string;
  status: AgentFlowRunRecord["status"];
  updatedAt: string;
  guard: string;
  waiting: AgentFlowRunActionWaitingState | null;
  staleApprovals: Array<{ id: string; stepId: string | null; detected: boolean }>;
  warnings: AgentFlowRunActionWarning[];
  actions: AgentFlowRunActionAvailability[];
}

export interface ExecuteAgentFlowRunActionInput {
  action: AgentFlowRunAction;
  guard: string;
  answer?: AgentFlowRunStateValue;
  outcome?: string;
  reason?: string;
}

export interface AgentFlowRunActionResult {
  action: AgentFlowRunAction;
  changed: boolean;
  status: AgentFlowRunRecord["status"];
  completedSteps: string[];
  message: string | null;
  snapshot: AgentFlowRunActionSnapshot;
}

export class AgentFlowRunActionError extends Error {
  constructor(
    message: string,
    readonly code: string,
    readonly status: number
  ) {
    super(message);
    this.name = "AgentFlowRunActionError";
  }
}

export function buildAgentFlowRunActionSnapshot(
  store: AgentFlowRunStateStore,
  runId: string
): AgentFlowRunActionSnapshot {
  const run = store.getRun(runId);
  if (run === null) {
    throw new AgentFlowRunStateError(`Agent Flow run ${runId} was not found.`, "AGENT_FLOW_RUN_NOT_FOUND");
  }
  let waitingResult = parseWaitingState(run.context.waiting);
  let waitingRun = run;
  if (waitingResult.error === null && run.context.waiting !== undefined) {
    try {
      validateAgentFlowPipelineWaitingState(run.context.waiting);
    } catch (error) {
      waitingResult = {
        waiting: null,
        error: `The persisted waiting state is incomplete or malformed, so interaction actions are disabled: ${error instanceof Error ? error.message : String(error)}`
      };
    }
  }
  if (waitingResult.error === null && waitingResult.waiting?.kind === "workflow") {
    const nested = resolveNestedActionWaitingState(store, waitingResult.waiting);
    waitingResult = { waiting: nested.waiting, error: nested.error };
    waitingRun = nested.run ?? run;
  }
  const approvals = store.listApprovals(waitingRun.id);
  let guardedLineage: Array<{
    run: AgentFlowRunRecord;
    approvals: AgentFlowApprovalRecord[];
  }> = [{
    run,
    approvals: run.id === waitingRun.id ? approvals : store.listApprovals(run.id)
  }];
  const warnings: AgentFlowRunActionWarning[] = [];
  let staleApprovals: AgentFlowRunActionSnapshot["staleApprovals"] = [];
  let staleInWaitingRun: AgentFlowRunActionSnapshot["staleApprovals"] = [];
  let approvalEvidenceValid = true;
  try {
    const guardedRuns = nestedActionApprovalLineage(store, run, waitingRun);
    const guardedRunIds = new Set(guardedRuns.map((entry) => entry.id));
    if (waitingResult.waiting?.kind === "workflow" && waitingResult.waiting.childStatus === "completed") {
      const completedWaitingDescendants = completedPromotedDescendants(store, waitingRun, guardedRunIds);
      completedWaitingDescendants.forEach((entry) => guardedRunIds.add(entry.id));
      guardedRuns.push(...completedWaitingDescendants);
    }
    guardedRuns.push(...completedPromotedDescendants(
      store,
      run,
      guardedRunIds
    ));
    guardedLineage = guardedRuns.map((lineageRun) => ({
      run: lineageRun,
      approvals: lineageRun.id === waitingRun.id ? approvals : store.listApprovals(lineageRun.id)
    }));
    staleApprovals = guardedLineage.flatMap(({ run: lineageRun, approvals: lineageApprovals }) => {
      const local = lineageRun.id === waitingRun.id;
      const stale = detectStaleApprovals(store, lineageRun.id, lineageApprovals,
        local ? waitingResult.waiting?.approvalId ?? undefined : undefined);
      if (local) staleInWaitingRun = stale;
      return stale;
    });
  } catch (error) {
    approvalEvidenceValid = false;
    warnings.push({
      code: "action.approval.evidence_invalid",
      message: `Persisted approval evidence cannot be inspected safely, so run actions are disabled: ${error instanceof Error ? error.message : String(error)}`,
      severity: "danger"
    });
  }
  const workflow = persistedWorkflow(run);
  let workflowValid = false;

  if (workflow === null) {
    warnings.push({
      code: "action.workflow.invalid",
      message: "The persisted workflow is missing or malformed, so run actions are disabled.",
      severity: "danger"
    });
  } else {
    try {
      const validation = validateAgentFlowWorkflow(workflow);
      workflowValid = validation.valid;
      if (!validation.valid) {
        warnings.push({
          code: "action.workflow.invalid",
          message: "The persisted workflow no longer passes validation, so run actions are disabled.",
          severity: "danger"
        });
      } else {
        for (const warning of lintAgentFlowWorkflow(workflow).warnings) {
          warnings.push({
            code: warning.code,
            message: `${warning.path}: ${warning.message}`,
            severity: "warning"
          });
        }
      }
    } catch (error) {
      warnings.push({
        code: "action.workflow.invalid",
        message: `The persisted workflow cannot be interpreted safely: ${error instanceof Error ? error.message : String(error)}`,
        severity: "danger"
      });
    }
  }

  if (waitingResult.error !== null) {
    warnings.push({
      code: "action.waiting.invalid",
      message: waitingResult.error,
      severity: "danger"
    });
  }
  if (staleApprovals.length > 0) {
    warnings.push({
      code: "action.approval.stale",
      message: `Stale approval${staleApprovals.length === 1 ? "" : "s"} ${staleApprovals.map((approval) => approval.id).join(", ")} must be rerun before relying on a decision.`,
      severity: "danger"
    });
  }

  const waiting = waitingResult.waiting;
  let disagreementEvidence: Array<{
    path: string;
    expectedChecksum: string;
    currentChecksum: string | null;
    status: string;
  }> = [];
  let disagreementEvidenceValid = true;
  if (effectiveWaitingKind(waiting) === "disagreement") {
    try {
      const persistedWaiting = waitingRun.context.waiting as Record<string, AgentFlowRunStateValue>;
      disagreementEvidence = validatedApprovalEvidence(persistedWaiting.evidence, true).map((entry) => {
        const metadata = store.getArtifactMetadataForInspection(waitingRun.id, entry.path);
        if (metadata === null) {
          return { ...entry, expectedChecksum: entry.checksum, currentChecksum: null, status: "missing" };
        }
        const inspected = store.inspectArtifactRecordForActionGuard(metadata);
        return {
          path: entry.path,
          expectedChecksum: entry.checksum,
          currentChecksum: inspected.checksum,
          status: inspected.status
        };
      });
      const staleEvidence = disagreementEvidence.some((entry) =>
        !["available", "overwritten"].includes(entry.status)
          || entry.currentChecksum !== entry.expectedChecksum
      );
      if (staleEvidence) {
        disagreementEvidenceValid = false;
        warnings.push({
          code: "action.disagreement.evidence_stale",
          message: "Disagreement evidence changed or is unavailable. Refresh the run and rerun the review before deciding.",
          severity: "danger"
        });
      }
    } catch (error) {
      disagreementEvidenceValid = false;
      warnings.push({
        code: "action.disagreement.evidence_invalid",
        message: `Persisted disagreement evidence cannot be inspected safely, so run actions are disabled: ${error instanceof Error ? error.message : String(error)}`,
        severity: "danger"
      });
    }
  }
  const activeApproval = waiting?.approvalId === null || waiting?.approvalId === undefined
    ? null
    : approvals.find((approval) => approval.id === waiting.approvalId) ?? null;
  const interactionKind = effectiveWaitingKind(waiting);
  if (waiting && (interactionKind === "approval" || interactionKind === "manual_gate")) {
    const definition = persistedWorkflow(waitingRun);
    const step = definition && Array.isArray(definition.steps) && findWorkflowStep(definition.steps, waiting.stepId);
    if (step && workflowValid) {
      if (step.require_change_reason === true) waiting.requireChangeReason = true;
      const next = normalizedTarget(step.then) ?? normalizedTarget(step.goto) ?? "next step";
      waiting.routes = Object.fromEntries(waiting.validOutcomes.map((choice) => {
        const target = choice === "pause" || choice === "paused" ? choice : manualGateOutcomeTarget(step, choice) ?? next;
        return [choice, target];
      }));
    }
  }
  if (waiting && (interactionKind === "approval" || interactionKind === "disagreement")
      && approvalEvidenceValid && disagreementEvidenceValid) {
    const raw = waitingRun.context.waiting as Record<string, AgentFlowRunStateValue>;
    if (Array.isArray(raw.evidence)) waiting.evidence = validatedApprovalEvidence(raw.evidence, false);
  }
  if (interactionKind === "approval" && activeApproval !== null) {
    try {
      const persistedWaiting = waitingRun.context.waiting as Record<string, AgentFlowRunStateValue>;
      const waitingEvidence = validatedApprovalEvidence(persistedWaiting.evidence, true);
      const approvalEvidence = validatedApprovalEvidence(activeApproval.context.evidence, true);
      if (!isDeepStrictEqual(approvalEvidence, waitingEvidence)) {
        throw new Error("the active approval evidence does not match the persisted waiting state");
      }
    } catch (error) {
      approvalEvidenceValid = false;
      if (!warnings.some((warning) => warning.code === "action.approval.evidence_invalid")) {
        warnings.push({
          code: "action.approval.evidence_invalid",
          message: `Persisted approval evidence cannot be inspected safely, so run actions are disabled: ${error instanceof Error ? error.message : String(error)}`,
          severity: "danger"
        });
      }
    }
  }
  const activeApprovalBlockReason = waiting?.approvalId === null || waiting?.approvalId === undefined
    ? null
    : activeApproval === null
      ? "The active approval record is missing. Refresh or recover the run before deciding."
      : activeApproval.status !== "requested"
        ? `The active approval was already finalized as ${activeApproval.status}. Refresh the run before deciding.`
        : null;
  if (activeApprovalBlockReason !== null) {
    warnings.push({
      code: "action.approval.finalized",
      message: activeApprovalBlockReason,
      severity: "danger"
    });
  }
  const staleRequest = interactionKind === "approval" && activeApproval !== null
    && ["requested", "stale"].includes(activeApproval.status)
    && staleApprovals.some((item) => item.id === activeApproval.id)
    && detectStaleApprovals(store, activeApproval.runId, [activeApproval], activeApproval.id).length > 0;
  const refreshPaths = staleRequest && approvalEvidenceValid && waiting?.evidence
    ? new Set([...waiting.evidence.map(entry => entry.path), ...store.approvalInvalidationPaths(waitingRun.id, waiting.stepId)
      .filter(path => store.getArtifactMetadataForInspection(waitingRun.id, path) !== null)])
    : undefined;
  const refreshable = refreshPaths !== undefined && [...refreshPaths].every(path => {
    const metadata = store.getArtifactMetadataForInspection(waitingRun.id, path);
    return metadata && ["available", "overwritten"].includes(store.inspectArtifactRecordForActionGuard(metadata).status);
  });
  if (staleRequest && !refreshable) warnings.push({
    code: "action.approval.evidence_unavailable", severity: "danger",
    message: "Restore the registered evidence or provide a verified replacement before requesting fresh approval."
  });
  // Renewing one decision does not retire the others. Keep their warnings
  // and all completion, promotion and privileged operation checks in force.
  const localInvalidations = approvalEvidenceValid && staleApprovals.length > 0
    && staleApprovals.length === staleInWaitingRun.length && staleInWaitingRun.every(item => !item.detected);
  const renewing = localInvalidations && interactionKind === "approval" && activeApproval?.status === "requested"
    && renewingSharedEvidence(store, approvals, activeApproval, staleInWaitingRun);
  // Pauses and intermediate interactions may separate a rewrite from its
  // replacement gate. Advancing never clears the invalidations.
  let canReachRenewal = false;
  if (localInvalidations && workflowValid && run.status === "paused"
      && (waiting === null || waiting.childStatus === "paused" || interactionKind === "input_request"
          || interactionKind === "manual_gate" || interactionKind === "disagreement")) {
    const cursor = waitingRun.currentStepId ?? pausedRouteStepId(waitingRun);
    const definition = persistedWorkflow(waitingRun);
    if (cursor && Array.isArray(definition?.steps)) {
      const reachable = reachableFrom(cursor, executionReachability(definition.steps).graph);
      canReachRenewal = staleInWaitingRun.every(item => item.stepId !== null && reachable.has(item.stepId));
    }
  }
  const actions = actionAvailability(
    run,
    waitingRun,
    waiting,
    workflowValid && approvalEvidenceValid && disagreementEvidenceValid && waitingResult.error === null,
    staleApprovals.length > 0,
    activeApprovalBlockReason,
    refreshable,
    renewing,
    canReachRenewal
  );
  if (run.parentRunId && run.status === "paused") {
    try {
      assertAncestorLoopDeadlines(store, run);
    } catch (error) {
      const reason = error instanceof Error ? error.message : "Cannot verify the enclosing loop deadline.";
      warnings.push({ code: "action.loop.deadline", message: reason, severity: "danger" });
      for (const action of actions) {
        if (action.action !== "cancel") Object.assign(action, { enabled: false, reason });
      }
    }
  }
  // Recovery instructions must remain visible even when the inspector
  // omits disabled controls or serves a read-only action snapshot.
  if (run.status === "paused" && (interactionKind === "provider_session" || interactionKind === undefined)) {
    const resume = actions.find(action => action.action === "resume");
    if (!resume?.enabled && resume?.reason && !warnings.some(warning => warning.message === resume.reason)) {
      warnings.push({ code: "action.resume.unavailable", message: resume.reason, severity: "warning" });
    }
  }
  const guardPayload = {
    repository: store.repoRoot,
    lineage: guardedLineage,
    // Choosing pause may leave both the gate and its timestamp unchanged.
    gateSequence: interactionKind === "manual_gate" ? store.lastEventSequence(waitingRun.id) : undefined,
    waiting,
    disagreementEvidence,
    staleApprovals,
    warnings,
    actions
  };

  return {
    runId: run.id,
    status: run.status,
    updatedAt: run.updatedAt,
    guard: crypto.createHash("sha256").update(JSON.stringify(guardPayload)).digest("base64url"),
    waiting,
    staleApprovals,
    warnings,
    actions
  };
}

export function resolveActionProviders(
  store: AgentFlowRunStateStore,
  run: AgentFlowRunRecord,
  runtime: AgentFlowRunActionRuntime
): AgentFlowSessionProviderRegistry {
  try {
    return restoreActionProviders(store, run, runtime);
  } catch (error) {
    if (error instanceof AgentFlowRunStateError || error instanceof AgentFlowRunActionError) throw error;
    throw new AgentFlowRunActionError(
      error instanceof Error ? error.message : "Cannot restore providers.", "AGENT_FLOW_ACTION_RUNTIME", 409
    );
  }
}

function restoreActionProviders(
  store: AgentFlowRunStateStore,
  run: AgentFlowRunRecord,
  runtime: AgentFlowRunActionRuntime
): AgentFlowSessionProviderRegistry {
  const workflow = persistedWorkflow(run);
  if (!workflow) throw new AgentFlowRunActionError("Missing workflow.", "AGENT_FLOW_ACTION_RUNTIME", 409);
  const registry = runtime.workflows ?? persistedWorkflowRegistry(run, workflow);
  const workflows = reachableProviderBindingWorkflows(workflow, registry);
  const missing = missingDirectMcp(workflows, runtime.mcpCalls);
  if (missing) throw new AgentFlowRunActionError(
    `Missing adapter for direct MCP step ${String(missing.step.id)} in workflow ${missing.workflow.name}.`,
    "AGENT_FLOW_ACTION_RUNTIME", 409
  );
  const required = new Set(workflows.flatMap(candidate => collectRequiredWorkflowProviders(candidate)));
  let providers = runtime.sessionProviders;
  if (!providers && !required.size && !runtime.config && run.context.livePin === undefined && run.context.providerBindings === undefined)
    providers = createAgentFlowSessionProviderRegistry();
  if (!providers) {
    const resolved = resolveResumeRuntime(run, { cwd: store.repoRoot, ...runtime.config }, store, runtime.mcpCalls);
    if ("exitCode" in resolved) {
      throw new AgentFlowRunActionError(resolved.stderr ?? "Cannot restore providers.", "AGENT_FLOW_ACTION_RUNTIME", 409);
    }
    providers = resolved.providers;
  }
  for (const provider of required) {
    if (!providers.get(provider)) {
      throw new AgentFlowRunActionError(`Missing provider ${provider}.`, "AGENT_FLOW_ACTION_RUNTIME", 409);
    }
  }
  preflightExecutionBindings(run, workflow, providers, registry);
  return providers;
}

export async function executeAgentFlowRunAction(
  store: AgentFlowRunStateStore,
  runId: string,
  input: ExecuteAgentFlowRunActionInput,
  runtime: AgentFlowRunActionRuntime = {}
): Promise<AgentFlowRunActionResult> {
  assertRunAction(input.action);
  if (!/^[A-Za-z0-9_-]{43}$/.test(input.guard)) {
    throw new AgentFlowRunActionError(
      "Run action guard must come from the latest action snapshot.",
      "AGENT_FLOW_ACTION_GUARD_INVALID",
      400
    );
  }
  if (input.action === "provide_input" && !("answer" in input)) {
    throw new AgentFlowRunActionError(
      "Providing input requires an answer value.",
      "AGENT_FLOW_ACTION_ANSWER_REQUIRED",
      400
    );
  }
  if (input.action === "provide_input" && !isValidActionAnswer(input.answer)) {
    throw new AgentFlowRunActionError(
      `Input answers must contain only finite JSON values nested no more than ${MAX_AGENT_FLOW_RUN_ACTION_ANSWER_DEPTH} levels.`,
      "AGENT_FLOW_ACTION_BODY_INVALID",
      400
    );
  }
  if ((input.action === "choose") !== (input.outcome !== undefined)
      || (input.outcome !== undefined && (typeof input.outcome !== "string" || !input.outcome.trim()))
      || (input.reason !== undefined && (typeof input.reason !== "string" || input.reason.length > 4096
        || !["approve", "reject", "choose"].includes(input.action)))) {
    throw new AgentFlowRunActionError("Invalid choice or decision reason.", "AGENT_FLOW_ACTION_BODY_INVALID", 400);
  }
  const assertCurrent = (): AgentFlowRunActionSnapshot => {
    const snapshot = buildAgentFlowRunActionSnapshot(store, runId);
    if (!safeEqual(snapshot.guard, input.guard)) {
      throw new AgentFlowRunActionError(
        "Run state or approval evidence changed after this action was loaded. Refresh the run and review the latest warnings before trying again.",
        "AGENT_FLOW_ACTION_STALE",
        409
      );
    }
    const availability = snapshot.actions.find((candidate) =>
      candidate.action === input.action && candidate.outcome === input.outcome);
    if (!availability?.enabled) {
      throw new AgentFlowRunActionError(
        availability?.reason ?? `Action ${input.action} is not available for this run.`,
        "AGENT_FLOW_ACTION_NOT_ALLOWED",
        409
      );
    }
    return snapshot;
  };
  const initialSnapshot = assertCurrent();
  if (input.action === "reject" && initialSnapshot.waiting?.requireChangeReason && !input.reason?.trim()) {
    throw new AgentFlowRunActionError("Give a reason for rejecting this gate.", "AGENT_FLOW_ACTION_REASON_REQUIRED", 400);
  }
  const run = store.getRun(runId)!;
  const workflow = persistedWorkflow(run);
  if (workflow === null) {
    throw new AgentFlowRunActionError(
      "The persisted workflow is missing or malformed.",
      "AGENT_FLOW_ACTION_WORKFLOW_INVALID",
      409
    );
  }
  const workflows = runtime.workflows ?? persistedWorkflowRegistry(run, workflow);

  let changed = true;
  let completedSteps: string[] = [];
  let message: string | null = null;
  if (["approve", "reject", "provide_input", "choose", "refresh_approval"].includes(input.action)) {
    const response = input.action === "provide_input"
      ? { answer: input.answer! }
      : {
          outcome: input.action === "refresh_approval" ? "reject"
            : input.action === "reject" && effectiveWaitingKind(initialSnapshot.waiting) === "disagreement"
              ? "request_changes" : input.outcome ?? input.action,
          ...(input.action === "refresh_approval" ? { refreshEvidence: true } : {}),
          reason: input.reason,
          decidedBy: "local-ui"
        };
    const execution = await resumeAgentFlowCommandPipeline(
      store,
      runId,
      workflow,
      response,
      runtime.transforms ?? createAgentFlowArtifactTransformRegistry(),
      resolveActionProviders(store, run, runtime),
      runtime.mcpCalls ?? createAgentFlowMcpCallRegistry(),
      runtime.notifications ?? createAgentFlowNotificationRegistry(),
      workflows,
      assertCurrent
    );
    completedSteps = execution.completedSteps;
    message = execution.message ?? null;
  } else if (input.action === "resume") {
    const nestedTerminal = initialSnapshot.waiting?.kind === "workflow"
      && initialSnapshot.waiting.childStatus !== undefined;
    const execution = nestedTerminal
      ? await resumeAgentFlowCommandPipeline(
          store,
          runId,
          workflow,
          { outcome: "continue" },
          runtime.transforms ?? createAgentFlowArtifactTransformRegistry(),
          resolveActionProviders(store, run, runtime),
          runtime.mcpCalls ?? createAgentFlowMcpCallRegistry(),
          runtime.notifications ?? createAgentFlowNotificationRegistry(),
          workflows,
          assertCurrent
        )
      : await executeAgentFlowCommandPipeline(
          store,
          runId,
          workflow,
          runtime.transforms ?? createAgentFlowArtifactTransformRegistry(),
          resolveActionProviders(store, run, runtime),
          runtime.mcpCalls ?? createAgentFlowMcpCallRegistry(),
          runtime.notifications ?? createAgentFlowNotificationRegistry(),
          workflows,
          undefined,
          () => {
            store.withRunStateTransaction(runId, () => {
              assertCurrent();
              store.transitionRunWithEvent(runId, {
                status: "pending",
                allowedFrom: ["paused"],
                event: { type: "run.resume", payload: { status: "pending" } }
              });
            });
          }
        );
    completedSteps = execution.completedSteps;
    message = execution.message ?? null;
  } else {
    const result = transitionAgentFlowLifecycleRun(
      store,
      runId,
      input.action as "pause" | "cancel",
      runtime.notifications ?? createAgentFlowNotificationRegistry(),
      assertCurrent
    );
    changed = result.changed;
  }
  const current = store.getRun(runId)!;
  return {
    action: input.action,
    changed,
    status: current.status,
    completedSteps,
    message,
    snapshot: buildAgentFlowRunActionSnapshot(store, runId)
  };
}

function isValidActionAnswer(
  value: unknown,
  ancestors = new Set<object>(),
  depth = 0
): value is AgentFlowRunStateValue {
  if (depth > MAX_AGENT_FLOW_RUN_ACTION_ANSWER_DEPTH) return false;
  if (value === null || typeof value === "string" || typeof value === "boolean") return true;
  if (typeof value === "number") return Number.isFinite(value);
  if (typeof value !== "object" || ancestors.has(value)) return false;
  ancestors.add(value);
  let valid: boolean;
  if (Array.isArray(value)) {
    valid = Object.keys(value).every((key) => /^(0|[1-9]\d*)$/.test(key))
      && Object.keys(value).length === value.length
      && value.every((entry) => isValidActionAnswer(entry, ancestors, depth + 1));
  } else {
    const prototype = Object.getPrototypeOf(value);
    valid = (prototype === Object.prototype || prototype === null)
      && Object.values(value).every((entry) => isValidActionAnswer(entry, ancestors, depth + 1));
  }
  ancestors.delete(value);
  return valid;
}

function detectStaleApprovals(
  store: AgentFlowRunStateStore,
  runId: string,
  approvals: AgentFlowApprovalRecord[],
  activeApprovalId?: string
): AgentFlowRunActionSnapshot["staleApprovals"] {
  const stale = new Map<string, { id: string; stepId: string | null; detected: boolean }>();
  for (const approval of relevantApprovals(approvals, activeApprovalId)) {
    if (approval.status === "stale") {
      stale.set(approval.id, { id: approval.id, stepId: approval.stepId, detected: false });
      continue;
    }
    if (approval.status !== "requested" && approval.status !== "approved") continue;
    const evidence = approval.context.evidence === undefined
      ? []
      : validatedApprovalEvidence(approval.context.evidence, false);
    const paths = new Map<string, string | null>();
    for (const entry of evidence) {
      paths.set(entry.path, entry.checksum);
    }
    if (approval.stepId !== null) {
      // A watched artifact may be produced after the gate; only registered ones can go stale.
      for (const path of store.approvalInvalidationPaths(runId, approval.stepId)) {
        if (!paths.has(path) && store.getArtifactMetadataForInspection(runId, path) !== null) paths.set(path, null);
      }
    }
    if (approval.status === "approved" && typeof approval.context.output === "string") {
      paths.set(approval.context.output, null);
    }
    const changed = [...paths].some(([path, expectedChecksum]) => {
      const metadata = store.getArtifactMetadataForInspection(runId, path);
      if (metadata === null) return true;
      const inspected = store.inspectArtifactRecordForActionGuard(metadata);
      return !["available", "overwritten"].includes(inspected.status)
        || (expectedChecksum !== null && inspected.checksum !== expectedChecksum);
    });
    if (changed) stale.set(approval.id, { id: approval.id, stepId: approval.stepId, detected: true });
  }
  return [...stale.values()].sort((left, right) => left.id.localeCompare(right.id));
}

function nestedActionApprovalLineage(
  store: AgentFlowRunStateStore,
  rootRun: AgentFlowRunRecord,
  waitingRun: AgentFlowRunRecord
): AgentFlowRunRecord[] {
  const lineage: AgentFlowRunRecord[] = [];
  const visited = new Set<string>();
  let current: AgentFlowRunRecord | null = waitingRun;
  while (current !== null && !visited.has(current.id)) {
    visited.add(current.id);
    lineage.push(current);
    if (current.id === rootRun.id) return lineage.reverse();
    current = current.parentRunId === null ? null : store.getRun(current.parentRunId);
  }
  throw new AgentFlowRunStateError(
    `Nested action run ${waitingRun.id} is not in run ${rootRun.id}'s parent lineage.`,
    "AGENT_FLOW_RUN_LINEAGE_INVALID"
  );
}

function completedPromotedDescendants(
  store: AgentFlowRunStateStore,
  rootRun: AgentFlowRunRecord,
  visited: Set<string>
): AgentFlowRunRecord[] {
  const descendants: AgentFlowRunRecord[] = [];
  const pending = [rootRun];
  while (pending.length > 0) {
    const parent = pending.pop()!;
    for (const childRunId of store.latestPromotedChildren(parent.id)) {
      if (visited.has(childRunId)) continue;
      const child = store.getRun(childRunId);
      if (child?.parentRunId !== parent.id || child.status !== "completed") continue;
      visited.add(child.id);
      descendants.push(child);
      pending.push(child);
    }
  }
  return descendants;
}

function relevantApprovals(
  approvals: AgentFlowApprovalRecord[],
  activeApprovalId?: string
): AgentFlowApprovalRecord[] {
  const relevant = new Map<string, AgentFlowApprovalRecord>();
  const latestDecisionByStep = new Map<string, AgentFlowApprovalRecord>();
  for (const approval of approvals) {
    if (approval.stepId === null) {
      relevant.set(approval.id, approval);
      continue;
    }
    if (approval.status === "requested" || approval.status === "cancelled") continue;
    const previous = latestDecisionByStep.get(approval.stepId);
    if (previous === undefined || compareApprovalRecency(approval, previous) > 0) {
      latestDecisionByStep.set(approval.stepId, approval);
    }
  }
  const active = activeApprovalId === undefined
    ? undefined
    : approvals.find((approval) => approval.id === activeApprovalId);
  for (const approval of latestDecisionByStep.values()) {
    // Only a newer request for this exact step may replace its own stale decision.
    // Keep the stale row durable until the replacement has actually been decided.
    if (active?.status === "requested" && (approval.status === "stale" || approval.status === "approved")
        && active.stepId === approval.stepId && approvalAttempt(active.id) > approvalAttempt(approval.id)) continue;
    relevant.set(approval.id, approval);
  }
  if (active !== undefined) relevant.set(active.id, active);
  return [...relevant.values()];
}

function validatedApprovalEvidence(
  value: AgentFlowRunStateValue | undefined,
  required: boolean
): Array<{ path: string; checksum: string }> {
  if (!Array.isArray(value) || (required && value.length === 0)) {
    throw new Error(required
      ? "the active approval evidence must be a non-empty array"
      : "approval evidence must be an array");
  }
  return value.map((entry) => {
    if (entry === null || typeof entry !== "object" || Array.isArray(entry)) {
      throw new Error("approval evidence entries must be objects");
    }
    const record = entry as Record<string, AgentFlowRunStateValue>;
    if (typeof record.path !== "string" || typeof record.checksum !== "string"
        || !/^sha256:[a-f0-9]{64}$/.test(record.checksum)) {
      throw new Error("approval evidence entries require a path and SHA-256 checksum");
    }
    return { path: record.path, checksum: record.checksum };
  });
}

function renewingSharedEvidence(
  store: AgentFlowRunStateStore,
  approvals: AgentFlowApprovalRecord[],
  current: AgentFlowApprovalRecord,
  stale: AgentFlowRunActionSnapshot["staleApprovals"]
): boolean {
  const replacing = approvals.some(previous => previous.stepId === current.stepId && previous.status === "stale"
    && approvalAttempt(previous.id) < approvalAttempt(current.id));
  if (!replacing) return false;
  const dependencies = (approval: AgentFlowApprovalRecord) => {
    const evidence = approval.context.evidence;
    const paths = Array.isArray(evidence) ? evidence.flatMap(entry =>
      entry && typeof entry === "object" && !Array.isArray(entry) && typeof entry.path === "string" ? [entry.path] : []) : [];
    if (approval.stepId) paths.push(...store.approvalInvalidationPaths(approval.runId, approval.stepId));
    return paths;
  };
  // Invalidation propagates from an artifact through each decision file
  // to gates that read or watch it. Traverse the same paths for renewal,
  // retaining only the latest decision per step and visiting each once.
  const byPath = new Map<string, AgentFlowApprovalRecord[]>();
  const approvedInputs = new Map<string, string[]>();
  const pending = dependencies(current);
  if (typeof current.context.output === "string") pending.push(current.context.output);
  for (const decision of relevantApprovals(approvals, current.id)) {
    if (!decision.stepId || decision.stepId === current.stepId ||
        (decision.status !== "stale" && decision.status !== "approved")) continue;
    const inputs = dependencies(decision);
    if (decision.status === "approved" && typeof decision.context.output === "string") {
      // Another gate may share the underlying evidence of a decision
      // already renewed earlier in this sequence.
      approvedInputs.set(decision.context.output, inputs);
    }
    for (const path of inputs) {
      const readers = byPath.get(path) ?? [];
      readers.push(decision);
      byPath.set(path, readers);
    }
  }
  const connected = new Set<string>();
  while (pending.length) {
    const path = pending.pop()!;
    const inputs = approvedInputs.get(path);
    if (inputs) {
      approvedInputs.delete(path);
      pending.push(...inputs);
    }
    for (const decision of byPath.get(path) ?? []) {
      if (connected.has(decision.id)) continue;
      connected.add(decision.id);
      if (typeof decision.context.output === "string") pending.push(decision.context.output);
    }
    byPath.delete(path);
  }
  return stale.every(item => !item.detected && connected.has(item.id));
}

function actionAvailability(
  run: AgentFlowRunRecord,
  waitingRun: AgentFlowRunRecord,
  waiting: AgentFlowRunActionWaitingState | null,
  actionStateValid: boolean,
  hasStaleApprovals: boolean,
  activeApprovalBlockReason: string | null,
  refreshable: boolean,
  renewing: boolean,
  canReachRenewal: boolean
): AgentFlowRunActionAvailability[] {
  const unavailable = actionStateValid ? null : "The persisted workflow, waiting state, and approval evidence must be valid before actions can run.";
  const outcomeReason = hasStaleApprovals
    ? "Relied-on approval evidence is stale. Refresh the run and rerun the affected approval before continuing."
    : waiting === null
      ? "This run is not waiting for a gate decision."
      : null;
  const interactionKind = effectiveWaitingKind(waiting);
  const canRespond = actionStateValid && (!hasStaleApprovals || renewing || canReachRenewal);
  const canApprove = canRespond && activeApprovalBlockReason === null
    && waiting !== null
    && (interactionKind === "approval" || interactionKind === "manual_gate" || interactionKind === "disagreement")
    && waiting.validOutcomes.includes("approve");
  const canReject = canRespond && activeApprovalBlockReason === null
    && waiting !== null
    && (interactionKind === "approval" || interactionKind === "manual_gate" || interactionKind === "disagreement")
    && waiting.validOutcomes.includes(interactionKind === "disagreement" ? "request_changes" : "reject");
  const canInput = canRespond && interactionKind === "input_request";
  const pausedChildBlocked = waiting?.kind === "workflow" && waiting.childStatus === "paused"
    && !hasPlainResumeCursor(waitingRun);
  const canContinueWorkflow = waiting?.kind === "workflow" && waiting.childStatus !== undefined && !pausedChildBlocked;
  const staleApprovalBlocksResume = hasStaleApprovals && !canReachRenewal
    && (!canContinueWorkflow || (waiting.childStatus !== "failed" && waiting.childStatus !== "cancelled"));
  const hasCursor = hasPlainResumeCursor(run);
  const canResume = (hasCursor || canContinueWorkflow) && actionStateValid && !staleApprovalBlocksResume && run.status === "paused"
    && (waiting === null || canContinueWorkflow);
  const canPause = actionStateValid && ["pending", "running", "waiting"].includes(run.status);
  const canCancel = actionStateValid && ["pending", "running", "waiting", "paused"].includes(run.status);
  const rejectTarget = waiting?.routes?.reject;
  const definition = persistedWorkflow(waitingRun);
  const destination = rejectTarget && Array.isArray(definition?.steps) && findWorkflowStep(definition.steps, rejectTarget);
  const requestChanges = waiting?.requireChangeReason && destination && normalizedTarget(destination.type) !== "result";
  const rejectConfirmation = destination
    ? `Reject this gate and route to step "${rejectTarget}"?`
    : rejectTarget === "cancel" ? "Reject this gate and cancel the run?"
    : rejectTarget === "fail" ? "Reject this gate and fail the run?"
    : rejectTarget === "complete" || rejectTarget === "completed" ? "Reject this gate and complete the run?"
    : rejectTarget === "pause" ? "Reject this gate and pause the run?"
    : rejectTarget === "continue" || rejectTarget === "ignore" ? "Reject this gate and continue to the next step?"
    : "Reject this gate and continue along its configured rejection path?";
  return [
    action("approve", "Approve", canApprove, unavailable ?? activeApprovalBlockReason ?? outcomeReason ?? "Approve is not a valid outcome for this gate.", "Confirm approval after reviewing the warnings and evidence shown above."),
    action("reject", requestChanges ? "Request changes" : "Reject", canReject,
      unavailable ?? activeApprovalBlockReason ?? outcomeReason ?? "Reject is not a valid outcome for this gate.", rejectConfirmation),
    ...(refreshable ? [action("refresh_approval", "Request fresh review", actionStateValid,
      unavailable ?? "Review cannot be refreshed.", "Discard this stale request and review the latest evidence?")] : []),
    ...(waiting?.validOutcomes ?? []).filter((choice) => choice !== "approve"
      && choice !== (interactionKind === "disagreement" ? "request_changes" : "reject")
      && ["manual_gate", "approval", "disagreement"].includes(interactionKind ?? ""))
      .map((choice) => ({
        ...action("choose", choice === "cancel" ? "Cancel at gate" : "Choose " + choice, canRespond && !activeApprovalBlockReason,
          unavailable ?? activeApprovalBlockReason ?? outcomeReason ?? "Decision unavailable.",
          "Submit the declared outcome " + choice + " for this step?"),
        outcome: choice
      })),
    action("provide_input", "Provide input", canInput, unavailable ?? outcomeReason ?? "This run is not waiting for input.", null),
    action("resume", canContinueWorkflow
      ? waiting?.childStatus === "paused" ? "Resume child"
        : waiting.childStatus === "running" || waiting.childStatus === "pending" ? "Recover child" : "Settle child"
      : "Resume", canResume, unavailable ?? (staleApprovalBlocksResume ? outcomeReason! : waiting === null
      ? run.status === "paused" ? "The paused run has no unambiguous continuation." : "Only a paused run can resume."
      : pausedChildBlocked ? "The paused child has no unambiguous continuation."
      : canContinueWorkflow
        ? "The linked child workflow cannot be continued."
      : interactionKind === "provider_session"
        ? `Reset the unavailable provider session with agent-flow resume ${run.id} --reset-session ${waiting.sessionId}.`
        : "Respond to the waiting interaction instead of using plain resume."), null),
    action("pause", "Pause", canPause, unavailable ?? "Only a pending, running, or waiting run can pause.", null),
    action("cancel", "Cancel run", canCancel, unavailable ?? "This run is already terminal.", "Cancel this run? This stops further workflow execution."),
  ];
}

function action(
  actionName: AgentFlowRunAction,
  label: string,
  enabled: boolean,
  disabledReason: string,
  confirmation: string | null
): AgentFlowRunActionAvailability {
  return { action: actionName, label, enabled, reason: enabled ? null : disabledReason, confirmation };
}

function parseWaitingState(value: AgentFlowRunStateValue | undefined): {
  waiting: AgentFlowRunActionWaitingState | null;
  error: string | null;
} {
  if (value === undefined) return { waiting: null, error: null };
  if (value === null || typeof value !== "object" || Array.isArray(value)) {
    return { waiting: null, error: "The persisted waiting state is malformed, so interaction actions are disabled." };
  }
  const kind = value.kind;
  const stepId = value.stepId;
  const prompt = value.prompt;
  const validOutcomes = value.validOutcomes;
  if (!["approval", "manual_gate", "input_request", "disagreement", "provider_session", "workflow"].includes(String(kind))
      || typeof stepId !== "string" || stepId.length === 0
      || typeof prompt !== "string" || prompt.length === 0
      || !Array.isArray(validOutcomes) || validOutcomes.some((outcome) => typeof outcome !== "string")
      || (kind === "provider_session" && (typeof value.sessionId !== "string" || value.sessionId.length === 0))
      || (kind === "workflow" && (typeof value.childRunId !== "string" || value.childRunId.length === 0))) {
    return { waiting: null, error: "The persisted waiting state is malformed, so interaction actions are disabled." };
  }
  return {
    waiting: {
      kind: kind as AgentFlowRunActionWaitingState["kind"],
      stepId,
      prompt,
      validOutcomes: validOutcomes as string[],
      saveAs: typeof value.saveAs === "string" ? value.saveAs : null,
      approvalId: typeof value.approvalId === "string" ? value.approvalId : null,
      ...(kind === "provider_session" ? { sessionId: value.sessionId as string } : {}),
      ...(kind === "workflow" ? { childRunId: value.childRunId as string } : {})
    },
    error: null
  };
}

function resolveNestedActionWaitingState(
  store: AgentFlowRunStateStore,
  parentWaiting: AgentFlowRunActionWaitingState
): {
  waiting: AgentFlowRunActionWaitingState | null;
  error: string | null;
  run: AgentFlowRunRecord | null;
} {
  const visited = new Set<string>();
  let waiting = parentWaiting;
  let run: AgentFlowRunRecord | null = null;
  while (waiting.kind === "workflow") {
    const childRunId = waiting.childRunId!;
    if (visited.has(childRunId)) {
      return { waiting: null, error: "The nested workflow waiting lineage is recursive.", run };
    }
    visited.add(childRunId);
    run = store.getRun(childRunId);
    if (run === null) {
      return { waiting: null, error: "The nested child workflow is missing.", run };
    }
    if (["completed", "failed", "cancelled"].includes(run.status)) {
      return {
        waiting: {
          ...waiting,
          childRunId: run.id,
          childStatus: run.status as "completed" | "failed" | "cancelled"
        },
        error: null,
        run
      };
    }
    // The parent can stay paused while a nested decision is executing.
    // Resume must still acquire the child's lease before reclaiming it.
    if ((run.status === "running" || run.status === "pending") && hasInterruptedExecution(run)) {
      return { waiting: { ...waiting, childRunId: run.id, childStatus: run.status }, error: null, run };
    }
    if (run.status !== "paused") {
      return { waiting: null, error: "The nested child workflow is no longer paused.", run };
    }
    const parsed = parseWaitingState(run.context.waiting);
    if (parsed.error !== null) {
      return { waiting: null, error: parsed.error, run };
    }
    if (parsed.waiting === null) {
      return {
        waiting: { ...waiting, childRunId: run.id, childStatus: "paused" },
        error: null,
        run
      };
    }
    try {
      validateAgentFlowPipelineWaitingState(run.context.waiting!);
    } catch (error) {
      return {
        waiting: null,
        error: `The nested child waiting state is incomplete or malformed: ${error instanceof Error ? error.message : String(error)}`,
        run
      };
    }
    waiting = parsed.waiting;
  }
  return {
    waiting: {
      ...waiting,
      kind: "workflow",
      nestedKind: waiting.kind,
      childRunId: run?.id
    },
    error: null,
    run
  };
}

function effectiveWaitingKind(
  waiting: AgentFlowRunActionWaitingState | null
): Exclude<AgentFlowRunActionWaitingState["kind"], "workflow"> | undefined {
  return waiting?.kind === "workflow" ? waiting.nestedKind : waiting?.kind;
}

function persistedWorkflow(run: AgentFlowRunRecord): AgentFlowWorkflow | null {
  const workflow = run.context.workflow;
  return workflow !== null && typeof workflow === "object" && !Array.isArray(workflow)
    ? workflow as unknown as AgentFlowWorkflow
    : null;
}

function persistedWorkflowRegistry(
  run: AgentFlowRunRecord,
  workflow: AgentFlowWorkflow
): AgentFlowWorkflowRegistry {
  return run.context.workflowRegistry === undefined
    ? createAgentFlowWorkflowRegistry().register(workflow.name, workflow)
    : createAgentFlowWorkflowRegistryFromSnapshot(run.context.workflowRegistry);
}

function assertRunAction(value: string): asserts value is AgentFlowRunAction {
  if (!(AGENT_FLOW_RUN_ACTIONS as readonly string[]).includes(value)) {
    throw new AgentFlowRunActionError(
      `Unknown Agent Flow run action ${JSON.stringify(value)}.`,
      "AGENT_FLOW_ACTION_INVALID",
      400
    );
  }
}

function safeEqual(left: string, right: string): boolean {
  const leftBytes = Buffer.from(left);
  const rightBytes = Buffer.from(right);
  return leftBytes.length === rightBytes.length && crypto.timingSafeEqual(leftBytes, rightBytes);
}
