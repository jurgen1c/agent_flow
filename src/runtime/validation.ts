import { nestedExecutionFields } from "./step_traversal";
import path from "node:path";
import type {
  AgentFlowWorkflow,
  AgentFlowWorkflowStep,
  AgentFlowYamlMapping,
  AgentFlowYamlValue
} from "./workflow";
import { validateAgentFlowPolicyPrimitives } from "./policy";
import {
  agentFlowProviderIdentity,
  isAgentFlowFrontierProvider,
  policyGlobLayersHaveWritablePath,
  type AgentFlowProviderKindResolver
} from "./policy_utils";
import { isNormalizedStaticAgentFlowArtifactPath, normalizeAgentFlowArtifactPath } from "./run_state";
import {
  MAX_AGENT_FLOW_SESSION_CONTEXT_ENTRIES,
  MAX_AGENT_FLOW_SESSION_INPUTS
} from "./session_request";
import {
  agentFlowConditionArtifactAlias,
  agentFlowConditionExpressionError,
  agentFlowConditionReferences
} from "./condition";
import {
  AGENT_FLOW_AMBIGUOUS_SUCCESS_TARGET_CODE,
  agentFlowAmbiguousSuccessTargetMessage,
  agentFlowStepHasAmbiguousSuccessTarget,
  normalizedTarget
} from "./success_routing";
import { validateAgentFlowNotifications } from "./notifications";
import { agentFlowPathLooksSensitive } from "./execution_security";
import { AGENT_FLOW_FINAL_SUMMARY_PATH } from "./retention";
import { MAX_AGENT_FLOW_COLLABORATION_QUESTION_BYTES } from "./collaboration";
import { defaultAgentFlowApprovalOutputPath } from "./approval";
import { defaultAgentFlowDecisionRecordPath } from "./decision_record";
import {
  AgentFlowDisagreementError,
  stepControlRoutes,
  successRoutes,
  executionReachability,
  reachableFrom,
  isReviewBoundary,
  reviewMembers,
  workflowReviewCycleStepIds,
  defaultAgentFlowDisagreementOutputPath,
  parseAgentFlowDisagreementPolicy
} from "./disagreement";

export const MAX_AGENT_FLOW_COMMAND_TIMEOUT_SECONDS = 2_147_483.647;

export interface AgentFlowWorkflowIssue {
  code: string;
  message: string;
  path: string;
  stepId?: string;
}

export interface AgentFlowWorkflowValidationResult {
  valid: boolean;
  errors: AgentFlowWorkflowIssue[];
}

export interface AgentFlowWorkflowLintResult {
  warnings: AgentFlowWorkflowIssue[];
}

interface StepContext {
  step: AgentFlowWorkflowStep;
  path: string;
  id?: string;
  type?: string;
  depth: number;
}

interface WriterScope {
  session: string;
  includeLayers: string[][];
  exclusions: string[];
  path: string;
}

const STEP_TYPES = new Set([
  "approval",
  "artifact_transform",
  "challenge",
  "command",
  "condition",
  "consult",
  "decision_record",
  "external_action",
  "handoff",
  "input_request",
  "loop",
  "manual_gate",
  "mcp_call",
  "parallel",
  "result",
  "review",
  "session_request",
  "workflow"
]);

const TERMINAL_TARGETS = new Set(["cancel", "complete", "completed", "continue", "fail", "ignore", "pause"]);
const TARGET_FIELDS = new Set(["else", "goto", "on_approve", "on_cancel", "on_reject", "return_to", "then"]);
const RECOVERY_ROUTE_STEP_TYPES = new Set(["artifact_transform", "command", "mcp_call", "session_request", "workflow"]);
const SHELL_EXECUTABLES = new Set(["bash", "dash", "ksh", "sh", "zsh"]);
const SHELL_ANALYSIS_BUDGET = 65_536;
const CODEX_REASONING_EFFORTS = new Set(["minimal", "low", "medium", "high", "xhigh"]);
export const AGENT_FLOW_COLLABORATION_AUTHORITY_CAPABILITIES = [
  "can_advise",
  "can_approve",
  "can_block",
  "can_merge",
  "can_modify_files",
  "can_pause",
  "can_request_changes"
] as const;
const COLLABORATION_AUTHORITY_CAPABILITIES = new Set<string>(AGENT_FLOW_COLLABORATION_AUTHORITY_CAPABILITIES);
export const MAX_AGENT_FLOW_COMMAND_RETRIES = 100;
const STEP_REQUIREMENTS: Readonly<Record<string, ReadonlyArray<readonly [string, "string" | "array" | "mapping"]>>> = {
  approval: [["reviewer", "string"], ["artifacts", "array"]],
  artifact_transform: [["input", "string"], ["output", "string"], ["transform", "string"]],
  challenge: [["from", "string"], ["to", "string"], ["question", "string"], ["artifacts", "array"], ["output", "string"]],
  command: [["command", "string"]],
  consult: [["from", "string"], ["to", "string"], ["question", "string"], ["artifacts", "array"], ["output", "string"]],
  decision_record: [["owner", "string"], ["topic", "string"], ["artifacts", "array"]],
  handoff: [["from", "string"], ["to", "string"]],
  input_request: [["question", "string"], ["save_as", "string"]],
  loop: [["body", "array"]],
  manual_gate: [["message", "string"], ["options", "array"]],
  mcp_call: [["server", "string"], ["tool", "string"], ["arguments", "mapping"], ["outputs", "array"]],
  result: [["status", "string"]],
  review: [["reviewer", "string"], ["subject", "string"], ["artifacts", "array"], ["outputs", "array"]],
  session_request: [["session", "string"], ["prompt", "string"], ["outputs", "array"]],
  workflow: [["workflow", "string"], ["inputs", "mapping"], ["outputs", "array"]]
};

export function validateAgentFlowWorkflow(
  workflow: AgentFlowWorkflow,
  providerKind?: AgentFlowProviderKindResolver
): AgentFlowWorkflowValidationResult {
  const errors: AgentFlowWorkflowIssue[] = [];
  const contexts = collectStepContexts(workflow.steps);
  const directBranchContexts = collectDirectParallelBranchContexts(workflow.steps);
  const runtimeContexts = [...contexts, ...directBranchContexts];
  const executableContexts = [
    ...contexts,
    ...directBranchContexts.filter((context) => context.type !== undefined)
  ];
  const ids = new Set(executableContexts.flatMap((context) => context.id === undefined ? [] : [context.id]));

  validateSessionDefinitions(workflow, errors);
  errors.push(...validateAgentFlowPolicyPrimitives(workflow, providerKind));
  validateRecoveryLimits(workflow, runtimeContexts, errors);
  errors.push(...validateAgentFlowNotifications(workflow));
  validateStepShapes(executableContexts, errors);
  validateRecoveryRoutes(workflow, runtimeContexts, errors);
  validateNestedStepShapes(workflow.steps, errors);
  validateDynamicReferences(workflow, errors);
  validateTargetShapes(executableContexts, errors);
  validateTargets(executableContexts, ids, errors);
  validateCommands(workflow, executableContexts, errors);
  validateSessionReferences(workflow, runtimeContexts, errors, providerKind);
  validateCollaborationAuthority(workflow, runtimeContexts, errors);
  validateControlStepShapes(workflow, executableContexts, errors);
  validateConditionExpressions(workflow, executableContexts, errors);
  validateLoopBounds(executableContexts, errors);
  validateControlFlowCycles(workflow, executableContexts, errors);
  validateInputReferences(workflow, runtimeContexts, errors);
  validateArtifactPaths(executableContexts, errors);
  validateReviewArtifactPaths(workflow, executableContexts, errors);
  validateDisagreementArtifactOutputs(workflow, executableContexts, errors);
  validateCollaborationExchangeContracts(executableContexts, errors);
  validateArtifactOutputs(workflow, contexts, errors);
  validateApprovals(executableContexts, errors);
  validateApprovalInvalidation(workflow, executableContexts, errors);
  validateParallelContracts(workflow, executableContexts, errors);
  const jumps = new Set(executableContexts.flatMap(c => directTargets(c.step)));
  const receiptOwners = new Map<string, StepContext[]>();
  for (const context of executableContexts) {
    const { step, type } = context;
    if (type === "loop" || (type === "parallel" && executableReviewGroup(workflow, step))) {
      for (const field of ["output", "outputs"]) {
        if (step[field] !== undefined) addStepIssue(errors, context, `workflow.${type}.outputs`, field,
          "Declare outputs on the steps inside this container.");
      }
    }
    if (type === "handoff") {
      for (const field of ["output", "outputs"]) {
        if (step[field] !== undefined) addStepIssue(errors, context, "workflow.handoff.outputs", field,
          "Handoffs transfer existing evidence and cannot declare outputs.");
      }
      if (!supportedPauseOrFailPolicy(step)) addStepIssue(errors, context, "workflow.handoff.failure.unsupported", "on_failure",
        "Handoffs support only on_failure.then set to pause or fail.");
    }
    if (type === "handoff" && step.from && step.to && (!Array.isArray(step.artifacts) || !step.artifacts.length ||
        !step.artifacts.every(isNormalizedStaticAgentFlowArtifactPath) || !validHandoffSessions(workflow, step)))
      addStepIssue(errors, context, "workflow.handoff.invalid", "artifacts", "Handoffs require distinct, statically named, declared sessions and normalized artifact paths.");
    if (type === "parallel" && executableReviewGroup(workflow,step) &&
        ((step.steps ?? step.branches) as AgentFlowWorkflowStep[]).some(child => jumps.has(String(child.id).trim())))
      addStepIssue(errors, context, "workflow.parallel.branch.route", "steps", "Route to the review group instead of a single member.");
    if (type === "external_action") {
      if (step.on_failure !== undefined)
        addStepIssue(errors, context, "workflow.external.on_failure", "on_failure", "External actions use receipt recovery and cannot declare on_failure.");
      if (step.outputs !== undefined)
        addStepIssue(errors, context, "workflow.external.outputs", "outputs", "Use output for the single action receipt.");
      const consent = step.staging_consent === undefined ? undefined
        : workflow.steps.find(candidate => nonEmptyString(candidate.id) === nonEmptyString(step.staging_consent));
      if (step.staging_consent !== undefined) {
        if (consent?.type !== "approval" || consent.reviewer !== "human" || nonEmptyString(consent.id) === nonEmptyString(step.approval) ||
            nonEmptyString(consent.on_approve) !== nonEmptyString(step.approval) || JSON.stringify(consent.artifacts) !== JSON.stringify(step.artifacts)) {
          addStepIssue(errors, context, "workflow.external.staging_consent", "staging_consent",
            "Staging consent must be a separate human approval for the same evidence leading to the action approval.");
        }
      }
      const gate = workflow.steps.find(candidate => nonEmptyString(candidate.id) === nonEmptyString(step.approval));
      const receipt = nonEmptyString(step.output);
      if (receipt && [gate, consent].some(approval => approval && stepOutputs(approval).includes(receipt))) {
        addStepIssue(errors, context, "workflow.external.receipt_collision", "output",
          "An action receipt cannot replace the decision from its approval or staging consent.");
      } else if (receipt && context.id) {
        const owners = receiptOwners.get(receipt) ?? [];
        owners.push(context);
        receiptOwners.set(receipt, owners);
      }
      if (context.depth !== 0 || gate?.type !== "approval" || gate.reviewer !== "human" || nonEmptyString(gate.on_approve) !== nonEmptyString(step.id) ||
          JSON.stringify(gate.artifacts) !== JSON.stringify(step.artifacts) ||
          (step.output !== undefined && (!isNormalizedStaticAgentFlowArtifactPath(step.output) ||
            (Array.isArray(step.artifacts) && step.artifacts.includes(step.output)))))
        addStepIssue(errors,context,"workflow.external.approval","approval",
          "Each top-level action needs a dedicated human approval on matching evidence and a separate receipt path.");
    }
    if (type === "review" && step.focus !== undefined && nonEmptyString(step.focus) === undefined)
      addStepIssue(errors, context, "workflow.review.focus", "focus", "Review focus must be a non-empty string.");
    if (type === "parallel" && step.max_concurrency !== undefined &&
        (!Number.isSafeInteger(step.max_concurrency) || Number(step.max_concurrency) < 1))
      addStepIssue(errors, context, "workflow.parallel.concurrency", "max_concurrency", "Expected a positive concurrency limit.");
    if (type === "external_action" && (!nonEmptyString(step.integration) || !nonEmptyString(step.approval)
        || !Array.isArray(step.artifacts) || !step.artifacts.length || !step.artifacts.every(isNormalizedStaticAgentFlowArtifactPath)))
      addStepIssue(errors, context, "workflow.external.invalid", "integration", "External actions require an integration, approval and static artifacts.");
  }
  if (receiptOwners.size) validateReceiptOwners(workflow, executableContexts, receiptOwners, errors);
  validateParallelWriters(workflow, executableContexts, errors);
  const reviewContexts = [
    ...contexts,
    ...directBranchContexts.filter((direct) =>
      direct.type !== undefined && !contexts.some((context) => context.path === direct.path)
    )
  ];
  validateCollaborativeReviewBounds(workflow, reviewContexts, errors);

  return { valid: errors.length === 0, errors };
}

function validateRecoveryLimits(
  workflow: AgentFlowWorkflow,
  contexts: StepContext[],
  errors: AgentFlowWorkflowIssue[]
): void {
  const limits = isRecord(workflow.limits) ? workflow.limits : undefined;
  if (limits?.max_duration_seconds !== undefined && limits.max_duration_minutes !== undefined) {
    errors.push({
      code: "workflow.recovery.duration.ambiguous",
      message: "Recovery duration must use either limits.max_duration_seconds or limits.max_duration_minutes, not both.",
      path: "limits"
    });
  }

  const declarations: Array<{ value: AgentFlowYamlValue | undefined; path: string; stepId?: string }> = [
    { value: workflow.short_circuit_if, path: "short_circuit_if" },
    ...contexts.map((context) => ({
      value: context.step.short_circuit_if,
      path: `${context.path}.short_circuit_if`,
      ...(context.id === undefined ? {} : { stepId: context.id })
    }))
  ];
  if (workflow.style !== "recovery_pipeline") {
    for (const declaration of declarations.filter((entry) => entry.value !== undefined)) {
      errors.push({
        code: "workflow.recovery.short_circuit.style",
        message: "Recovery short_circuit_if is only supported by recovery_pipeline workflows.",
        path: declaration.path,
        ...(declaration.stepId === undefined ? {} : { stepId: declaration.stepId })
      });
    }
  }
  for (const declaration of declarations) {
    if (declaration.value === undefined) continue;
    if (!Array.isArray(declaration.value) || declaration.value.length === 0 ||
        declaration.value.some((entry) => typeof entry !== "string" || entry.trim().length === 0)) {
      errors.push({
        code: "workflow.recovery.short_circuit.invalid",
        message: "Recovery short_circuit_if must be a non-empty list of condition expressions.",
        path: declaration.path,
        ...(declaration.stepId === undefined ? {} : { stepId: declaration.stepId })
      });
      continue;
    }
    declaration.value.forEach((entry, index) => {
      const expression = entry as string;
      const expressionError = agentFlowConditionExpressionError(expression);
      if (expressionError !== undefined) {
        errors.push({
          code: "workflow.recovery.short_circuit.expression.unsupported",
          message: expressionError,
          path: `${declaration.path}[${index}]`,
          ...(declaration.stepId === undefined ? {} : { stepId: declaration.stepId })
        });
        return;
      }
      const undeclaredInputs = new Set(agentFlowConditionReferences(expression)
        .filter((reference) => reference.scope === "inputs")
        .map((reference) => reference.segments[0]!)
        .filter((inputName) => !Object.hasOwn(workflow.inputs ?? {}, inputName)));
      for (const inputName of undeclaredInputs) {
        errors.push({
          code: "workflow.input.undeclared",
          message: `Input ${JSON.stringify(inputName)} is referenced but not declared in workflow inputs.`,
          path: `${declaration.path}[${index}]`,
          ...(declaration.stepId === undefined ? {} : { stepId: declaration.stepId })
        });
      }
    });
  }

  if (workflow.style === "recovery_pipeline") {
    const checkedOutputs = new Set<string>();
    for (const context of contexts) {
      for (const { output, outputContext } of stepOutputContexts(context)) {
        const key = `${outputContext.path}\0${output}`;
        if (checkedOutputs.has(key)) continue;
        checkedOutputs.add(key);
        const namespace = agentFlowConditionArtifactAlias(normalizeArtifactPath(output))[0];
        if (namespace !== "budget" && namespace !== "failures") continue;
        addStepIssue(
          errors,
          outputContext,
          "workflow.recovery.short_circuit.namespace.reserved",
          outputField(outputContext.step),
          `Artifact output ${JSON.stringify(output)} uses reserved recovery short-circuit namespace ${namespace}.`
        );
      }
    }
  }
}

function validateConditionExpressions(
  workflow: AgentFlowWorkflow,
  contexts: StepContext[],
  errors: AgentFlowWorkflowIssue[]
): void {
  for (const context of contexts) {
    const loop = context.type === "loop" && context.step.until !== undefined;
    if (context.type !== "condition" && !loop) continue;
    const branches = !loop && Array.isArray(context.step.branches) ? context.step.branches : [];
    const usesBranches = branches.length > 0;
    const expressions: Array<{ value: AgentFlowYamlValue | undefined; path: string }> = usesBranches ? [] : [
      loop ? { value: context.step.until, path: `${context.path}.until` } : { value: context.step.if, path: `${context.path}.if` }
    ];
    if (usesBranches) {
      branches.forEach((branch, index) => {
        if (isRecord(branch)) expressions.push({ value: branch.if, path: `${context.path}.branches[${index}].if` });
      });
    }
    for (const expression of expressions) {
      const value = typeof expression.value === "string" && expression.value.trim().length > 0
        ? expression.value
        : undefined;
      const expressionError = value === undefined ? (loop ? "Loop until requires a condition." : undefined) : agentFlowConditionExpressionError(value);
      if (expressionError !== undefined) {
        errors.push({
          code: loop ? "workflow.loop.until.invalid" : "workflow.condition.expression.unsupported",
          message: expressionError,
          path: expression.path,
          ...(context.id === undefined ? {} : { stepId: context.id })
        });
        continue;
      }
      const references = value === undefined ? [] : agentFlowConditionReferences(value);
      const undeclaredInputs = new Set(references
        .filter((reference) => reference.scope === "inputs")
        .map((reference) => reference.segments[0]!)
        .filter((inputName) => !Object.hasOwn(workflow.inputs ?? {}, inputName)));
      for (const inputName of undeclaredInputs) {
        errors.push({
          code: "workflow.input.undeclared",
          message: `Input "${inputName}" is referenced but not declared in workflow inputs.`,
          path: expression.path,
          ...(context.id === undefined ? {} : { stepId: context.id })
        });
      }
      for (const reference of references) {
        if (reference.scope !== "artifacts") continue;
        const aliases = contexts.flatMap((candidate) => stepOutputContexts(candidate))
          .map(({ output }) => ({ output, alias: agentFlowConditionArtifactAlias(normalizeArtifactPath(output)) }))
          .filter(({ alias }) => reference.segments.slice(0, alias.length).join(".") === alias.join("."));
        const longest = aliases.reduce((length, candidate) => Math.max(length, candidate.alias.length), 0);
        const matches = [...new Set(aliases
          .filter((candidate) => candidate.alias.length === longest)
          .map((candidate) => normalizeArtifactPath(candidate.output)))];
        if (matches.length > 1) {
          errors.push({
            code: "workflow.condition.artifact.ambiguous",
            message: `Condition artifact reference "artifacts.${reference.segments.join(".")}" matches multiple declared outputs: ${matches.join(", ")}.`,
            path: expression.path,
            ...(context.id === undefined ? {} : { stepId: context.id })
          });
        }
      }
    }

    if (loop) continue;
    const targets: Array<{ value: AgentFlowYamlValue | undefined; path: string }> = [
      { value: context.step.then, path: `${context.path}.then` },
      { value: context.step.else, path: `${context.path}.else` }
    ];
    if (Array.isArray(context.step.branches)) {
      context.step.branches.forEach((branch, index) => {
        if (isRecord(branch)) targets.push({ value: branch.then, path: `${context.path}.branches[${index}].then` });
      });
    }
    for (const target of targets) {
      const value = nonEmptyString(target.value);
      if (value === undefined || !isDynamicReference(value)) continue;
      errors.push({
        code: "workflow.condition.target.dynamic",
        message: "Condition routes must use a static step ID or terminal target.",
        path: target.path,
        ...(context.id === undefined ? {} : { stepId: context.id })
      });
    }

    if (context.step.on_failure !== undefined) {
      errors.push({
        code: "workflow.condition.on_failure.unsupported",
        message: "Condition steps do not support on_failure policies in this runtime phase.",
        path: `${context.path}.on_failure`,
        ...(context.id === undefined ? {} : { stepId: context.id })
      });
    }

    if (context.step.goto !== undefined) {
      errors.push({
        code: "workflow.condition.goto.unsupported",
        message: "Condition steps route through branches or if/then/else and do not support goto.",
        path: `${context.path}.goto`,
        ...(context.id === undefined ? {} : { stepId: context.id })
      });
    }

    if (context.step.outputs !== undefined || context.step.output !== undefined) {
      errors.push({
        code: "workflow.condition.outputs.unsupported",
        message: "Condition steps evaluate existing inputs and artifacts and cannot declare outputs.",
        path: `${context.path}.${context.step.outputs !== undefined ? "outputs" : "output"}`,
        ...(context.id === undefined ? {} : { stepId: context.id })
      });
    }
  }
}

export function lintAgentFlowWorkflow(
  workflow: AgentFlowWorkflow,
  providerKind?: AgentFlowProviderKindResolver
): AgentFlowWorkflowLintResult {
  const warnings: AgentFlowWorkflowIssue[] = [];
  const contexts = collectStepContexts(workflow.steps);

  lintFrontierBudgets(workflow, warnings, providerKind);
  lintReviewCycles(workflow, warnings);
  lintCommands(contexts, warnings);
  lintComplexity(contexts, warnings);
  lintArtifactOverwrites(workflow.steps, contexts, warnings);

  return { warnings };
}

export function formatAgentFlowWorkflowIssues(issues: AgentFlowWorkflowIssue[]): string {
  return issues
    .map((issue) => `${issue.code} (${issue.path}): ${issue.message}`)
    .join("\n");
}

function collectStepContexts(steps: AgentFlowWorkflowStep[], basePath = "steps", depth = 0): StepContext[] {
  const contexts: StepContext[] = [];

  steps.forEach((step, index) => {
    collectStepContext(step, `${basePath}[${index}]`, depth, contexts);
  });

  return contexts;
}

function collectStepContext(
  step: AgentFlowWorkflowStep,
  path: string,
  depth: number,
  contexts: StepContext[]
): void {
  contexts.push({
    step,
    path,
    id: nonEmptyString(step.id),
    type: nonEmptyString(step.type),
    depth
  });

  for (const { entries, path: nestedPath } of nestedStepLists(step, path)) {
    entries.forEach((entry, index) => {
        if (isRecord(entry)) {
          collectStepContext(entry as AgentFlowWorkflowStep, `${nestedPath}[${index}]`, depth + 1, contexts);
        }
    });
  }
}

function validateSessionDefinitions(workflow: AgentFlowWorkflow, errors: AgentFlowWorkflowIssue[]): void {
  const collaboration = isRecord(workflow.collaboration) ? workflow.collaboration : undefined;

  if (workflow.collaboration !== undefined && collaboration === undefined) {
    errors.push({
      code: "workflow.collaboration.invalid",
      message: "Collaboration configuration must be a mapping.",
      path: "collaboration"
    });
  }

  if (collaboration?.enabled !== undefined && typeof collaboration.enabled !== "boolean") {
    errors.push({
      code: "workflow.collaboration.enabled.invalid",
      message: "Collaboration enabled must be a boolean.",
      path: "collaboration.enabled"
    });
  }

  if (collaboration?.max_review_cycles !== undefined &&
      !(Number.isSafeInteger(collaboration.max_review_cycles) && Number(collaboration.max_review_cycles) > 0)) {
    errors.push({
      code: "workflow.collaboration.max_review_cycles.invalid",
      message: "Collaboration max_review_cycles must be a positive integer when declared.",
      path: "collaboration.max_review_cycles"
    });
  }

  if (collaboration?.on_disagreement !== undefined) {
    try {
      const policy = parseAgentFlowDisagreementPolicy(collaboration.on_disagreement);
      if (policy.arbiter !== undefined) {
        const arbiter = workflow.sessions?.[policy.arbiter];
        if (!isRecord(arbiter)) {
          errors.push({
            code: "workflow.collaboration.on_disagreement.arbiter.undeclared",
            message: `Collaboration disagreement arbiter session ${JSON.stringify(policy.arbiter)} is not declared.`,
            path: "collaboration.on_disagreement.arbiter"
          });
        } else if (!isRecord(arbiter.authority)
            || arbiter.authority.can_approve !== true
            || arbiter.authority.can_request_changes !== true) {
          errors.push({
            code: "workflow.collaboration.on_disagreement.arbiter.authority.required",
            message: `Collaboration disagreement arbiter session ${JSON.stringify(policy.arbiter)} must explicitly declare can_approve and can_request_changes authority.`,
            path: "collaboration.on_disagreement.arbiter"
          });
        }
      }
    } catch (error) {
      errors.push({
        code: "workflow.collaboration.on_disagreement.invalid",
        message: error instanceof AgentFlowDisagreementError
          ? error.message
          : "Collaboration on_disagreement is invalid.",
        path: "collaboration.on_disagreement"
      });
    }
  }

  if (workflow.style === "collaborative" &&
      (workflow.collaboration === undefined || collaboration !== undefined &&
        (collaboration.enabled === undefined || collaboration.enabled === false))) {
    errors.push({
      code: "workflow.collaboration.enabled.required",
      message: "Collaborative workflows must explicitly declare collaboration.enabled: true.",
      path: "collaboration.enabled"
    });
  }

  for (const [name, value] of Object.entries(workflow.sessions ?? {})) {
    if (!isRecord(value)) {
      errors.push({
        code: "workflow.session.definition.invalid",
        message: `Session "${name}" must be a mapping with executable session configuration.`,
        path: `sessions.${name}`
      });
    } else {
      if (nonEmptyString(value.provider) === undefined) {
        errors.push({
          code: "workflow.session.provider.required",
          message: `Session "${name}" must declare a non-empty provider.`,
          path: `sessions.${name}.provider`
        });
      }

      if (typeof value.provider === "string" && isDynamicReference(value.provider)) {
        errors.push({
          code: "workflow.session.provider.dynamic",
          message: `Session "${name}" must declare a static provider so its adapter can be selected before execution.`,
          path: `sessions.${name}.provider`
        });
      }

      if (typeof value.provider === "string") {
        const provider = value.provider.trim();
        const codexProfile = provider.startsWith("codex:")
          ? provider.slice("codex:".length)
          : undefined;
        if (codexProfile !== undefined
            && (codexProfile.length === 0 || codexProfile !== codexProfile.trim())) {
          errors.push({
            code: "workflow.session.provider.codex_profile.invalid",
            message: `Session "${name}" Codex provider must use codex:<profile> with a non-empty profile and no surrounding profile whitespace.`,
            path: `sessions.${name}.provider`
          });
        }
      }

      validateCodexOptions(value.codex, `sessions.${name}.codex`, errors);

      if (value.resume !== undefined && typeof value.resume !== "boolean") {
        errors.push({
          code: "workflow.session.resume.invalid",
          message: `Session "${name}" resume setting must be a boolean.`,
          path: `sessions.${name}.resume`
        });
      }

      if (workflow.style === "collaborative" && nonEmptyString(value.role) === undefined) {
        errors.push({
          code: "workflow.session.role.required",
          message: `Collaborative session "${name}" must declare a non-empty role.`,
          path: `sessions.${name}.role`
        });
      }

      if (value.owns !== undefined) {
        const owns = stringList(value.owns);
        if (!Array.isArray(value.owns) || owns.length === 0 || owns.length !== value.owns.length ||
            new Set(owns).size !== owns.length) {
          errors.push({
            code: "workflow.session.ownership.invalid",
            message: "Session ownership must be a non-empty list of unique non-empty strings.",
            path: `sessions.${name}.owns`
          });
        }
      }

      if (value.authority !== undefined && !isRecord(value.authority)) {
        errors.push({
          code: "workflow.session.authority.invalid",
          message: "Session authority must be a mapping of capability names to booleans.",
          path: `sessions.${name}.authority`
        });
      } else if (isRecord(value.authority)) {
        for (const [capability, enabled] of Object.entries(value.authority)) {
          if (!COLLABORATION_AUTHORITY_CAPABILITIES.has(capability)) {
            errors.push({
              code: "workflow.session.authority.unsupported",
              message: `Session authority capability "${capability}" is not supported.`,
              path: `sessions.${name}.authority.${capability}`
            });
          } else if (typeof enabled !== "boolean") {
            errors.push({
              code: "workflow.session.authority.invalid",
              message: `Session authority capability "${capability}" must be a boolean.`,
              path: `sessions.${name}.authority.${capability}`
            });
          }
        }
      }

      if (value.file_scope !== undefined && !isRecord(value.file_scope)) {
        errors.push({
          code: "workflow.parallel.file_scope.invalid",
          message: "Session file_scope must be a mapping.",
          path: `sessions.${name}.file_scope`
        });
      } else if (isRecord(value.file_scope) && value.file_scope.include !== undefined) {
        const include = value.file_scope.include;

        if (!Array.isArray(include) || !include.every((entry) => nonEmptyString(entry) !== undefined)) {
          errors.push({
            code: "workflow.parallel.file_scope.invalid",
            message: "Session file_scope.include must be a list of non-empty strings.",
            path: `sessions.${name}.file_scope.include`
          });
        } else {
          validateRepoRelativeScopePatterns(
            include as string[],
            `sessions.${name}.file_scope.include`,
            errors
          );
        }
      }

      if (workflow.style === "collaborative" && value.file_scope !== undefined &&
          (!isRecord(value.authority) || value.authority.can_modify_files !== true)) {
        errors.push({
          code: "workflow.collaboration.authority.can_modify_files.required",
          message: `Session "${name}" must explicitly declare authority.can_modify_files: true when a file scope is declared.`,
          path: `sessions.${name}.authority.can_modify_files`
        });
      }
    }
  }
}

function validateCollaborationAuthority(
  workflow: AgentFlowWorkflow,
  contexts: StepContext[],
  errors: AgentFlowWorkflowIssue[]
): void {
  const collaborationEnabled = workflow.style === "collaborative" &&
    isRecord(workflow.collaboration) && workflow.collaboration.enabled === true;
  if (!collaborationEnabled && !contexts.some((context) => context.type === "review" || context.type === "approval")) return;

  for (const context of contexts) {
    const requirements: Array<{ session?: string; capability: string; field: string; action: string }> = [];
    if (!collaborationEnabled && context.type !== "review" && context.type !== "approval") continue;
    if (context.type === "consult" && context.step.blocking !== undefined &&
        typeof context.step.blocking !== "boolean") {
      addStepIssue(
        errors,
        context,
        "workflow.collaboration.blocking.invalid",
        "blocking",
        "Consult blocking must be a boolean when declared."
      );
      continue;
    }
    if (context.type === "consult" && context.step.blocking === true) {
      requirements.push({
        session: nonEmptyString(context.step.to),
        capability: "can_block",
        field: "blocking",
        action: "for blocking collaboration"
      });
    } else if (context.type === "consult") {
      requirements.push({
        session: nonEmptyString(context.step.to),
        capability: "can_advise",
        field: "to",
        action: "to provide consultation advice"
      });
    }
    if (context.type === "review") {
      requirements.push(
        {
          session: nonEmptyString(context.step.reviewer),
          capability: "can_request_changes",
          field: "reviewer",
          action: "to perform reviews"
        },
        {
          session: nonEmptyString(context.step.reviewer),
          capability: "can_approve",
          field: "reviewer",
          action: "to approve reviews"
        }
      );
    }
    if (context.type === "approval") {
      const reviewer = nonEmptyString(context.step.reviewer);
      if (reviewer !== "human") {
        requirements.push({
          session: reviewer,
          capability: "can_approve",
          field: "reviewer",
          action: "to perform approvals"
        });
      }
    }

    for (const requirement of requirements) {
      if (requirement.session === undefined) continue;
      if (isDynamicReference(requirement.session)) {
        const actorField = context.type === "consult" && requirement.capability === "can_block"
          ? "to"
          : requirement.field;
        addStepIssue(
          errors,
          context,
          "workflow.collaboration.authority.actor.dynamic",
          actorField,
          `${collaborationStepActor(context.type, actorField, requirement.capability)} must be a static declared session so ${requirement.capability} authority can be validated.`
        );
        continue;
      }
      const session = workflow.sessions?.[requirement.session];
      const authority = isRecord(session) && isRecord(session.authority) ? session.authority : undefined;
      const hasEnabledAuthority = authority !== undefined && Object.values(authority).some((enabled) => enabled === true);
      const hasEffectiveAdvisoryAuthority = requirement.capability === "can_advise" && isRecord(session) &&
        (session.authority === undefined || authority?.can_advise === true ||
          authority !== undefined && authority.can_advise !== false && !hasEnabledAuthority);
      if (!isRecord(session) ||
          hasEffectiveAdvisoryAuthority ||
          authority?.[requirement.capability] === true) {
        continue;
      }
      addStepIssue(
        errors,
        context,
        `workflow.collaboration.authority.${requirement.capability}.required`,
        requirement.field,
        `Session "${requirement.session}" must explicitly declare authority.${requirement.capability}: true ${requirement.action}.`
      );
    }
  }
}

function collaborationStepActor(type: string | undefined, field: string, capability: string): string {
  if (type === "approval" && field === "reviewer") return "Approval reviewer";
  if (type === "review" && field === "reviewer") return "Review step reviewer";
  if (capability === "can_advise") return "Consultation target";
  return "Blocking consultation target";
}

function validateStepShapes(contexts: StepContext[], errors: AgentFlowWorkflowIssue[]): void {
  const seenIds = new Set<string>();

  for (const context of contexts) {
    if (context.id === undefined) {
      addStepIssue(errors, context, "workflow.step.id.required", "id", "Workflow steps must declare a non-empty id.");
    } else if (seenIds.has(context.id)) {
      addStepIssue(errors, context, "workflow.step.id.duplicate", "id", `Step id "${context.id}" is declared more than once.`);
    } else {
      seenIds.add(context.id);
    }

    if (context.type === undefined) {
      addStepIssue(errors, context, "workflow.step.type.required", "type", "Workflow steps must declare a non-empty type.");
      continue;
    }

    if (!STEP_TYPES.has(context.type)) {
      addStepIssue(
        errors,
        context,
        "workflow.step.type.unknown",
        "type",
        `Unknown workflow step type "${context.type}".`
      );
      continue;
    }

    validateRequiredStepFields(context, errors);
    validateCodexOptions(context.step.codex, `${context.path}.codex`, errors, context.id);
  }
}

function validateCodexOptions(
  value: unknown,
  pathPrefix: string,
  errors: AgentFlowWorkflowIssue[],
  stepId?: string
): void {
  if (value === undefined) return;
  if (!isRecord(value)) {
    errors.push({
      code: "workflow.codex.options.invalid",
      message: "Codex options must be a mapping.",
      path: pathPrefix,
      ...(stepId === undefined ? {} : { stepId })
    });
    return;
  }
  for (const field of Object.keys(value).filter((field) => !["profile", "model", "reasoning_effort"].includes(field))) {
    errors.push({
      code: "workflow.codex.option.unsupported",
      message: `Codex option ${JSON.stringify(field)} is not supported.`,
      path: `${pathPrefix}.${field}`,
      ...(stepId === undefined ? {} : { stepId })
    });
  }
  if (value.profile !== undefined
      && (typeof value.profile !== "string" || !/^[A-Za-z0-9_-]+$/.test(value.profile))) {
    errors.push({
      code: "workflow.codex.profile.invalid",
      message: "Codex profile must contain only letters, numbers, hyphens, and underscores.",
      path: `${pathPrefix}.profile`,
      ...(stepId === undefined ? {} : { stepId })
    });
  }
  if (value.model !== undefined
      && (typeof value.model !== "string" || value.model.trim().length === 0 || value.model !== value.model.trim()
        || /[\u0000-\u001F\u007F-\u009F]/u.test(value.model))) {
    errors.push({
      code: "workflow.codex.model.invalid",
      message: "Codex model must be non-empty text without surrounding whitespace or control characters.",
      path: `${pathPrefix}.model`,
      ...(stepId === undefined ? {} : { stepId })
    });
  }
  if (value.reasoning_effort !== undefined
      && (typeof value.reasoning_effort !== "string" || !CODEX_REASONING_EFFORTS.has(value.reasoning_effort))) {
    errors.push({
      code: "workflow.codex.reasoning_effort.invalid",
      message: "Codex reasoning_effort must be minimal, low, medium, high, or xhigh.",
      path: `${pathPrefix}.reasoning_effort`,
      ...(stepId === undefined ? {} : { stepId })
    });
  }
}

function validateRequiredStepFields(context: StepContext, errors: AgentFlowWorkflowIssue[]): void {
  for (const [field, kind] of STEP_REQUIREMENTS[context.type ?? ""] ?? []) {
    const value = context.step[field];
    const valid = kind === "string"
      ? nonEmptyString(value) !== undefined
      : kind === "array" ? Array.isArray(value) && value.length > 0 : isRecord(value);

    if (!valid) {
      addStepIssue(
        errors,
        context,
        "workflow.step.field.required",
        field,
        `Step type "${context.type}" requires ${field} to be ${kind === "string" ? "a non-empty string" : kind === "array" ? "a non-empty list" : "a mapping"}.`
      );
    }
  }

  if (context.type === "session_request") {
    if (!Array.isArray(context.step.inputs)) {
      addStepIssue(
        errors,
        context,
        "workflow.step.field.required",
        "inputs",
        "Step type \"session_request\" requires inputs to be a list of artifact paths, which may be empty when context is present."
      );
    } else if (context.step.inputs.length === 0 && context.step.context === undefined) {
      addStepIssue(
        errors,
        context,
        "workflow.session_request.payload.required",
        "inputs",
        "Session requests must declare at least one artifact input or a non-empty scalar context mapping."
      );
    }
  }

  validateArtifactFieldShapes(context, errors);

  if (context.type === "workflow") {
    const target = nonEmptyString(context.step.workflow);
    if (target !== undefined && (target.includes("{{") || target.includes("}}"))) {
      addStepIssue(
        errors,
        context,
        "workflow.workflow.target.dynamic",
        "workflow",
        "Nested workflow targets must be static non-empty names."
      );
    }
  }

  if (context.type === "mcp_call") {
    const via = context.step.via === undefined ? "direct" : nonEmptyString(context.step.via);
    if (via !== "direct" && via !== "codex") {
      addStepIssue(errors, context, "workflow.mcp_call.via.invalid", "via", "MCP call via must be direct or codex.");
    }
    if (via === "codex" && nonEmptyString(context.step.session) === undefined) {
      addStepIssue(errors, context, "workflow.mcp_call.session.required", "session", "Codex-mediated MCP calls require a named session.");
    }
    const session = nonEmptyString(context.step.session);
    if (via === "codex" && session !== undefined && (session.includes("{{") || session.includes("}}"))) {
      addStepIssue(
        errors,
        context,
        "workflow.mcp_call.session.dynamic",
        "session",
        "Codex-mediated MCP calls require a static declared session."
      );
    }
    if (via === "codex" && Array.isArray(context.step.outputs) && context.step.outputs.length !== 1) {
      addStepIssue(
        errors,
        context,
        "workflow.mcp_call.outputs.single",
        "outputs",
        "Codex-mediated MCP calls require exactly one output artifact."
      );
    }
  }

  if (context.type === "command" && context.step.timeout_seconds !== undefined &&
      (typeof context.step.timeout_seconds !== "number" || !Number.isFinite(context.step.timeout_seconds) || context.step.timeout_seconds <= 0)) {
    addStepIssue(
      errors,
      context,
      "workflow.command.timeout.invalid",
      "timeout_seconds",
      "Command timeout_seconds must be a positive finite number."
    );
  }
  if (context.type === "command" && typeof context.step.timeout_seconds === "number" &&
      Number.isFinite(context.step.timeout_seconds) && context.step.timeout_seconds > MAX_AGENT_FLOW_COMMAND_TIMEOUT_SECONDS) {
    addStepIssue(
      errors,
      context,
      "workflow.command.timeout.invalid",
      "timeout_seconds",
      `Command timeout_seconds cannot exceed ${MAX_AGENT_FLOW_COMMAND_TIMEOUT_SECONDS}.`
    );
  }

  const sessionApproval = context.type === "approval" && nonEmptyString(context.step.reviewer) !== "human";
  if ((context.type === "command" || context.type === "artifact_transform" || context.type === "session_request"
      || context.type === "mcp_call" || context.type === "workflow" || sessionApproval) && isRecord(context.step.on_failure)) {
    const failureLabel = context.type === "command"
      ? "Command"
      : context.type === "artifact_transform" ? "Artifact transform" : context.type === "mcp_call" ? "MCP call"
        : context.type === "workflow" ? "Workflow" : context.type === "approval" ? "Approval" : "Session request";
    const failureCode = context.type === "command"
      ? "workflow.command"
      : context.type === "artifact_transform" ? "workflow.artifact_transform" : context.type === "mcp_call" ? "workflow.mcp_call"
        : context.type === "workflow" ? "workflow.workflow" : context.type === "approval" ? "workflow.approval" : "workflow.session_request";
    const retry = context.step.on_failure.retry;
    const failureThen = typeof context.step.on_failure.then === "string"
      ? context.step.on_failure.then.trim()
      : undefined;
    if (retry !== undefined && (!Number.isSafeInteger(retry) || Number(retry) < 0 || Number(retry) > MAX_AGENT_FLOW_COMMAND_RETRIES)) {
      addStepIssue(
        errors,
        context,
        `${failureCode}.retry.invalid`,
        "on_failure.retry",
        `${failureLabel} on_failure.retry must be an integer from 0 through ${MAX_AGENT_FLOW_COMMAND_RETRIES}.`
      );
    }
    if (["continue", "ignore"].includes(failureThen ?? "") && context.step.on_failure.allowed !== true) {
      addStepIssue(
        errors,
        context,
        `${failureCode}.continue.not_allowed`,
        "on_failure.allowed",
        `${failureLabel} failures may continue or be ignored only when on_failure.allowed is true.`
      );
    }
    if (context.type === "artifact_transform" || context.type === "session_request" || context.type === "mcp_call"
        || context.type === "workflow" || sessionApproval) {
      const unsupportedTarget = unsupportedTransformFailureTarget(context.step.on_failure);
      if (unsupportedTarget !== undefined) {
        addStepIssue(
          errors,
          context,
          `${failureCode}.target.unsupported`,
          `on_failure.${unsupportedTarget}`,
          `${failureLabel} runtime supports only retry and then: continue, ignore, fail, or pause.`
        );
      }
    }
  }

  if (context.step.require_change_reason !== undefined && (context.type !== "approval"
      || context.step.reviewer !== "human" || typeof context.step.require_change_reason !== "boolean")) {
    addStepIssue(errors, context, "workflow.approval.reason.invalid", "require_change_reason",
      "require_change_reason must be a boolean on a human approval.");
  }
  if (context.type === "condition") {
    const hasBranches = Array.isArray(context.step.branches) && context.step.branches.length > 0;
    const hasInlineCondition = nonEmptyString(context.step.if) !== undefined && nonEmptyString(context.step.then) !== undefined;

    if (hasBranches && (context.step.if !== undefined || context.step.then !== undefined)) {
      addStepIssue(
        errors,
        context,
        "workflow.condition.form.mixed",
        "branches",
        "Condition steps must use either branches with an optional else target or top-level if/then fields, not both."
      );
    }

    if (!hasBranches && !hasInlineCondition) {
      addStepIssue(
        errors,
        context,
        "workflow.step.field.required",
        "branches",
        "Condition step requires non-empty branches or both if and then fields."
      );
    }
  }

  if (context.type === "parallel") {
    const hasBranches = [context.step.branches, context.step.body, context.step.steps]
      .some((value) => Array.isArray(value) && value.length > 0);

    if (!hasBranches) {
      addStepIssue(
        errors,
        context,
        "workflow.step.field.required",
        "branches",
        "Parallel step requires a non-empty branches, body, or steps list."
      );
    }
  }
}

function unsupportedTransformFailureTarget(onFailure: AgentFlowYamlMapping): string | undefined {
  const then = nonEmptyString(onFailure.then);
  if (then !== undefined && !["continue", "ignore", "fail", "pause"].includes(then)) return "then";
  return ["goto", "return_to"]
    .find((field) => onFailure[field] !== undefined);
}

function validateRecoveryRoutes(
  workflow: AgentFlowWorkflow,
  contexts: StepContext[],
  errors: AgentFlowWorkflowIssue[]
): void {
  const resultStatuses = new Set([
    "cancelled", "completed", "continue", "failed", "paused", "remediated", "unresolved"
  ]);
  for (const context of contexts) {
    if (context.type === "result") {
      const status = nonEmptyString(context.step.status);
      if (status !== undefined && !resultStatuses.has(status)) {
        addStepIssue(
          errors,
          context,
          "workflow.result.status.unsupported",
          "status",
          `Result status must be one of: ${[...resultStatuses].join(", ")}.`
        );
      }
    }

    const onFailure = isRecord(context.step.on_failure) ? context.step.on_failure : undefined;
    const orphanHandler = onFailure?.route_to === undefined
      ? ["on_remediated", "on_unresolved"].find((field) => onFailure?.[field] !== undefined)
      : undefined;
    if (orphanHandler !== undefined) {
      addStepIssue(
        errors,
        context,
        "workflow.recovery.route.required",
        `on_failure.${orphanHandler}`,
        `Recovery handler ${orphanHandler} requires on_failure.route_to.`
      );
    }
    if (onFailure?.route_to === undefined) continue;
    if (!RECOVERY_ROUTE_STEP_TYPES.has(context.type ?? "")) {
      addStepIssue(
        errors,
        context,
        "workflow.recovery.step.unsupported",
        "on_failure.route_to",
        `Recovery routes are not supported for ${context.type ?? "unknown"} steps.`
      );
    }
    const legacyTarget = ["then", "goto"].find((field) => onFailure[field] !== undefined);
    if (legacyTarget !== undefined) {
      addStepIssue(
        errors,
        context,
        "workflow.recovery.route.ambiguous",
        `on_failure.${legacyTarget}`,
        `Recovery route_to cannot be combined with legacy on_failure.${legacyTarget}; use on_remediated and on_unresolved handlers.`
      );
    }
    if (workflow.style !== "recovery_pipeline") {
      addStepIssue(
        errors,
        context,
        "workflow.recovery.style.required",
        "on_failure.route_to",
        "Recovery routes require workflow style recovery_pipeline."
      );
    }
    if (!isRecord(onFailure.route_to)) {
      addStepIssue(
        errors,
        context,
        "workflow.recovery.route.shape",
        "on_failure.route_to",
        "Recovery route_to must be a mapping."
      );
      continue;
    }
    const route = onFailure.route_to;
    const session = nonEmptyString(route.session);
    const nestedWorkflow = nonEmptyString(route.workflow);
    if ((session === undefined) === (nestedWorkflow === undefined)) {
      addStepIssue(
        errors,
        context,
        "workflow.recovery.route.target",
        "on_failure.route_to",
        "Recovery route_to must declare exactly one non-empty session or workflow target."
      );
    }
    for (const [field, value] of [["session", session], ["workflow", nestedWorkflow]] as const) {
      if (value !== undefined && isDynamicReference(value)) {
        addStepIssue(
          errors,
          context,
          "workflow.recovery.route.dynamic",
          `on_failure.route_to.${field}`,
          `Recovery ${field} targets must be static so adapters and nested workflows are inspectable.`
        );
      }
    }
    if (session !== undefined) {
      const prompt = nonEmptyString(route.prompt);
      if (prompt === undefined) {
        addStepIssue(
          errors,
          context,
          "workflow.recovery.session.prompt.required",
          "on_failure.route_to.prompt",
          "Session recovery routes require a non-empty prompt path."
        );
      } else {
        const normalizedPrompt = path.posix.normalize(prompt);
        if (prompt.includes("{{") || prompt.includes("}}") || prompt.includes("\\")
            || path.posix.isAbsolute(prompt) || path.win32.isAbsolute(prompt)
            || normalizedPrompt !== prompt || normalizedPrompt === "." || normalizedPrompt === ".."
            || normalizedPrompt.startsWith("../") || prompt.endsWith("/")) {
          addStepIssue(
            errors,
            context,
            "workflow.recovery.session.prompt.invalid",
            "on_failure.route_to.prompt",
            `Recovery session prompt "${prompt}" must be a normalized static repo-relative file path.`
          );
        }
      }
    }
    if (route.inputs !== undefined && !isRecord(route.inputs)) {
      addStepIssue(
        errors,
        context,
        "workflow.recovery.inputs.shape",
        "on_failure.route_to.inputs",
        "Recovery route inputs must be a mapping when present."
      );
    } else if (isRecord(route.inputs)) {
      visitValue(route.inputs, `${context.path}.on_failure.route_to.inputs`, (value, valuePath) => {
        if (typeof value !== "string" || (!value.includes("{{") && !value.includes("}}"))) return;
        if (/^\{\{\s*(?:failure\.path|step\.id|inputs\.[A-Za-z_][A-Za-z0-9_-]*)\s*}}$/.test(value)) return;
        errors.push({
          code: "workflow.recovery.inputs.expression.unsupported",
          message: "Recovery route input expressions must use failure.path, step.id, or a declared inputs.<name> reference.",
          path: valuePath,
          ...(context.id === undefined ? {} : { stepId: context.id })
        });
      });
    }
    for (const handlerName of ["on_remediated", "on_unresolved"] as const) {
      const handler = onFailure[handlerName];
      if (!isRecord(handler)) {
        addStepIssue(
          errors,
          context,
          "workflow.recovery.outcome.required",
          `on_failure.${handlerName}`,
          `Recovery routes must handle ${handlerName === "on_remediated" ? "remediated" : "unresolved"} results with a mapping.`
        );
        continue;
      }
      const then = nonEmptyString(handler.then);
      const returnTo = nonEmptyString(handler.return_to);
      for (const [field, target] of [["then", then], ["return_to", returnTo]] as const) {
        if (target !== undefined && isDynamicReference(target)) {
          addStepIssue(
            errors,
            context,
            "workflow.recovery.outcome.dynamic",
            `on_failure.${handlerName}.${field}`,
            `Recovery handler ${handlerName} ${field} target must be static.`
          );
        }
      }
      if ((then === undefined) === (returnTo === undefined)) {
        addStepIssue(
          errors,
          context,
          "workflow.recovery.outcome.target",
          `on_failure.${handlerName}`,
          `Recovery handler ${handlerName} must declare exactly one then or return_to target.`
        );
      }
      if (handlerName === "on_unresolved" && returnTo !== undefined && !isDynamicReference(returnTo)) {
        addStepIssue(
          errors,
          context,
          "workflow.recovery.unresolved.return_to",
          "on_failure.on_unresolved.return_to",
          "Unresolved recovery results cannot return to the failed step."
        );
      }
      if (handlerName === "on_remediated" && returnTo !== undefined
          && !isDynamicReference(returnTo) && returnTo !== context.id) {
        addStepIssue(
          errors,
          context,
          "workflow.recovery.remediated.return_to",
          "on_failure.on_remediated.return_to",
          "Remediated recovery results must return to the failed step."
        );
      }
    }
  }
}

function collectDirectParallelBranchContexts(steps: AgentFlowWorkflowStep[]): StepContext[] {
  const contexts: StepContext[] = [];
  const visit = (step: AgentFlowWorkflowStep, stepPath: string, depth: number): void => {
    for (const field of ["body", "steps"] as const) {
      const nested = step[field];
      if (!Array.isArray(nested)) continue;
      nested.forEach((entry, index) => {
        if (isRecord(entry)) visit(entry as AgentFlowWorkflowStep, `${stepPath}.${field}[${index}]`, depth + 1);
      });
    }
    if (nonEmptyString(step.type) !== "parallel" || !Array.isArray(step.branches)) return;
    step.branches.forEach((entry, index) => {
      if (!isRecord(entry)) return;
      const branch = entry as AgentFlowWorkflowStep;
      const path = `${stepPath}.branches[${index}]`;
      contexts.push({
        step: branch,
        path,
        id: nonEmptyString(branch.id),
        type: nonEmptyString(branch.type),
        depth: depth + 1
      });
      visit(branch, path, depth + 1);
    });
  };
  steps.forEach((step, index) => visit(step, `steps[${index}]`, 0));
  return contexts;
}

function validateArtifactFieldShapes(context: StepContext, errors: AgentFlowWorkflowIssue[]): void {
  for (const field of ["artifacts", "inputs", "options", "outputs"]) {
    const value = context.step[field];
    const mappingAllowed = field === "inputs" && isRecord(value);

    if (value !== undefined && !mappingAllowed && (!Array.isArray(value) || !value.every((entry) => nonEmptyString(entry) !== undefined))) {
      addStepIssue(
        errors,
        context,
        "workflow.step.field.list",
        field,
        `Step field ${field} must be a list of non-empty strings.`
      );
    }
  }
}

function validateNestedStepShapes(steps: AgentFlowWorkflowStep[], errors: AgentFlowWorkflowIssue[]): void {
  steps.forEach((step, stepIndex) => {
    validateNestedStepShapesAt(step, `steps[${stepIndex}]`, errors);
  });
}

function validateNestedStepShapesAt(
  step: AgentFlowWorkflowStep,
  stepPath: string,
  errors: AgentFlowWorkflowIssue[]
): void {
  for (const { entries, path: nestedPath } of nestedStepLists(step, stepPath)) {
    entries.forEach((entry, index) => {
      const path = `${nestedPath}[${index}]`;

      if (!isRecord(entry)) {
        errors.push({
          code: "workflow.step.nested.item",
          message: "Nested workflow step entries must be mappings.",
          path,
          ...(nonEmptyString(step.id) === undefined ? {} : { stepId: String(step.id) })
        });
      } else {
        validateNestedStepShapesAt(entry as AgentFlowWorkflowStep, path, errors);
      }
    });
  }
}

function nestedStepLists(
  step: AgentFlowWorkflowStep,
  stepPath: string
): Array<{ entries: AgentFlowYamlValue[]; path: string }> {
  const lists: Array<{ entries: AgentFlowYamlValue[]; path: string }> = [];

  for (const field of ["body", "steps"]) {
    if (Array.isArray(step[field])) {
      lists.push({ entries: step[field] as AgentFlowYamlValue[], path: `${stepPath}.${field}` });
    }
  }

  if (nonEmptyString(step.type) === "parallel" && Array.isArray(step.branches)) {
    step.branches.forEach((branch, branchIndex) => {
      if (!isRecord(branch)) return;
      // Branch entries can themselves be parallel steps. Include their
      // nested lists at every depth, even on a direct jump past the group.
      lists.push(...nestedStepLists(branch as AgentFlowWorkflowStep, `${stepPath}.branches[${branchIndex}]`));
    });
  }

  return lists;
}

function validateTargets(contexts: StepContext[], ids: Set<string>, errors: AgentFlowWorkflowIssue[]): void {
  for (const context of contexts) {
    for (const target of stepTargetReferences(context.step, context.path)) {
      if (!ids.has(target.value) && !TERMINAL_TARGETS.has(target.value)) {
        errors.push({
          code: "workflow.step.target.unresolved",
          message: `Step target "${target.value}" does not match a declared step id or terminal outcome.`,
          path: target.path,
          ...(context.id === undefined ? {} : { stepId: context.id })
        });
      }
    }
  }
}

function validateTargetShapes(contexts: StepContext[], errors: AgentFlowWorkflowIssue[]): void {
  for (const context of contexts) {
    validateTargetMapping(context.step, context.path, context, errors);

    if (context.type !== "condition" && agentFlowStepHasAmbiguousSuccessTarget(context.step)) {
      addStepIssue(
        errors,
        context,
        AGENT_FLOW_AMBIGUOUS_SUCCESS_TARGET_CODE,
        "goto",
        agentFlowAmbiguousSuccessTargetMessage(context.id)
      );
    }

    if (context.type === "condition" && Array.isArray(context.step.branches)) {
      context.step.branches.forEach((branch, index) => {
        if (isRecord(branch)) {
          validateTargetMapping(branch, `${context.path}.branches[${index}]`, context, errors);
        }
      });
    }

    if (context.step.on_failure !== undefined && !isRecord(context.step.on_failure)) {
      addStepIssue(
        errors,
        context,
        "workflow.step.on_failure.shape",
        "on_failure",
        "Failure handlers must be mappings."
      );
    } else if (isRecord(context.step.on_failure)) {
      validateTargetMapping(context.step.on_failure, `${context.path}.on_failure`, context, errors);
      for (const field of ["on_remediated", "on_unresolved"]) {
        const nested = context.step.on_failure[field];
        if (nested !== undefined && !isRecord(nested)) {
          addStepIssue(
            errors,
            context,
            "workflow.step.on_failure.shape",
            `on_failure.${field}`,
            `Failure handler ${field} must be a mapping.`
          );
        } else if (isRecord(nested)) {
          validateTargetMapping(nested, `${context.path}.on_failure.${field}`, context, errors);
        }
      }
    }
  }
}

function validateTargetMapping(
  value: AgentFlowYamlMapping,
  path: string,
  context: StepContext,
  errors: AgentFlowWorkflowIssue[]
): void {
  for (const field of TARGET_FIELDS) {
    if (value[field] !== undefined && nonEmptyString(value[field]) === undefined) {
      errors.push({
        code: "workflow.step.target.shape",
        message: `Control-flow target ${field} must be a non-empty string.`,
        path: `${path}.${field}`,
        ...(context.id === undefined ? {} : { stepId: context.id })
      });
    }
  }
}

function validateDynamicReferences(workflow: AgentFlowWorkflow, errors: AgentFlowWorkflowIssue[]): void {
  visitValue(workflow, "", (value, path) => {
    if (typeof value === "string" && (value.includes("{{") || value.includes("}}")) && !isDynamicReference(value)) {
      errors.push({
        code: "workflow.reference.dynamic.malformed",
        message: "Dynamic references must use a complete {{ expression }} delimiter pair.",
        path
      });
    }
  });
}

function validateCommands(
  workflow: AgentFlowWorkflow,
  contexts: StepContext[],
  errors: AgentFlowWorkflowIssue[]
): void {
  for (const context of contexts) {
    if (context.type !== "command" || typeof context.step.command !== "string") {
      continue;
    }

    const unsafe = agentFlowCommandUnsafeReason(context.step.command);

    const unsafePolicy = isRecord(workflow.policies) ? workflow.policies.unsafe_operations : undefined;

    if (unsafe && unsafePolicy !== "require_approval" && unsafePolicy !== "allow") {
      addStepIssue(
        errors,
        context,
        "workflow.command.unsafe",
        "command",
        `Command is unsafe because it performs ${unsafe}.`
      );
    }
  }
}

export function agentFlowCommandUnsafeReason(command: string): string | undefined {
  return destructiveRmReason(command) ?? unsafeShellReason(command);
}

function validateSessionReferences(
  workflow: AgentFlowWorkflow,
  contexts: StepContext[],
  errors: AgentFlowWorkflowIssue[],
  providerKind?: AgentFlowProviderKindResolver
): void {
  const sessions = new Set(Object.keys(workflow.sessions ?? {}));

  for (const context of contexts) {
    const fields = context.type === "mcp_call" && nonEmptyString(context.step.via) === "codex"
      ? ["session"]
      : sessionReferenceFields(context.type);

    for (const field of fields) {
      const value = nonEmptyString(context.step[field]);

      if (value !== undefined && !isDynamicReference(value) && !sessions.has(value)
          && !(context.type === "approval" && field === "reviewer" && value === "human")) {
        addStepIssue(
          errors,
          context,
          "workflow.session.undeclared",
          field,
          `Session "${value}" is referenced but not declared in workflow sessions.`
        );
      }
    }

    if (context.type === "mcp_call" && nonEmptyString(context.step.via) === "codex") {
      const sessionName = nonEmptyString(context.step.session);
      const session = sessionName === undefined ? undefined : workflow.sessions?.[sessionName];
      if (sessionName !== undefined && !isDynamicReference(sessionName) && sessions.has(sessionName)
          && (!isRecord(session) || session.resume !== true)) {
        addStepIssue(
          errors,
          context,
          "workflow.mcp_call.session.not_resumable",
          "session",
          `Codex-mediated MCP call session ${JSON.stringify(sessionName)} must declare resume: true.`
        );
      }
      const provider = isRecord(session) ? nonEmptyString(session.provider) : undefined;
      const identity = provider === undefined ? undefined : agentFlowProviderIdentity(provider, providerKind);
      if (provider !== undefined && !isDynamicReference(provider)
          && provider !== "codex" && !provider.startsWith("codex:")
          && (["fixture", "local", "frontier"].includes(provider)
            || (identity !== undefined && identity.driver !== "codex-cli"))) {
        addStepIssue(
          errors,
          context,
          "workflow.mcp_call.session.provider.invalid",
          "session",
          `Codex-mediated MCP call session ${JSON.stringify(sessionName)} must use the built-in Codex provider, a Codex profile, or a configured codex-cli provider.`
        );
      }
    }

    if (context.type === "decision_record") {
      const owner = nonEmptyString(context.step.owner);
      if (owner !== undefined && isDynamicReference(owner)) {
        addStepIssue(
          errors,
          context,
          "workflow.decision_record.owner.dynamic",
          "owner",
          "Decision record owner must be a static declared session."
        );
      }
      for (const field of ["consulted", "approved_by"] as const) {
        const value = context.step[field];
        if (value === undefined) continue;
        if (!Array.isArray(value) || value.length === 0 || value.some((entry) => nonEmptyString(entry) === undefined)) {
          addStepIssue(
            errors,
            context,
            `workflow.decision_record.${field}.invalid`,
            field,
            `Decision record ${field} must be a non-empty list of declared sessions when present.`
          );
          continue;
        }
        const seen = new Set<string>();
        value.forEach((entry, index) => {
          const session = nonEmptyString(entry)!;
          if (seen.has(session)) {
            addStepIssue(
              errors,
              context,
              `workflow.decision_record.${field}.duplicate`,
              `${field}[${index}]`,
              `Decision record ${field} must not contain duplicate session "${session}".`
            );
          }
          seen.add(session);
          if (!sessions.has(session)) {
            addStepIssue(
              errors,
              context,
              "workflow.session.undeclared",
              `${field}[${index}]`,
              `Session "${session}" is referenced but not declared in workflow sessions.`
            );
          }
        });
      }
    }

    if (context.type === "session_request") {
      const session = nonEmptyString(context.step.session);
      if (session !== undefined && isDynamicReference(session)) {
        addStepIssue(
          errors,
          context,
          "workflow.session_request.session.dynamic",
          "session",
          "Session request steps must use a declared static session so provider and resume settings are inspectable."
        );
      }
    }

    const route = isRecord(context.step.on_failure) && isRecord(context.step.on_failure.route_to)
      ? context.step.on_failure.route_to
      : undefined;
    const recoverySession = nonEmptyString(route?.session);
    if (recoverySession !== undefined && !isDynamicReference(recoverySession) && !sessions.has(recoverySession)) {
      errors.push({
        code: "workflow.session.undeclared",
        message: `Session "${recoverySession}" is referenced but not declared in workflow sessions.`,
        path: `${context.path}.on_failure.route_to.session`,
        ...(context.id === undefined ? {} : { stepId: context.id })
      });
    }
  }
}

export function invalidLoopBounds(step: AgentFlowWorkflowStep): string[] {
  return ["max_iterations", "max_duration_seconds", "max_duration_minutes", "every_seconds"].filter(field => {
    const value = step[field];
    if (value === undefined) return false;
    if (typeof value !== "number" || value < 0 || (value === 0 && field !== "every_seconds")) return true;
    if (field === "max_iterations") return !Number.isSafeInteger(value);
    return !Number.isFinite(value * (field === "max_duration_minutes" ? 60_000 : 1_000));
  });
}

function validateLoopBounds(contexts: StepContext[], errors: AgentFlowWorkflowIssue[]): void {
  for (const context of contexts) {
    if (context.type !== "loop") {
      continue;
    }

    if (context.step.on_failure !== undefined) {
      addStepIssue(errors, context, "workflow.loop.on_failure.unsupported", "on_failure",
        "Loop limits are terminal and do not support on_failure. Configure failure handling on body steps.");
    }
    for (const field of invalidLoopBounds(context.step)) {
      addStepIssue(errors, context, "workflow.loop.bound.invalid", field, `Invalid loop ${field}.`);
    }
    const bounded = ["max_iterations", "max_duration_seconds", "max_duration_minutes"]
      .some((field) => typeof context.step[field] === "number" && Number(context.step[field]) > 0);

    if (!bounded) {
      addStepIssue(
        errors,
        context,
        "workflow.loop.unbounded",
        "max_iterations",
        "Loop must declare a positive max_iterations, max_duration_seconds, or max_duration_minutes bound."
      );
    }
  }
}

function validateControlFlowCycles(
  workflow: AgentFlowWorkflow,
  contexts: StepContext[],
  errors: AgentFlowWorkflowIssue[]
): void {
  // A bounded iteration is not an explicit cycle, but completing the loop
  // can still route back into it through another step.
  const graph = buildControlFlowGraph(contexts, contexts.some(context => context.type === "loop")
    ? executionReachability(workflow.steps, { includeIterations: false }) : undefined);
  const cyclicContexts = contexts.filter((context) => context.id !== undefined && nodeParticipatesInCycle(context.id, graph));
  const components = cyclicComponents(cyclicContexts, graph).filter((component) =>
    !(workflow.style === "collaborative" && component.some((context) => isReviewBoundary(context.step)))
  );

  const limits = isRecord(workflow.limits) ? workflow.limits : undefined;
  const globallyBounded = workflow.style !== "pipeline"
    && typeof limits?.max_recovery_cycles === "number"
    && Number.isSafeInteger(limits.max_recovery_cycles)
    && limits.max_recovery_cycles > 0;

  for (const component of globallyBounded ? [] : components) {
    const locallyBounded = workflow.style !== "pipeline" && contexts.some((boundContext) => {
      const boundFields = boundContext.type === "loop"
        ? ["max_iterations", "max_duration_seconds", "max_duration_minutes"]
        : boundContext.type === "review"
          ? ["max_cycles"]
          : [];
      const hasBound = boundFields
        .some((field) => typeof boundContext.step[field] === "number" && Number(boundContext.step[field]) > 0);
      if (!hasBound) {
        return false;
      }

      return boundContext.type === "loop"
        ? component.every((context) =>
            context.path === boundContext.path || context.path.startsWith(`${boundContext.path}.`)
          )
        : component.some((context) => context.path === boundContext.path);
    });

    if (locallyBounded) {
      continue;
    }

    errors.push(workflow.style === "pipeline" ? {
      code: "workflow.control_flow.cycle.unbounded",
      message: `Pipeline control flow cannot contain a cycle involving ${component.map((context) => `"${context.id}"`).join(", ")}.`,
      path: "steps"
    } : {
      code: "workflow.control_flow.cycle.unbounded",
      message: `Control-flow cycle involving ${component.map((context) => `"${context.id}"`).join(", ")} needs a positive limits.max_recovery_cycles or step-level bound.`,
      path: "limits.max_recovery_cycles"
    });
  }
}

function validateControlStepShapes(
  workflow: AgentFlowWorkflow,
  contexts: StepContext[],
  errors: AgentFlowWorkflowIssue[]
): void {
  const sessions = new Set(Object.keys(workflow.sessions ?? {}));

  for (const context of contexts) {
    if (context.type === "condition" && context.step.branches !== undefined && !Array.isArray(context.step.branches)) {
      errors.push(controlShapeIssue(context, `${context.path}.branches`, "Condition branches must be a list."));
    }

    if (context.type === "condition" && Array.isArray(context.step.branches)) {
      context.step.branches.forEach((branch, index) => {
        const path = `${context.path}.branches[${index}]`;

        if (!isRecord(branch)) {
          errors.push(controlShapeIssue(context, path, "Condition branch entries must be mappings."));
          return;
        }

        if (nonEmptyString(branch.if) === undefined || nonEmptyString(branch.then) === undefined) {
          errors.push(controlShapeIssue(context, path, "Condition branches must declare non-empty if and then fields."));
        }
      });
    }

    if (context.type === "parallel" && Array.isArray(context.step.branches)) {
      const branchIds = new Set<string>();

      context.step.branches.forEach((branch, index) => {
        const path = `${context.path}.branches[${index}]`;

        if (!isRecord(branch)) {
          errors.push(controlShapeIssue(context, path, "Parallel branch entries must be mappings."));
          return;
        }

        const branchId = nonEmptyString(branch.id);
        const session = nonEmptyString(branch.session);

        if (branchId === undefined || session === undefined) {
          errors.push(controlShapeIssue(context, path, "Parallel branches must declare non-empty id and session fields."));
        } else {
          if (branchIds.has(branchId)) {
            errors.push({
              code: "workflow.parallel.branch.id.duplicate",
              message: `Parallel branch id "${branchId}" is declared more than once.`,
              path: `${path}.id`,
              ...(context.id === undefined ? {} : { stepId: context.id })
            });
          } else {
            branchIds.add(branchId);
          }
        }

        if (session !== undefined && isDynamicReference(session)) {
          errors.push({
            code: "workflow.parallel.session.dynamic",
            message: "Parallel branches must use a declared static session so writer authority can be validated.",
            path: `${path}.session`,
            ...(context.id === undefined ? {} : { stepId: context.id })
          });
        } else if (session !== undefined && !sessions.has(session)) {
          errors.push({
            code: "workflow.session.undeclared",
            message: `Session "${session}" is referenced but not declared in workflow sessions.`,
            path: `${path}.session`,
            ...(context.id === undefined ? {} : { stepId: context.id })
          });
        }

        validateArtifactFieldShapes({
          step: branch as AgentFlowWorkflowStep,
          path,
          depth: context.depth + 1,
          id: branchId,
          type: undefined
        }, errors);
      });
    }
  }
}

function controlShapeIssue(context: StepContext, path: string, message: string): AgentFlowWorkflowIssue {
  return {
    code: "workflow.step.control.shape",
    message,
    path,
    ...(context.id === undefined ? {} : { stepId: context.id })
  };
}

function validateInputReferences(
  workflow: AgentFlowWorkflow,
  contexts: StepContext[],
  errors: AgentFlowWorkflowIssue[]
): void {
  const inputs = new Set(Object.keys(workflow.inputs ?? {}));
  const seen = new Set<string>();
  const parsedConditionPaths = new Set(contexts.flatMap((context) => {
    if (context.type === "loop") return [`${context.path}.until`];
    if (context.type !== "condition") return [];
    const paths = [`${context.path}.if`];
    if (Array.isArray(context.step.branches)) {
      context.step.branches.forEach((branch, index) => {
        if (isRecord(branch)) paths.push(`${context.path}.branches[${index}].if`);
      });
    }
    return paths;
  }));
  if (Array.isArray(workflow.short_circuit_if)) {
    workflow.short_circuit_if.forEach((_, index) => parsedConditionPaths.add(`short_circuit_if[${index}]`));
  }
  for (const context of contexts) {
    if (!Array.isArray(context.step.short_circuit_if)) continue;
    context.step.short_circuit_if.forEach((_, index) =>
      parsedConditionPaths.add(`${context.path}.short_circuit_if[${index}]`)
    );
  }

  visitValue(workflow, "", (value, path) => {
    if (typeof value !== "string" || parsedConditionPaths.has(path)) {
      return;
    }

    const expressionValues = isWorkflowExpressionPath(path)
      ? [value]
      : Array.from(value.matchAll(/\{\{([\s\S]*?)\}\}/g), (match) => match[1]);

    for (const match of expressionValues.flatMap((expression) =>
      Array.from(expression.matchAll(/\binputs\.([A-Za-z_][A-Za-z0-9_-]*)\b/g)))) {
      const name = match[1];
      const key = `${path}:${name}`;

      if (!inputs.has(name) && !seen.has(key)) {
        seen.add(key);
        errors.push({
          code: "workflow.input.undeclared",
          message: `Input "${name}" is referenced but not declared in workflow inputs.`,
          path
        });
      }
    }
  });
}

function isWorkflowExpressionPath(path: string): boolean {
  return /(?:^|\.)(?:if|until|condition|when|while)$/.test(path) ||
    /(?:^|\.)short_circuit_if\[\d+\]$/.test(path);
}

function validateReceiptOwners(
  workflow: AgentFlowWorkflow,
  contexts: StepContext[],
  actions: Map<string, StepContext[]>,
  errors: AgentFlowWorkflowIssue[]
): void {
  // Only earlier producers on a path to dispatch can occupy its receipt.
  // The graph enters parallel reviewers through the group, not individually.
  let routes: ReturnType<typeof executionReachability> | undefined;
  for (const { step, id } of contexts) {
    if (!id) continue;
    const outputs = isReviewBoundary(step) ? reviewMembers(step).flatMap(stepOutputs) : stepOutputs(step);
    let after: Set<string> | undefined;
    for (const output of outputs) {
      const targets = actions.get(normalizeArtifactPath(output));
      if (!targets || (targets.length === 1 && targets[0]?.id === id)) continue;
      routes ??= executionReachability(workflow.steps);
      if (!routes.reachable.has(id)) continue;
      after ??= reachableFrom(id, routes.graph);
      for (const action of targets) {
        if (!action.id || action.id === id || !after.has(action.id)) continue;
        addStepIssue(errors, action, "workflow.external.receipt_collision", "output",
          `Step "${id}" can already own artifact "${output}". Use a distinct receipt path.`);
      }
    }
  }
}

function validateArtifactOutputs(
  workflow: AgentFlowWorkflow,
  contexts: StepContext[],
  errors: AgentFlowWorkflowIssue[]
): void {
  if (workflow.style !== "pipeline") {
    return;
  }

  const outputs = new Map<string, StepContext>();

  for (const context of contexts) {
    for (const { output, outputContext } of stepOutputContexts(context)) {
      const outputKey = normalizeArtifactPath(output);
      if (outputKey === AGENT_FLOW_FINAL_SUMMARY_PATH) {
        addStepIssue(
          errors,
          outputContext,
          "workflow.artifact.output.reserved",
          outputField(outputContext.step),
          `Artifact "${AGENT_FLOW_FINAL_SUMMARY_PATH}" is reserved for the runtime's final pipeline summary.`
        );
        continue;
      }
      const previous = outputs.get(outputKey);

      if (previous && outputContext.step.overwrite !== true) {
        addStepIssue(
          errors,
          outputContext,
          "workflow.artifact.output.collision",
          outputField(outputContext.step),
          `Artifact "${output}" is already produced by step "${previous.id ?? previous.path}"; declare overwrite: true or use a distinct output.`
        );
      } else {
        outputs.set(outputKey, outputContext);
      }
    }
  }
}

function validateDisagreementArtifactOutputs(
  workflow: AgentFlowWorkflow,
  contexts: StepContext[],
  errors: AgentFlowWorkflowIssue[]
): void {
  if (workflow.style !== "collaborative") return;
  let policy;
  try {
    policy = parseAgentFlowDisagreementPolicy(
      isRecord(workflow.collaboration) ? workflow.collaboration.on_disagreement : undefined
    );
  } catch {
    return;
  }
  if (policy.strategy === "ask_user" || policy.strategy === "fail") return;
  const reservations = [...workflowReviewCycleStepIds(workflow)].map((reviewId) => {
    const firstOutput = defaultAgentFlowDisagreementOutputPath(reviewId, 1);
    return { reviewId, prefix: firstOutput.slice(0, firstOutput.lastIndexOf("/") + 1) };
  });

  for (const context of contexts) {
    for (const output of stepOutputs(context.step)) {
      const normalized = normalizedStaticArtifactPath(output);
      const reservation = normalized === undefined
        ? undefined
        : reservations.find(({ prefix }) => normalized.startsWith(prefix));
      if (reservation === undefined) continue;
      addStepIssue(
        errors,
        context,
        "workflow.artifact.output.disagreement_reserved",
        outputField(context.step),
        `Artifact ${JSON.stringify(normalized)} is inside the generated disagreement namespace for review ${JSON.stringify(reservation.reviewId)}.`
      );
    }
  }
}

function validateArtifactPaths(contexts: StepContext[], errors: AgentFlowWorkflowIssue[]): void {
  for (const context of contexts) {
    if (context.type === "manual_gate" || context.type === "input_request") {
      const promptField = context.type === "manual_gate" ? "message" : "question";
      const prompt = nonEmptyString(context.step[promptField]);
      if (prompt !== undefined) {
        const remainder = prompt.replace(
          /(?<!\{)\{\{\s*inputs\.([A-Za-z_][A-Za-z0-9_-]*)\s*}}(?!})/g,
          ""
        );
        if (remainder.includes("{{") || remainder.includes("}}")) {
          addStepIssue(
            errors,
            context,
            `workflow.${context.type}.${promptField}.expression.unsupported`,
            promptField,
            `${context.type === "manual_gate" ? "Manual gate message" : "Input request question"} supports only inputs.<name> expressions.`
          );
        }
      }
      if (context.type === "input_request") {
        const saveAs = nonEmptyString(context.step.save_as);
        let normalized = "";
        try {
          normalized = saveAs === undefined ? "" : normalizeAgentFlowArtifactPath(saveAs);
        } catch {
          // Report the input-request-specific path contract below.
        }
        if (saveAs !== undefined
            && (isDynamicReference(saveAs) || normalized.length === 0 || normalized !== saveAs.trim())) {
          addStepIssue(
            errors,
            context,
            "workflow.input_request.save_as.invalid",
            "save_as",
            `Input request artifact "${saveAs}" must be a normalized static repo-relative path.`
          );
        }
      }
      continue;
    }
    if (context.type === "approval" || context.type === "decision_record") {
      const label = context.type === "approval" ? "Approval" : "Decision record";
      const optionalTextField = context.type === "approval" ? "message" : "rationale_summary";
      if (context.step[optionalTextField] !== undefined && nonEmptyString(context.step[optionalTextField]) === undefined) {
        addStepIssue(errors, context, `workflow.${context.type}.${optionalTextField}.invalid`, optionalTextField,
          `${label} ${optionalTextField} must be non-empty text when declared.`);
      }
      if (context.type === "decision_record" && context.step.on_failure !== undefined) {
        addStepIssue(errors, context, "workflow.decision_record.on_failure.unsupported", "on_failure",
          "Decision record steps do not support on_failure policies in this runtime phase.");
      }
      if (context.type === "approval" && nonEmptyString(context.step.reviewer) === "human"
          && context.step.on_failure !== undefined) {
        addStepIssue(errors, context, "workflow.approval.on_failure.unsupported", "on_failure",
          "Human approval steps do not support on_failure policies in this runtime phase.");
      }
      const values = Array.isArray(context.step.artifacts) ? context.step.artifacts : [];
      if (context.type === "approval" && nonEmptyString(context.step.reviewer) !== "human"
          && values.length > MAX_AGENT_FLOW_SESSION_INPUTS) {
        addStepIssue(errors, context, "workflow.approval.artifacts.limit", "artifacts",
          `Session approvals may declare at most ${MAX_AGENT_FLOW_SESSION_INPUTS} artifact inputs.`);
      }
      if (context.step.outputs !== undefined) {
        addStepIssue(errors, context, `workflow.${context.type}.outputs.unsupported`, "outputs",
          `${label} steps use one singular output artifact and do not support outputs.`);
      }
      const seen = new Set<string>();
      values.forEach((value, index) => {
        const field = `artifacts[${index}]`;
        if (typeof value !== "string" || value.trim().length === 0) {
          addStepIssue(errors, context, `workflow.${context.type}.artifact.invalid`, field,
            `${label} artifacts must contain normalized static repo-relative paths.`);
          return;
        }
        const normalized = normalizedStaticArtifactPath(value);
        if (normalized === undefined) {
          addStepIssue(errors, context, `workflow.${context.type}.artifact.invalid`, field,
            `${label} artifact "${value}" must be a normalized static repo-relative path.`);
          return;
        }
        if (seen.has(normalized)) {
          addStepIssue(errors, context, `workflow.${context.type}.artifact.duplicate`, field,
            `${label} artifacts must not contain duplicate path "${normalized}".`);
        }
        seen.add(normalized);
      });
      if (context.step.output !== undefined) {
        const output = typeof context.step.output === "string" ? context.step.output : "";
        if (normalizedStaticArtifactPath(output) === undefined) {
          addStepIssue(errors, context, `workflow.${context.type}.output.invalid`, "output",
            `${label} output must be a normalized static repo-relative path.`);
        }
      }
      const effectiveOutput = context.step.output === undefined
        ? context.id === undefined ? undefined
          : context.type === "approval"
            ? defaultAgentFlowApprovalOutputPath(context.id)
            : defaultAgentFlowDecisionRecordPath(context.id)
        : typeof context.step.output === "string" ? context.step.output : undefined;
      const normalizedOutput = effectiveOutput === undefined
        ? undefined
        : normalizedStaticArtifactPath(effectiveOutput);
      if (normalizedOutput !== undefined && seen.has(normalizedOutput)) {
        addStepIssue(errors, context, `workflow.${context.type}.output.evidence_collision`, "output",
          `${label} output must not overwrite evidence artifact "${normalizedOutput}".`);
      }
      continue;
    }
    if (context.type === "mcp_call") {
      for (const field of ["server", "tool"] as const) {
        const value = nonEmptyString(context.step[field]);
        if (value !== undefined && (value.includes("{{") || value.includes("}}"))) {
          addStepIssue(
            errors,
            context,
            `workflow.mcp_call.${field}.invalid`,
            field,
            `MCP call ${field} must be a static non-empty name.`
          );
        }
      }
      visitValue(context.step.arguments, `${context.path}.arguments`, (value, path) => {
        if (typeof value !== "string" || (!value.includes("{{") && !value.includes("}}"))) return;
        const remainder = value.replace(/(?<!\{)\{\{\s*inputs\.([A-Za-z_][A-Za-z0-9_-]*)\s*}}(?!})/g, "");
        if (!remainder.includes("{{") && !remainder.includes("}}")) return;
        errors.push({
          code: "workflow.mcp_call.arguments.expression.unsupported",
          message: "MCP call argument expressions must use {{ inputs.<name> }} references.",
          path,
          ...(context.id === undefined ? {} : { stepId: context.id })
        });
      });
      const seen = new Set<string>();
      const rawOutputs = Array.isArray(context.step.outputs) ? context.step.outputs : [];
      for (const [index, value] of rawOutputs.entries()) {
        if (typeof value !== "string" || value.trim().length === 0) {
          addStepIssue(
            errors,
            context,
            "workflow.mcp_call.output.invalid",
            `outputs[${index}]`,
            "MCP call outputs must contain non-empty normalized static repo-relative artifact paths."
          );
          continue;
        }
        let normalized = "";
        try {
          normalized = normalizeAgentFlowArtifactPath(value);
        } catch {
          // Report the MCP-specific path contract below.
        }
        if (value.includes("{{") || value.includes("}}") || normalized.length === 0 || normalized !== value.trim()) {
          addStepIssue(
            errors,
            context,
            "workflow.mcp_call.output.invalid",
            `outputs[${index}]`,
            `MCP call output "${value}" must be a normalized static repo-relative artifact path.`
          );
          continue;
        }
        if (seen.has(normalized)) {
          addStepIssue(
            errors,
            context,
            "workflow.mcp_call.output.duplicate",
            `outputs[${index}]`,
            `MCP call outputs must not contain duplicate artifact path "${normalized}".`
          );
        }
        seen.add(normalized);
      }
      continue;
    }
    if (context.type === "workflow") {
      const rawOutputs = Array.isArray(context.step.outputs) ? context.step.outputs : [];
      const seen = new Set<string>();
      for (const [index, value] of rawOutputs.entries()) {
        const normalized = typeof value === "string" ? normalizedStaticArtifactPath(value) : undefined;
        if (normalized === undefined) {
          addStepIssue(
            errors,
            context,
            "workflow.workflow.output.invalid",
            `outputs[${index}]`,
            "Nested workflow outputs must contain normalized static repo-relative artifact paths."
          );
          continue;
        }
        if (seen.has(normalized)) {
          addStepIssue(
            errors,
            context,
            "workflow.workflow.output.duplicate",
            `outputs[${index}]`,
            `Nested workflow outputs must not contain duplicate artifact path "${normalized}".`
          );
        }
        seen.add(normalized);
      }
      continue;
    }
    if (context.type === "session_request") {
      const prompt = nonEmptyString(context.step.prompt);
      const normalizedPrompt = prompt === undefined ? undefined : path.posix.normalize(prompt);
      if (prompt !== undefined && (prompt.includes("{{") || prompt.includes("}}") || prompt.includes("\\")
          || path.posix.isAbsolute(prompt) || path.win32.isAbsolute(prompt)
          || normalizedPrompt !== prompt || normalizedPrompt === "." || normalizedPrompt === ".."
          || normalizedPrompt.startsWith("../") || prompt.endsWith("/"))) {
        addStepIssue(
          errors,
          context,
          "workflow.session_request.prompt.invalid",
          "prompt",
          `Session request prompt "${prompt}" must be a normalized repo-relative file path.`
        );
      }
      if (context.step.context !== undefined) {
        if (!isPlainRecord(context.step.context) || Object.keys(context.step.context).length === 0) {
          addStepIssue(
            errors,
            context,
            "workflow.session_request.context.invalid",
            "context",
            "Session request context must be a non-empty mapping of scalar values."
          );
        } else {
          const entries = Object.entries(context.step.context);
          if (entries.length > MAX_AGENT_FLOW_SESSION_CONTEXT_ENTRIES) {
            addStepIssue(
              errors,
              context,
              "workflow.session_request.context.limit",
              "context",
              `Session requests may declare at most ${MAX_AGENT_FLOW_SESSION_CONTEXT_ENTRIES} context entries.`
            );
          }
          for (const [key, value] of entries) {
            const field = `context.${key}`;
            if (!/^[A-Za-z_][A-Za-z0-9_-]*$/.test(key)) {
              addStepIssue(
                errors,
                context,
                "workflow.session_request.context.key.invalid",
                field,
                `Session request context key "${key}" must start with a letter or underscore and contain only letters, digits, underscores, or hyphens.`
              );
            }
            if (!(value === null || typeof value === "string" || typeof value === "boolean"
                || typeof value === "number" && Number.isFinite(value))) {
              addStepIssue(
                errors,
                context,
                "workflow.session_request.context.value.invalid",
                field,
                `Session request context value "${key}" must be a string, finite number, boolean, or null.`
              );
              continue;
            }
            if (typeof value === "string") {
              const remainder = value.replace(
                /(?<!\{)\{\{\s*inputs\.([A-Za-z_][A-Za-z0-9_-]*)\s*}}(?!})/g,
                ""
              );
              if (remainder.includes("{{") || remainder.includes("}}")) {
                addStepIssue(
                  errors,
                  context,
                  "workflow.session_request.context.expression.invalid",
                  field,
                  `Session request context value "${key}" contains an unsupported input expression.`
                );
              }
            }
          }
        }
      }
      for (const field of ["inputs", "outputs"] as const) {
        const seen = new Set<string>();
        const values = stringList(context.step[field]);
        if (field === "inputs" && values.length > MAX_AGENT_FLOW_SESSION_INPUTS) {
          addStepIssue(
            errors,
            context,
            "workflow.session_request.inputs.limit",
            field,
            `Session requests may declare at most ${MAX_AGENT_FLOW_SESSION_INPUTS} input artifacts.`
          );
        }
        for (const [index, value] of values.entries()) {
          const normalizedReference = value.trim();
          if (field === "inputs" && isSessionInputReference(normalizedReference)) {
            if (seen.has(normalizedReference)) {
              addStepIssue(
                errors,
                context,
                "workflow.session_request.artifact.duplicate",
                `${field}[${index}]`,
                `Session request ${field} must not contain duplicate artifact path "${normalizedReference}".`
              );
            }
            seen.add(normalizedReference);
            continue;
          }
          let normalizedValue: string;
          try {
            normalizedValue = normalizeAgentFlowArtifactPath(value);
          } catch {
            normalizedValue = "";
          }
          if (value.includes("{{") || value.includes("}}") || normalizedValue.length === 0 || normalizedValue !== value.trim()) {
            addStepIssue(
              errors,
              context,
              "workflow.session_request.artifact.invalid",
              `${field}[${index}]`,
              `Session request ${field.slice(0, -1)} "${value}" must be a normalized repo-relative artifact path.`
            );
            continue;
          }
          if (seen.has(normalizedValue)) {
            addStepIssue(
              errors,
              context,
              "workflow.session_request.artifact.duplicate",
              `${field}[${index}]`,
              `Session request ${field} must not contain duplicate artifact path "${normalizedValue}".`
            );
          }
          seen.add(normalizedValue);
        }
      }
      continue;
    }
    if (context.type !== "artifact_transform") continue;
    for (const field of ["input", "output"] as const) {
      const value = nonEmptyString(context.step[field]);
      if (value === undefined) continue;
      if (isDynamicReference(value)) {
        addStepIssue(
          errors,
          context,
          "workflow.artifact.path.dynamic",
          field,
          `Artifact transform ${field} must be a static declared artifact path.`
        );
        continue;
      }
      try {
        normalizeAgentFlowArtifactPath(value);
        continue;
      } catch {
        // Report the shared runtime path contract as a workflow validation issue.
      }
      addStepIssue(
        errors,
        context,
        "workflow.artifact.path.invalid",
        field,
        `Artifact path "${value}" must be repo-relative and stay within the repository.`
      );
    }
  }
}

function normalizedStaticArtifactPath(value: string): string | undefined {
  if (value.length === 0 || isDynamicReference(value)) return undefined;
  try {
    const normalized = normalizeAgentFlowArtifactPath(value);
    return normalized === value ? normalized : undefined;
  } catch {
    return undefined;
  }
}

function validateReviewArtifactPaths(
  workflow: AgentFlowWorkflow,
  contexts: StepContext[],
  errors: AgentFlowWorkflowIssue[]
): void {
  let disagreementUsesResolver = false;
  try {
    const strategy = parseAgentFlowDisagreementPolicy(
      isRecord(workflow.collaboration) ? workflow.collaboration.on_disagreement : undefined
    ).strategy;
    disagreementUsesResolver = strategy === "arbiter" || strategy === "arbiter_then_user" || strategy === "owner_decides";
  } catch {
    // The collaboration validator reports missing or malformed disagreement policies.
  }
  const cyclicReviews = disagreementUsesResolver ? workflowReviewCycleStepIds(workflow) : new Set<string>();
  for (const context of contexts) {
    if (context.type === "parallel" && context.id && cyclicReviews.has(context.id)) {
      const paths = reviewMembers(context.step).flatMap(member =>
        [...stringList(member.artifacts), ...stringList(member.outputs)]);
      if (new Set(paths).size > MAX_AGENT_FLOW_SESSION_INPUTS) {
        addStepIssue(errors, context, "workflow.review.disagreement.inputs.limit", "artifacts",
          `The group resolver may receive at most ${MAX_AGENT_FLOW_SESSION_INPUTS} shared inputs and review outputs.`);
      }
    }
    if (context.type !== "review") continue;
    if (context.step.output !== undefined) {
      addStepIssue(errors, context, "workflow.review.output.unsupported", "output",
        "Reviews must declare their result artifacts in outputs. Remove the singular output field.");
    }
    if (context.step.on_failure !== undefined) {
      addStepIssue(
        errors,
        context,
        "workflow.review.on_failure.unsupported",
        "on_failure",
        "Review steps do not support on_failure policies in this runtime phase."
      );
    }
    const disagreementInputCount = new Set([
      ...stringList(context.step.artifacts),
      ...stringList(context.step.outputs)
    ]).size;
    if (context.id !== undefined && cyclicReviews.has(context.id)
        && disagreementInputCount > MAX_AGENT_FLOW_SESSION_INPUTS) {
      addStepIssue(
        errors,
        context,
        "workflow.review.disagreement.inputs.limit",
        "artifacts",
        `Review disagreement resolvers may receive at most ${MAX_AGENT_FLOW_SESSION_INPUTS} combined artifacts and review outputs.`
      );
    }
    for (const field of ["artifacts", "outputs"] as const) {
      const seen = new Set<string>();
      const values = stringList(context.step[field]);
      if (field === "artifacts" && values.length > MAX_AGENT_FLOW_SESSION_INPUTS) {
        addStepIssue(
          errors,
          context,
          "workflow.review.artifacts.limit",
          field,
          `Reviews may declare at most ${MAX_AGENT_FLOW_SESSION_INPUTS} input artifacts.`
        );
      }
      for (const [index, value] of values.entries()) {
        let normalizedValue = "";
        try {
          normalizedValue = normalizeAgentFlowArtifactPath(value);
        } catch {
          // Report the review-specific artifact contract below.
        }
        if (value.includes("{{") || value.includes("}}") || normalizedValue.length === 0 ||
            normalizedValue !== value.trim()) {
          addStepIssue(
            errors,
            context,
            "workflow.review.artifact.invalid",
            `${field}[${index}]`,
            `Review ${field.slice(0, -1)} "${value}" must be a normalized static repo-relative artifact path.`
          );
          continue;
        }
        if (field === "outputs" && !normalizedValue.endsWith(".json")) {
          addStepIssue(
            errors,
            context,
            "workflow.review.output.type",
            `${field}[${index}]`,
            `Review output "${value}" must use a .json artifact path.`
          );
        }
        if (seen.has(normalizedValue)) {
          addStepIssue(
            errors,
            context,
            "workflow.review.artifact.duplicate",
            `${field}[${index}]`,
            `Review ${field} must not contain duplicate artifact path "${normalizedValue}".`
          );
        }
        seen.add(normalizedValue);
      }
    }
  }
}

function validateCollaborationExchangeContracts(
  contexts: StepContext[],
  errors: AgentFlowWorkflowIssue[]
): void {
  for (const context of contexts) {
    if (context.type !== "consult" && context.type !== "challenge") continue;
    const label = context.type === "consult" ? "Consult" : "Challenge";
    const question = nonEmptyString(context.step.question);
    if (question !== undefined) {
      const questionMarks = [...question].filter((character) => character === "?").length;
      const wordCount = question.split(/\s+/).filter(Boolean).length;
      if (Buffer.byteLength(question, "utf8") > MAX_AGENT_FLOW_COLLABORATION_QUESTION_BYTES) {
        addStepIssue(
          errors, context, `workflow.${context.type}.question.too_large`, "question",
          `${label} question exceeds the ${MAX_AGENT_FLOW_COLLABORATION_QUESTION_BYTES}-byte limit.`
        );
      } else if (question.includes("{{") || question.includes("}}") || questionMarks !== 1 ||
          !question.endsWith("?") || wordCount < 3 || /[\r\n]/.test(question)) {
        addStepIssue(
          errors, context, `workflow.${context.type}.question.vague`, "question",
          `${label} question must be one static, specific question ending in a single question mark.`
        );
      }
    }
    for (const field of ["from", "to"] as const) {
      const actor = nonEmptyString(context.step[field]);
      if (actor !== undefined && isDynamicReference(actor)) {
        addStepIssue(
          errors, context, `workflow.${context.type}.${field}.dynamic`, field,
          `${label} ${field} session must be static so the exchange and authority are inspectable.`
        );
      }
    }
    if (context.type === "consult" && context.step.blocking === undefined) {
      addStepIssue(
        errors, context, "workflow.consult.blocking.required", "blocking",
        "Consult must declare an explicit boolean blocking flag."
      );
    }
    if (context.step.on_failure !== undefined) {
      addStepIssue(
        errors, context, `workflow.${context.type}.on_failure.unsupported`, "on_failure",
        `${label} steps do not support on_failure policies in this runtime phase.`
      );
    }
    const output = nonEmptyString(context.step.output);
    if (output !== undefined) {
      let normalized = "";
      try {
        normalized = normalizeAgentFlowArtifactPath(output);
      } catch {
        // Emit the exchange-specific contract error below.
      }
      if (context.step.output !== output || output.includes("{{") || output.includes("}}")
          || normalized.length === 0 || normalized !== output || !output.endsWith(".json")) {
        addStepIssue(
          errors, context, `workflow.${context.type}.output.invalid`, "output",
          `${label} output must use a normalized static .json artifact path.`
        );
      }
    }
    const artifacts = Array.isArray(context.step.artifacts)
      ? context.step.artifacts.filter((artifact): artifact is string => typeof artifact === "string")
      : [];
    if (artifacts.length > MAX_AGENT_FLOW_SESSION_INPUTS) {
      addStepIssue(
        errors, context, `workflow.${context.type}.artifacts.limit`, "artifacts",
        `${label} may declare at most ${MAX_AGENT_FLOW_SESSION_INPUTS} input artifacts.`
      );
    }
    const seen = new Set<string>();
    artifacts.forEach((artifact, index) => {
      let normalized = "";
      try {
        normalized = normalizeAgentFlowArtifactPath(artifact);
      } catch {
        // Emit the exchange-specific contract error below.
      }
      const invalid = artifact !== artifact.trim() || artifact.includes("{{") || artifact.includes("}}")
        || normalized.length === 0 || normalized !== artifact;
      if (invalid) {
        addStepIssue(
          errors, context, `workflow.${context.type}.artifact.invalid`, `artifacts[${index}]`,
          `${label} artifact "${artifact}" must be a normalized static repo-relative artifact path.`
        );
      } else if (seen.has(normalized)) {
        addStepIssue(
          errors, context, `workflow.${context.type}.artifact.duplicate`, `artifacts[${index}]`,
          `${label} artifacts must not contain duplicate path "${normalized}".`
        );
      }
      if (!invalid) seen.add(normalized);
    });
  }
}

function validateApprovals(contexts: StepContext[], errors: AgentFlowWorkflowIssue[]): void {
  for (const context of contexts) {
    if (context.type !== "manual_gate") {
      continue;
    }

    const options = stringList(context.step.options);
    const hasEscape = options.some((option) => ["cancel", "cancelled", "pause", "paused", "reject"].includes(option));

    if (!hasEscape) {
      addStepIssue(
        errors,
        context,
        "workflow.approval.deadlock",
        "options",
        "Manual gate needs a pause, paused, cancel, cancelled, or reject outcome so the workflow cannot wait forever."
      );
    }
  }
}

function validateApprovalInvalidation(
  workflow: AgentFlowWorkflow,
  contexts: StepContext[],
  errors: AgentFlowWorkflowIssue[]
): void {
  if (workflow.approvals === undefined) return;
  if (!isRecord(workflow.approvals)) {
    errors.push({
      code: "workflow.approvals.invalid",
      path: "approvals",
      message: "Approval invalidation must be a mapping keyed by approval step ID."
    });
    return;
  }

  const approvalSteps = new Map(contexts
    .filter((context) => context.type === "approval" && context.id !== undefined)
    .map((context) => [context.id!, context]));
  for (const [approvalId, value] of Object.entries(workflow.approvals)) {
    const basePath = `approvals.${approvalId}`;
    const context = approvalSteps.get(approvalId);
    if (context === undefined) {
      errors.push({
        code: "workflow.approvals.step.undeclared",
        path: basePath,
        message: `Approval invalidation key ${JSON.stringify(approvalId)} must name a declared approval step.`
      });
    }
    if (!isRecord(value)) {
      errors.push({
        code: "workflow.approvals.invalid",
        path: basePath,
        message: `Approval invalidation for ${JSON.stringify(approvalId)} must be a mapping.`
      });
      continue;
    }
    for (const field of Object.keys(value)) {
      if (field !== "invalidated_by") {
        errors.push({
          code: "workflow.approvals.field.unsupported",
          path: `${basePath}.${field}`,
          message: `Approval invalidation field ${JSON.stringify(field)} is not supported.`
        });
      }
    }
    const invalidatedBy = value.invalidated_by;
    if (!Array.isArray(invalidatedBy) || invalidatedBy.length === 0) {
      errors.push({
        code: "workflow.approvals.invalidated_by.invalid",
        path: `${basePath}.invalidated_by`,
        message: "Approval invalidated_by must be a non-empty list of normalized static repo-relative artifact paths."
      });
      continue;
    }
    const seen = new Set<string>();
    invalidatedBy.forEach((entry, index) => {
      const path = `${basePath}.invalidated_by[${index}]`;
      const normalized = typeof entry === "string" ? normalizedStaticArtifactPath(entry) : undefined;
      if (normalized === undefined) {
        errors.push({
          code: "workflow.approvals.invalidated_by.invalid",
          path,
          message: `Approval invalidation artifact ${JSON.stringify(entry)} must be a normalized static repo-relative path.`
        });
        return;
      }
      if (seen.has(normalized)) {
        errors.push({
          code: "workflow.approvals.invalidated_by.duplicate",
          path,
          message: `Approval invalidated_by must not contain duplicate path ${JSON.stringify(normalized)}.`
        });
      }
      if (normalized === AGENT_FLOW_FINAL_SUMMARY_PATH) {
        errors.push({
          code: "workflow.approvals.invalidated_by.reserved",
          path,
          message: `Approval invalidated_by cannot watch runtime-managed artifact ${JSON.stringify(normalized)}.`
        });
      }
      seen.add(normalized);
    });
    if (context !== undefined) {
      const output = typeof context.step.output === "string"
        ? normalizedStaticArtifactPath(context.step.output)
        : defaultAgentFlowApprovalOutputPath(approvalId);
      if (output !== undefined && seen.has(output)) {
        errors.push({
          code: "workflow.approvals.invalidated_by.output_collision",
          path: `${basePath}.invalidated_by`,
          stepId: approvalId,
          message: `Approval ${JSON.stringify(approvalId)} cannot be invalidated by its own output ${JSON.stringify(output)}.`
        });
      }
    }
  }
}

function validateParallelWriters(
  workflow: AgentFlowWorkflow,
  contexts: StepContext[],
  errors: AgentFlowWorkflowIssue[]
): void {
  for (const context of contexts) {
    if (context.type !== "parallel") {
      continue;
    }

    const children = parallelChildren(context);

    if (children.length === 0) {
      continue;
    }

    const outputs = new Set<string>();
    const scopedBranches: Array<{ id: string; writers: WriterScope[]; field: string }> = [];
    const writerFields: string[] = [];
    let writerBranchCount = 0;

    for (const { child, path, field } of children) {
      for (const output of new Set(nestedStepOutputs(child as AgentFlowWorkflowStep))) {
        const outputKey = normalizeArtifactPath(output);

        if (outputs.has(outputKey) && !parallelOverlapAllowed(context.step)) {
          addStepIssue(
            errors,
            context,
            "workflow.parallel.output.overlap",
            field,
            `Parallel branches both write artifact "${output}" without allow_overlap: true and a conflict policy.`
          );
        }

        outputs.add(outputKey);
      }

      validateParallelFileScopeEntries(child as AgentFlowWorkflowStep, path, context, errors);
      const writerScopes = collectWriterScopes(child as AgentFlowWorkflowStep, workflow, path);

      if (writerScopes.length > 0) {
        writerBranchCount += 1;
        writerFields.push(field);
      }

      for (const writer of writerScopes) {
        if (writer.includeLayers.length === 0) {
          errors.push({
            code: "workflow.parallel.file_scope.required",
            message: `Parallel writer session "${writer.session}" requires a non-empty effective file_scope.include list from policies.file_scope, the session, or the parallel operation.`,
            path: `${writer.path}.file_scope.include`,
            ...(context.id === undefined ? {} : { stepId: context.id })
          });
        }
      }

      if (writerScopes.some((writer) => writer.includeLayers.length > 0)) {
        scopedBranches.push({ id: nonEmptyString(child.id) ?? "unnamed", writers: writerScopes, field });
      }
    }

    if (workflow.style === "pipeline" && writerBranchCount > 1) {
      addStepIssue(
        errors,
        context,
        "workflow.pipeline.parallel_writers",
        writerFields.at(-1) ?? "branches",
        "Pipeline workflows cannot run multiple file-writing sessions in parallel."
      );
    }

    for (let leftIndex = 0; leftIndex < scopedBranches.length; leftIndex += 1) {
      for (let rightIndex = leftIndex + 1; rightIndex < scopedBranches.length; rightIndex += 1) {
        const left = scopedBranches[leftIndex];
        const right = scopedBranches[rightIndex];
        const overlap = firstWriterScopeOverlap(left.writers, right.writers);

        if (overlap && !parallelOverlapAllowed(context.step)) {
          addStepIssue(
            errors,
            context,
            "workflow.parallel.file_scope.overlap",
            right.field,
            `Parallel branches "${left.id}" and "${right.id}" have overlapping file scopes (${overlap[0]} and ${overlap[1]}).`
          );
        }
      }
    }
  }
}

export function validHandoffSessions(workflow: AgentFlowWorkflow, step: AgentFlowWorkflowStep): boolean {
  const from = normalizedTarget(step.from);
  const to = normalizedTarget(step.to);
  return !!from && !!to && from !== to && Object.hasOwn(workflow.sessions ?? {}, from) && Object.hasOwn(workflow.sessions ?? {}, to);
}

function supportedPauseOrFailPolicy(step: AgentFlowWorkflowStep): boolean {
  const policy = step.on_failure;
  return policy === undefined || (isRecord(policy) && Object.keys(policy).length === 1 &&
    ["pause", "fail"].includes(nonEmptyString(policy.then) ?? ""));
}

function validateParallelContracts(
  workflow: AgentFlowWorkflow,
  contexts: StepContext[],
  errors: AgentFlowWorkflowIssue[]
): void {
  for (const context of contexts) {
    if (context.type !== "parallel") continue;
    if (isReviewBoundary(context.step) && !supportedPauseOrFailPolicy(context.step)) {
      addStepIssue(errors, context, "workflow.parallel.failure.unsupported", "on_failure",
        "Parallel reviews support only on_failure.then set to pause or fail.");
    }

    if (workflow.style === "collaborative") {
      const strategy = nonEmptyString(context.step.strategy);
      if (strategy === undefined) {
        addStepIssue(
          errors,
          context,
          "workflow.parallel.strategy.required",
          "strategy",
          "Collaborative parallel steps must explicitly declare strategy: fail_fast."
        );
      } else if (strategy !== "fail_fast" || context.step.strategy !== strategy) {
        addStepIssue(
          errors,
          context,
          "workflow.parallel.strategy.unsupported",
          "strategy",
          "Collaborative parallel strategy must be exactly fail_fast."
        );
      }
    }

    if (context.step.allow_overlap !== undefined && typeof context.step.allow_overlap !== "boolean") {
      addStepIssue(
        errors,
        context,
        "workflow.parallel.allow_overlap.invalid",
        "allow_overlap",
        "Parallel allow_overlap must be a boolean when declared."
      );
    }

    if (context.step.conflict_policy !== undefined) {
      const policy = context.step.conflict_policy;
      const valid = nonEmptyString(policy) !== undefined ||
        (isRecord(policy) && Object.keys(policy).length > 0);
      if (!valid) {
        addStepIssue(
          errors,
          context,
          "workflow.parallel.conflict_policy.invalid",
          "conflict_policy",
          "Parallel conflict_policy must be a non-empty strategy name or mapping when declared."
        );
      }
    }
  }
}

function validateParallelFileScopeEntries(
  step: AgentFlowWorkflowStep,
  path: string,
  parallel: StepContext,
  errors: AgentFlowWorkflowIssue[]
): void {
  if (step.file_scope !== undefined && !isRecord(step.file_scope)) {
    errors.push({
      code: "workflow.parallel.file_scope.invalid",
      message: "Parallel file_scope must be a mapping.",
      path: `${path}.file_scope`,
      ...(parallel.id === undefined ? {} : { stepId: parallel.id })
    });
  } else if (isRecord(step.file_scope) && step.file_scope.include !== undefined) {
    const include = step.file_scope.include;

    if (!Array.isArray(include) || !include.every((entry) => nonEmptyString(entry) !== undefined)) {
      errors.push({
        code: "workflow.parallel.file_scope.invalid",
        message: "Parallel file_scope.include must be a list of non-empty strings.",
        path: `${path}.file_scope.include`,
        ...(parallel.id === undefined ? {} : { stepId: parallel.id })
      });
    } else {
      validateRepoRelativeScopePatterns(
        include as string[],
        `${path}.file_scope.include`,
        errors,
        parallel.id
      );
    }
  }

  for (const field of nestedExecutionFields(step)) {
    const nested = step[field];

    if (Array.isArray(nested)) {
      nested.forEach((entry, index) => {
        if (isRecord(entry)) {
          validateParallelFileScopeEntries(
            entry as AgentFlowWorkflowStep,
            `${path}.${field}[${index}]`,
            parallel,
            errors
          );
        }
      });
    }
  }

  const failureRoute = isRecord(step.on_failure) && isRecord(step.on_failure.route_to)
    ? step.on_failure.route_to
    : undefined;
  if (failureRoute !== undefined) {
    validateParallelFileScopeEntries(
      failureRoute as AgentFlowWorkflowStep,
      `${path}.on_failure.route_to`,
      parallel,
      errors
    );
  }
}

function collectWriterScopes(
  step: AgentFlowWorkflowStep,
  workflow: AgentFlowWorkflow,
  path: string,
  inheritedScopes: AgentFlowYamlMapping[] = []
): WriterScope[] {
  const ownScope = isRecord(step.file_scope) ? step.file_scope : undefined;
  const operationScopes = ownScope === undefined ? inheritedScopes : [...inheritedScopes, ownScope];
  const session = nonEmptyString(step.session);
  const sessionDefinition = session === undefined ? undefined : workflow.sessions?.[session];
  const sessionScope = isRecord(sessionDefinition) && isRecord(sessionDefinition.file_scope)
    ? sessionDefinition.file_scope
    : undefined;
  const globalScope = isRecord(workflow.policies) && isRecord(workflow.policies.file_scope)
    ? workflow.policies.file_scope
    : undefined;
  const scopes = [globalScope, sessionScope, ...operationScopes].filter(
    (scope): scope is AgentFlowYamlMapping => scope !== undefined
  );
  const includeLayers = scopes.map((scope) => stringList(scope.include)).filter((layer) => layer.length > 0);
  const exclusions = scopes.flatMap((scope) => stringList(scope.exclude));
  const writers = session !== undefined && sessionCanModifyFiles(workflow.sessions?.[session])
    ? [{ session, includeLayers, exclusions, path }]
    : [];

  for (const field of nestedExecutionFields(step)) {
    const nested = step[field];
    if (Array.isArray(nested)) {
      nested.forEach((entry, index) => {
        if (isRecord(entry)) {
          writers.push(...collectWriterScopes(
            entry as AgentFlowWorkflowStep,
            workflow,
            `${path}.${field}[${index}]`,
            operationScopes
          ));
        }
      });
    }
  }

  const failureRoute = isRecord(step.on_failure) && isRecord(step.on_failure.route_to)
    ? step.on_failure.route_to
    : undefined;
  if (failureRoute !== undefined) {
    writers.push(...collectWriterScopes(
      failureRoute as AgentFlowWorkflowStep,
      workflow,
      `${path}.on_failure.route_to`,
      operationScopes
    ));
  }

  return writers;
}

function parallelChildren(context: StepContext): Array<{ child: AgentFlowYamlMapping; path: string; field: string }> {
  const children: Array<{ child: AgentFlowYamlMapping; path: string; field: string }> = [];

  for (const field of ["branches", "body", "steps"]) {
    const entries = context.step[field];

    if (!Array.isArray(entries)) {
      continue;
    }

    entries.forEach((entry, index) => {
      if (isRecord(entry)) {
        children.push({ child: entry, path: `${context.path}.${field}[${index}]`, field });
      }
    });
  }

  return children;
}

function validateCollaborativeReviewBounds(
  workflow: AgentFlowWorkflow,
  contexts: StepContext[],
  errors: AgentFlowWorkflowIssue[]
): void {
  if (workflow.style !== "collaborative" || !contexts.some((context) => context.type === "review")) {
    return;
  }

  const cyclicReviewIds = workflowReviewCycleStepIds(workflow);
  const cyclicReviews = contexts.filter((context) =>
    context.type === "review" && context.id !== undefined && cyclicReviewIds.has(context.id)
  );

  if (cyclicReviews.length === 0) {
    return;
  }

  const collaboration = isRecord(workflow.collaboration) ? workflow.collaboration : undefined;

  if (collaboration?.on_disagreement === undefined) {
    errors.push({
      code: "workflow.collaboration.on_disagreement.required",
      message: "Collaborative review cycles must declare collaboration.on_disagreement with a terminal strategy.",
      path: "collaboration.on_disagreement"
    });
  }

  if (!(typeof collaboration?.max_review_cycles === "number" && collaboration.max_review_cycles > 0)) {
    errors.push({
      code: "workflow.collaboration.review_cycles.unbounded",
      message: "Collaborative review cycles must declare a positive collaboration.max_review_cycles bound.",
      path: "collaboration.max_review_cycles"
    });
  }

  let policy;
  try {
    policy = parseAgentFlowDisagreementPolicy(collaboration?.on_disagreement);
  } catch {
    return;
  }
  if (policy.strategy !== "owner_decides") return;
  for (const context of contexts) {
    if (context.type !== "parallel" || !context.id || !cyclicReviewIds.has(context.id)) continue;
    const owners = new Set(reviewMembers(context.step).map(member => nonEmptyString(member.subject)));
    if (owners.size !== 1) {
      addStepIssue(errors, context, "workflow.collaboration.on_disagreement.owner.ambiguous", "subject",
        "Parallel reviews with owner_decides must name the same subject.");
    }
  }
  for (const context of cyclicReviews) {
    const ownerId = nonEmptyString(context.step.subject);
    const owner = ownerId === undefined ? undefined : workflow.sessions?.[ownerId];
    if (!isRecord(owner)) continue;
    if (!isRecord(owner.authority)
        || owner.authority.can_approve !== true
        || owner.authority.can_request_changes !== true) {
      addStepIssue(
        errors,
        context,
        "workflow.collaboration.on_disagreement.owner.authority.required",
        "subject",
        `Review owner session ${JSON.stringify(ownerId)} must explicitly declare can_approve and can_request_changes authority to resolve disagreements.`
      );
    }
  }
}

function lintFrontierBudgets(
  workflow: AgentFlowWorkflow,
  warnings: AgentFlowWorkflowIssue[],
  providerKind?: AgentFlowProviderKindResolver
): void {
  const frontierSessions = Object.entries(workflow.sessions ?? {})
    .filter(([, session]) => isRecord(session) && isAgentFlowFrontierProvider(session.provider, providerKind))
    .map(([name]) => name);
  const limits = isRecord(workflow.limits) ? workflow.limits : undefined;

  if (frontierSessions.length > 0 && !(typeof limits?.max_frontier_calls === "number" && limits.max_frontier_calls > 0)) {
    warnings.push({
      code: "workflow.lint.frontier.unbounded",
      message: `Frontier sessions (${frontierSessions.join(", ")}) are configured without a positive limits.max_frontier_calls budget.`,
      path: "limits.max_frontier_calls"
    });
  }
}

function lintReviewCycles(workflow: AgentFlowWorkflow, warnings: AgentFlowWorkflowIssue[]): void {
  const collaboration = isRecord(workflow.collaboration) ? workflow.collaboration : undefined;

  if (typeof collaboration?.max_review_cycles === "number" && collaboration.max_review_cycles > 5) {
    warnings.push({
      code: "workflow.lint.review_cycles.high",
      message: "Collaborative review cycles above 5 are difficult to reason about and can consume excessive model budget.",
      path: "collaboration.max_review_cycles"
    });
  }
}

function lintCommands(contexts: StepContext[], warnings: AgentFlowWorkflowIssue[]): void {
  for (const context of contexts) {
    const riskyReason = context.type === "command" && typeof context.step.command === "string"
      ? riskyShellReason(context.step.command)
      : undefined;

    if (riskyReason) {
      addStepIssue(
        warnings,
        context,
        "workflow.lint.command.risky",
        "command",
        `Command needs explicit review because it ${riskyReason}.`
      );
    }

    const modelFacing = ["challenge", "consult", "handoff", "review", "session_request"].includes(context.type ?? "")
      || context.type === "approval" && nonEmptyString(context.step.reviewer) !== "human";

    if (context.type !== "command" && !modelFacing) {
      continue;
    }

    const secretCandidates = [
      ...nestedStrings(context.step.inputs).map((value) => ({ value, field: "inputs" })),
      ...(modelFacing
        ? nestedStrings(context.step.artifacts).map((value) => ({ value, field: "artifacts" }))
        : []),
      ...(context.type === "session_request" && nonEmptyString(context.step.prompt) !== undefined
        ? [{ value: String(context.step.prompt), field: "prompt" }]
        : []),
      ...(context.type === "session_request"
        ? nestedStrings(context.step.context).map((value) => ({ value, field: "context" }))
        : []),
      ...(["challenge", "consult"].includes(context.type ?? "") && nonEmptyString(context.step.question) !== undefined
        ? [{ value: String(context.step.question), field: "question" }]
        : [])
    ];

    for (const { value: input, field } of secretCandidates) {
      if (agentFlowPathLooksSensitive(input)) {
        addStepIssue(
          warnings,
          context,
          "workflow.lint.secret.input",
          field,
          `Input "${input}" looks secret-bearing and should not be passed to a command or model without redaction.`
        );
      }
    }
  }
}

function lintComplexity(contexts: StepContext[], warnings: AgentFlowWorkflowIssue[]): void {
  if (contexts.length > 12) {
    warnings.push({
      code: "workflow.lint.steps.complex",
      message: `Workflow contains ${contexts.length} steps; consider extracting a nested workflow or simplifying branches.`,
      path: "steps"
    });
  }

  const maxDepth = contexts.reduce((depth, context) => Math.max(depth, context.depth), 0);

  if (maxDepth > 2) {
    warnings.push({
      code: "workflow.lint.nesting.complex",
      message: `Workflow nesting depth is ${maxDepth}; deeply nested control flow is difficult to inspect and recover.`,
      path: "steps"
    });
  }
}

function lintArtifactOverwrites(
  steps: AgentFlowWorkflowStep[],
  contexts: StepContext[],
  warnings: AgentFlowWorkflowIssue[]
): void {
  const producers = new Map<string, StepContext[]>();
  const seenOutputs = new Map<string, StepContext>();
  const dominators = controlFlowDominators(steps, contexts);

  for (const context of contexts) {
    for (const { output, outputContext } of stepOutputContexts(context)) {
      const outputKey = normalizeArtifactPath(output);
      producers.set(outputKey, [...(producers.get(outputKey) ?? []), outputContext]);
    }
  }

  for (const context of contexts) {
    lintDirectParallelBranchInputs(
      context, contexts, producers, dominators, warnings
    );
    lintConditionArtifactInputs(
      context, contexts, producers, dominators, warnings
    );

    for (const input of stepInputs(context.step)) {
      const inputKey = normalizeArtifactPath(input);
      const available = (producers.get(inputKey) ?? []).some((producer) =>
        producer.path !== context.path && artifactProducerAvailable(producer, context, contexts, dominators)
      );

      if (!isDynamicReference(input) && !available) {
        addStepIssue(
          warnings,
          context,
          "workflow.lint.artifact.read_before_write",
          inputField(context.step),
          `Artifact "${input}" is read before any step produces it.`
        );
      }
    }

    for (const { output, outputContext } of stepOutputContexts(context)) {
      const outputKey = normalizeArtifactPath(output);
      const previous = seenOutputs.get(outputKey);

      if (previous && outputContext.step.overwrite !== true) {
        addStepIssue(
          warnings,
          outputContext,
          "workflow.lint.artifact.overwrite",
          outputField(outputContext.step),
          `Artifact "${output}" is produced more than once; declare overwrite intent and approval invalidation where appropriate.`
        );
      }

      seenOutputs.set(outputKey, outputContext);
    }
  }
}

function lintConditionArtifactInputs(
  context: StepContext,
  contexts: StepContext[],
  producers: Map<string, StepContext[]>,
  dominators: Map<string, Set<string>>,
  warnings: AgentFlowWorkflowIssue[]
): void {
  if (context.type !== "condition") return;
  const expressions: Array<{ value: AgentFlowYamlValue | undefined; path: string }> = [
    { value: context.step.if, path: `${context.path}.if` }
  ];
  if (Array.isArray(context.step.branches)) {
    context.step.branches.forEach((branch, index) => {
      if (isRecord(branch)) expressions.push({ value: branch.if, path: `${context.path}.branches[${index}].if` });
    });
  }

  for (const expression of expressions) {
    const source = nonEmptyString(expression.value);
    if (source === undefined || agentFlowConditionExpressionError(source) !== undefined) continue;
    for (const reference of agentFlowConditionReferences(source)) {
      if (reference.scope !== "artifacts") continue;
      const candidates = [...producers.keys()]
        .map((key) => ({ key, alias: agentFlowConditionArtifactAlias(key) }))
        .filter(({ alias }) => reference.segments.slice(0, alias.length).join(".") === alias.join("."));
      const longest = candidates.reduce((length, candidate) => Math.max(length, candidate.alias.length), 0);
      const available = candidates
        .filter((candidate) => candidate.alias.length === longest)
        .some((candidate) => (producers.get(candidate.key) ?? []).some((producer) =>
          producer.path !== context.path && artifactProducerAvailable(producer, context, contexts, dominators)
        ));
      if (!available) {
        warnings.push({
          code: "workflow.lint.artifact.read_before_write",
          message: `Artifact reference "artifacts.${reference.segments.join(".")}" is read before any step produces it.`,
          path: expression.path,
          ...(context.id === undefined ? {} : { stepId: context.id })
        });
      }
    }
  }
}

function lintDirectParallelBranchInputs(
  context: StepContext,
  contexts: StepContext[],
  producers: Map<string, StepContext[]>,
  dominators: Map<string, Set<string>>,
  warnings: AgentFlowWorkflowIssue[]
): void {
  if (context.type !== "parallel" || !Array.isArray(context.step.branches)) {
    return;
  }

  context.step.branches.forEach((branch, index) => {
    if (!isRecord(branch)) {
      return;
    }

    const branchContext: StepContext = {
      step: branch as AgentFlowWorkflowStep,
      path: `${context.path}.branches[${index}]`,
      depth: context.depth + 1,
      id: nonEmptyString(branch.id),
      type: undefined
    };

    for (const input of stepInputs(branchContext.step)) {
      const available = (producers.get(normalizeArtifactPath(input)) ?? []).some((producer) =>
        producer.path !== branchContext.path && artifactProducerAvailable(producer, branchContext, contexts, dominators)
      );

      if (!isDynamicReference(input) && !available) {
        addStepIssue(
          warnings,
          branchContext,
          "workflow.lint.artifact.read_before_write",
          inputField(branchContext.step),
          `Artifact "${input}" is read before any step produces it.`
        );
      }
    }
  });
}

function stepOutputContexts(context: StepContext): Array<{ output: string; outputContext: StepContext }> {
  const outputs = stepOutputs(context.step).map((output) => ({ output, outputContext: context }));

  if (context.type !== "parallel" || !Array.isArray(context.step.branches)) {
    return outputs;
  }

  context.step.branches.forEach((branch, index) => {
    if (!isRecord(branch)) {
      return;
    }

    const outputContext: StepContext = {
      step: branch as AgentFlowWorkflowStep,
      path: `${context.path}.branches[${index}]`,
      depth: context.depth + 1,
      id: nonEmptyString(branch.id),
      type: undefined
    };

    outputs.push(...stepOutputs(outputContext.step).map((output) => ({ output, outputContext })));
  });

  return outputs;
}

function artifactProducerAvailable(
  producer: StepContext,
  consumer: StepContext,
  contexts: StepContext[],
  dominators: Map<string, Set<string>>
): boolean {
  const producerMemberships = parallelBranchMembership(producer.path, contexts);
  const consumerMemberships = parallelBranchMembership(consumer.path, contexts);
  const consumerMembership = new Map(consumerMemberships
    .map(({ parallelPath, branchIndex }) => [parallelPath, branchIndex]));

  const sameExecutionBranch = producerMemberships.every(({ parallelPath, branchIndex }) => {
    const consumerBranch = consumerMembership.get(parallelPath);
    return consumerBranch === undefined || consumerBranch === branchIndex;
  });

  if (!sameExecutionBranch) {
    return false;
  }

  const producerId = artifactControlFlowAnchor(producer, producerMemberships, consumerMemberships, dominators);
  const consumerId = artifactControlFlowAnchor(consumer, consumerMemberships, producerMemberships, dominators);

  if (producerId !== undefined && consumerId !== undefined) {
    return dominators.get(consumerId)?.has(producerId) === true;
  }

  return true;
}

interface ParallelBranchMembership {
  parallelPath: string;
  parallelId?: string;
  branchIndex: number;
}

function parallelBranchMembership(path: string, contexts: StepContext[]): ParallelBranchMembership[] {
  const memberships: ParallelBranchMembership[] = [];

  for (const parallel of contexts.filter((context) => context.type === "parallel")) {
    for (const field of ["branches", "body", "steps"]) {
      const prefix = `${parallel.path}.${field}[`;
      if (!path.startsWith(prefix)) {
        continue;
      }

      const match = /^(\d+)]/.exec(path.slice(prefix.length));
      if (match !== null) {
        memberships.push({ parallelPath: parallel.path, parallelId: parallel.id, branchIndex: Number(match[1]) });
      }
    }
  }

  return memberships;
}

function artifactControlFlowAnchor(
  context: StepContext,
  memberships: ParallelBranchMembership[],
  otherMemberships: ParallelBranchMembership[],
  dominators: Map<string, Set<string>>
): string | undefined {
  if (context.id !== undefined && dominators.has(context.id)) {
    const leavesParallel = [...memberships].reverse().find((membership) =>
      !otherMemberships.some((other) => other.parallelPath === membership.parallelPath)
    );
    return leavesParallel?.parallelId ?? context.id;
  }

  return memberships.at(-1)?.parallelId ?? context.id;
}

function sessionReferenceFields(type: string | undefined): string[] {
  switch (type) {
    case "session_request":
      return ["session"];
    case "consult":
    case "challenge":
    case "handoff":
      return ["from", "to"];
    case "review":
      return ["reviewer", "subject"];
    case "approval":
      return ["reviewer"];
    case "decision_record":
      return ["owner"];
    default:
      return [];
  }
}

function artifactInputs(step: AgentFlowWorkflowStep): string[] {
  return ["approval", "challenge", "consult", "decision_record", "review", "handoff", "external_action"].includes(nonEmptyString(step.type) ?? "")
    ? stringList(step.artifacts)
    : [];
}

function stepInputs(step: AgentFlowWorkflowStep): string[] {
  const inputs = nestedStrings(step.inputs);
  const input = nonEmptyString(step.input);
  return [...inputs, ...(input === undefined ? [] : [input]), ...artifactInputs(step)];
}

function stepOutputs(step: AgentFlowWorkflowStep): string[] {
  const specialized = nonEmptyString(step.type) === "approval" || nonEmptyString(step.type) === "decision_record";
  const outputs = specialized ? [] : stringList(step.outputs);
  const output = nonEmptyString(step.output);
  const saveAs = nonEmptyString(step.type) === "input_request" ? nonEmptyString(step.save_as) : undefined;
  const stepId = nonEmptyString(step.id);
  const generated = output === undefined && stepId !== undefined
    ? nonEmptyString(step.type) === "approval" ? defaultAgentFlowApprovalOutputPath(stepId)
      : nonEmptyString(step.type) === "decision_record" ? defaultAgentFlowDecisionRecordPath(stepId) : undefined
    : undefined;
  return [...outputs, ...(output === undefined ? generated === undefined ? [] : [generated] : [output]), ...(saveAs === undefined ? [] : [saveAs])];
}

function nestedStepOutputs(step: AgentFlowWorkflowStep): string[] {
  const nested = nestedExecutionFields(step).map((field) => step[field]).flatMap((entries) => Array.isArray(entries)
    ? entries.filter(isRecord).flatMap((entry) => nestedStepOutputs(entry as AgentFlowWorkflowStep))
    : []);
  return [...stepOutputs(step), ...nested];
}

function inputField(step: AgentFlowWorkflowStep): string {
  if (nonEmptyString(step.input) !== undefined) {
    return "input";
  }
  return artifactInputs(step).length > 0 ? "artifacts" : "inputs";
}

function outputField(step: AgentFlowWorkflowStep): string {
  if (nonEmptyString(step.output) !== undefined) {
    return "output";
  }
  return nonEmptyString(step.type) === "input_request" && nonEmptyString(step.save_as) !== undefined ? "save_as" : "outputs";
}

function directTargets(step: AgentFlowWorkflowStep): string[] {
  const targets = successRoutes(step);
  const failure = step.on_failure;
  if (!isRecord(failure) || step.type === "result" || step.type === "manual_gate") return targets;
  // Direct failure policies are never named routes. Recovery handlers
  // resolve named routes first, including a return to the failed step.
  for (const handler of [failure.on_remediated, failure.on_unresolved]) {
    if (!isRecord(handler)) continue;
    const target = nonEmptyString(handler.return_to) ?? nonEmptyString(handler.then);
    if (target && !isDynamicReference(target)) targets.push(target);
  }
  return targets;
}

function buildControlFlowGraph(
  contexts: StepContext[],
  execution?: ReturnType<typeof executionReachability>
): Map<string, string[]> {
  const idCounts = new Map<string, number>();
  contexts.forEach((context) => {
    if (context.id !== undefined) {
      idCounts.set(context.id, (idCounts.get(context.id) ?? 0) + 1);
    }
  });
  const ids = new Set([...idCounts].filter(([, count]) => count === 1).map(([id]) => id));
  const siblings = new Map<string, Array<{ index: number; id: string }>>();

  for (const context of contexts) {
    const match = /^(.*)\[(\d+)]$/.exec(context.path);

    if (match && context.id !== undefined && ids.has(context.id)) {
      const entries = siblings.get(match[1]) ?? [];
      entries.push({ index: Number(match[2]), id: context.id });
      siblings.set(match[1], entries);
    }
  }

  const fallthrough = new Map<string, string>();
  for (const entries of siblings.values()) {
    entries.sort((left, right) => left.index - right.index);
    entries.slice(0, -1).forEach((entry, index) => fallthrough.set(entry.id, entries[index + 1].id));
  }

  return new Map(contexts.flatMap((context) => {
    if (context.id === undefined || !ids.has(context.id)) {
      return [];
    }

    const nestedEntries = nestedStepLists(context.step, context.path).flatMap(({ entries }) => {
      const first = entries.find(isRecord);
      const id = first === undefined ? undefined : nonEmptyString(first.id);
      return id !== undefined && ids.has(id) ? [id] : [];
    });
    // Use actual loop body exits. Keep the structural entries
    // for parallel branches without their own independent execution route.
    if (execution?.reachable.has(context.id)) {
      const edges = execution.graph.get(context.id)!;
      return [[context.id, [...new Set([...edges, ...nestedEntries])]] as const];
    }
    const { targets, canAdvance } = stepControlRoutes(context.step, ids);
    const explicit = [...targets.filter(target => ids.has(target)), ...nestedEntries];
    const next = canAdvance ? fallthrough.get(context.id) : undefined;
    return [[context.id, [...new Set(next === undefined ? explicit : [...explicit, next])]] as const];
  }));
}

// Validation and simulation can describe operations that this executor cannot schedule.
// Consider both condition arms, nested bodies, recovery routes and the continuation
// behind a successful pause. A jump directly to a branch does not enter its container.
export function executionBlockers(workflow: AgentFlowWorkflow): string[] {
  return executionPreflight(workflow).blockers;
}

export function executionPreflight(workflow: AgentFlowWorkflow) {
  const contexts = collectStepContexts(workflow.steps);
  const reachableGroups = new Set<string>();
  const blockers: string[] = [];
  if (!contexts.some(({ type }) => type === "parallel" || type === "handoff")) return { blockers, reachableGroups };
  contexts.push(...collectDirectParallelBranchContexts(workflow.steps).filter(entry => entry.type !== undefined));
  const reviewChildren = new Set(contexts.flatMap(({ type, step }) =>
    type === "parallel" && executableReviewGroup(workflow, step)
      ? reviewMembers(step).map(child => String(child.id).trim()) : []));
  const { reachable, untypedFallthrough } = executionReachability(workflow.steps);
  for (const source of untypedFallthrough) {
    blockers.push(`Workflow ${workflow.name} step ${source} falls through to an untyped parallel branch. This path is simulation-only.`);
  }
  for (const { step, type, id } of contexts) {
    if (!id || !reachable.has(id)) continue;
    if (type === "parallel") reachableGroups.add(id);
    if ((type === "parallel" && !executableReviewGroup(workflow, step)) ||
        (type === "handoff" && (step.output !== undefined || step.outputs !== undefined ||
          !supportedPauseOrFailPolicy(step) || !Array.isArray(step.artifacts) || !step.artifacts.length ||
          !step.artifacts.every(isNormalizedStaticAgentFlowArtifactPath) || !validHandoffSessions(workflow, step)))) {
      blockers.push(`Workflow ${workflow.name} step ${id} (${type}) is simulation-only.`);
    }
    const routes = directTargets(step);
    for (const target of routes) {
      if (reviewChildren.has(target)) blockers.push(`Route to the review group instead of its member ${target}.`);
    }
  }
  return { blockers: [...new Set(blockers)], reachableGroups };
}

function controlFlowDominators(steps: AgentFlowWorkflowStep[], contexts: StepContext[]): Map<string, Set<string>> {
  const graph = buildControlFlowGraph(contexts,
    contexts.some(context => context.type === "loop") ? executionReachability(steps) : undefined);
  const entry = contexts.find((context) => context.depth === 0 && context.id !== undefined && graph.has(context.id))?.id;

  if (entry === undefined) {
    return new Map();
  }

  const reachable = new Set<string>();
  const pending = [entry];

  while (pending.length > 0) {
    const current = pending.pop();
    if (current === undefined || reachable.has(current)) {
      continue;
    }
    reachable.add(current);
    pending.push(...(graph.get(current) ?? []));
  }

  const predecessors = new Map<string, Set<string>>([...reachable].map((node) => [node, new Set<string>()]));
  for (const [source, targets] of graph) {
    if (!reachable.has(source)) {
      continue;
    }
    for (const target of targets) {
      if (reachable.has(target)) {
        predecessors.get(target)?.add(source);
      }
    }
  }

  const dominators = new Map<string, Set<string>>([...reachable].map((node) => [
    node,
    node === entry ? new Set([entry]) : new Set(reachable)
  ]));
  let changed = true;

  while (changed) {
    changed = false;

    for (const node of reachable) {
      if (node === entry) {
        continue;
      }

      const nodePredecessors = [...(predecessors.get(node) ?? [])];
      const intersection = nodePredecessors.length === 0
        ? new Set<string>()
        : new Set([...reachable].filter((candidate) =>
          nodePredecessors.every((predecessor) => dominators.get(predecessor)?.has(candidate) === true)
        ));
      intersection.add(node);

      const previous = dominators.get(node) ?? new Set<string>();
      if (previous.size !== intersection.size || [...previous].some((candidate) => !intersection.has(candidate))) {
        dominators.set(node, intersection);
        changed = true;
      }
    }
  }

  return dominators;
}

function nodeParticipatesInCycle(node: string, graph: Map<string, string[]>): boolean {
  const pending = [...(graph.get(node) ?? [])];
  return nodeReachesFromPending(node, pending, graph);
}

function cyclicComponents(contexts: StepContext[], graph: Map<string, string[]>): StepContext[][] {
  const remaining = new Set(contexts.flatMap((context) => context.id === undefined ? [] : [context.id]));
  const components: StepContext[][] = [];

  for (const context of contexts) {
    if (context.id === undefined || !remaining.has(context.id)) {
      continue;
    }

    const component = contexts.filter((candidate) => candidate.id !== undefined && remaining.has(candidate.id) &&
      nodeReaches(context.id as string, candidate.id as string, graph) &&
      nodeReaches(candidate.id as string, context.id as string, graph));
    component.forEach((candidate) => remaining.delete(candidate.id as string));
    components.push(component);
  }

  return components;
}

function nodeReaches(source: string, target: string, graph: Map<string, string[]>): boolean {
  return source === target || nodeReachesFromPending(target, [...(graph.get(source) ?? [])], graph);
}

function nodeReachesFromPending(target: string, pending: string[], graph: Map<string, string[]>): boolean {
  const visited = new Set<string>();

  while (pending.length > 0) {
    const current = pending.pop();

    if (current === target) {
      return true;
    }

    if (current === undefined || visited.has(current)) {
      continue;
    }

    visited.add(current);
    pending.push(...(graph.get(current) ?? []));
  }

  return false;
}

function firstWriterScopeOverlap(left: WriterScope[], right: WriterScope[]): [string, string] | undefined {
  for (const leftWriter of left) {
    for (const rightWriter of right) {
      if (policyGlobLayersHaveWritablePath(
        [...leftWriter.includeLayers, ...rightWriter.includeLayers],
        [...leftWriter.exclusions, ...rightWriter.exclusions]
      )) {
        return [leftWriter.includeLayers.at(-1)?.[0] ?? "**", rightWriter.includeLayers.at(-1)?.[0] ?? "**"];
      }
    }
  }
  return undefined;
}

function validateRepoRelativeScopePatterns(
  patterns: string[],
  path: string,
  errors: AgentFlowWorkflowIssue[],
  stepId?: string
): void {
  patterns.forEach((pattern, index) => {
    if (scopePatternEscapesRepo(pattern)) {
      errors.push({
        code: "workflow.parallel.file_scope.invalid",
        message: `File scope pattern "${pattern}" must be repo-relative and stay within the repository.`,
        path: `${path}[${index}]`,
        ...(stepId === undefined ? {} : { stepId })
      });
    }
  });
}

function scopePatternEscapesRepo(pattern: string): boolean {
  const normalized = pattern.trim().replaceAll("\\", "/");

  if (normalized.startsWith("/") || /^[A-Za-z]:/.test(normalized)) {
    return true;
  }

  const segments: string[] = [];

  for (const segment of normalized.split("/")) {
    if (segment.length === 0 || segment === ".") {
      continue;
    }

    if (segment !== "..") {
      segments.push(segment);
      continue;
    }

    const parent = segments.at(-1);

    if (parent === undefined || hasGlob(parent)) {
      return true;
    }

    segments.pop();
  }

  return false;
}

function hasGlob(pattern: string): boolean {
  return /[?*{\[]/.test(pattern);
}

function normalizeScopePattern(pattern: string): string {
  const segments: string[] = [];

  for (const segment of pattern.replaceAll("\\", "/").split("/")) {
    if (segment.length === 0 || segment === ".") {
      continue;
    }

    if (segment === ".." && segments.length > 0 && segments.at(-1) !== "**") {
      segments.pop();
    } else {
      segments.push(segment);
    }
  }

  return segments.join("/");
}


function parallelOverlapAllowed(step: AgentFlowWorkflowStep): boolean {
  const conflictPolicy = step.conflict_policy;
  const configuredPolicy = nonEmptyString(conflictPolicy) !== undefined ||
    (isRecord(conflictPolicy) && Object.keys(conflictPolicy).length > 0);
  return step.allow_overlap === true && configuredPolicy;
}

function sessionCanModifyFiles(value: AgentFlowYamlValue | undefined): boolean {
  return isRecord(value) && isRecord(value.authority) && value.authority.can_modify_files === true;
}

function destructiveRmReason(command: string, budget = SHELL_ANALYSIS_BUDGET): string | undefined {
  if (budget <= 0) {
    return "a command nested beyond the safety analysis budget";
  }
  command = stripHeredocBodies(removeShellLineContinuations(command));

  for (const payload of shellSubstitutionPayloads(command)) {
    const reason = destructiveRmReason(payload, remainingShellBudget(budget, payload));
    if (reason !== undefined) {
      return reason;
    }
  }

  for (const segment of splitUnquoted(command, new Set(["\n", "\r", ";", "&", "|", "(", ")", "`"]))) {
    const parsed = parseShellSegment(segment);

    const payload = shellCommandPayload(parsed);
    const payloadReason = payload === undefined
      ? undefined
      : destructiveRmReason(payload, remainingShellBudget(budget, payload));

    if (payloadReason !== undefined) {
      return payloadReason;
    }

    if (parsed?.executable !== "rm") {
      continue;
    }

    const operands = parsed.args.filter((token) => token !== "--" && !token.startsWith("-"));
    const recursive = parsed.args.some((token) => token === "--recursive" || /^-[^-]*r/i.test(token));
    const force = parsed.args.some((token) => token === "--force" || /^-[^-]*f/.test(token));

    if (recursive && force && (parsed.wrappers.includes("xargs") || operands.some(isProtectedDeletionPath))) {
      return "recursive deletion of a root or home path";
    }
  }

  return undefined;
}

function unsafeShellReason(command: string, budget = SHELL_ANALYSIS_BUDGET): string | undefined {
  if (budget <= 0) {
    return "a command nested beyond the safety analysis budget";
  }
  command = stripHeredocBodies(removeShellLineContinuations(command));

  for (const payload of shellSubstitutionPayloads(command)) {
    const reason = unsafeShellReason(payload, remainingShellBudget(budget, payload));
    if (reason !== undefined) {
      return reason;
    }
  }

  const segments = splitUnquoted(command, new Set(["\n", "\r", ";", "&", "|", "(", ")", "`"]))
    .map(parseShellSegment).filter((segment) => segment !== undefined);

  for (const segment of segments) {
    const payload = shellCommandPayload(segment);
    const payloadReason = payload === undefined
      ? undefined
      : unsafeShellReason(payload, remainingShellBudget(budget, payload));

    if (payloadReason !== undefined) {
      return payloadReason;
    }

    if (segment.executable === "git" && gitSubcommand(segment.args) === "reset" && segment.args.includes("--hard")) {
      return "destructive Git reset";
    }

    if ([...segment.redirections, ...outputRedirectionTargets(segment.args)]
      .some((target) => target.startsWith("/dev/")) ||
      segment.executable.startsWith("mkfs") ||
      (segment.executable === "dd" && (
        segment.args.some((argument) => /^of=\/dev\//.test(argument)) ||
        outputRedirectionTargets(segment.args).some((target) => target.startsWith("/dev/"))
      ))) {
      return "direct filesystem or device mutation";
    }

    if (segment.executable === "chmod" &&
      segment.args.some((argument) => argument === "--recursive" || /^-[^-]*R/.test(argument)) &&
      segment.args.some((argument) => /^0*777$/.test(argument))) {
      return "recursive world-writable permissions";
    }
  }

  for (const pipeline of shellPipelineGroups(command)) {
    let hasDownloadedInput = false;

    for (const commandPart of pipeline.map(parseShellSegment)) {
      if (commandPart && ["curl", "wget"].includes(commandPart.executable)) {
        hasDownloadedInput = true;
      } else if (commandPart && hasDownloadedInput && SHELL_EXECUTABLES.has(commandPart.executable)) {
        return "piping downloaded content into a shell";
      }
    }
  }

  return undefined;
}

function riskyShellReason(command: string, budget = SHELL_ANALYSIS_BUDGET): string | undefined {
  if (budget <= 0) {
    return "is nested beyond the safety analysis budget";
  }
  command = stripHeredocBodies(removeShellLineContinuations(command));

  for (const payload of shellSubstitutionPayloads(command)) {
    const reason = riskyShellReason(payload, remainingShellBudget(budget, payload));
    if (reason !== undefined) {
      return reason;
    }
  }

  for (const segment of splitUnquoted(command, new Set(["\n", "\r", ";", "&", "|", "(", ")", "`"]))) {
    const parsed = parseShellSegment(segment);
    const payload = shellCommandPayload(parsed);
    const payloadReason = payload === undefined
      ? undefined
      : riskyShellReason(payload, remainingShellBudget(budget, payload));

    if (payloadReason !== undefined) {
      return payloadReason;
    }

    if (parsed?.wrappers.includes("sudo")) {
      return "requests elevated privileges";
    }

    if (parsed?.executable === "rm" && parsed.args.some(isRecursiveRmOption)) {
      return "recursively deletes files";
    }

    if (parsed?.executable === "git" && gitSubcommand(parsed.args) === "push" &&
      parsed.args.some((argument) => argument === "-f" || argument === "--force" || argument.startsWith("--force-with-lease"))) {
      return "force-pushes Git history";
    }
  }

  return undefined;
}

function remainingShellBudget(budget: number, payload: string): number {
  return budget - Math.max(1, payload.length);
}

function isRecursiveRmOption(argument: string): boolean {
  return argument === "--recursive" || (/^-[^-]+$/.test(argument) && /r/i.test(argument.slice(1)));
}

function gitSubcommand(args: string[]): string | undefined {
  const optionsWithValues = new Set(["-C", "-c", "--git-dir", "--work-tree", "--namespace", "--super-prefix", "--config-env"]);

  for (let index = 0; index < args.length; index += 1) {
    const argument = args[index];

    if (optionsWithValues.has(argument)) {
      index += 1;
    } else if (argument.startsWith("-")) {
      continue;
    } else {
      return argument;
    }
  }

  return undefined;
}

function shellSubstitutionPayloads(value: string): string[] {
  const payloads: string[] = [];
  let quote: "'" | '"' | undefined;
  let escaped = false;

  for (let index = 0; index < value.length; index += 1) {
    const character = value[index];

    if (escaped) {
      escaped = false;
      continue;
    }

    if (character === "\\" && quote !== "'") {
      escaped = true;
      continue;
    }

    if (character === "'" && quote !== '"') {
      quote = quote === "'" ? undefined : "'";
      continue;
    }

    if (character === '"' && quote !== "'") {
      quote = quote === '"' ? undefined : '"';
      continue;
    }

    if (quote === "'") {
      continue;
    }

    if (character === "$" && value[index + 1] === "(") {
      const payload = parenthesizedShellPayload(value, index + 2);
      if (payload !== undefined) {
        payloads.push(payload.value);
        index = payload.endIndex;
      }
      continue;
    }

    if (character === "`") {
      const payload = backtickShellPayload(value, index + 1);
      if (payload !== undefined) {
        payloads.push(payload.value);
        index = payload.endIndex;
      }
    }
  }

  return payloads;
}

function parenthesizedShellPayload(
  value: string,
  start: number
): { value: string; endIndex: number } | undefined {
  let depth = 1;
  let quote: "'" | '"' | undefined;
  let escaped = false;

  for (let index = start; index < value.length; index += 1) {
    const character = value[index];

    if (escaped) {
      escaped = false;
    } else if (character === "\\" && quote !== "'") {
      escaped = true;
    } else if (character === "'" && quote !== '"') {
      quote = quote === "'" ? undefined : "'";
    } else if (character === '"' && quote !== "'") {
      quote = quote === '"' ? undefined : '"';
    } else if (quote === undefined && character === "(") {
      depth += 1;
    } else if (quote === undefined && character === ")") {
      depth -= 1;
      if (depth === 0) {
        return { value: value.slice(start, index), endIndex: index };
      }
    }
  }

  return undefined;
}

function backtickShellPayload(value: string, start: number): { value: string; endIndex: number } | undefined {
  let escaped = false;

  for (let index = start; index < value.length; index += 1) {
    const character = value[index];

    if (escaped) {
      escaped = false;
    } else if (character === "\\") {
      escaped = true;
    } else if (character === "`") {
      return { value: value.slice(start, index), endIndex: index };
    }
  }

  return undefined;
}

function stripHeredocBodies(value: string): string {
  const output: string[] = [];
  const pendingDelimiters: Array<{ delimiter: string; quoted: boolean; stripTabs: boolean }> = [];

  for (const line of value.split(/\r?\n/)) {
    const current = pendingDelimiters[0];

    if (current !== undefined) {
      const candidate = current.stripTabs ? line.replace(/^\t+/, "") : line;
      if (candidate.trimEnd() === current.delimiter) {
        pendingDelimiters.shift();
      } else if (!current.quoted) {
        output.push(...shellSubstitutionPayloads(line).map((payload) => `$(${payload})`));
      }
      continue;
    }

    output.push(line);
    for (const match of shellHeredocOpeners(line)) {
      pendingDelimiters.push({
        delimiter: match.delimiter,
        quoted: match.quoted,
        stripTabs: match.stripTabs
      });
    }
  }

  return output.join("\n");
}

function shellHeredocOpeners(line: string): Array<{ delimiter: string; quoted: boolean; stripTabs: boolean }> {
  const openers: Array<{ delimiter: string; quoted: boolean; stripTabs: boolean }> = [];
  let quote: "'" | '"' | undefined;
  let escaped = false;

  for (let index = 0; index < line.length; index += 1) {
    const character = line[index];

    if (escaped) {
      escaped = false;
    } else if (character === "\\") {
      escaped = true;
    } else if (character === "'" || character === '"') {
      quote = quote === undefined ? character : quote === character ? undefined : quote;
    } else if (quote === undefined && line.startsWith("<<", index) && line[index + 2] !== "<") {
      const match = /^<<(\-?)\s*(?:(['"])([^'"\r\n]+)\2|([A-Za-z_][A-Za-z0-9_]*))/.exec(line.slice(index));

      if (match !== null) {
        openers.push({
          delimiter: match[3] ?? match[4],
          quoted: match[2] !== undefined,
          stripTabs: match[1] === "-"
        });
        index += match[0].length - 1;
      }
    }
  }

  return openers;
}

function shellPipelineGroups(value: string): string[][] {
  const groups: string[][] = [];

  for (const commandGroup of splitUnquoted(value, new Set(["\n", "\r", ";", "&", "(", ")", "`"]))) {
    let pipeline: string[] = [];

    for (const part of splitUnquoted(commandGroup, new Set(["|"]))) {
      if (part.trim().length === 0) {
        if (pipeline.length > 0) {
          groups.push(pipeline);
          pipeline = [];
        }
      } else {
        pipeline.push(part);
      }
    }

    if (pipeline.length > 0) {
      groups.push(pipeline);
    }
  }

  return groups;
}

function splitUnquoted(value: string, separators: Set<string>): string[] {
  const segments: string[] = [];
  let current = "";
  let quote: "'" | '"' | undefined;
  let escaped = false;

  for (let index = 0; index < value.length; index += 1) {
    const character = value[index];

    if (escaped) {
      current += character;
      escaped = false;
    } else if (character === "\\" && quote !== "'") {
      current += character;
      escaped = true;
    } else if (character === "'" || character === '"') {
      current += character;
      quote = quote === undefined ? character : quote === character ? undefined : quote;
    } else if (quote === undefined && separators.has(character) &&
      !(character === "&" && (value[index - 1] === ">" || value[index + 1] === ">"))) {
      segments.push(current);
      current = "";
    } else {
      current += character;
    }
  }

  segments.push(current);
  return segments;
}

function removeShellLineContinuations(value: string): string {
  let output = "";
  let quote: "'" | '"' | undefined;

  for (let index = 0; index < value.length; index += 1) {
    const character = value[index];

    if (character === "\\" && quote !== "'" && (value[index + 1] === "\n" ||
      (value[index + 1] === "\r" && value[index + 2] === "\n"))) {
      index += value[index + 1] === "\r" ? 2 : 1;
    } else {
      output += character;
      if (character === "'" || character === '"') {
        quote = quote === undefined ? character : quote === character ? undefined : quote;
      }
    }
  }

  return output;
}

interface ParsedShellCommand {
  executable: string;
  args: string[];
  wrappers: string[];
  redirections: string[];
}

function parseShellSegment(segment: string): ParsedShellCommand | undefined {
  const tokens = shellTokens(segment);
  const wrappers: string[] = [];
  const prefixEnd = skipShellPrefixes(tokens, 0);
  const redirections = outputRedirectionTargets(tokens.slice(0, prefixEnd));
  let index = skipShellControlPrefixes(tokens, prefixEnd);

  let executable = shellBasename(tokens[index]);

  while (["command", "env", "eval", "exec", "ionice", "nice", "nohup", "setsid", "stdbuf", "sudo", "time", "timeout", "xargs"]
    .includes(executable ?? "")) {
    const wrapper = executable;
    if (wrapper === undefined) {
      break;
    }
    wrappers.push(wrapper);
    index += 1;

    if (wrapper === "sudo") {
      const valued = new Set(["-u", "-g", "-h", "-p", "-C", "-T", "-R", "-D", "--user", "--group", "--host", "--prompt", "--chdir", "--role", "--type", "--other-user", "--close-from"]);
      while (tokens[index]?.startsWith("-")) {
        const option = tokens[index];
        index += 1;
        if (valued.has(option)) {
          index += 1;
        }
      }
    } else if (wrapper === "env") {
      const valued = new Set(["-u", "-C", "-a", "-S", "--unset", "--chdir", "--argv0", "--split-string"]);
      while (tokens[index]?.startsWith("-") || isShellAssignment(tokens[index])) {
        const option = tokens[index];

        if (option === "-S" || option === "--split-string") {
          const payload = tokens[index + 1];
          tokens.splice(index, 2, ...shellTokens(payload ?? ""));
          break;
        }

        const inlineSplit = option.startsWith("--split-string=")
          ? option.slice("--split-string=".length)
          : option.startsWith("-S") && option.length > 2
            ? option.slice(2)
            : undefined;

        if (inlineSplit !== undefined) {
          tokens.splice(index, 1, ...shellTokens(inlineSplit));
          break;
        }

        index += 1;
        const optionName = option.split("=", 1)[0];
        if (valued.has(optionName) && !option.includes("=")) {
          index += 1;
        }
      }
    } else if (wrapper === "eval") {
      const payload = tokens.slice(index).join(" ");
      tokens.splice(index, tokens.length - index, ...shellTokens(payload));
    } else if (wrapper === "exec") {
      while (tokens[index]?.startsWith("-")) {
        const option = tokens[index];
        index += 1;
        if (option === "-a") {
          index += 1;
        }
      }
    } else if (["ionice", "nice", "setsid", "stdbuf", "time", "timeout", "xargs"].includes(wrapper)) {
      const valuedOptions: Record<string, Set<string>> = {
        ionice: new Set(["-c", "-n", "-p", "-P", "-u", "--class", "--classdata", "--pid", "--pgid", "--uid"]),
        nice: new Set(["-n", "--adjustment"]),
        setsid: new Set(),
        stdbuf: new Set(["-e", "-i", "-o", "--error", "--input", "--output"]),
        time: new Set(["-f", "-o", "--format", "--output"]),
        timeout: new Set(["-k", "-s", "--kill-after", "--signal"]),
        xargs: new Set(["-a", "-d", "-E", "-I", "-L", "-n", "-P", "-s", "--arg-file", "--delimiter", "--eof", "--replace", "--max-lines", "--max-args", "--max-procs", "--max-chars"])
      };
      index = skipShellOptions(tokens, index, valuedOptions[wrapper]);
      if (wrapper === "timeout" && tokens[index] !== undefined) {
        index += 1;
        if (tokens[index] === "--") {
          index += 1;
        }
      }
    } else {
      while (tokens[index]?.startsWith("-")) {
        index += 1;
      }
    }

    const nestedPrefixEnd = skipShellPrefixes(tokens, index);
    redirections.push(...outputRedirectionTargets(tokens.slice(index, nestedPrefixEnd)));
    index = skipShellControlPrefixes(tokens, nestedPrefixEnd);
    executable = shellBasename(tokens[index]);
  }

  return executable === undefined ? undefined : { executable, args: tokens.slice(index + 1), wrappers, redirections };
}

function skipShellControlPrefixes(tokens: string[], start: number): number {
  let index = start;
  const prefixes = new Set(["!", "{", "do", "elif", "else", "if", "then", "until", "while"]);

  while (prefixes.has(tokens[index]?.toLowerCase() ?? "")) {
    index += 1;
  }

  return index;
}

function skipShellOptions(tokens: string[], start: number, valued: Set<string>): number {
  let index = start;

  while (tokens[index]?.startsWith("-")) {
    const option = tokens[index];
    index += 1;

    if (option === "--") {
      break;
    }

    const optionName = option.split("=", 1)[0];
    if (valued.has(optionName) && !option.includes("=")) {
      index += 1;
    }
  }

  return index;
}

function skipShellPrefixes(tokens: string[], start: number): number {
  let index = start;

  while (index < tokens.length) {
    if (isShellAssignment(tokens[index])) {
      index += 1;
      continue;
    }

    const redirectionWidth = shellRedirectionWidth(tokens[index]);
    if (redirectionWidth > 0) {
      index += redirectionWidth;
      continue;
    }

    break;
  }

  return index;
}

function shellRedirectionWidth(token: string | undefined): number {
  const match = /^(?:\d*|&)(?:<<-?|<<<|>>?|<>|<&|>&)(.*)$/.exec(token ?? "");
  return match === null ? 0 : match[1].length === 0 ? 2 : 1;
}

function outputRedirectionTargets(args: string[]): string[] {
  const targets: string[] = [];

  for (let index = 0; index < args.length; index += 1) {
    const match = /^(?:\d*|&)(?:>&|>>?|<>)(.*)$/.exec(args[index]);
    if (match === null) {
      continue;
    }

    const target = match[1].length > 0 ? match[1] : args[index + 1];
    if (target !== undefined) {
      targets.push(target);
    }
  }

  return targets;
}

function shellCommandPayload(command: ParsedShellCommand | undefined): string | undefined {
  if (command === undefined) {
    return undefined;
  }

  if (command.executable === "find") {
    const execIndex = command.args.findIndex((argument) => argument === "-exec" || argument === "-execdir");
    return execIndex === -1 ? undefined : nonEmptyString(command.args.slice(execIndex + 1).join(" "));
  }

  if (!SHELL_EXECUTABLES.has(command.executable)) {
    return undefined;
  }

  const commandOption = command.args.findIndex((argument) => /^-[^-]*c/.test(argument));
  const payloadIndex = commandOption !== -1 && command.args[commandOption + 1] === "--"
    ? commandOption + 2
    : commandOption + 1;
  return commandOption === -1 ? undefined : nonEmptyString(command.args[payloadIndex]);
}

function shellTokens(value: string): string[] {
  const tokens: string[] = [];
  const source = value.trim();
  let token = "";
  let quote: "'" | '"' | undefined;
  let ansiCQuote = false;
  let escaped = false;

  for (let index = 0; index < source.length; index += 1) {
    const character = source[index];

    if (escaped) {
      token += character;
      escaped = false;
    } else if (character === "\\" && ansiCQuote) {
      const decoded = decodeAnsiCEscape(source, index + 1);
      token += decoded.value;
      index += decoded.consumed;
    } else if (character === "\\" && (quote !== "'" || ansiCQuote)) {
      escaped = true;
    } else if (character === "'" || character === '"') {
      if (quote === undefined) {
        ansiCQuote = character === "'" && token.endsWith("$");
        if (ansiCQuote) {
          token = token.slice(0, -1);
        }
        quote = character;
      } else if (quote === character) {
        quote = undefined;
        ansiCQuote = false;
      } else {
        token += character;
      }
    } else if (/\s/.test(character) && quote === undefined) {
      if (token.length > 0) {
        tokens.push(token);
        token = "";
      }
    } else {
      token += character;
    }
  }

  if (escaped) {
    token += "\\";
  }

  if (token.length > 0) {
    tokens.push(token);
  }

  return tokens;
}

function decodeAnsiCEscape(source: string, start: number): { value: string; consumed: number } {
  const character = source[start];

  if (character === undefined) {
    return { value: "\\", consumed: 0 };
  }

  const escapes: Record<string, string> = {
    a: "\u0007",
    b: "\b",
    e: "\u001b",
    E: "\u001b",
    f: "\f",
    n: "\n",
    r: "\r",
    t: "\t",
    v: "\v",
    "\\": "\\",
    "'": "'",
    '"': '"'
  };

  if (escapes[character] !== undefined) {
    return { value: escapes[character], consumed: 1 };
  }

  const numeric = character === "x"
    ? { pattern: /^[0-9a-fA-F]{1,2}/, offset: 1, radix: 16 }
    : character === "u"
      ? { pattern: /^[0-9a-fA-F]{1,4}/, offset: 1, radix: 16 }
      : character === "U"
        ? { pattern: /^[0-9a-fA-F]{1,8}/, offset: 1, radix: 16 }
        : /[0-7]/.test(character)
          ? { pattern: /^[0-7]{1,3}/, offset: 0, radix: 8 }
          : undefined;

  if (numeric !== undefined) {
    const digits = numeric.pattern.exec(source.slice(start + numeric.offset))?.[0];
    const codePoint = digits === undefined ? Number.NaN : Number.parseInt(digits, numeric.radix);

    if (digits !== undefined && Number.isFinite(codePoint) && codePoint <= 0x10ffff) {
      return {
        value: String.fromCodePoint(codePoint),
        consumed: numeric.offset + digits.length
      };
    }
  }

  return { value: character, consumed: 1 };
}

function isShellAssignment(token: string | undefined): boolean {
  return token !== undefined && /^[A-Za-z_][A-Za-z0-9_]*=/.test(token);
}

function shellBasename(token: string | undefined): string | undefined {
  return token?.split("/").pop()?.toLowerCase();
}

function normalizeArtifactPath(path: string): string {
  return isDynamicReference(path) ? path : normalizeScopePattern(path);
}

function isProtectedDeletionPath(token: string): boolean {
  const relativeTarget = token.replace(/^\.\//, "").replace(/\/$/, "");
  if ([".", "*", ".*", ".[!.]*", ".[^.]*", "{*,.*}"].includes(relativeTarget)) {
    return true;
  }

  token = normalizeDeletionPath(token);
  return token === "/" || /^\/[^/]*[?*{\[]/.test(token) || token === "~" || token.startsWith("~/") ||
    token === "$HOME" || token.startsWith("$HOME/") || token === "${HOME}" || token.startsWith("${HOME}/");
}

function normalizeDeletionPath(value: string): string {
  const guardedHome = /^\$\{HOME(?::[-=?+][^}]*)?\}/.exec(value)?.[0];
  const sourcePrefix = guardedHome ?? (value.startsWith("$HOME") ? "$HOME" :
    value.startsWith("~") ? "~" : value.startsWith("/") ? "/" : undefined);

  if (sourcePrefix === undefined) {
    return value;
  }

  const prefix = guardedHome === undefined ? sourcePrefix : "${HOME}";
  const remainder = sourcePrefix === "/" ? value.slice(1) : value.slice(sourcePrefix.length).replace(/^\//, "");
  const segments: string[] = [];

  for (const segment of remainder.split("/")) {
    if (segment.length === 0 || segment === ".") {
      continue;
    }

    if (segment === "..") {
      segments.pop();
    } else {
      segments.push(segment);
    }
  }

  if (prefix === "/") {
    return `/${segments.join("/")}`;
  }

  return segments.length === 0 ? prefix : `${prefix}/${segments.join("/")}`;
}

interface StepTargetReference {
  value: string;
  path: string;
}

function stepTargetReferences(step: AgentFlowWorkflowStep, path: string): StepTargetReference[] {
  const targets: StepTargetReference[] = [];

  const conditionBranches = Array.isArray(step.branches) ? step.branches : [];
  const usesConditionBranches = nonEmptyString(step.type) === "condition" && conditionBranches.length > 0;
  if (usesConditionBranches) {
    const elseTarget = nonEmptyString(step.else);
    if (elseTarget !== undefined && !isDynamicReference(elseTarget)) {
      targets.push({ value: elseTarget, path: `${path}.else` });
    }
    conditionBranches.forEach((branch, index) => {
      if (isRecord(branch)) {
        collectDirectTargets(branch, `${path}.branches[${index}]`, targets);
      }
    });
  } else {
    collectDirectTargets(step, path, targets);
  }

  if (isRecord(step.on_failure)) {
    collectFailureTargets(step.on_failure, `${path}.on_failure`, targets);
  }

  return targets;
}

function collectDirectTargets(
  value: AgentFlowYamlMapping,
  path: string,
  targets: StepTargetReference[]
): void {
  for (const field of TARGET_FIELDS) {
    const target = nonEmptyString(value[field]);

    if (target !== undefined && !isDynamicReference(target)) {
      targets.push({ value: target, path: path.length === 0 ? field : `${path}.${field}` });
    }
  }
}

function collectFailureTargets(
  value: AgentFlowYamlMapping,
  path: string,
  targets: StepTargetReference[]
): void {
  collectDirectTargets(value, path, targets);

  for (const field of ["on_remediated", "on_unresolved"]) {
    const nested = value[field];

    if (isRecord(nested)) {
      collectDirectTargets(nested, `${path}.${field}`, targets);
    }
  }
}


function addStepIssue(
  issues: AgentFlowWorkflowIssue[],
  context: StepContext,
  code: string,
  field: string,
  message: string
): void {
  issues.push({
    code,
    message,
    path: `${context.path}.${field}`,
    ...(context.id === undefined ? {} : { stepId: context.id })
  });
}

function visitValue(
  value: AgentFlowYamlValue | undefined,
  path: string,
  visitor: (value: AgentFlowYamlValue, path: string, key: string) => void
): void {
  if (value === undefined) {
    return;
  }

  if (Array.isArray(value)) {
    value.forEach((entry, index) => {
      const childPath = `${path}[${index}]`;
      visitor(entry, childPath, String(index));
      visitValue(entry, childPath, visitor);
    });
    return;
  }

  if (isRecord(value)) {
    for (const [key, entry] of Object.entries(value)) {
      if (entry !== undefined) {
        const childPath = path.length === 0 ? key : `${path}.${key}`;
        visitor(entry, childPath, key);
        visitValue(entry, childPath, visitor);
      }
    }
  }
}

function stringList(value: AgentFlowYamlValue | undefined): string[] {
  return Array.isArray(value)
    ? value.flatMap((entry) => {
        const normalized = nonEmptyString(entry);
        return normalized === undefined ? [] : [normalized];
      })
    : [];
}

function nestedStrings(value: AgentFlowYamlValue | undefined): string[] {
  if (typeof value === "string") {
    const normalized = nonEmptyString(value);
    return normalized === undefined ? [] : [normalized];
  }
  if (Array.isArray(value)) {
    return value.flatMap(nestedStrings);
  }
  if (isRecord(value)) {
    return Object.values(value).flatMap(nestedStrings);
  }
  return [];
}

function nonEmptyString(value: AgentFlowYamlValue | undefined): string | undefined {
  if (typeof value !== "string") {
    return undefined;
  }

  const normalized = value.trim();
  return normalized.length > 0 ? normalized : undefined;
}

function isDynamicReference(value: string): boolean {
  let openingEnd: number | undefined;
  let sawReference = false;

  for (const match of value.matchAll(/\{\{|\}\}/g)) {
    if (match[0] === "{{") {
      if (openingEnd !== undefined) {
        return false;
      }
      openingEnd = (match.index ?? 0) + 2;
    } else {
      if (openingEnd === undefined || value.slice(openingEnd, match.index).trim().length === 0) {
        return false;
      }
      openingEnd = undefined;
      sawReference = true;
    }
  }

  return sawReference && openingEnd === undefined;
}

function isSessionInputReference(value: string): boolean {
  return /^\{\{\s*inputs\.[A-Za-z0-9_-]+\s*}}$/.test(value);
}

function isRecord(value: unknown): value is AgentFlowYamlMapping {
  return typeof value === "object" && value !== null && !Array.isArray(value) && !(value instanceof Uint8Array);
}

function isPlainRecord(value: unknown): value is AgentFlowYamlMapping {
  if (!isRecord(value)) return false;
  const prototype = Object.getPrototypeOf(value);
  return prototype === Object.prototype || prototype === null;
}

export function executableReviewGroup(workflow: AgentFlowWorkflow, group: AgentFlowWorkflowStep) {
  const members = group.steps ?? group.branches;
  if (group.max_concurrency !== undefined &&
      (!Number.isSafeInteger(group.max_concurrency) || Number(group.max_concurrency) < 1)) return false;
  if (!supportedPauseOrFailPolicy(group) || group.strategy !== "fail_fast" || !Array.isArray(members) || !members.length ||
      group.body || (group.steps && group.branches)) return false;
  const reviewers = new Set<string>();
  const outputs = new Set<string>();
  let evidence: string | undefined;
  for (const member of members) {
    if (!isRecord(member) || nonEmptyString(member.type) !== "review" || typeof member.reviewer !== "string" ||
        (member.focus !== undefined && nonEmptyString(member.focus) === undefined) ||
        member.then || member.goto || member.on_failure || member.steps || member.body ||
        !Array.isArray(member.artifacts) || !member.artifacts.length ||
        !member.artifacts.every(isNormalizedStaticAgentFlowArtifactPath) ||
        member.output !== undefined || !Array.isArray(member.outputs) || !member.outputs.length) return false;
    const reviewer = nonEmptyString(member.reviewer);
    if (!reviewer || reviewers.has(reviewer)) return false;
    const session = workflow.sessions?.[reviewer];
    if (!isRecord(session) || session.resume === true || !isRecord(session.authority) ||
        session.authority.can_approve !== true || session.authority.can_request_changes !== true ||
        session.authority.can_modify_files || session.authority.can_merge ||
        (member.session && nonEmptyString(member.session) !== reviewer)) return false;
    reviewers.add(reviewer);
    evidence ??= JSON.stringify(member.artifacts);
    if (evidence !== JSON.stringify(member.artifacts)) return false;
    for (const output of member.outputs) {
      if (!isNormalizedStaticAgentFlowArtifactPath(output) || outputs.has(output) || member.artifacts.includes(output)) return false;
      outputs.add(output);
    }
  }
  return true;
}
