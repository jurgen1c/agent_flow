import { redactAgentFlowSensitiveText } from "./failure_payload";
import { normalizedTarget } from "./success_routing";
import { createHash } from "node:crypto";
import type { AgentFlowWorkflow, AgentFlowWorkflowStep } from "./workflow";

export function userDisagreementSummary(stepId: string, outcome: string, reason?: string): string {
  return reason?.trim() ? redactAgentFlowSensitiveText(reason.trim()) :
    `User selected ${outcome} for review disagreement ${stepId}.`;
}

export const AGENT_FLOW_DISAGREEMENT_STRATEGIES = [
  "ask_user",
  "arbiter",
  "arbiter_then_user",
  "owner_decides",
  "fail"
] as const;

export const MAX_AGENT_FLOW_DISAGREEMENT_ROUNDS = 100;

export type AgentFlowDisagreementStrategy = typeof AGENT_FLOW_DISAGREEMENT_STRATEGIES[number];
export type AgentFlowDisagreementDecision = "approved" | "changes_requested";

export interface AgentFlowDisagreementPolicy {
  strategy: AgentFlowDisagreementStrategy;
  arbiter?: string;
  maxRounds?: number;
}

export interface AgentFlowDisagreementResult {
  status: "resolved" | "unresolved";
  decision?: AgentFlowDisagreementDecision;
  rationale: string;
}

interface DisagreementProviderOutput {
  content: string | Uint8Array;
  contentType?: string;
}

export interface AgentFlowDisagreementPrompt {
  path: string;
  content: string;
  checksum: string;
}

export class AgentFlowDisagreementError extends Error {
  readonly code = "AGENT_FLOW_DISAGREEMENT_INVALID";

  constructor(message: string, options?: ErrorOptions) {
    super(message, options);
    this.name = "AgentFlowDisagreementError";
  }
}

export function parseAgentFlowDisagreementPolicy(value: unknown): AgentFlowDisagreementPolicy {
  const configured = typeof value === "string" ? { strategy: value } : value;
  if (!isRecord(configured)) {
    throw new AgentFlowDisagreementError("Collaboration on_disagreement must be a strategy name or mapping.");
  }
  const strategy = configured.strategy;
  if (typeof strategy !== "string" || !AGENT_FLOW_DISAGREEMENT_STRATEGIES.includes(strategy as AgentFlowDisagreementStrategy)) {
    throw new AgentFlowDisagreementError(
      `Collaboration disagreement strategy must be one of: ${AGENT_FLOW_DISAGREEMENT_STRATEGIES.join(", ")}.`
    );
  }
  const unknown = Object.keys(configured).find((field) => !["strategy", "arbiter", "max_rounds"].includes(field));
  if (unknown !== undefined) {
    throw new AgentFlowDisagreementError(`Collaboration disagreement field ${unknown} is not supported.`);
  }
  const needsArbiter = strategy === "arbiter" || strategy === "arbiter_then_user";
  const arbiter = typeof configured.arbiter === "string" && configured.arbiter.trim().length > 0
    ? configured.arbiter.trim()
    : undefined;
  if (needsArbiter && arbiter === undefined) {
    throw new AgentFlowDisagreementError(`Collaboration disagreement strategy ${strategy} requires a non-empty arbiter session.`);
  }
  if (!needsArbiter && configured.arbiter !== undefined) {
    throw new AgentFlowDisagreementError(`Collaboration disagreement strategy ${strategy} does not use an arbiter session.`);
  }
  const maxRounds = configured.max_rounds;
  if (needsArbiter && !(Number.isSafeInteger(maxRounds)
      && Number(maxRounds) > 0
      && Number(maxRounds) <= MAX_AGENT_FLOW_DISAGREEMENT_ROUNDS)) {
    throw new AgentFlowDisagreementError(
      `Collaboration disagreement strategy ${strategy} requires max_rounds from 1 through ${MAX_AGENT_FLOW_DISAGREEMENT_ROUNDS}.`
    );
  }
  if (!needsArbiter && maxRounds !== undefined) {
    throw new AgentFlowDisagreementError(`Collaboration disagreement strategy ${strategy} does not use max_rounds.`);
  }
  return {
    strategy: strategy as AgentFlowDisagreementStrategy,
    ...(arbiter === undefined ? {} : { arbiter }),
    ...(typeof maxRounds === "number" ? { maxRounds } : {})
  };
}

export function createAgentFlowDisagreementPrompt(
  reviewStepId: string,
  resolver: string,
  reviewer: string,
  subject: string,
  artifacts: string[],
  output: string,
  round: number
): AgentFlowDisagreementPrompt {
  const content = [
    `Resolve disagreement for review step ${JSON.stringify(reviewStepId)} as ${JSON.stringify(resolver)}.`,
    `The reviewer is ${JSON.stringify(reviewer)} and the reviewed subject is ${JSON.stringify(subject)}.`,
    `This is bounded resolution round ${round}.`,
    "",
    "Consider these disputed artifacts:",
    ...artifacts.map((artifact) => `- ${artifact}`),
    "",
    "Write the declared output as JSON with this contract:",
    '- status: "resolved" or "unresolved"',
    '- decision: "approved" or "changes_requested" when status is "resolved"; omit it when unresolved',
    "- rationale: a non-empty explanation of the resolution or why it remains unresolved",
    "",
    `Declared output: ${output}`,
    ""
  ].join("\n");
  return {
    path: `agent-flow/disagreements/${safeSegment(reviewStepId)}-round-${round}.md`,
    content,
    checksum: `sha256:${createHash("sha256").update(content).digest("hex")}`
  };
}

export function defaultAgentFlowDisagreementOutputPath(
  reviewStepId: string,
  round: number,
  episode = 1
): string {
  const digest = createHash("sha256").update(reviewStepId).digest("hex").slice(0, 12);
  const directory = `disagreements/${safeSegment(reviewStepId).slice(0, 160)}-${digest}`;
  return episode === 1
    ? `${directory}/round-${round}.json`
    : `${directory}/episode-${episode}/round-${round}.json`;
}

export function parseAgentFlowDisagreementResult(
  value: string | Uint8Array | DisagreementProviderOutput,
  outputPath = "disagreement output"
): AgentFlowDisagreementResult {
  if (value === null) {
    throw new AgentFlowDisagreementError(`${outputPath} must contain valid JSON.`);
  }
  const content = typeof value === "object" && !(value instanceof Uint8Array) && "content" in value
    ? value.content
    : value;
  let parsed: unknown;
  try {
    parsed = JSON.parse(typeof content === "string" ? content : Buffer.from(content).toString("utf8"));
  } catch (error) {
    throw new AgentFlowDisagreementError(`${outputPath} must contain valid JSON.`, { cause: error });
  }
  if (!isRecord(parsed)) throw new AgentFlowDisagreementError(`${outputPath} must contain a JSON object.`);
  if (parsed.status !== "resolved" && parsed.status !== "unresolved") {
    throw new AgentFlowDisagreementError(`${outputPath} status must be resolved or unresolved.`);
  }
  if (typeof parsed.rationale !== "string" || parsed.rationale.trim().length === 0) {
    throw new AgentFlowDisagreementError(`${outputPath} rationale must be a non-empty string.`);
  }
  if (parsed.status === "resolved" && parsed.decision !== "approved" && parsed.decision !== "changes_requested") {
    throw new AgentFlowDisagreementError(`${outputPath} resolved decisions must be approved or changes_requested.`);
  }
  if (parsed.status === "unresolved" && parsed.decision !== undefined) {
    throw new AgentFlowDisagreementError(`${outputPath} unresolved results must not declare a decision.`);
  }
  return parsed as unknown as AgentFlowDisagreementResult;
}

export function reviewMembers(step: AgentFlowWorkflowStep): AgentFlowWorkflowStep[] {
  if (nonEmptyString(step.type) !== "parallel") return [step];
  const members = step.steps ?? step.branches;
  return Array.isArray(members) ? members as AgentFlowWorkflowStep[] : [];
}

export function isReviewBoundary(step: AgentFlowWorkflowStep): boolean {
  const members = reviewMembers(step);
  return members.length > 0 && members.every(member => isRecord(member) && nonEmptyString(member.type) === "review");
}

export function canReplaceReviewOutput(step: AgentFlowWorkflowStep, path: string, producer?: string | null): boolean {
  return step.overwrite === true || nonEmptyString(step.id) === producer || reviewMembers(step).some(member =>
    nonEmptyString(member.id) === producer && Array.isArray(member.outputs) && member.outputs.includes(path));
}

// Resolve the group once, with every review result bound to the same decision.
export function disagreementReview(step: AgentFlowWorkflowStep): AgentFlowWorkflowStep {
  if (nonEmptyString(step.type) !== "parallel") return step;
  const members = reviewMembers(step);
  return {
    ...step,
    reviewer: members.map(member => nonEmptyString(member.reviewer)).join(", "),
    subject: [...new Set(members.map(member => nonEmptyString(member.subject)))].join(", "),
    artifacts: [...new Set(members.flatMap(member => member.artifacts as string[]))],
    outputs: members.flatMap(member => member.outputs as string[])
  };
}

// A bounded polling loop alone is not a disagreement policy. When one is
// explicitly configured, repeated reviews also consume its cycle budget.
export function workflowReviewCycleStepIds(workflow: AgentFlowWorkflow): Set<string> {
  const ids = collectAgentFlowReviewCycleStepIds(workflow.steps);
  const policy = workflow.collaboration;
  if (!isRecord(policy) || policy.on_disagreement === undefined || policy.max_review_cycles === undefined) return ids;
  function visit(steps: AgentFlowWorkflowStep[], repeated: boolean) {
    for (const step of steps) {
      if (!isRecord(step)) continue;
      const type = nonEmptyString(step.type);
      const id = nonEmptyString(step.id);
      if (repeated && id && isReviewBoundary(step)) ids.add(id);
      const repeatsBody = type === "loop" && step.max_iterations !== 1;
      for (const field of ["body", "steps", "branches"] as const) {
        const children = step[field];
        if (Array.isArray(children) && (field !== "branches" || type === "parallel")) {
          visit(children.filter(isRecord) as AgentFlowWorkflowStep[], repeated || (field === "body" && repeatsBody));
        }
      }
    }
  }
  visit(workflow.steps, false);
  return ids;
}

export function collectAgentFlowReviewCycleStepIds(steps: AgentFlowWorkflowStep[]): Set<string> {
  return cyclicReviewIds(collectReviewCycleGraph(steps));
}

function cyclicReviewIds({ graph, reviewIds }: ReturnType<typeof collectReviewCycleGraph>): Set<string> {
  const cycleIds = new Set<string>();
  for (const reviewId of reviewIds) {
    const returnsToReview = [...(graph.get(reviewId) ?? [])]
      .some((target) => reachableFrom(target, graph).has(reviewId));
    if (returnsToReview) cycleIds.add(reviewId);
  }
  return cycleIds;
}

export function collectAgentFlowReviewCyclePathStepIds(steps: AgentFlowWorkflowStep[]): Set<string> {
  return new Set(collectAgentFlowReviewCyclePathReviewIds(steps).keys());
}

export function collectAgentFlowReviewCyclePathReviewIds(
  steps: AgentFlowWorkflowStep[]
): Map<string, Set<string>> {
  const routes = collectReviewCycleGraph(steps);
  const { graph } = routes;
  const cycleReviewIds = cyclicReviewIds(routes);
  const reviewIdsByPathStep = new Map<string, Set<string>>();
  for (const reviewId of cycleReviewIds) {
    for (const candidate of reachableFrom(reviewId, graph)) {
      if (!reachableFrom(candidate, graph).has(reviewId)) continue;
      const reviewIds = reviewIdsByPathStep.get(candidate) ?? new Set<string>();
      reviewIds.add(reviewId);
      reviewIdsByPathStep.set(candidate, reviewIds);
    }
  }
  return reviewIdsByPathStep;
}

interface ReviewPathState {
  reviewCyclePathReviewIds: Map<string, Set<string>>;
  reviewVisitOrder: Set<string>;
}

// Keep only the last visit to each step in a review cycle. Equal counters
// cannot distinguish preparation before review from a detour after review.
export function recordReviewPathVisit(state: ReviewPathState, id: string): void {
  if (!state.reviewCyclePathReviewIds.has(id)) return;
  state.reviewVisitOrder.delete(id);
  state.reviewVisitOrder.add(id);
}

export function advancesBoundedReviewCycle(
  source: string, target: string, state: ReviewPathState, visits: Map<string, number>
): boolean {
  const from = state.reviewCyclePathReviewIds.get(source);
  const to = state.reviewCyclePathReviewIds.get(target);
  if (!from || !to) return false;
  if (from.has(target) && to.has(target)) return true;
  let advanced: boolean | undefined;
  for (const step of state.reviewVisitOrder) {
    if (step === target) advanced = false;
    else if (from.has(step) && to.has(step)) advanced = true;
  }
  // Older checkpoints persisted counters without visit order.
  return advanced ?? [...from].some(review => to.has(review) &&
    (visits.get(target) ?? 0) < (visits.get(review) ?? 0));
}

export function manualGateOutcomeTarget(step: AgentFlowWorkflowStep, outcome: string): string | undefined {
  if (outcome === "approve") return normalizedTarget(step.on_approve);
  if (outcome === "reject") return normalizedTarget(step.on_reject) ?? "cancel";
  if (outcome === "cancel" || outcome === "cancelled") return normalizedTarget(step.on_cancel) ?? "cancel";
  if (outcome === "fail" || outcome === "failed") return "fail";
  if (outcome === "complete" || outcome === "completed") return "complete";
  return undefined;
}

// A pause choice keeps the interaction open. A route *to* pause, by
// contrast, consumes the gate and resumes at the next sibling.
export function manualGateRoutes(step: AgentFlowWorkflowStep): string[] {
  const routes: string[] = [];
  for (const value of Array.isArray(step.options) ? step.options : []) {
    const option = nonEmptyString(value);
    if (!option || option === "pause" || option === "paused") continue;
    routes.push(manualGateOutcomeTarget(step, option) ?? normalizedTarget(step.then) ?? normalizedTarget(step.goto) ?? "");
  }
  return routes;
}

function approvalRoutes(step: AgentFlowWorkflowStep): string[] {
  const outcomes = nonEmptyString(step.reviewer) === "human" ? ["approve", "reject", "cancel"] : ["approve", "reject"];
  return outcomes.map(outcome =>
    manualGateOutcomeTarget(step, outcome) ?? normalizedTarget(step.then) ?? normalizedTarget(step.goto) ?? ""
  );
}

// Only fields the executor can select belong in reachability and review
// graphs. In particular, return_to is never a local success route.
export function successRoutes(step: AgentFlowWorkflowStep): string[] {
  const type = nonEmptyString(step.type);
  if (type === "result") return [];
  if (type === "approval") return approvalRoutes(step).filter(Boolean);
  if (type === "manual_gate") return manualGateRoutes(step).filter(Boolean);
  if (type === "condition") {
    const branches = Array.isArray(step.branches) && step.branches.length
      ? step.branches.map(branch => isRecord(branch) ? branch.then : undefined) : [step.then];
    return [...branches, step.else].flatMap(value => nonEmptyString(value) ?? []);
  }
  const target = normalizedTarget(step.then) ?? normalizedTarget(step.goto);
  return target ? [target] : [];
}

export function approvalCanFallThrough(step: AgentFlowWorkflowStep, ids: { has(id: string): boolean }): boolean {
  return approvalRoutes(step).some(target => !hasStaticSuccessTarget(target, ids));
}

export function conditionHasExplicitRoutes(step: AgentFlowWorkflowStep, ids: { has(id: string): boolean }): boolean {
  if (!hasStaticSuccessTarget(step.else, ids)) return false;
  if (!Array.isArray(step.branches) || !step.branches.length) return hasStaticSuccessTarget(step.then, ids);
  return step.branches.every(branch => isRecord(branch) && hasStaticSuccessTarget(branch.then, ids));
}

// The initial arbitration is part of the review policy. Preserve one follow-up
// for workflows without a standalone recovery limit.
export function disagreementEpisodeLimit(maxRecoveryCycles?: number): number {
  return 1 + (maxRecoveryCycles ?? 1);
}

function collectReviewCycleGraph(steps: AgentFlowWorkflowStep[]): {
  graph: Map<string, Set<string>>;
  reviewIds: string[];
} {
  const locations = collectStepLocations(steps);
  const reviewIds = [...locations]
    .filter(([, location]) => isReviewBoundary(location.steps[location.index]!))
    .map(([id]) => id);
  if (!reviewIds.length) return { graph: new Map<string, Set<string>>(), reviewIds };
  const { graph, reachable } = executionGraph(steps, locations);
  for (const [id, location] of locations) {
    const group = location.steps[location.index]!;
    const members = group.steps ?? group.branches;
    if (nonEmptyString(group.type) !== "parallel" || !Array.isArray(members) || !isReviewBoundary(group)) continue;
    const after = graph.get(id)!;
    const children = (members as AgentFlowWorkflowStep[]).flatMap(member => nonEmptyString(member.id) ?? []);
    // A jump into a member runs that list sequentially. Only a visit to
    // the container substitutes a concurrent fork and join for that list.
    if (!reachable.has(id) && children.some(child => reachable.has(child))) continue;
    graph.set(id, new Set(children));
    for (const member of members as AgentFlowWorkflowStep[]) {
      const child = nonEmptyString(member.id);
      if (!child) continue;
      const routes = reachable.has(child) ? graph.get(child)! : successRoutes(member).filter(target => locations.has(target));
      graph.set(child, new Set([...after, ...routes]));
    }
  }
  return { graph, reviewIds };
}

export function loopCanCompleteNormally(loop: AgentFlowWorkflowStep): boolean {
  return loop.until !== undefined || loop.max_iterations !== undefined;
}

export function executionReachability(steps: AgentFlowWorkflowStep[], options?: { includeIterations: boolean }) {
  return executionGraph(steps, collectStepLocations(steps), options?.includeIterations ?? true);
}

export function stepControlRoutes(step: AgentFlowWorkflowStep, locations: { has(id: string): boolean }) {
  const type = nonEmptyString(step.type);
  // Duration-only loops may exit through explicit body jumps, never via
  // the header's success route or its implicit sibling.
  if (type === "result" || (type === "loop" && !loopCanCompleteNormally(step))) {
    return { targets: [], canAdvance: false };
  }
  const targets = successRoutes(step);
  // Successful pauses advance on resume. Recovery pauses retry this step.
  const resumesAtSibling = !locations.has("pause") && targets.some(target => nonEmptyString(target) === "pause");
  const failure = isRecord(step.on_failure) ? step.on_failure : undefined;
  let failureContinues = false;
  if (failure) {
    // Direct continue/ignore always falls through. A recovery handler first
    // resolves a named step, then applies built-in continuation semantics.
    failureContinues = ["continue", "ignore"].includes(nonEmptyString(failure.then) ?? "");
    for (const handler of [failure.on_remediated, failure.on_unresolved]) {
      if (!isRecord(handler)) continue;
      const target = nonEmptyString(handler.return_to) ?? nonEmptyString(handler.then);
      if (!target) continue;
      targets.push(target);
      if (!hasStaticSuccessTarget(target, locations)) failureContinues = true;
    }
  }
  const hasExplicitSuccess = type === "manual_gate" ? manualGateRoutes(step).every(target => hasStaticSuccessTarget(target, locations))
    : type === "condition"
    ? conditionHasExplicitRoutes(step, locations)
    : type === "approval"
      ? !approvalCanFallThrough(step, locations)
      : hasStaticSuccessTarget(normalizedTarget(step.then) ?? normalizedTarget(step.goto), locations);
  const canAdvance = !hasExplicitSuccess || resumesAtSibling || failureContinues;
  return { targets, canAdvance };
}

function executionGraph(steps: AgentFlowWorkflowStep[], locations: Map<string, StepLocation>, includeIterations = false) {
  const routes = new Map<string, Set<string>>([...locations.keys()].map((id) => [id, new Set()]));
  const fallsThrough = new Set<string>();
  const untypedFallthrough = new Set<string>();
  const completingLoops = new Set<string>();
  for (const [id, location] of locations) {
    const step = location.steps[location.index]!;
    const { targets, canAdvance } = stepControlRoutes(step, locations);
    for (const target of targets) {
      const normalized = nonEmptyString(target);
      if (normalized !== undefined && locations.has(normalized)) routes.get(id)!.add(normalized);
    }
    const sibling = canAdvance ? location.steps[location.index + 1] : undefined;
    // An untyped branch occupies a sequence slot but has no routable ID.
    // Never resolve it to a same-named step elsewhere in the workflow.
    const next = nonEmptyString(sibling?.type) ? nonEmptyString(sibling?.id) : undefined;
    if (next !== undefined && locations.has(next)) routes.get(id)!.add(next);
    else if (canAdvance) fallsThrough.add(id);
  }

  // Follow actual frame entry for both preflight and review limits. A jump
  // into a nested body retains entered ancestors but skips its own header.
  const graph = new Map<string, Set<string>>([...locations.keys()].map(id => [id, new Set()]));
  const reachable = new Set<string>();
  // Paths entering the same loop share its body. Only the innermost
  // active frame matters until an exit. Pair each exit with each reachable
  // parent, including parents discovered after the exit. Enumerating full
  // stacks here would cost 2^depth for optional loop headers.
  type Frame = string | null;
  type Cursor = { id: string; from?: string };
  const parents = new Map<string, Set<Frame>>();
  const exits = new Map<string, Map<string, Cursor>>();
  const pending: Array<Cursor & { frame: Frame }> = [];
  const visited = new Set<string>();
  function enqueue(cursor: Cursor, frame: Frame) {
    const key = JSON.stringify([cursor.id, cursor.from, frame]);
    if (visited.has(key)) return;
    visited.add(key);
    pending.push({ ...cursor, frame });
  }
  function exit(frame: string, cursor: Cursor) {
    const routes = exits.get(frame) ?? new Map<string, Cursor>();
    const key = JSON.stringify([cursor.id, cursor.from]);
    if (routes.has(key)) return;
    routes.set(key, cursor);
    exits.set(frame, routes);
    for (const parent of parents.get(frame) ?? []) enqueue(cursor, parent);
  }
  const first = nonEmptyString(steps[0]?.id);
  if (first) enqueue({ id: first }, null);
  while (pending.length) {
    const { id, from, frame } = pending.pop()!;
    const location = locations.get(id);
    if (!location) continue;
    if (frame !== null && !location.ancestors.includes(frame)) {
      // A jump out of a body unwinds it without taking its success route.
      exit(frame, { id, from });
      continue;
    }
    reachable.add(id);
    const step = location.steps[location.index]!;
    const type = nonEmptyString(step.type);
    const edges = graph.get(from ?? id)!;
    if (from === undefined && type === "loop" && Array.isArray(step.body)) {
      const child = step.body[0];
      const entry = isRecord(child) ? nonEmptyString(child.id) : undefined;
      if (entry && locations.get(entry)?.ancestors.at(-1) === id) {
        const callers = parents.get(id) ?? new Set<Frame>();
        callers.add(frame);
        parents.set(id, callers);
        for (const cursor of exits.get(id)?.values() ?? []) enqueue(cursor, frame);
        edges.add(entry);
        enqueue({ id: entry }, id);
      }
      continue;
    }
    for (const target of routes.get(id) ?? []) {
      edges.add(target);
      enqueue({ id: target }, frame);
    }
    if (fallsThrough.has(id) && location.steps[location.index + 1]) {
      untypedFallthrough.add(id);
      continue;
    }
    // Retain the original step as the source of loop completion edges.
    // Bounded iterations themselves do not introduce review cycles.
    if (frame !== null && (fallsThrough.has(id) || (type === "result" && nonEmptyString(step.status) === "continue"))) {
      const header = locations.get(frame)!;
      const loop = header.steps[header.index]!;
      // Artifacts can survive into later iterations. Only the execution
      // graph needs this edge, since review cycles have separate limits.
      if (includeIterations && loop.max_iterations !== 1) edges.add(frame);
      // Duration alone can only time out. Explicit body jumps were followed above.
      if (loopCanCompleteNormally(loop)) {
        completingLoops.add(frame);
        exit(frame, { id: frame, from: from ?? id });
      }
    }
  }
  // Keep disconnected routes available to definition-time cycle checks.
  for (const [id, targets] of routes) if (!reachable.has(id)) graph.set(id, targets);
  return { graph, reachable, untypedFallthrough, completingLoops };
}

function hasStaticSuccessTarget(
  value: unknown,
  locations: { has(id: string): boolean }
): boolean {
  const target = nonEmptyString(value);
  return target !== undefined
    && (locations.has(target) || !["continue", "ignore"].includes(target))
    && !target.includes("{{")
    && !target.includes("}}");
}

interface StepLocation {
  steps: AgentFlowWorkflowStep[];
  index: number;
  ancestors: string[];
}

function collectStepLocations(
  steps: AgentFlowWorkflowStep[],
  locations = new Map<string, StepLocation>(),
  ancestors: string[] = []
): Map<string, StepLocation> {
  steps.forEach((step, index) => {
    const id = nonEmptyString(step.id);
    if (id !== undefined && nonEmptyString(step.type) !== undefined && !locations.has(id)) {
      locations.set(id, { steps, index, ancestors });
    }
    for (const field of ["body", "steps"] as const) {
      const nested = step[field];
      if (Array.isArray(nested)) {
        const enters = id && field === "body" && nonEmptyString(step.type) === "loop";
        collectStepLocations(nested.filter(isRecord) as AgentFlowWorkflowStep[], locations, enters ? [...ancestors, id] : ancestors);
      }
    }
    if (nonEmptyString(step.type) === "parallel" && Array.isArray(step.branches)) {
      collectStepLocations(step.branches.filter(isRecord) as AgentFlowWorkflowStep[], locations, ancestors);
    }
  });
  return locations;
}

export function reachableFrom(start: string, graph: Map<string, Set<string>>): Set<string> {
  const reached = new Set<string>();
  const pending = [start];
  while (pending.length > 0) {
    const current = pending.pop()!;
    if (reached.has(current)) continue;
    reached.add(current);
    for (const target of graph.get(current) ?? []) pending.push(target);
  }
  return reached;
}

function safeSegment(value: string): string {
  const normalized = value.replace(/[^A-Za-z0-9._-]/g, "_");
  return normalized.length === 0 ? "review" : normalized;
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function nonEmptyString(value: unknown): string | undefined {
  return typeof value === "string" && value.trim().length > 0 ? value.trim() : undefined;
}
