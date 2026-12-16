import {
  disagreementReview, executionReachability, isReviewBoundary,
  parseAgentFlowDisagreementPolicy, reviewMembers, workflowReviewCycleStepIds
} from "./disagreement";
import { collectWorkflowSteps } from "./step_traversal";
import type { AgentFlowWorkflow, AgentFlowWorkflowStep } from "./workflow";

function reachableProviderSteps(steps: AgentFlowWorkflowStep[]) {
  const { reachable } = executionReachability(steps);
  const all = collectWorkflowSteps(steps);
  const calls = new Set(reachable);
  // Parallel members run as part of the group and have no independent entry edge.
  for (const step of all) {
    if (String(step.type).trim() !== "parallel" || !reachable.has(String(step.id).trim()) || !isReviewBoundary(step)) continue;
    for (const member of reviewMembers(step)) calls.add(String(member.id).trim());
  }
  return { reachable, calls: all.filter(step => calls.has(String(step.id).trim())) };
}

function isSessionRequestStep(step: AgentFlowWorkflowStep): boolean {
  const type = String(step.type ?? "").trim();
  return ["challenge", "consult", "review", "session_request"].includes(type)
    || (type === "parallel" && isReviewBoundary(step))
    || (type === "approval" && String(step.reviewer ?? "").trim() !== "human");
}

export function collectSessionRequestSteps(steps: AgentFlowWorkflowStep[]): AgentFlowWorkflowStep[] {
  return reachableProviderSteps(steps).calls.filter(isSessionRequestStep);
}

export function reachableProviderSessions(workflow: AgentFlowWorkflow): Set<string> {
  const { calls, reachable } = reachableProviderSteps(workflow.steps);
  const sessionRequestSteps = calls.filter(isSessionRequestStep);
  const configuredSessionNames = [
    ...sessionRequestSteps.map((step) => {
      const type = typeof step.type === "string" ? step.type.trim() : "";
      return type === "review" || type === "approval" ? step.reviewer
        : type === "consult" || type === "challenge" ? step.to : step.session;
    })
      .filter((session): session is string => typeof session === "string"),
    ...disagreementResolvers(workflow, reachable).values(),
    ...collectRecoveryRouteSessions(calls),
    ...calls
      .filter((step) => String(step.type ?? "").trim() === "mcp_call" && String(step.via ?? "direct").trim() === "codex")
      .flatMap((step) => typeof step.session === "string" ? [step.session] : [])
  ];
  return new Set(configuredSessionNames.map(name => name.trim()));
}

// Resolver calls use the boundary ID. Parallel members are provider calls,
// but are not independent arbitration points unless directly routed to.
export function disagreementResolvers(workflow: AgentFlowWorkflow, reachable?: Set<string>): Map<string, string> {
  const resolvers = new Map<string, string>();
  const collaboration = workflow.collaboration;
  if (workflow.style !== "collaborative" || !collaboration || typeof collaboration !== "object" || Array.isArray(collaboration)
      || typeof collaboration.max_review_cycles !== "number" || !Number.isSafeInteger(collaboration.max_review_cycles)
      || collaboration.max_review_cycles < 1 || collaboration.on_disagreement === undefined) return resolvers;
  const policy = parseAgentFlowDisagreementPolicy(collaboration.on_disagreement);
  if (policy.arbiter === undefined && policy.strategy !== "owner_decides") return resolvers;
  reachable ??= executionReachability(workflow.steps).reachable;
  const reviewCycleIds = workflowReviewCycleStepIds(workflow);
  for (const step of collectWorkflowSteps(workflow.steps)) {
    const id = String(step.id ?? "").trim();
    if (!reachable.has(id) || !reviewCycleIds.has(id) || !isReviewBoundary(step)) continue;
    const resolver = policy.arbiter ?? String(disagreementReview(step).subject ?? "").trim();
    if (resolver) resolvers.set(id, resolver);
  }
  return resolvers;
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
