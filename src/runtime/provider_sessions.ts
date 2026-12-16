import {
  disagreementReview, executionReachability, isReviewBoundary,
  parseAgentFlowDisagreementPolicy, reviewMembers, workflowReviewCycleStepIds
} from "./disagreement";
import { collectWorkflowSteps } from "./step_traversal";
import type { AgentFlowWorkflow, AgentFlowWorkflowStep } from "./workflow";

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

export function reachableProviderSessions(workflow: AgentFlowWorkflow): Set<string> {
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
  return new Set(configuredSessionNames.map(name => name.trim()));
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
