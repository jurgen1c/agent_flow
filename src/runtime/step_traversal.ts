import type { AgentFlowWorkflowStep } from "./workflow";

// Condition branches are route metadata. Only parallel branches contain steps.
const nested = ["body", "steps"] as const;
const parallel = [...nested, "branches"] as const;
export function nestedExecutionFields(step: AgentFlowWorkflowStep) {
  return String(step.type ?? "").trim() === "parallel" ? parallel : nested;
}

function* executableSteps(steps: unknown[]): Generator<AgentFlowWorkflowStep> {
  for (const entry of steps) {
    if (entry === null || typeof entry !== "object" || Array.isArray(entry)) continue;
    const step = entry as AgentFlowWorkflowStep;
    if (typeof step.type === "string" && step.type.trim()) yield step;
    for (const field of nestedExecutionFields(step)) {
      const children = step[field];
      if (Array.isArray(children)) yield* executableSteps(children);
    }
  }
}

export function findWorkflowStep(steps: AgentFlowWorkflowStep[], stepId: string) {
  for (const step of executableSteps(steps)) {
    if (typeof step.id === "string" && step.id.trim() === stepId) return step;
  }
  return undefined;
}

export function collectWorkflowSteps(steps: AgentFlowWorkflowStep[]) {
  return [...executableSteps(steps)];
}

export function referencedWorkflowNames(
  steps: AgentFlowWorkflowStep[]
): string[] {
  const names = new Set<string>();
  for (const step of executableSteps(steps)) {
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
