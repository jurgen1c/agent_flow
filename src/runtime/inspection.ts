import { AGENT_FLOW_COLLABORATION_AUTHORITY_CAPABILITIES, lintAgentFlowWorkflow } from "./validation";
import type {
  AgentFlowWorkflow,
  AgentFlowWorkflowStep,
  AgentFlowYamlMapping,
  AgentFlowYamlValue
} from "./workflow";
import { executionReachability, isReviewBoundary, loopCanCompleteNormally, reviewMembers, manualGateOutcomeTarget, stepControlRoutes, successRoutes } from "./disagreement";
import { assertAgentFlowSuccessTargetsAreUnambiguous } from "./success_routing";
import { normalizeRepoPattern } from "./policy_utils";
import { defaultAgentFlowApprovalOutputPath } from "./approval";
import { defaultAgentFlowDecisionRecordPath } from "./decision_record";

export interface AgentFlowWorkflowGraphNode {
  id: string;
  type: string;
  path: string;
  label?: string;
}

export interface AgentFlowWorkflowGraphEdge {
  from: string;
  to: string;
  kind: string;
  label?: string;
}

export interface AgentFlowWorkflowGraphSession {
  name: string;
  provider?: string;
  role?: string;
  owns: string[];
  authority: string[];
  fileScope: {
    include: string[];
    exclude: string[];
  };
}

export interface AgentFlowWorkflowGraph {
  workflow: {
    name: string;
    version: number;
    style: AgentFlowWorkflow["style"];
    maturity: AgentFlowWorkflow["maturity"];
  };
  nodes: AgentFlowWorkflowGraphNode[];
  edges: AgentFlowWorkflowGraphEdge[];
  sessions: AgentFlowWorkflowGraphSession[];
}

export class AgentFlowWorkflowGraphError extends Error {
  readonly code = "workflow.graph.node_id_collision";
  readonly nodeId: string;

  constructor(nodeId: string, existing: AgentFlowWorkflowGraphNode, duplicate: AgentFlowWorkflowGraphNode) {
    super(
      `Graph node id "${nodeId}" collides between ${existing.type} at ${existing.path} and ${duplicate.type} at ${duplicate.path}.`
    );
    this.name = "AgentFlowWorkflowGraphError";
    this.nodeId = nodeId;
  }
}

interface LocatedStep {
  step: AgentFlowWorkflowStep;
  path: string;
  nextId?: string;
}

export function explainAgentFlowWorkflow(workflow: AgentFlowWorkflow): string {
  const lines = [
    `Workflow: ${workflow.name} (version ${workflow.version})`,
    `Style: ${workflow.style}`,
    `Maturity: ${workflow.maturity}`
  ];
  const description = nonEmptyString(workflow.description);

  if (description !== undefined) {
    lines.push(`Description: ${description}`);
  }

  lines.push("", "Inputs:");
  appendNamedValues(lines, workflow.inputs);
  lines.push("", "Sessions:");
  appendSessions(lines, workflow.sessions, workflow.style);

  const collaboration = record(workflow.collaboration);
  if (collaboration !== undefined) {
    const disagreement = record(collaboration.on_disagreement);
    const details = [
      collaboration.enabled === true ? "enabled" : "disabled",
      ...namedScalarDetails(collaboration, ["max_review_cycles"]),
      ...(typeof collaboration.on_disagreement === "string"
        ? [`on_disagreement=${collaboration.on_disagreement}`]
        : disagreement === undefined ? [] : [
          `on_disagreement=${String(disagreement.strategy)}`,
          ...namedScalarDetails(disagreement, ["arbiter", "max_rounds"])
        ])
    ];
    lines.push(`Collaboration: ${details.join("; ")}`);
  }

  lines.push("", "Steps:");
  if (workflow.steps.length === 0) {
    lines.push("  (none)");
  } else {
    workflow.steps.forEach((step) => appendExplainedStep(lines, step, 1));
  }

  const reads = uniqueSorted(workflow.steps.flatMap((step) => collectArtifacts(step, "read")));
  const writes = uniqueSorted(workflow.steps.flatMap((step) => collectArtifacts(step, "write")));
  lines.push("", "Artifacts:");
  lines.push(`  Declared: ${namedKeys(workflow.artifacts)}`);
  lines.push(`  Read: ${reads.length === 0 ? "(none)" : reads.join(", ")}`);
  lines.push(`  Written: ${writes.length === 0 ? "(none)" : writes.join(", ")}`);

  lines.push("", "Policies:");
  const policyEntries: Array<[string, AgentFlowYamlValue | undefined]> = [
    ["policies", workflow.policies],
    ["limits", workflow.limits],
    ["retention", workflow.retention],
    ["notify", workflow.notify]
  ];
  const presentPolicies = policyEntries.filter(([, value]) => value !== undefined);
  if (presentPolicies.length === 0) {
    lines.push("  (none)");
  } else {
    presentPolicies.forEach(([name, value]) => lines.push(`  ${name}: ${stableInline(value)}`));
  }

  const warnings = lintAgentFlowWorkflow(workflow).warnings;
  lines.push("", "Warnings:");
  if (warnings.length === 0) {
    lines.push("  (none)");
  } else {
    warnings.forEach((warning) => lines.push(`  - ${warning.code} (${warning.path}): ${warning.message}`));
  }

  return lines.join("\n");
}

export function buildAgentFlowWorkflowGraph(workflow: AgentFlowWorkflow): AgentFlowWorkflowGraph {
  assertAgentFlowSuccessTargetsAreUnambiguous(workflow.steps);
  const nodes: AgentFlowWorkflowGraphNode[] = [];
  const edges: AgentFlowWorkflowGraphEdge[] = [];
  const locatedSteps: LocatedStep[] = [];

  const execution = executionReachability(workflow.steps);
  collectStepList(workflow.steps, "steps", nodes, edges, locatedSteps, execution.reachable);

  const stepIds = new Set(locatedSteps.map(({ step }) => nonEmptyString(step.id)).filter(isString));
  for (const { step, nextId } of locatedSteps) {
    const source = nonEmptyString(step.id);
    if (source === undefined) {
      continue;
    }

    const type = nonEmptyString(step.type);
    if (type === "loop") {
      if (!loopCanCompleteNormally(step) || (execution.reachable.has(source) && !execution.completingLoops.has(source))) continue;
    }
    const targets = explicitTargets(step);
    let success = stepControlRoutes(step, stepIds).canAdvance ? nextId : undefined;
    if (success) edges.push({ from: source, to: success, kind: "next" });
    if (type === "approval") {
      if (!targets.some(target => target.kind === "on_reject")) targets.push({ to: "cancel", kind: "on_reject" });
      if (nonEmptyString(step.reviewer) === "human" && !targets.some(target => target.kind === "on_cancel"))
        targets.push({ to: "cancel", kind: "on_cancel" });
    }
    for (const target of targets) {
      const primary = target.kind === "then" || target.kind === "goto";
      const policy = target.kind === "on_failure.then" && ["pause", "fail", "continue", "ignore"].includes(target.to);
      if (!policy && stepIds.has(target.to)) {
        if (primary) success = target.to;
        edges.push({ from: source, to: target.to, kind: target.kind, ...(target.label === undefined ? {} : { label: target.label }) });
      } else if (["continue", "ignore"].includes(target.to)) {
        if (primary) success = nextId;
        if (nextId !== undefined) edges.push({ from: source, to: nextId, kind: "next" });
      } else if (isTerminalTarget(target.to)) {
        const terminalId = `terminal:${target.to}`;
        if (primary) success = terminalId;
        nodes.push({ id: terminalId, type: "terminal", path: terminalId, label: target.to });
        edges.push({ from: source, to: terminalId, kind: target.kind, ...(target.label === undefined ? {} : { label: target.label }) });
      }
    }

    if (type === "parallel" && success && isReviewBoundary(step)) {
      // Reuse the resolved success edge, including terminal nodes and named steps.
      for (const member of reviewMembers(step)) {
        const id = nonEmptyString(member.id);
        if (id) edges.push({ from: id, to: success, kind: "join" });
      }
    }
    if (type === "manual_gate") {
      for (const choice of stringValues(step.options)) {
        const option = choice.trim();
        // Pause choices leave the gate open even if a step is named pause.
        const paused = option === "pause" || option === "paused";
        const destination = manualGateOutcomeTarget(step, option);
        if (!paused) {
          // Custom choices use the ordinary success route already rendered above.
          if (!destination) continue;
          const field = option === "cancelled" ? "on_cancel" : `on_${option}`;
          if (targets.some(target => target.kind === field)) continue;
          if (stepIds.has(destination)) {
            edges.push({ from: source, to: destination, kind: "option", label: option });
            continue;
          }
        }
        const label = option === "reject" ? "cancel" : option;
        const terminalId = `terminal:${label}`;
        nodes.push({ id: terminalId, type: "terminal", path: terminalId, label });
        edges.push({ from: source, to: terminalId, kind: "option", label: option });
      }
    }
  }

  return {
    workflow: {
      name: workflow.name,
      version: workflow.version,
      style: workflow.style,
      maturity: workflow.maturity
    },
    nodes: stableUniqueNodes(nodes),
    edges: stableUniqueEdges(edges),
    sessions: collaborationSessions(workflow.sessions, workflow.style)
  };
}

export function renderAgentFlowWorkflowGraph(workflow: AgentFlowWorkflow): string {
  const graph = buildAgentFlowWorkflowGraph(workflow);
  const lines = [
    `Workflow graph: ${graph.workflow.name} (version ${graph.workflow.version})`,
    `Style: ${graph.workflow.style}`,
    `Maturity: ${graph.workflow.maturity}`,
    "",
    "Sessions:"
  ];

  if (graph.sessions.length === 0) {
    lines.push("  (none)");
  } else {
    graph.sessions.forEach((session) => {
      const details = [
        ...(session.role === undefined ? [] : [`role=${session.role}`]),
        `authority=${session.authority.length === 0 ? "none" : session.authority.join(",")}`,
        ...(session.owns.length === 0 ? [] : [`owns=${session.owns.join(",")}`]),
        ...(session.fileScope.include.length === 0 ? [] : [`file_scope.include=${session.fileScope.include.join(",")}`]),
        ...(session.fileScope.exclude.length === 0 ? [] : [`file_scope.exclude=${session.fileScope.exclude.join(",")}`])
      ];
      lines.push(`  ${session.name}: ${details.join("; ")}`);
    });
  }

  lines.push(
    "",
    "Nodes:"
  );

  if (graph.nodes.length === 0) {
    lines.push("  (none)");
  } else {
    graph.nodes.forEach((node) => {
      const label = node.label === undefined ? "" : ` — ${node.label}`;
      lines.push(`  ${node.id} [${node.type}]${label} (${node.path})`);
    });
  }

  lines.push("", "Edges:");
  if (graph.edges.length === 0) {
    lines.push("  (none)");
  } else {
    graph.edges.forEach((edge) => {
      const description = edge.label === undefined ? edge.kind : edge.label;
      lines.push(`  ${edge.from} -> ${edge.to} [${description}]`);
    });
  }

  return lines.join("\n");
}

function collectStepList(
  steps: AgentFlowWorkflowStep[],
  path: string,
  nodes: AgentFlowWorkflowGraphNode[],
  edges: AgentFlowWorkflowGraphEdge[],
  locatedSteps: LocatedStep[],
  reachable: ReadonlySet<string>,
  parent?: { id: string; label: string; kind?: string },
  indexOffset = 0
): void {
  const ids = steps.map((step) => nonEmptyString(step.id));
  const first = ids.find(isString);
  if (parent !== undefined && first !== undefined) {
    edges.push({ from: parent.id, to: first, kind: parent.kind ?? "contains", label: parent.label });
  }

  steps.forEach((step, index) => {
    const stepPath = `${path}[${index + indexOffset}]`;
    const id = nonEmptyString(step.id);
    const type = nonEmptyString(step.type) ?? "unknown";
    if (id === undefined) {
      return;
    }

    nodes.push({ id, type, path: stepPath, ...(stepLabel(step) === undefined ? {} : { label: stepLabel(step) }) });
    // Direct entry bypasses the fork and join. The executor advances
    // between these members like siblings in any other step list.
    if (type === "parallel" && !reachable.has(id) && isReviewBoundary(step)) {
      const members = reviewMembers(step);
      if (members.some(member => reachable.has(String(member.id).trim()))) {
        const field = step.steps ? "steps" : "branches";
        collectStepList(members, stepPath + "." + field, nodes, edges, locatedSteps, reachable);
        return;
      }
    }
    const nextId = ids.slice(index + 1).find(isString);
    locatedSteps.push({ step, path: stepPath, ...(nextId === undefined ? {} : { nextId }) });
    for (const field of ["body", "steps"] as const) {
      const nested = step[field];
      if (type === "parallel" && field === "steps" && Array.isArray(nested) &&
          isReviewBoundary(step)) {
        nested.forEach((member, offset) => {
          const child = member as AgentFlowWorkflowStep;
          collectStepList([child], stepPath + ".steps", nodes, edges, locatedSteps, reachable,
            { id, label: String(child.reviewer), kind: "branch" }, offset);
        });
      } else if (Array.isArray(nested)) {
        collectStepList(
          nested.filter(isRecord) as AgentFlowWorkflowStep[],
          `${stepPath}.${field}`,
          nodes,
          edges,
          locatedSteps,
          reachable,
          { id, label: type === "loop" ? `loop ${field}` : field }
        );
      }
    }

    if (type === "parallel" && Array.isArray(step.branches)) {
      step.branches.forEach((value, branchIndex) => {
        if (!isRecord(value)) {
          return;
        }
        const branchName = nonEmptyString(value.id) ?? String(branchIndex + 1);
        const branchId = `${id}.branch.${branchName}`;
        const branchPath = `${stepPath}.branches[${branchIndex}]`;
        const branchLabel = namedScalarDetails(value, ["session", "strategy"]).join("; ");
        if (nonEmptyString(value.type) !== undefined) {
          collectStepList(
            [value as AgentFlowWorkflowStep],
            `${stepPath}.branches`,
            nodes,
            edges,
            locatedSteps,
            reachable,
            { id, label: branchName, kind: "branch" },
            branchIndex
          );
          return;
        }
        nodes.push({ id: branchId, type: "parallel_branch", path: branchPath, ...(branchLabel.length === 0 ? {} : { label: branchLabel }) });
        edges.push({ from: id, to: branchId, kind: "branch", label: branchName });

        for (const field of ["body", "steps"] as const) {
          const nested = value[field];
          if (Array.isArray(nested)) {
            collectStepList(
              nested.filter(isRecord) as AgentFlowWorkflowStep[],
              `${branchPath}.${field}`,
              nodes,
              edges,
              locatedSteps,
              reachable,
              { id: branchId, label: field }
            );
          }
        }
      });
    }
  });
}

function appendExplainedStep(lines: string[], step: AgentFlowWorkflowStep, depth: number): void {
  const indent = "  ".repeat(depth);
  const id = nonEmptyString(step.id) ?? "(missing id)";
  const type = nonEmptyString(step.type) ?? "unknown";
  const label = stepLabel(step);
  lines.push(`${indent}- ${id} [${type}]${label === undefined ? "" : ` — ${label}`}`);

  const reads = uniqueSorted(collectDirectArtifacts(step, "read"));
  const writes = uniqueSorted(collectDirectArtifacts(step, "write"));
  if (reads.length > 0) {
    lines.push(`${indent}  reads: ${reads.join(", ")}`);
  }
  if (writes.length > 0) {
    lines.push(`${indent}  writes: ${writes.join(", ")}`);
  }

  for (const field of ["body", "steps"] as const) {
    const nested = step[field];
    if (Array.isArray(nested)) {
      lines.push(`${indent}  ${field}:`);
      nested.filter(isRecord).forEach((entry) => appendExplainedStep(lines, entry as AgentFlowWorkflowStep, depth + 2));
    }
  }

  if (type === "parallel" && Array.isArray(step.branches)) {
    step.branches.forEach((value, index) => {
      if (!isRecord(value)) {
        return;
      }
      if (nonEmptyString(value.type) !== undefined) {
        appendExplainedStep(lines, value as AgentFlowWorkflowStep, depth + 1);
        return;
      }
      const branchName = nonEmptyString(value.id) ?? String(index + 1);
      const details = namedScalarDetails(value, ["session", "strategy"]);
      lines.push(`${indent}  - branch ${branchName}${details.length === 0 ? "" : ` — ${details.join("; ")}`}`);
      for (const field of ["body", "steps"] as const) {
        const nested = value[field];
        if (Array.isArray(nested)) {
          nested.filter(isRecord).forEach((entry) => appendExplainedStep(lines, entry as AgentFlowWorkflowStep, depth + 2));
        }
      }
    });
  }
}

function stepLabel(step: AgentFlowWorkflowStep): string | undefined {
  const fieldsByType: Record<string, string[]> = {
    approval: ["reviewer"],
    challenge: ["from", "to"],
    consult: ["from", "to"],
    decision_record: ["owner", "topic"],
    handoff: ["from", "to"],
    external_action: ["integration", "approval"],
    parallel: ["strategy", "max_concurrency"],
    manual_gate: ["message"],
    mcp_call: ["server", "tool"],
    review: ["reviewer", "subject"],
    session_request: ["session", "prompt"],
    workflow: ["workflow"]
  };
  const details = namedScalarDetails(step, fieldsByType[String(step.type)] ?? []);
  if (step.type === "manual_gate" && stringValues(step.options).length > 0) {
    details.push(`options=${stringValues(step.options).join(",")}`);
  }
  return details.length === 0 ? undefined : details.join("; ");
}

function explicitTargets(step: AgentFlowWorkflowStep): Array<{ to: string; kind: string; label?: string }> {
  const targets: Array<{ to: string; kind: string; label?: string }> = [];
  const routes = successRoutes(step);
  for (const field of ["then", "else", "goto", "on_approve", "on_cancel", "on_reject"] as const) {
    const value = nonEmptyString(step[field]);
    // Keep declared interaction options visible in the definition graph,
    // including those on simulation-only parallel branches.
    if (value && !field.startsWith("on_") && !routes.includes(value)) continue;
    if (value !== undefined && !isDynamic(value)) {
      targets.push({ to: value, kind: field });
    }
  }

  if (Array.isArray(step.branches) && nonEmptyString(step.type) !== "parallel") {
    step.branches.forEach((value) => {
      if (!isRecord(value)) {
        return;
      }
      const target = nonEmptyString(value.then);
      if (target !== undefined && !isDynamic(target)) {
        const condition = nonEmptyString(value.if);
        targets.push({ to: target, kind: "then", ...(condition === undefined ? {} : { label: `if ${condition}` }) });
      }
    });
  }

  const onFailure = record(step.on_failure);
  if (onFailure !== undefined) {
    collectFailureTargets(onFailure, "on_failure", targets);
  }
  return targets;
}

function collectFailureTargets(
  failure: AgentFlowYamlMapping,
  prefix: string,
  targets: Array<{ to: string; kind: string; label?: string }>
): void {
  for (const field of ["then", "return_to"] as const) {
    const value = nonEmptyString(failure[field]);
    if (value !== undefined && !isDynamic(value)) {
      targets.push({ to: value, kind: `${prefix}.${field}` });
    }
  }
  for (const field of ["on_remediated", "on_unresolved"] as const) {
    const nested = record(failure[field]);
    if (nested !== undefined) {
      collectFailureTargets(nested, `${prefix}.${field}`, targets);
    }
  }
}

function collectArtifacts(step: AgentFlowWorkflowStep, direction: "read" | "write"): string[] {
  const direct = collectDirectArtifacts(step, direction);
  const nested: string[] = [];
  for (const field of ["body", "steps", ...(nonEmptyString(step.type) === "parallel" ? ["branches"] : [])]) {
    const values = step[field];
    if (Array.isArray(values)) {
      values.filter(isRecord).forEach((entry) => nested.push(...collectArtifacts(entry as AgentFlowWorkflowStep, direction)));
    }
  }
  return [...direct, ...nested];
}

function collectDirectArtifacts(step: AgentFlowWorkflowStep, direction: "read" | "write"): string[] {
  if (direction === "read") {
    const input = nonEmptyString(step.input);
    const inputs = stringValues(step.inputs);
    const artifacts = ["approval", "challenge", "consult", "decision_record", "review", "handoff", "external_action"].includes(String(step.type)) ? stringValues(step.artifacts) : [];
    return [...inputs, ...(input === undefined ? [] : [input]), ...artifacts];
  }
  const output = nonEmptyString(step.output);
  const saveAs = step.type === "input_request" ? nonEmptyString(step.save_as) : undefined;
  const stepId = nonEmptyString(step.id);
  const generated = output === undefined && stepId !== undefined
    ? step.type === "approval" ? defaultAgentFlowApprovalOutputPath(stepId)
      : step.type === "decision_record" ? defaultAgentFlowDecisionRecordPath(stepId) : undefined
    : undefined;
  const outputs = step.type === "approval" || step.type === "decision_record" ? [] : stringValues(step.outputs);
  return [...outputs, ...(output === undefined ? generated === undefined ? [] : [generated] : [output]), ...(saveAs === undefined ? [] : [saveAs])];
}

function appendNamedValues(lines: string[], values: Record<string, AgentFlowYamlValue> | undefined): void {
  if (values === undefined || Object.keys(values).length === 0) {
    lines.push("  (none)");
    return;
  }
  Object.keys(values).sort().forEach((name) => lines.push(`  ${name}: ${stableInline(values[name])}`));
}

function appendSessions(
  lines: string[],
  sessions: Record<string, AgentFlowYamlValue> | undefined,
  style: AgentFlowWorkflow["style"]
): void {
  if (sessions === undefined || Object.keys(sessions).length === 0) {
    lines.push("  (none)");
    return;
  }
  Object.keys(sessions).sort().forEach((name) => {
    const value = sessions[name];
    const metadata = collaborationSession(name, value, style);
    const details = [
      ...(metadata.provider === undefined ? [] : [`provider=${metadata.provider}`]),
      ...(metadata.role === undefined ? [] : [`role=${metadata.role}`]),
      ...(isRecord(value) ? namedScalarDetails(value, ["resume"]) : []),
      ...(metadata.owns.length === 0 ? [] : [`owns=${metadata.owns.join(",")}`]),
      `authority=${metadata.authority.length === 0 ? "none" : metadata.authority.join(",")}`,
      ...(metadata.fileScope.include.length === 0 ? [] : [`file_scope.include=${metadata.fileScope.include.join(",")}`]),
      ...(metadata.fileScope.exclude.length === 0 ? [] : [`file_scope.exclude=${metadata.fileScope.exclude.join(",")}`])
    ];
    lines.push(`  ${name}${details.length === 0 ? "" : `: ${details.join("; ")}`}`);
  });
}

function collaborationSessions(
  sessions: Record<string, AgentFlowYamlValue> | undefined,
  style: AgentFlowWorkflow["style"]
): AgentFlowWorkflowGraphSession[] {
  return Object.entries(sessions ?? {})
    .map(([name, session]) => collaborationSession(name, session, style))
    .sort((left, right) => left.name.localeCompare(right.name));
}

function collaborationSession(
  name: string,
  value: AgentFlowYamlValue | undefined,
  style: AgentFlowWorkflow["style"]
): AgentFlowWorkflowGraphSession {
  if (!isRecord(value)) {
    return {
      name,
      owns: [],
      authority: [`invalid_session:${JSON.stringify(value)}`],
      fileScope: { include: [], exclude: [] }
    };
  }
  const session = value as AgentFlowYamlMapping;
  const authorityValue = session.authority;
  const authority = record(authorityValue);
  const supportedAuthority = new Set<string>(AGENT_FLOW_COLLABORATION_AUTHORITY_CAPABILITIES);
  const explicitAuthority = authority === undefined ? [] : Object.entries(authority)
    .filter(([capability, enabled]) => supportedAuthority.has(capability) && enabled === true)
    .map(([capability]) => capability)
    .sort();
  const invalidAuthority = authorityValue !== undefined && authority === undefined
    ? [invalidInspectionValue(authorityValue)]
    : Object.entries(authority ?? {})
      .filter(([capability, enabled]) => !supportedAuthority.has(capability) || typeof enabled !== "boolean")
      .map(([capability, enabled]) => invalidInspectionValue({ [capability]: enabled }));
  const hasEnabledAuthority = authority !== undefined && Object.values(authority).some((enabled) => enabled === true);
  const advisoryDefault = style === "collaborative" &&
    (authorityValue === undefined || authority !== undefined && authority.can_advise !== false && !hasEnabledAuthority);
  const fileScopeValue = session.file_scope;
  const fileScope = record(fileScopeValue);
  const invalidFileScope = fileScopeValue !== undefined && fileScope === undefined
    ? [invalidInspectionValue(fileScopeValue)]
    : [];
  const provider = inspectableString(session.provider);
  const role = inspectableString(session.role);
  return {
    name,
    ...(provider === undefined ? {} : { provider }),
    ...(role === undefined ? {} : { role }),
    owns: inspectableStringList(session.owns),
    authority: uniqueSorted([...(advisoryDefault ? ["advisory"] : explicitAuthority), ...invalidAuthority]),
    fileScope: {
      include: uniqueSorted([...invalidFileScope, ...normalizedFileScopePatterns(fileScope?.include)]),
      exclude: normalizedFileScopePatterns(fileScope?.exclude)
    }
  };
}

function inspectableString(value: AgentFlowYamlValue | undefined): string | undefined {
  if (value === undefined) return undefined;
  return nonEmptyString(value) ?? invalidInspectionValue(value);
}

function inspectableStringList(value: AgentFlowYamlValue | undefined): string[] {
  if (value === undefined) return [];
  if (!Array.isArray(value)) return [invalidInspectionValue(value)];
  return uniqueSorted(value.map((entry) => inspectableString(entry) ?? invalidInspectionValue(entry)));
}

function normalizedFileScopePatterns(value: AgentFlowYamlValue | undefined): string[] {
  if (value === undefined) return [];
  if (!Array.isArray(value)) return [invalidInspectionValue(value)];
  return uniqueSorted(value.map((pattern) =>
    typeof pattern !== "string"
      ? invalidInspectionValue(pattern)
      : normalizeRepoPattern(pattern) ?? invalidInspectionValue(pattern)
  ));
}

function invalidInspectionValue(value: AgentFlowYamlValue | undefined): string {
  return `invalid:${JSON.stringify(value)}`;
}

function stableUniqueNodes(nodes: AgentFlowWorkflowGraphNode[]): AgentFlowWorkflowGraphNode[] {
  const byId = new Map<string, AgentFlowWorkflowGraphNode>();
  nodes.forEach((node) => {
    const existing = byId.get(node.id);
    if (existing === undefined) {
      byId.set(node.id, node);
    } else if (!sameGraphNode(existing, node)) {
      throw new AgentFlowWorkflowGraphError(node.id, existing, node);
    }
  });
  return [...byId.values()].sort((left, right) => compareGraphPaths(left.path, right.path) || left.id.localeCompare(right.id));
}

function sameGraphNode(left: AgentFlowWorkflowGraphNode, right: AgentFlowWorkflowGraphNode): boolean {
  return left.type === right.type && left.path === right.path && left.label === right.label;
}

function compareGraphPaths(left: string, right: string): number {
  const leftParts = left.split(/(\d+)/);
  const rightParts = right.split(/(\d+)/);
  const length = Math.max(leftParts.length, rightParts.length);

  for (let index = 0; index < length; index += 1) {
    const leftPart = leftParts[index];
    const rightPart = rightParts[index];
    if (leftPart === rightPart) {
      continue;
    }
    if (leftPart === undefined) {
      return -1;
    }
    if (rightPart === undefined) {
      return 1;
    }
    if (/^\d+$/.test(leftPart) && /^\d+$/.test(rightPart)) {
      const difference = Number(leftPart) - Number(rightPart);
      if (difference !== 0) {
        return difference;
      }
    }
    return leftPart.localeCompare(rightPart);
  }

  return 0;
}

function stableUniqueEdges(edges: AgentFlowWorkflowGraphEdge[]): AgentFlowWorkflowGraphEdge[] {
  const unique = new Map<string, AgentFlowWorkflowGraphEdge>();
  edges.forEach((edge) => unique.set(`${edge.from}\0${edge.to}\0${edge.kind}\0${edge.label ?? ""}`, edge));
  return [...unique.values()].sort((left, right) =>
    left.from.localeCompare(right.from) || left.to.localeCompare(right.to) || left.kind.localeCompare(right.kind) || (left.label ?? "").localeCompare(right.label ?? "")
  );
}

function namedScalarDetails(value: AgentFlowYamlMapping, fields: string[]): string[] {
  return fields.flatMap((field) => {
    const entry = value[field];
    return typeof entry === "string" || typeof entry === "number" || typeof entry === "boolean" ? [`${field}=${String(entry)}`] : [];
  });
}

function stableInline(value: AgentFlowYamlValue | undefined): string {
  return JSON.stringify(sortValue(value));
}

function sortValue(value: AgentFlowYamlValue | undefined): AgentFlowYamlValue | undefined {
  if (Array.isArray(value)) {
    return value.map(sortValue) as AgentFlowYamlValue[];
  }
  if (isRecord(value)) {
    const sorted: AgentFlowYamlMapping = {};
    Object.keys(value).sort().forEach((key) => { sorted[key] = sortValue(value[key]); });
    return sorted;
  }
  return value;
}

function namedKeys(value: Record<string, AgentFlowYamlValue> | undefined): string {
  const keys = Object.keys(value ?? {}).sort();
  return keys.length === 0 ? "(none)" : keys.join(", ");
}

function stringValues(value: AgentFlowYamlValue | undefined): string[] {
  return Array.isArray(value) ? value.filter(isString) : [];
}

function record(value: AgentFlowYamlValue | undefined): AgentFlowYamlMapping | undefined {
  return isRecord(value) ? value : undefined;
}

function isRecord(value: unknown): value is AgentFlowYamlMapping {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function nonEmptyString(value: unknown): string | undefined {
  return typeof value === "string" && value.trim().length > 0 ? value.trim() : undefined;
}

function isString(value: unknown): value is string {
  return typeof value === "string";
}

function uniqueSorted(values: string[]): string[] {
  return [...new Set(values)].sort();
}

function isTerminalTarget(value: string): boolean {
  return [
    "cancel",
    "cancelled",
    "complete",
    "completed",
    "continue",
    "fail",
    "failed",
    "ignore",
    "pause",
    "paused"
  ].includes(value);
}

function isDynamic(value: string): boolean {
  return value.includes("{{") || value.includes("}}");
}
