# Workflow reference

[Documentation](README.md) · [CLI commands](command-reference.md) · [Inspector guide](inspector.md)

The CLI loads concrete model targets from the user config and portable aliases
from the repository. The [provider guide](session-providers.md) covers the
built-in options. Applications can register `kind: "custom"` adapters through
the programmatic API without either configuration file. The standalone CLI
cannot load those adapters. For installer-supplied programs and approval
requirements, see [Live Dev Flow](dev-flow.md).

## Model configuration

Put concrete models and endpoints in
`${XDG_CONFIG_HOME:-~/.config}/agent-flow/config.yml`. Replace the model names and profile with your own.

```yaml
version: 1
targets:
  codex-main:
    kind: frontier
    driver: codex-cli
    model: YOUR_CODEX_MODEL
    profile: deep-review
    reasoning_effort: high
    enabled: true
  claude-main:
    kind: frontier
    driver: claude-code
    model: YOUR_CLAUDE_MODEL
    enabled: true
  qwen-local:
    kind: local
    driver: openai-compatible
    base_url: http://127.0.0.1:11434/v1
    model: qwen3
    enabled: true
```

Map stable workflow aliases in the repository’s `.agent-flow.yml` and commit it.

```yaml
version: 1
providers:
  implementer: { kind: frontier, target: codex-main }
  drafter: { kind: local, target: qwen-local }
workflows: workflows
```

This workflow fragment limits the writer to two calls through the local `drafter` alias.

```yaml
sessions:
  writer: { provider: drafter }

policies:
  model_usage:
    allowed_providers: [drafter]

limits:
  max_model_calls: 2
```

API targets name a credential environment variable with `api_key_env`. Secrets
never belong in either YAML file. Use `--provider alias=target` on a new run to
swap Qwen for Gemma, Claude for Codex, or another same-kind target. See
[Configure local or cloud models](quickstart.md#configure-local-or-cloud-models)
for native CLI and HTTP drivers plus a multi-model workflow. `codex-cli` and
`claude-code` use the developer's existing CLI installation and login. Codex
can also be selected directly with `provider: codex`, without an Agent Flow
provider catalog. Model, profile, and reasoning overrides may be declared on a
session or step, or supplied to `agent-flow run`. Omitted settings come from
Codex's normal configuration.

Sessions with `resume: true` persist the native Codex thread or Claude session across steps.
If that external session disappears, inspect the paused run and explicitly
start a fresh native session with
`agent-flow resume <run-id> --reset-session <session-name>`.

Outside guarded live runs, pass-through Codex runs at the repository root with the normal process environment and owns
its configuration, authentication, permissions/sandbox, rules, skills,
plugins, and MCP servers. Agent Flow does not add an outer `bubblewrap` or
`flock` boundary and does not suppress ambient Codex features. Claude and HTTP
provider boundaries are unchanged.

Codex-mediated `mcp_call` steps declare one output artifact. Agent Flow verifies
the exact completed MCP event and derives that artifact from the tool result.

## Inputs and context

Run inputs can come from a fixture, a JSON object file, or repeatable CLI flags.

```bash
agent-flow run workflow.yml --id AF-123 \
  --input-file inputs.json --input ticket_key=AF-123 --input dry_run=true
```

They merge in that order, with later sources winning. Duplicate `--input` keys,
unknown inputs, and missing required inputs fail before run creation.

Inside a `session_request`, `inputs` remains an artifact-path list. Use
`context` for scalar run values. Both may be supplied together. Context values
may be strings, finite numbers, booleans, or `null`, and exact
`{{ inputs.<name> }}` references preserve that scalar type. Agent Flow appends
the resolved mapping to the provider prompt as deterministic JSON after applying
the workflow's sensitive-input policy.

```yaml
- id: fetch_jira_ticket
  type: session_request
  session: jira_reader
  prompt: prompts/fetch-jira-ticket.md
  context:
    ticket_key: "{{ inputs.ticket_key }}"
  inputs: []
  outputs:
    - jira/ticket.json
    - jira/ticket.md
```

With a Codex-backed `jira_reader`, the prompt may ask Codex to use its installed
Atlassian MCP server. Agent Flow supplies the ticket key as bounded context. It
does not require a hard-coded `mcp_call`. Use `inputs` as well when the same
request also needs artifact content.

## Custom providers and child workflows

For custom registrations, Agent Flow pins
the provider name in the workflow but cannot fingerprint changes inside
application-owned adapter code. Applications that want configured-provider
drift protection for their own adapter can use `registerConfigured` with a
complete local/frontier descriptor and a privacy-safe target fingerprint.

Nested `type: workflow` steps execute a referenced workflow as a linked child
run. By default the CLI resolves referenced workflows from the entry workflow's
directory. Set `workflows:` in `.agent-flow.yml` to use an explicit registry
file or directory. The child receives the declared `inputs`, pauses and resumes
through its parent, and promotes only the paths declared by the parent step's
`outputs` after the child completes. Every requested path must also be declared
as an output by a step in the child workflow. Mismatches, missing, duplicate,
and recursive workflow references fail before execution. Programmatic hosts pass the workflow registry
as the final `executeAgentFlowCommandPipeline` argument. Child input expressions
must occupy the whole value and may use only `step.id`, `inputs.<name>`, or
`artifacts.<path>`. Plain values without expression delimiters remain literal.

## Recovery sessions

Recovery session providers report `metadata.recovery_status` as `remediated` or `unresolved`.
Routed remediation that writes repository files must explicitly authorize them
through the existing session authority and layered `file_scope` policy. Codex
remediation still requires those declarations, but Codex's own sandbox is the
filesystem enforcement boundary for the pass-through provider. Context
injected into an active recovery session marks it dirty and reruns the provider
with a persisted `recovery-context/injected.md` input.

## Package exports

Programmatic CLI routing is exported from `@jurgen1c/agent-flow/cli`.
Schemas are exported from `@jurgen1c/agent-flow/schemas/approval`,
`@jurgen1c/agent-flow/schemas/challenge`,
`@jurgen1c/agent-flow/schemas/config`, `@jurgen1c/agent-flow/schemas/consult`,
`@jurgen1c/agent-flow/schemas/decision-record`,
`@jurgen1c/agent-flow/schemas/disagreement`,
`@jurgen1c/agent-flow/schemas/failure-classification`,
`@jurgen1c/agent-flow/schemas/review`, and
`@jurgen1c/agent-flow/schemas/workflow`.

## Reviews and approvals

Collaborative workflows opt in with `collaboration.enabled: true`. Their
sessions declare roles and may declare ownership, authority, and file scopes.
Sessions remain advisory unless stronger authority is explicit. Both `explain`
and `graph` surface the normalized role and authority model.
Formal `review` steps invoke the declared reviewer session, require explicit
`can_request_changes` and `can_approve` authority, and publish JSON artifacts
with `approved`, `changes_requested`, or `unresolved` status plus a structured
`findings` array. Conditions can route directly from those persisted results.
Bounded `consult` and `challenge` steps invoke their declared target session
with one static question and explicit input artifacts. Consults publish advice
and recommendations and may block only when both the step and target authority
allow it. Challenges persist an answered or unresolved rationale. Both result
types are strict JSON artifacts and malformed provider output fails closed.
Approval steps either invoke a declared session with `can_approve: true` or
pause for `reviewer: human`. Both paths persist the outcome in run state.
Top-level `approvals.<step-id>.invalidated_by` declarations watch normalized
artifact paths. Changes mark the approved attempt and its output stale, and a
fresh attempt is required before workflow completion or a `can_merge` session.
Decision-record steps publish durable JSON under `decision-records/` by
default, validate every referenced artifact at execution time, and are exempt
from default retention deletion.

## Loops and parallel execution

A `loop` executes its body before evaluating `until`. Set a positive
`max_iterations`, `max_duration_seconds`, or `max_duration_minutes`.
Without `until`, an iteration count runs exactly that many passes. Reaching
the deadline or exhausting the count with an unmet condition fails the run.
`every_seconds` waits between passes. Deadlines are checked at step boundaries
and while waiting. Set individual command timeouts to limit in-flight work.
A human pause preserves the iteration and consumes wall-clock time.
A body result of `continue` ends that pass. Ordinary attempt budgets
still apply across iterations.

`parallel` executes independent read-only reviews over the same evidence.
`max_concurrency` defaults to two. Each session starts fresh and writes a
distinct result. A branch failure prevents publication of the entire group.
A provider error fails the group by default. Set `on_failure: { then: pause }`
to allow manual intervention and retry the group within its attempt limits.
Only `pause` and `fail` are supported as group failure policies.
`handoff` delivers checksummed artifacts to the named recipient's next model
request without transferring authority. A handoff cannot declare outputs.
It fails by default. Set `on_failure: { then: pause }` to allow repair and retry.
Other parallel shapes remain
simulation-only. Execution checks referenced workflows before starting commands.

Collaborative `parallel` steps must declare `strategy: fail_fast`. Read-only
sessions may share scopes. Simulation of writers requires non-overlapping effective
`file_scope` declarations unless `allow_overlap: true` and a non-empty
`conflict_policy` explicitly authorize reconciliation.
Collaborative review loops declare both `max_review_cycles` and an
`on_disagreement` terminal policy. Policies may ask the user, invoke a bounded
arbiter, fall back from an arbiter to the user, let the reviewed owner decide,
or fail. Resolution rounds are persisted under unique per-episode paths below
`disagreements/`, and the run event log records the selected resolution path.

After the first automated resolution, `limits.max_recovery_cycles` limits the
number of follow-up resolutions for that review or group. If omitted, one
follow-up is allowed. Each episode has its own round limit. Resuming an
interrupted round stays within the same episode.

When both settings are present, completed reviews count toward the limit
even inside a bounded polling loop. An interrupted group keeps its attempt
history and consumes a review cycle only after publishing all results.

When a parallel review group reaches its limit, the policy runs once for the
whole group. The resolver sees the shared inputs and every review output.
An approval or change request updates all review results together before the
workflow evaluates the next condition. With `owner_decides`, all members must
name the same `subject`. In a simulation, put the resolution fixture on the
group ID.

## Notifications

Workflow completion, failure, pause, human approval waiting, and collaborative
disagreement events can notify configured channels. `terminal` and `system`
are built in. Applications can inject synchronous `email`, `slack`, `webhook`,
and `command` adapters or register other named channels. Delivery failures are
recorded and remain non-terminal unless the notification rule is required.
