# Agent Flow Example Workflows

## Try an example

- **Start without credentials.** [Write and approve a release note](../README.md#run-your-first-workflow) with the npm CLI.
- **Review a diff in your browser.** [Rehearse Dev Flow](../docs/inspector.md) from a checkout with the inspector.
- **Explore a failure.** From the Agent Flow repository root, simulate a pull request whose checks never pass.

```sh
bun install --frozen-lockfile
bun run build
node dist/agent-flow.js simulate examples/workflows/pr-feedback-loop.yml \
  --fixture examples/fixtures/pr-feedback-loop/timeout.json
```

Expect `Status: timed_out`. Replace `timeout.json` with `remediated.json` to see a recovery.
Use `simulate` to follow a fixture without executing workflow commands. A real
`run` can execute commands even with `--fixture`. Review the YAML, prompts and
[provider permissions](../docs/session-providers.md) first.

## Workflow catalog

| File | Style | Shows |
|---|---|---|
| [Release note](first-run/release-note.yml) | Pipeline | Save input and record a human decision |
| [Dev Flow rehearsal](workflows/dev-flow.yml) | Collaborative | Review a diff, request changes and compare attempts offline |
| [Live Dev Flow](dev-flow/live.yml) | Collaborative | Execute approved actions with [installer configuration](../docs/dev-flow.md) |
| [simple-ci](workflows/simple-ci.yml) | Pipeline | Run deterministic local checks |
| [jira-ticket-spec](workflows/jira-ticket-spec.yml) | Pipeline | Use Codex MCP to fetch Jira ticket JSON, transform it to Markdown, and create a concise spec |
| [jira-ticket-session](workflows/jira-ticket-session.yml) | Pipeline | Pass a scalar ticket key to Codex and let its configured Atlassian MCP server produce ticket artifacts |
| [ticket-lifecycle](workflows/ticket-lifecycle.yml) | Recovery pipeline | LM/FM ticket implementation lifecycle with CI and PR feedback |
| [ci-triage](workflows/ci-triage.yml) | Recovery pipeline | Reusable nested workflow for failed CI |
| [pr-feedback-loop](workflows/pr-feedback-loop.yml) | Recovery pipeline | Poll PR comments and route actionable feedback to FM |
| [implement-review-collab](workflows/implement-review-collab.yml) | Collaborative | Implementer/reviewer loop with decision records |
| [content-review-collab](workflows/content-review-collab.yml) | Collaborative | Marketing copy with product approval |
| [multi-provider](workflows/multi-provider.yml) | Pipeline | Claude/Codex planning and implementation plus swappable Qwen/Gemma local steps |
| [native-cli-session](workflows/native-cli-session.yml) | Pipeline | One durable Codex CLI or Claude Code session implementing, reviewing, and fixing a task |

## Collaborative Examples

`implement-review-collab.yml` and `content-review-collab.yml` use `provider: fixture` so every documented path can be demonstrated offline. Treat them as templates: replace fixture providers, repository-specific artifact inputs, file scopes, notification channels, and limits before using them in a live repository.

Both examples include approved, changes-requested, and unresolved fixtures. The changes-requested path exhausts the bounded review loop and pauses for human disagreement resolution; the unresolved path routes directly to an explicit user question.

```sh
bun run build
node dist/agent-flow.js validate examples/workflows/implement-review-collab.yml
node dist/agent-flow.js simulate examples/workflows/implement-review-collab.yml \
  --fixture examples/fixtures/implement-review-collab/approved.json
node dist/agent-flow.js run examples/workflows/implement-review-collab.yml \
  --id implement-review-demo \
  --fixture examples/fixtures/implement-review-collab/approved.json
```

`implement-review-collab.yml` demonstrates formal code review, a bounded revision loop, explicit implementation approval, a retained decision record, and human escalation. `content-review-collab.yml` adds advisory product feedback before formal review, explicit product approval, and a retained content decision record.

Use the corresponding fixture directories to substitute `changes-requested.json` or `unresolved.json`. Fixture runs create `.agent-flow/` state in the current repository; use a unique run ID for each run.

## Configured Multi-Provider Example

Copy `config/global-providers.yml` to your user Agent Flow config. Its default
cloud targets use your existing authenticated Codex CLI and Claude Code
installations; the same file also shows API-key-backed alternatives. Copy
`config/repository-providers.yml` to the repository root as `.agent-flow.yml`,
then validate before running:

```sh
agent-flow config validate
agent-flow providers doctor
agent-flow validate examples/workflows/multi-provider.yml
agent-flow run examples/workflows/multi-provider.yml \
  --id multi-provider-demo \
  --fixture examples/fixtures/multi-provider/inputs.json
```

To send the drafting step to Gemma instead of Qwen for a new run:

```sh
agent-flow run examples/workflows/multi-provider.yml \
  --id multi-provider-gemma \
  --fixture examples/fixtures/multi-provider/inputs.json \
  --provider local-drafter=gemma-local
```

`native-cli-session.yml` uses the `implementer` alias and `resume: true`, so its
implement, review, and fix steps reuse one native CLI conversation. Point that
alias at `codex-main` or `claude-main` in `.agent-flow.yml`. Customize the
declared scope before using the workflow elsewhere. Agent Flow enforces it for
Claude; when the alias selects Codex, configure matching restrictions in Codex
because the declared Agent Flow scope does not sandbox pass-through Codex.

## Notes

`jira-ticket-spec.yml` uses the built-in `jira_ticket_to_markdown` transform.
Fixture simulation can provide `ticket.json` and inspect the derived `ticket.md`
without network access or free-form scripting.

For a live run, install and authenticate Codex, configure its
`atlassian-rovo-mcp` server, and provide the workflow input explicitly:

```sh
agent-flow run examples/workflows/jira-ticket-spec.yml \
  --id jira-ticket-spec-demo \
  --input ticket_key=AF-123
```

The stock CLI cannot execute the default `via: direct` MCP mode because direct
adapters are application code registered by a programmatic host. The example
uses `via: codex`, so the installed Codex supplies its configured MCP adapter
and credentials.

`jira-ticket-session.yml` shows the alternative session-oriented contract. It
passes `ticket_key` through `session_request.context`, keeps artifact `inputs`
empty, and asks the installed Codex session to choose and invoke its configured
Atlassian MCP tool. This avoids coupling the workflow to a specific MCP server
and tool name:

```sh
agent-flow run examples/workflows/jira-ticket-session.yml \
  --id jira-ticket-session-demo \
  --input ticket_key=AF-123
```

`ci-triage.yml` has offline fixtures for flake, formatting, implementation,
environment, unknown, and user-required classifications. From the repository
root, validate and simulate one with:

```sh
bun run build
node dist/agent-flow.js validate examples/workflows/ci-triage.yml
node dist/agent-flow.js simulate examples/workflows/ci-triage.yml \
  --fixture examples/fixtures/ci-triage/flake.json
```

The example's `fixture` session providers also support controlled execution:

```sh
node dist/agent-flow.js run examples/workflows/ci-triage.yml \
  --id ci-triage-demo \
  --fixture examples/fixtures/ci-triage/implementation.json
```

The formatting path runs `examples/scripts/fix-formatting.sh`, which prefers a
repository `bin/rubocop -A` command and otherwise uses `bun run lint --fix`.
Unknown classifications pause before automatic routing. User-required
classifications pause at `ask_user`; environment failures return `unresolved`.
Flake, formatting, and fixture-backed FM remediation return `remediated` so a
parent workflow can retry its failed CI step.

`pr-feedback-loop.yml` also has fully offline simulation fixtures for a clean
completion, actionable-comment remediation, recovered and unresolved CI,
high-risk and frontier-budget short circuits, and bounded-loop timeout. For
example:

```sh
node dist/agent-flow.js validate examples/workflows/pr-feedback-loop.yml
node dist/agent-flow.js simulate examples/workflows/pr-feedback-loop.yml \
  --fixture examples/fixtures/pr-feedback-loop/remediated.json
node dist/agent-flow.js simulate examples/workflows/pr-feedback-loop.yml \
  --fixture examples/fixtures/pr-feedback-loop/timeout.json
```

Simulation fixtures declare how a loop ended with `loop_termination`:
`condition_met`, `max_iterations`, or `max_duration`. Exhausting either bound
reports `timed_out` and does not fall through to the workflow's completion
step. The fixtures provide PR state, classified comments, CI outcomes, and
push outcomes without contacting GitHub or another network service.

These files are examples, not guaranteed to run unchanged in every repo. Users should adapt:

- CI commands.
- MCP server names and tool names.
- GitHub/Jira configuration.
- Prompt paths.
- Notification channels.
- File scopes.
