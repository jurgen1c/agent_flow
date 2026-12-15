# Agent Flow

Define a workflow in YAML, run it in a Git repository, and pause for a human decision. Agent Flow saves each run in SQLite so you can close the terminal, review the evidence, and resume from the same step.

[First workflow](#run-your-first-workflow) · [Inspector demo](#inspect-a-run) · [Examples](#choose-an-example) · [Documentation](docs/README.md) · [CLI reference](docs/command-reference.md)

![Agent Flow inspector paused for developer review, showing a proposed code change, test results and two independent reviews](docs/images/dev-review.png)

*The offline Dev Flow demo pauses with the proposed diff open. You can inspect the tests and both reviews before approving or asking for changes.*

> **Which version should I use?** The first workflow below runs on the published `@jurgen1c/agent-flow@0.6.0` package. The inspector, parallel reviews and live integrations require a build of this checkout. Skip to [Inspect a run](#inspect-a-run) for the offline demo.

## Run your first workflow

You'll need **Node.js 25.9.0 or newer** and a Git repository. This example asks you to draft a release note, then records your decision. It needs no model or credentials and sends nothing.

### 1. Install the CLI

From the root of your project, install Agent Flow as a development dependency.

```sh
npm install --save-dev @jurgen1c/agent-flow
npx agent-flow --version
```

Add `.agent-flow/` to `.gitignore`. Keep the workflow YAML in Git and the generated run history on your machine.

### 2. Define the two steps

Save [release-note.yml](examples/first-run/release-note.yml) in your project root.

```yaml
name: release-note
version: 1
style: pipeline
maturity: draft

steps:
  - id: draft
    type: input_request
    question: What changed for users?
    save_as: note.md

  - id: review
    type: approval
    reviewer: human
    message: Is this note ready to share?
    artifacts: [note.md]
    on_approve: complete
    on_reject: cancel
```

The first step saves your answer as a run artifact. The second asks you to approve that specific version of `note.md`.

### 3. Run, answer and approve

```sh
npx agent-flow validate release-note.yml
npx agent-flow run release-note.yml --id note-1
```

Expect `Status: paused` at `draft`. A pause returns **exit code 3**. Run the next commands separately if your shell stops on nonzero exit codes.

```sh
npx agent-flow resume note-1 --answer "Archived classes no longer appear in the active class picker."
npx agent-flow status note-1
```

You should now see `Current step: review` and `Waiting reason: approval`. Finish the run and list what it saved.

```sh
npx agent-flow resume note-1 --outcome approve
npx agent-flow artifacts note-1
```

Look for `Status: completed` and three artifacts — `note.md`, `approvals/review.json` and `final-summary.md`. To try the rejection path, start a new run with another ID and choose `--outcome reject` at review. This workflow routes rejection to `cancel`, so expect `Status: cancelled` and exit code 1.

## Inspect a run

With Node.js 25.9.0 or newer and Bun installed, try the [offline development workflow](examples/workflows/dev-flow.yml) from the root of **this Agent Flow checkout**. It uses [sample responses](examples/fixtures/dev-flow/offline.json) for the implementation, reviews and release checklists. No external services are contacted during the rehearsal.

```sh
bun install --frozen-lockfile
bun run build
node dist/agent-flow.js run examples/workflows/dev-flow.yml --id dev-demo \
  --fixture examples/fixtures/dev-flow/offline.json
```

After the plan pauses for approval, start the inspector in the same repository.

```sh
node dist/agent-flow.js inspect --actions --port 0
```

Open the private URL printed in your terminal. Keep the server running while you work. Omit `--actions` for read-only access. Anyone with the URL can use the permissions you enabled.

1. Select **Needs review** and open **dev-demo**. Read `plan.md` and approve the plan.
2. Open `change.diff`, `tests.json` and the two reviews. Enter *Please add a test that historical reports still include archived classes.* Choose **Request changes**.
3. Compare the revised diff and tests. Approve the change, then decide separately on the simulated staging and production checklists.
4. Switch to **All runs** and open **Approvals** to see the original rejection alongside the new decision.

![Approval history for the demo with the first developer attempt rejected and the second approved](docs/images/decisions.png)

[Input, progress and approval screenshots](docs/inspector.md#what-the-operator-sees) · [Inspector walkthrough](docs/inspector.md) · [Troubleshooting](docs/troubleshooting.md) · [Inspection API](docs/run-inspection-api.md)

## How the review loop works

The reviewers get the same evidence in separate sessions. Each writes its own result. The workflow waits for both before it routes the change.

```mermaid
flowchart TD
  A[Plan approval] --> B[Change and checks]
  B --> C[Logic review]
  B --> D[Database review]
  C --> E{Findings?}
  D --> E
  E -->|Yes| F[Clarify and revise]
  F --> B
  E -->|No| G{Developer decision}
  G -->|Revise| B
  G -->|Approve| H[Release gates]
```

The demo allows two revisions. If a reviewer fails to produce valid output, the group publishes no partial results. See [reviews and approvals](docs/workflow-reference.md#reviews-and-approvals) for authority, limits and stale evidence.

## Choose an example

| I want to… | Start here | What to expect |
|---|---|---|
| Collect input and a decision | [Release note](examples/first-run/release-note.yml) | Two pauses, no model |
| Review code or marketing copy | [Code review](examples/workflows/implement-review-collab.yml) · [Content review](examples/workflows/content-review-collab.yml) | Offline fixtures for approval, revision and escalation |
| Explore failed checks | [CI triage](examples/workflows/ci-triage.yml) | Simulate a flaky test or a failure that needs help |
| Bound a polling loop | [PR feedback](examples/workflows/pr-feedback-loop.yml) | Simulate remediation or a timeout |
| Mix local and cloud models | [Multiple providers](examples/workflows/multi-provider.yml) | Configure provider aliases and model budgets |
| Deliver a real change | [Live Dev Flow](docs/dev-flow.md) | Configure tools, destinations and separate approvals |

**Preview a failure without running commands.** From the built checkout, simulate a polling loop that exhausts its limit.

```sh
node dist/agent-flow.js simulate examples/workflows/pr-feedback-loop.yml \
  --fixture examples/fixtures/pr-feedback-loop/timeout.json
```

Look for `Status: timed_out`. The simulation stops at the loop limit and skips the completion step. A real `run` can execute repository commands even when you supply `--fixture`. Review the [execution boundaries](docs/execution-security.md) before running unfamiliar YAML.

## Use your own tools

- **Author with a coding agent.** [Install the bundled skills](docs/quickstart.md#have-an-agent-author-a-workflow) and give `$workflow-designer` your checks, failure rules and approval points.
- **Connect models.** Put machine-specific targets in your [user configuration](docs/quickstart.md#configure-local-or-cloud-models) and portable aliases in `.agent-flow.yml`. Reference secrets by environment variable name.
- **Enable external actions.** The [live template](examples/dev-flow/live.yml) uses `--live` and separate approvals for ticketing, publication, merging, deployments and messages. [Installer programs](docs/dev-flow.md#installer-programs) provide isolation, repository checks, branch publication and environment verification.

## Use the TypeScript API

Validate a file before executing it. The same package also exposes the [CLI router and JSON schemas](docs/workflow-reference.md#package-exports).

```ts
import { readFileSync } from "node:fs";
import { parseAgentFlowWorkflowOrThrow, validateAgentFlowWorkflow } from "@jurgen1c/agent-flow";

const workflow = parseAgentFlowWorkflowOrThrow(readFileSync("release-note.yml", "utf8"));
const result = validateAgentFlowWorkflow(workflow);
if (!result.valid) throw new Error(JSON.stringify(result.errors));
console.log(workflow.name, workflow.steps.length); // release-note 2
```

## Contribute

```sh
bun install --frozen-lockfile
bun run ci
bun run verify:package
```

[Architecture](docs/architecture.md) · [Workflow specifications](docs/specifications/) · [Release checklist](docs/releasing.md) · [MIT license](LICENSE)
