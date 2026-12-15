# Inspect a run

[Documentation](README.md) · [Troubleshooting](troubleshooting.md) · [HTTP API](run-inspection-api.md)

Use the inspector to answer three questions. **Where did the workflow stop? What evidence led there? What would my decision do?**

## What the operator sees

These screenshots follow a local example called `picker-release` from a question to a decision. The example uses sample classes and a short delay so you can see the check in progress. Select an image to open it at full size.

| 1. Supply input | 2. Follow progress | 3. Review the result |
|---|---|---|
| [![An operator types which classes the picker and reports should include](images/human-input.png)](images/human-input.png) | [![The workflow highlights the running test between two completed steps and a pending approval](images/running.png)](images/running.png) | [![The operator reviews three checks and types a decision note before approving](images/human-approval.png)](images/human-approval.png) |
| Enter text or JSON and select **Provide input**. | Open **Workflow** to see the active step. **Pause** and **Cancel run** control execution. | Read the evidence and the destination of each choice. Add a **Decision note** and choose an outcome. |

## Start the offline rehearsal

Use a checkout that includes `examples/workflows/dev-flow.yml`, Node.js 25.9.0 or newer, and Bun. Run from the checkout root. Installing packages may need network access. The rehearsal itself uses local fixture data.

```sh
bun install --frozen-lockfile
bun run build
node dist/agent-flow.js run examples/workflows/dev-flow.yml --id dev-demo \
  --fixture examples/fixtures/dev-flow/offline.json
```

The CLI pauses at `plan_review` with exit code 3. The ticket asks for archived classes to disappear from the active picker while remaining available in historical reports. Start the server in the same repository.

```sh
node dist/agent-flow.js inspect --actions --port 0
```

Open the URL printed by the CLI. Port zero requests a free local port. The URL includes a private token. Keep it out of screenshots and logs. For observation only, omit `--actions`.

## Read the evidence

1. Select **Needs review**, then **dev-demo**. Read `plan.md` and compare it with the ticket. Approving the plan starts the simulated implementation and checks.
2. At **developer**, expand `change.diff`. The first version filters the active picker with `where(archived: false)`. Open `tests.json`. It covers current and archived classes, but does it cover historical reports?
3. Open `logic.json` and `database.json`. Both reviewers examine the same inputs. Their conclusions are stored separately.

![Developer approval with a proposed change and expandable test and review artifacts](images/dev-review.png)

The demo supplies `ticket.md`, `staging.md` and `release.md` through its fixture. The static linter sees no earlier workflow step producing those files, so it displays warnings. Check the [fixture](../examples/fixtures/dev-flow/offline.json) when comparing inputs.

## Ask for a revision

In **Decision note**, enter *Please add a test that historical reports still include archived classes.* Choose **Request changes** and confirm. The engineer receives the note in `approvals/developer.json`. This fixture returns a predetermined revision. It does not generate code from your note.

When the run pauses again, check that the diff now uses `.current` and the test cases include `history preserved`. Under **Workflow**, follow the two branches into `findings`. The highlighted row is waiting for your decision. Pending steps may belong to a path the run never took.

![Workflow view after a revision with logic and database review complete and developer approval waiting](images/workflow.png)

## Finish and verify

Approve the revision, then review and approve each simulated environment checklist. The rehearsal stops at `completed` without deploying or sending anything. Return to **All runs**, select **dev-demo** and open **Approvals**. The rejected decision remains visible alongside the second attempt.

![Five approval attempts including a rejection followed by approval of the revised change](images/decisions.png)

| Open this view | To find |
|---|---|
| Timeline | The order of events, including pauses and resumes |
| Steps | Attempts, session names, elapsed times and outputs |
| Artifacts | Registered files, availability and checksums |
| Approvals | Who decided, the outcome and the decision note |
| Decisions | Explicit decision records created by the workflow |
| Failures and Warnings | Errors, missing evidence and configuration problems |

You can verify the same run from another terminal.

```sh
node dist/agent-flow.js status dev-demo
node dist/agent-flow.js artifacts dev-demo
node dist/agent-flow.js logs dev-demo
```

Keep the server running while it executes a decision. When the run has settled, stop the server with Ctrl+C. A new inspector in the same repository can reopen the history. Use a fresh run ID to rehearse again.
