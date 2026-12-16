# Agent Flow documentation

[Project home](../README.md) · [Examples](../examples/README.md) · [Command reference](command-reference.md)

## Start with a working example

| Your goal | Follow this guide | How you'll know it worked |
|---|---|---|
| Run a workflow without a model | [Release note](../README.md#run-your-first-workflow) | You approve a note and see three saved artifacts. |
| Watch the review process | [Inspector walkthrough](inspector.md) | Two reviewers finish and you can request a revision. |
| Write your own YAML | [Quickstart](quickstart.md) | You validate a repository check and inspect the result. |
| Have an agent design a workflow | [Authoring skills](quickstart.md#have-an-agent-author-a-workflow) | Your agent proposes a workflow for you to review. |
| Connect a real project | [Live Dev Flow](dev-flow.md) | You can check configured destinations and review each proposed action. |

These pages describe the code in this checkout. Run `agent-flow help` to see what your installed release supports. [Troubleshooting](troubleshooting.md) covers mismatched versions, paused runs, missing evidence and uncertain deliveries.

## Build a workflow

- [Concepts and safety](concepts-and-safety.md) explains pipeline styles, authority, budgets and what belongs in Git.
- [Inputs and context](workflow-reference.md#inputs-and-context) shows how to pass a ticket key, a JSON value or an artifact.
- [Model setup](quickstart.md#configure-local-or-cloud-models) covers local endpoints, hosted APIs and coding CLIs. Check [provider boundaries](session-providers.md) before granting access.
- [Reviews and approvals](workflow-reference.md#reviews-and-approvals) covers independent reviews, decisions and evidence that can go stale.
- [Loops and parallel execution](workflow-reference.md#loops-and-parallel-execution) explains how to bound retries and share evidence.
- [Custom providers and child workflows](workflow-reference.md#custom-providers-and-child-workflows) covers programmatic integrations, child inputs and output promotion.

## Operate a run

| Task | Reference |
|---|---|
| Determine why a run stopped | [Diagnose a paused run](troubleshooting.md#why-did-my-run-pause) |
| Inspect runs from another tool | [Loopback HTTP API](run-inspection-api.md) |
| Check what a provider can access | [Execution security](execution-security.md) |
| Review a delivery before retrying | [Reconciliation](dev-flow.md#recovery) |
| Keep evidence or reclaim storage | [Cleanup and portable ZIPs](operations-and-packaging.md#inspect-and-retain-runs) |

## Integrate and maintain

[TypeScript example](../README.md#use-the-typescript-api) · [Package exports](workflow-reference.md#package-exports) · [Architecture](architecture.md) · [Agent Core and Memory](packages-and-memory.md) · [Workflow specifications](specifications/) · [Release checklist](releasing.md)
