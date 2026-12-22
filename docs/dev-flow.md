# Live Dev Flow

Each run belongs to the Git repository selected by the working directory.
Start with the [offline rehearsal](inspector.md). It runs two
independent fixture reviewers and exercises revisions without service access.

## Configure an installation

1. Copy [the installer example](../examples/dev-flow/installer.example.yml)
   outside the checkout. Use an absolute path selected by `AGENT_FLOW_CONFIG`
   or use `~/.config/agent-flow/config.yml`. Replace the sample values,
   including the exact Git base SHA, branches, title and environment names.
   Use a separate config file for an active release if these values will change.
2. Merge [the repository aliases](../examples/dev-flow/repository.example.yml)
   into the repository's `.agent-flow.yml`. A different repository can choose
   different targets. Only the installer file defines endpoints, credential
   variable names and programs. Supply the named environment variables to both
   the CLI and inspector. Never put credentials into YAML, inputs or artifacts.
3. Copy [live.yml](../examples/dev-flow/live.yml), its sibling `patch.md` and
   `examples/prompts/development-plan.md` from the installed package into the
   corresponding repository paths. Adapt the workflow to the services used by
   this repository. Remove unused action/approval pairs and reconnect routes.
   The complete example assumes staging starts automatically after merge.
4. Run the following commands from the chosen repository.

```sh
agent-flow config validate
agent-flow integrations list
agent-flow integrations doctor
agent-flow validate examples/dev-flow/live.yml
agent-flow run examples/dev-flow/live.yml --id release-01 --live
agent-flow inspect --actions --port 0
```

Live runs and configuration checks validate every integration alias. Offline
runs resolve only the integrations needed for their configured providers.
On `run`, `resume` and `inspect`, relative paths in `--config` or
`AGENT_FLOW_CONFIG` start in the directory where you invoke the command.
The flag takes precedence.

A pause returns exit code 3. Open the private loopback URL, select **Needs
review**, and supply intake details. Include the source excerpts needed to
produce a patch. The API model receives only supplied context. Review the
destination and each artifact before deciding. A change request sends the
decision note back to the engineer. The four reviewers see the same ticket,
plan, actual diff and verifier report. Findings go to human judgment before
a bounded revision. The example budgets 17 model calls for planning,
implementation, three rounds of four reviewers and up to three revisions.
After a third revision passes checks, a human resolves the disagreement.
Approval there still requires a separate developer decision. Further changes
require a new run once the model budget is exhausted.

Changing a pinned integration or model binding blocks continuation. Keep
existing files available. If starting over, check prior service receipts
first. A fresh run ID does not deduplicate another run's actions.

## External actions

Each top-level `external_action` names one integration alias and one unique
human approval whose `on_approve` points to it. Both declare the same ordered
`artifacts`. The first artifact supplies the primary payload. `output` saves a
JSON receipt. Each dispatch uses the approved target, revision and checksums.
Agent Flow checks evidence paths, content types and text against the workflow's
sensitive-input policy before proposing or dispatching an action. If the policy
would redact the payload, supply a sanitized artifact for a new review. The
approved bytes must match the delivered bytes.

Use a separate receipt path for each action. If a workflow revisits an action,
an existing receipt blocks another dispatch unless the same action owns the
receipt and declares `overwrite: true`. An unregistered file or a modified
receipt blocks dispatch even with that setting. Each fresh approval gets a
new operation key, including when the evidence is unchanged. Recovery uses
the original operation key. If a file appears or changes during dispatch,
Agent Flow pauses before overwriting it. After resolving the conflict,
resume to publish the confirmed receipt without sending the action again.
The same recovery applies if a directory blocks publication or a local write fails.
External actions do not accept `on_failure` handlers. A failed delivery fixture
simulates an unconfirmed effect and pauses before any downstream steps.

Live runs reject fixtures, pass-through native models, unrestricted command
and MCP steps, child workflows, transforms and notification rules.

| Driver | Installer settings and evidence |
|---|---|
| `jira.create` | Set the HTTPS Jira API base as `endpoint`. Set `project`, issue type ID `type`, `summary` and optional `fields` as a JSON string. Use unique keys and numbers that survive JSON serialization. Keep `project`, `issuetype`, `summary` and `description` out of `fields` because the adapter sets them. The intake becomes the description. Incomplete create metadata blocks creation. |
| `jira.update`, `jira.comment` | Set `endpoint` and `issue`. The first replaces the description. The second adds a comment. |
| `github.pr` | Set `repository`, `head`, `base` and `title`. Supply the published SHA in a JSON receipt. The second artifact supplies the PR body. |
| `github.merge` | Supply the PR receipt and set `repository`, `base` and merge `method`. A separate `staging_consent` must precede the merge gate. Wait for independent reviews and successful CI. For [GitHub Enterprise Server](https://docs.github.com/en/enterprise-server%403.20/graphql/guides/forming-calls-with-graphql), set the REST endpoint ending in `/api/v3`. Merge preflight uses `/api/graphql` on the same host. |
| `github.deploy` | Supply the verified staging report. Configure the workflow, ref, environment names and expected revision input. |
| `slack` | Set the channel ID and optional parent timestamp `thread`. |
| `gmail` | Set `to` and `subject`. The first artifact is plain text. |
| `calendar` | Set `calendar`, `to`, `subject`, RFC 3339 `start` and `end` with explicit offsets or `Z`. The end must be later than the start. Set `meet: "true"` for a conference. Omit `meet` or use `meet: "false"` to skip it. Invites notify the attendees. Confirmation checks the subject, agenda, attendees and start and end instants, including during reconciliation. |

Agent Flow rejects Slack messages above [Slack's 40,000-character limit](https://docs.slack.dev/reference/methods/chat.postMessage/)
before sending. A truncation warning leaves delivery unconfirmed.

HTTP targets use bearer tokens from `token_env`. GitHub, Slack and Google
use their public API endpoints unless an HTTPS base is supplied. To add an
optional discussion, insert an approval and action for a Slack or Calendar
target after intake. Include the agenda as the first artifact. Collect
decisions with an input request, then use a separate Jira comment approval.
Repeat for each recipient group or channel.

Configure GitHub to enforce independent current-head reviews, required
checks and an up-to-date branch without administrative bypass. The merge
adapter checks head, base, clean merge state, approvals, checks and open
threads, then pins the head on merge. More than 100 threads blocks merging.
GitHub must enforce base freshness during the race between check and merge.
The dispatch workflow must reject a mismatched revision before deployment.
A workflow that accepts only a moving branch needs an installer adapter
that enforces the approved SHA. A successful dispatch alone cannot establish
that a release reached the environment.

## Installer programs

Programs are trusted code installed by the operator. Use absolute paths outside
the checkout. Agent Flow launches them without a shell, sends one JSON object
to stdin and reads one UTF-8 JSON result from stdout. Installer output and HTTP response bodies are limited to 8 MiB each and
the timeout is ten minutes. Only PATH and an optional program-specific
`AGENT_FLOW_CREDENTIAL` are forwarded. Environment filtering alone cannot
isolate a process. Use a sandbox or container that denies access to host
credentials, agents, sockets, registries and unintended network destinations.

- **Isolated models** use a configured native provider alias and a matching
  integration alias pointing to a target with `driver: isolated` and `program`.
  The installer wrapper receives `kind`, `model`, `driver`, `prompt`, `inputs`,
  `outputs` and `settings`. Codex wrappers receive the effective model and
  optional `profile` and `reasoningEffort`. Use `resume: false` and start
  a fresh isolated model for every call. Return
  `{"outputs":{"path":"text"}}`. For non-live recovery pipelines, a request
  with `kind: "recovery"` expects `{"outputs":{},"recovery_status":"remediated"}`
  or `{"outputs":{},"recovery_status":"unresolved"}`. Live runs disallow
  recovery adapters. No model receives service credentials.
- **Workspace** creates a detached Git worktree at `base_sha`, applies the
  full patch and creates a local commit. The review diff must be valid UTF-8. Its installer verifier receives
  `{mode, tree, base, sha}` and must return `{"passed":true,"sha":"..."}`
  with test evidence. Keep the entire JSON receipt, including the encoded
  diff and verifier report, within the 2 MiB limit for a publication input.
  Oversized receipts fail verification and record the measured byte count.
  Run checks without publication or CI signoff. The
  checkout must remain clean. Worktrees remain available for inspection.
  Use `git worktree list` to locate them and remove them after review.
  If you pause a verifier or its executor exits before recording a result,
  resume rechecks the evidence and configuration and reruns the approved
  local check in a fresh worktree.
  A rejected patch or failed check fails the run. The failed receipt retains
  the stage and safe verifier diagnostics. Review the evidence, correct the
  patch or verifier, and start a new run for a fresh approval.
- **Program** receives `{mode, idempotencyKey, inputs, settings}`. Inputs
  contain `path`, `checksum`, and UTF-8 `text`, preserving any leading byte
  order mark. In `execute` mode, perform the approved effect once and save
  its key with the outcome. Return `{"id":"remote-id","verified":true}`
  plus evidence. In `reconcile` mode, only look up the saved outcome and
  include its original `idempotencyKey` in the verified response. A program
  receiving a workspace receipt as its first input must return the checked
  commit's exact `sha` on execution and reconciliation. The publication adapter
  must push that commit without force and read back the configured branch
  to verify the remote revision. A signoff or reviewer
  request needs its own approval and program.
- **Environment verification** uses a program with `settings.repository` and
  `settings.environment`. The repository must match both the source receipt
  and the verifier's report, including during reconciliation.
  Follow the matching merge or dispatch through any infrastructure change.
  Verify the deployed revision, migrations, health and browser smoke tests
  with dedicated accounts. Return the exact `repository`, `environment`,
  `sha`, `id` and boolean `verified`, `health`, `migrations`, `browser`.
  Include monitoring results for high-risk changes. Any further mutation
  requires another approval.

## Recovery

Schema version 6 adds durable action receipts. Back up existing run databases
before upgrading. An uncertain effect is never automatically resent.
**Reconcile delivery** resumes the lookup using the original evidence.
The history records each lookup and any retry to save a confirmed receipt.
Neither counts against `limits.max_step_attempts` for new dispatches, so
recovery remains available even when the limit is one.
For a plain resume, pass the same installer configuration used at launch,
for example `agent-flow resume release-01 --config /path/to/config.yml`.
Programs receive `reconcile`, and Calendar looks up the deterministic event ID.
A `program` target can delegate lookup to a separate read-only `reconcile_program`.

For automatic GitHub deployment recovery, set `settings.correlation_input` to
a dedicated workflow input name and configure a `reconcile_program`. The
workflow must accept this input and record its value against the run. The
lookup must return the matched run's numeric `id` as a string, `url`,
`repository`, `sha`, `verified: true` and `idempotencyKey`. Agent Flow checks
the repository and approved staging SHA before advancing.

The built-in Slack, Gmail, Jira, PR and merge adapters cannot verify which
identical request succeeded after a lost response. They reject custom
lookups. Investigate uncertain results at the destination or choose a
`program` target that records operation keys before starting a new run.

Both the original program and a separate `reconcile_program` must return
the `idempotencyKey` from the matched record. Simply echoing the request
key would leave a stale receipt undetected. Agent Flow checks the returned
key against the approved operation and removes it before storing
the receipt. The other fields still go through sensitive-data checks. Without
proof the run remains paused. Cancel and investigate at the destination if
no safe lookup exists. Cancelling cannot undo an already dispatched effect.
