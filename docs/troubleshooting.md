# Troubleshooting

[Documentation](README.md) · [Inspector](inspector.md) · [Command reference](command-reference.md)

Examples use `agent-flow` for a global install. Use `npx agent-flow` for a project install or `node dist/agent-flow.js` from the built checkout.

## Why did my run pause?

Start with `agent-flow status note-1`, substituting your run ID. A `run` or `resume` command that pauses returns **3**. The reason determines the next command. Use only the row that matches your run.

| If the run is waiting for… | What to do |
|---|---|
| An input request | Supply a value, for example `agent-flow resume note-1 --answer "Fixed the picker"`. |
| Human approval | Read the named artifacts, then choose an allowed outcome such as `agent-flow resume note-1 --outcome approve`. |
| Changes with a required note | Use **Request changes** or `agent-flow resume dev-demo --outcome reject --reason "Cover archived reports"` at the developer step. |
| A manual gate | Use `--outcome` with a choice listed by `status`. Choices vary by workflow. |
| An unavailable native session | Inspect the previous outputs first. Use `--reset-session <name>` only if a fresh model conversation is acceptable. |
| An ordinary pause | Review `logs` and `artifacts`. When ready, use `agent-flow resume <run-id>` on a build supporting plain resume. |

Keep the workflow's fixture, prompts and configured targets available. Rerunning `run` with the same ID does not start a clean rehearsal. Choose another ID for a separate run.

## Why is the inspector missing or empty?

- **Unknown command.** The npm 0.6.0 CLI lacks `inspect`. Development builds can report the same version. Run `node dist/agent-flow.js help inspect` from the built checkout to check for the command. See the [checkout walkthrough](inspector.md#start-the-offline-rehearsal).
- **No runs.** Open the inspector from the repository where you started the run. Select **All runs** and clear the filter. Completed runs leave **Needs review**.
- **No controls.** The default server is read-only. Once execution settles, stop it and restart with `inspect --actions --port 0`. Open the new private URL.
- **Controls disabled.** Check the waiting reason, restore the original fixture and configuration, and read any warnings. Pass the same `--config` path to the inspector that you used to launch the run.

## Why is a preview unavailable?

The inspector excludes raw input-request answers, sensitive paths, binary data and files over 128 KiB. It also checks the artifact checksum. The release-note quickstart creates `note.md` from an input request, so the preview is withheld. Use the Dev Flow rehearsal to try diff previews.

If the evidence changed after you opened an approval, refresh it and review the new checksums. **Request fresh review** discards a stale request without approving it. If you cannot establish what would be approved, stop at that decision.

## Did an external action finish?

An accepted request can still be running. Follow **Recent actions**, the timeline and the service receipt. When a delivery is **uncertain**, check the destination before taking any further action. **Reconcile delivery** looks up the prior effect using the configured adapter. If the lookup cannot establish the outcome, the run stays paused. A new run can duplicate the effect. See [recovery](dev-flow.md#recovery).
