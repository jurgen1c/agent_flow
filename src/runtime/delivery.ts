import { isDeepStrictEqual } from "node:util";
import path from "node:path";
import fs from "node:fs";
import os from "node:os";
import { spawn } from "node:child_process";
import { MAX_EXTERNAL_EVIDENCE_BYTES } from "./execution_security";
import { type Target, program, parseIntegrationJson, validateDeliverySettings, compareCalendarInstants, MAX_INTEGRATION_RESPONSE_BYTES } from "./integrations";
import type { AgentFlowRunStateValue } from "./run_state";

interface Delivery {
  target: Target;
  inputs: Array<{ path: string; checksum: string; text: string }>;
  token?: string;
  signal: AbortSignal;
  digest: string;
  root: string;
  reconcile: boolean;
  publication?: boolean;
  beforeDispatch?: () => void;
  transport?: typeof fetch;
}

function required(value: unknown): string {
  if (typeof value !== "string" || !value.trim()) throw new Error("Missing delivery parameter.");
  return value;
}

function revision(value: unknown) {
  if (!/^[a-f0-9]{40}$/.test(required(value))) throw new Error("Expected full revision.");
  return String(value);
}

export class WorkspaceVerificationFailure extends Error {
  constructor(message: string, readonly evidence: AgentFlowRunStateValue) {
    super(message);
  }
}

// Only an installer-provided verifier executes project code. It must isolate
// the worktree and return machine evidence for the exact commit it checked.
async function workspace(d: Delivery) {
  const base = revision(d.target.settings.base_sha);
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "agent-flow-"));
  const git = (cwd: string, ...args: string[]) => new Promise<Buffer>((resolve, reject) => {
    const child = spawn("git", ["-c", "core.hooksPath=/dev/null", "-c", "commit.gpgSign=false", ...args], {
      cwd, signal: d.signal, timeout: 30000, stdio: ["ignore", "pipe", "ignore"],
      env: { PATH: process.env.PATH, GIT_CONFIG_GLOBAL: "/dev/null", GIT_NO_REPLACE_OBJECTS: "1" }
    });
    const chunks: Buffer[] = [];
    let bytes = 0;
    child.on("error", reject);
    child.stdout.on("error", reject);
    child.stdout.on("data", (chunk: Buffer) => {
      // Drain large diffs for an exact count without buffering the excess.
      bytes += chunk.length;
      if (bytes <= MAX_EXTERNAL_EVIDENCE_BYTES) chunks.push(chunk);
    });
    child.on("close", code => {
      if (code !== 0) return reject(new Error("Workspace Git command failed."));
      if (bytes > MAX_EXTERNAL_EVIDENCE_BYTES) {
        return reject(new WorkspaceVerificationFailure("Workspace Git output exceeds the 2 MiB limit.", {
          stage: "oversized", command: args[0]!, tree: cwd, base, bytes, limit: MAX_EXTERNAL_EVIDENCE_BYTES
        }));
      }
      resolve(Buffer.concat(chunks, bytes));
    });
  });
  const tree = path.join(dir, "checkout");
  await git(d.root, "worktree", "add", "--detach", tree, base);
  // Worktree add peels tag objects. Require the exact approved commit.
  if ((await git(tree, "rev-parse", "HEAD")).toString("ascii").trim() !== base)
    throw new WorkspaceVerificationFailure("Workspace base is not the approved commit.", { stage: "base", tree, base });
  const patch = path.join(dir, "change.patch");
  fs.writeFileSync(patch, d.inputs[0]!.text, { flag: "wx" });
  try {
    await git(tree, "apply", "--index", patch);
  } catch {
    throw new WorkspaceVerificationFailure("Workspace patch could not be applied.", { stage: "apply", tree, base });
  } finally {
    fs.rmSync(patch, { force: true });
  }
  const bytes = await git(tree, "diff", "--cached", "--no-ext-diff", "--no-textconv", "--binary",
    "--ignore-submodules=none", "--submodule=short");
  let diff: string;
  try {
    diff = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true }).decode(bytes);
  } catch {
    throw new WorkspaceVerificationFailure("Workspace diff is not valid UTF-8.", { stage: "encoding", tree, base });
  }
  if (!diff) throw new Error("Empty change.");
  await git(
    tree,
    "-c",
    "user.name=Agent Flow",
    "-c",
    "user.email=agent-flow@localhost",
    "commit",
    "-m",
    required(d.target.settings.message)
  );
  const [head, parent] = (await git(tree, "rev-parse", "HEAD", "HEAD^")).toString("ascii").trim().split("\n");
  const sha = revision(head);
  if (parent !== base)
    throw new WorkspaceVerificationFailure("Workspace commit parent changed.", { stage: "base", tree, base, sha });
  const report = parseIntegrationJson(await program(d.target.program!, { sha, tree, base, mode: "check" }, tree, d.signal));
  if (
    report.sha !== sha ||
    report.passed !== true ||
    (await git(tree, "status", "--porcelain", "--untracked-files=all", "--ignore-submodules=none")).length ||
    (await git(tree, "rev-parse", "HEAD")).toString("ascii").trim() !== sha
  )
    throw new WorkspaceVerificationFailure("Workspace verification failed.", { stage: "verify", tree, base, sha, report });
  return { id: sha, sha, base, tree, diff, report };
}

function encodedSubject(subject: string): string {
  // 39 UTF-8 bytes become 52 base64 characters, leaving room for the
  // encoded-word wrapper and Subject prefix on a 76-character line.
  const words: string[] = [];
  let chunk = "";
  let bytes = 0;
  const encode = (value: string) => "=?UTF-8?B?" + Buffer.from(value).toString("base64") + "?=";
  for (const character of subject) {
    const size = Buffer.byteLength(character);
    if (bytes + size > 39) {
      words.push(encode(chunk));
      chunk = "";
      bytes = 0;
    }
    chunk += character;
    bytes += size;
  }
  words.push(encode(chunk));
  return words.join("\r\n ");
}

async function responseJson(response: Response) {
  const reader = response.body?.getReader();
  if (!reader) throw new Error("Empty service response.");
  let buffer = Buffer.alloc(4096);
  let bytes = 0;
  try {
    for (;;) {
      const { value, done } = await reader.read();
      if (done) break;
      bytes += value.byteLength;
      if (bytes > MAX_INTEGRATION_RESPONSE_BYTES) {
        await reader.cancel();
        throw new Error("Service response exceeds the 8 MiB limit.");
      }
      if (bytes > buffer.length) {
        const next = Buffer.alloc(Math.min(MAX_INTEGRATION_RESPONSE_BYTES, Math.max(buffer.length * 2, bytes)));
        buffer.copy(next);
        buffer = next;
      }
      buffer.set(value, bytes - value.byteLength);
    }
  } finally {
    reader.releaseLock();
  }
  return parseIntegrationJson(new TextDecoder("utf-8", { fatal: true }).decode(buffer.subarray(0, bytes)));
}

export async function deliver(d: Delivery): Promise<AgentFlowRunStateValue> {
  const { driver, settings: s, endpoint } = d.target;
  const key = (name: string) => required(s[name]);
  const text = d.inputs[0]!.text;
  // Ignore a BOM only for local JSON parsing. Programs receive the original input bytes.
  const data = () => parseIntegrationJson(text.startsWith("\uFEFF") ? text.slice(1) : text);
  const request = async (base: string, suffix: string, body?: unknown, method = body ? "POST" : "GET") => {
    const url = new URL((endpoint ?? base).replace(/\/$/, "") + suffix);
    // GitHub Enterprise Server versions the REST base only.
    if (driver === "github.merge" && suffix === "/graphql")
      url.pathname = url.pathname.replace(/\/api\/v3\/graphql$/, "/api/graphql");
    const options: RequestInit = {
      redirect: "error",
      signal: d.signal,
      method,
      headers: new Headers({
        authorization: "Bearer " + required(d.token).trim(),
        "content-type": "application/json",
        ...(driver === "github.deploy" ? { "X-GitHub-Api-Version": "2022-11-28" } : {})
      }),
      body: body === undefined ? undefined : JSON.stringify(body)
    };
    if (body !== undefined && suffix !== "/graphql") d.beforeDispatch?.();
    const response = await (d.transport ?? fetch)(url.href, options);
    if (!response.ok) {
      await response.body?.cancel();
      throw new Error("Service rejected request.");
    }
    return response.status === 204 ? {} : responseJson(response);
  };
  validateDeliverySettings(d.target);
  if (d.target.token_env) required(d.token);
  // Apply the same approved staging checks before dispatch and before a lookup.
  const deployment = driver === "github.deploy" ? data() : undefined;
  if (driver === "github.deploy" && (
    key("revision_input") === "environment" || deployment?.verified !== true ||
    deployment.environment !== key("from_environment") || deployment.repository !== key("repository") ||
    !["health", "migrations", "browser"].every(k => deployment[k] === true)
  )) throw new Error("Missing verified staging evidence.");
  const lookup = d.reconcile && d.target.reconcile_program;
  if (lookup || driver === "program") {
    const environment = driver === "program" && s.environment !== undefined;
    const source = environment || d.publication ? data() : undefined;
    const checkedSha = environment || d.publication ? revision(source?.sha) : undefined;
    if (environment && source.repository !== key("repository")) throw new Error("Wrong source repository.");
    if (!d.reconcile) d.beforeDispatch?.();
    const raw = await program(
      lookup || d.target.program!,
      { mode: d.reconcile ? "reconcile" : "execute", idempotencyKey: d.digest, inputs: d.inputs, settings: s },
      d.root,
      d.signal,
      d.token
    );
    const receipt = parseIntegrationJson(raw);
    required(receipt.id);
    if (receipt.verified !== true) throw new Error("Unverified operation.");
    if (d.reconcile || Object.hasOwn(receipt, "idempotencyKey")) {
      if (receipt.idempotencyKey !== d.digest || !/^[a-f0-9]{64}$/.test(d.digest))
        throw new Error("Unverified receipt.");
      // The correlation key is proof for this lookup, not part of the persisted payload.
      delete receipt.idempotencyKey;
    }
    if (driver === "github.deploy") {
      if (receipt.repository !== deployment.repository || receipt.sha !== revision(deployment.sha) ||
          !/^[1-9][0-9]*$/.test(receipt.id)) throw new Error("Deployment lookup does not match the approved revision.");
      return { id: receipt.id, sha: receipt.sha, repository: receipt.repository, url: required(receipt.url) };
    }
    if (d.publication && receipt.sha !== checkedSha) throw new Error("Published revision does not match the checked workspace.");
    if (environment && (
      receipt.repository !== source.repository ||
      receipt.environment !== key("environment") ||
      receipt.sha !== checkedSha ||
      !["health", "migrations", "browser"].every((k) => receipt[k] === true)
    )) throw new Error("Environment checks incomplete.");
    return receipt;
  }
  if (driver === "calendar") {
    const attendees = key("to").split(",").map(email => ({ email: email.trim() }));
    const addresses = (list: Array<{ email: string }>) => list.map(item => required(item.email).trim().toLowerCase()).sort();
    const url = "/calendar/v3/calendars/" + encodeURIComponent(key("calendar")) + "/events";
    const result = await request(
      "https://www.googleapis.com",
      url + (d.reconcile ? "/" + d.digest : "?conferenceDataVersion=1&sendUpdates=all"),
      d.reconcile
        ? undefined
        : {
            id: d.digest,
            summary: key("subject"),
            description: text,
            start: { dateTime: key("start") },
            end: { dateTime: key("end") },
            attendees,
            ...(s.meet === "true" ? {
              conferenceData: { createRequest: { requestId: d.digest, conferenceSolutionKey: { type: "hangoutsMeet" } } }
            } : {})
          }
    );
    if (result.id !== d.digest || result.status === "cancelled" ||
        result.summary !== s.subject || result.description !== text ||
        (result.recurrence !== undefined && (!Array.isArray(result.recurrence) || result.recurrence.length > 0)) ||
        result.recurringEventId !== undefined || result.originalStartTime !== undefined ||
        (s.meet !== "true" && (result.conferenceData != null || result.hangoutLink != null)) ||
        result.attendeesOmitted || !Array.isArray(result.attendees) ||
        !isDeepStrictEqual(addresses(result.attendees), addresses(attendees)) ||
        compareCalendarInstants(result.start?.dateTime, s.start) !== 0 ||
        compareCalendarInstants(result.end?.dateTime, s.end) !== 0) {
      throw new Error("Event unconfirmed.");
    }
    const event = { id: d.digest, url: required(result.htmlLink) };
    if (s.meet !== "true") return event;
    const conference = result.conferenceData;
    const video = conference?.entryPoints?.find((entry: { entryPointType?: string }) => entry.entryPointType === "video");
    if (conference?.createRequest?.status?.statusCode !== "success" ||
        (conference.conferenceSolution && conference.conferenceSolution.key?.type !== "hangoutsMeet") ||
        typeof video?.uri !== "string" || !/^https:\/\/meet\.google\.com\/[a-z0-9-]+$/i.test(video.uri)) {
      throw new Error("Meet conference unconfirmed.");
    }
    return { ...event, meetUrl: video.uri };
  }
  if (d.reconcile) throw new Error("No safe automatic reconciliation for this operation.");
  if (driver === "workspace") {
    d.beforeDispatch?.();
    return workspace(d);
  }
  if (driver === "slack") {
    if (!text.trim()) throw new Error("Slack message cannot be empty.");
    // Slack counts Unicode characters, not UTF-16 code units.
    if (text.length > 40_000) {
      let characters = 0;
      for (const _character of text) {
        if (++characters > 40_000) throw new Error("Slack message exceeds 40,000 characters.");
      }
    }
    const response = await request("https://slack.com", "/api/chat.postMessage", {
      channel: key("channel"),
      text,
      thread_ts: s.thread,
      unfurl_links: false,
      unfurl_media: false
    });
    if (response.ok !== true || response.channel !== s.channel ||
        (s.thread !== undefined && response.message?.thread_ts !== s.thread) ||
        response.warning === "message_truncated" ||
        response.response_metadata?.warnings?.includes("message_truncated")) throw new Error("Message unconfirmed.");
    return { id: required(response.ts), channel: s.channel! };
  }
  if (driver === "gmail") {
    const raw = Buffer.from(
      [
        "To: " + key("to"),
        "Subject: " + encodedSubject(key("subject")),
        "Content-Type: text/plain; charset=utf-8",
        "MIME-Version: 1.0",
        "Content-Transfer-Encoding: base64",
        "",
        Buffer.from(text).toString("base64").replace(/.{76}(?=.)/g, "$&\r\n")
      ].join("\r\n")
    ).toString("base64url");
    return {
      id: required((await request("https://gmail.googleapis.com", "/gmail/v1/users/me/messages/send", { raw })).id)
    };
  }
  if (driver.startsWith("jira.")) {
    if (!text.trim()) throw new Error("Jira text cannot be empty.");
    const jira = (suffix: string, body?: unknown, method?: string) =>
      request(required(endpoint), "/rest/api/3/issue" + suffix, body, method);
    const doc = { type: "doc", version: 1, content: [{ type: "paragraph", content: [{ type: "text", text }] }] };
    if (driver === "jira.create") {
      const fields = {
        ...JSON.parse(s.fields ?? "{}"),
        project: { key: key("project") },
        issuetype: { id: key("type") },
        summary: key("summary"),
        description: doc
      };
      const meta = await jira(
        "/createmeta/" +
          encodeURIComponent(key("project")) +
          "/issuetypes/" +
          encodeURIComponent(key("type")) +
          "?maxResults=100"
      );
      const definitions = meta?.fields ?? meta?.values;
      if (!Array.isArray(definitions) || meta.startAt !== 0 || !Number.isSafeInteger(meta.maxResults)
          || meta.maxResults < 1 || meta.maxResults < definitions.length || meta.total !== definitions.length
          || meta.isLast === false || meta.nextPage) throw new Error("Incomplete issue creation metadata.");
      const seen = new Set<string>();
      for (const definition of definitions) {
        const field = required(definition?.fieldId);
        if (seen.has(field) || field.trim() !== field || typeof definition.required !== "boolean" ||
            (definition.hasDefaultValue !== undefined && typeof definition.hasDefaultValue !== "boolean"))
          throw new Error("Invalid issue field metadata.");
        seen.add(field);
        if (definition.required && !definition.hasDefaultValue && (!Object.hasOwn(fields, field) || fields[field] == null))
          throw new Error("Missing issue fields.");
      }
      const id = required((await jira("", { fields })).key);
      if ((await jira("/" + encodeURIComponent(id))).key !== id) throw new Error("Issue unconfirmed.");
      return { id };
    }
    const issue = "/" + encodeURIComponent(key("issue"));
    if (driver === "jira.comment") return { id: required((await jira(issue + "/comment", { body: doc })).id) };
    await jira(issue, { fields: { description: doc } }, "PUT");
    const updated = await jira(issue);
    const expected = key("issue");
    const identity = /^\d+$/.test(expected) ? updated.id : updated.key;
    if (identity !== expected || !isDeepStrictEqual(updated.fields?.description, doc)) {
      throw new Error("Issue unconfirmed.");
    }
    return { id: required(updated.key) };
  }
  const repo = key("repository");
  if (!/^[\w.-]+\/[\w.-]+$/.test(repo)) throw new Error("Invalid repository.");
  const github = (url: string, body?: unknown, method?: string) =>
    request("https://api.github.com", url, body, method);
  const prefix = "/repos/" + repo;
  const receipt = data();
  const sha = revision(receipt.sha);
  function pullRequestNumber(value: unknown): number {
    const number = typeof value === "string" && /^[1-9][0-9]*$/.test(value) ? Number(value) : value;
    if (typeof number !== "number" || !Number.isInteger(number) || number < 1 || number > 2_147_483_647)
      throw new Error("Invalid PR.");
    return number;
  }
  if (driver === "github.pr") {
    const head = key("head");
    const parts = head.split("/");
    if (parts.some(part => !part || part === "." || part === "..")) throw new Error("Invalid head branch.");
    const branch = await github(prefix + "/git/ref/heads/" + parts.map(encodeURIComponent).join("/"));
    if (branch.ref !== "refs/heads/" + head || branch.object?.type !== "commit" || branch.object.sha !== sha)
      throw new Error("Branch moved.");
    const pr = await github(prefix + "/pulls", {
      head,
      base: key("base"),
      title: key("title"),
      body: d.inputs[1]?.text
    });
    if (pr.head.ref !== head || pr.head.sha !== sha) throw new Error("PR head changed.");
    if (pr.base?.ref !== key("base")) throw new Error("PR base changed.");
    return { id: String(pullRequestNumber(pr.number)), url: required(pr.html_url), sha, base: revision(pr.base.sha), repository: repo };
  }
  if (driver === "github.merge") {
    const number = pullRequestNumber(receipt.id);
    if (receipt.repository !== repo) throw new Error("Invalid PR.");
    const approvedBase = revision(receipt.base);
    const [owner, name] = repo.split("/");
    const state = await github("/graphql", {
      variables: { owner, name, number },
      query:
        "query($owner:String!,$name:String!,$number:Int!){repository(owner:$owner,name:$name){pullRequest(number:$number){state isDraft baseRefName baseRefOid headRefOid reviewDecision mergeStateStatus reviewThreads(first:100){pageInfo{hasNextPage} nodes{isResolved}} commits(last:1){nodes{commit{oid statusCheckRollup{state}}}}}}}"
    });
    const pr = state.data.repository.pullRequest;
    const commit = pr.commits.nodes[0].commit;
    if (
      state.errors ||
      pr.state !== "OPEN" ||
      pr.isDraft !== false ||
      pr.baseRefName !== key("base") ||
      pr.baseRefOid !== approvedBase ||
      pr.headRefOid !== sha ||
      commit.oid !== sha ||
      commit.statusCheckRollup?.state !== "SUCCESS" ||
      pr.reviewDecision !== "APPROVED" ||
      pr.mergeStateStatus !== "CLEAN" ||
      pr.reviewThreads.pageInfo?.hasNextPage !== false ||
      !Array.isArray(pr.reviewThreads.nodes) ||
      pr.reviewThreads.nodes.some((t: { isResolved: boolean }) => t?.isResolved !== true)
    )
      throw new Error("PR not ready.");
    const result = await github(prefix + "/pulls/" + number + "/merge", { sha, merge_method: key("method") }, "PUT");
    if (result.merged !== true) throw new Error("Merge unconfirmed.");
    return { id: String(number), sha: revision(result.sha), repository: repo };
  }
  if (driver !== "github.deploy") throw new Error("Unsupported GitHub action.");
  const ref = key("ref");
  if ((await github(prefix + "/commits/" + encodeURIComponent(ref))).sha !== sha)
    throw new Error("Release ref moved.");
  const run = await github(prefix + "/actions/workflows/" + encodeURIComponent(key("workflow")) + "/dispatches", {
    ref,
    return_run_details: true,
    inputs: {
      environment: key("environment"), [key("revision_input")]: sha,
      ...(s.correlation_input ? { [s.correlation_input]: d.digest } : {})
    }
  });
  const id = run.workflow_run_id;
  if (!(typeof id === "number" && Number.isSafeInteger(id) && id > 0) &&
      !(typeof id === "string" && /^[1-9][0-9]*$/.test(id))) throw new Error("Dispatch unconfirmed.");
  return { id: String(id), sha, repository: repo, url: required(run.html_url) };
}
