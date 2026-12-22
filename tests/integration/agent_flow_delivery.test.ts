import { expect, test } from "bun:test";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { deliver } from "../../src/runtime/delivery";
import { integrationTargets, ready, type Target } from "../../src/runtime/integrations";

const sha = "f".repeat(40);
const base = "a".repeat(40);
const repository = "example/project";

function mock(driver: Target["driver"], settings: Record<string, string>, replies: unknown[], text = "message", token = "mock", endpoint = "https://example.invalid") {
  const requests: Array<{ url: string; method: string; body: unknown; version: string | null }> = [];
  const transport = async (url: string, options: RequestInit) => {
    requests.push({ url, version: new Headers(options.headers).get("X-GitHub-Api-Version"), method: options.method!, body: options.body ? JSON.parse(String(options.body)) : null });
    const response = replies.shift();
    return response instanceof Response ? response : Response.json(response ?? {});
  };
  let writes = 0;
  const send = (reconcile = false) =>
    deliver({
      target: { driver, settings, endpoint },
      inputs: [{ path: "request", text, checksum: "test" }],
      root: ".",
      signal: new AbortController().signal,
      token,
      digest: sha,
      reconcile,
      transport: transport as unknown as typeof fetch,
      beforeDispatch() {
        writes++;
      }
    });
  return { requests, send, count: () => writes };
}

test("empty credentials cannot claim a dispatch", async () => {
  const { send, requests, count } = mock("slack", { channel: "team" }, [], "message", "  ");
  await expect(send()).rejects.toThrow();
  expect(requests).toHaveLength(0);
  expect(count()).toBe(0);
  expect(ready({ driver: "slack", settings: { channel: "team" }, token_env: "KEY" }, { KEY: "  " })).toBe(false);
});

test("merge requires current head, base, review, resolved conversations and successful checks", async () => {
  const pr = {
    state: "OPEN",
    isDraft: false,
    baseRefName: "release",
    baseRefOid: base,
    headRefOid: sha,
    reviewDecision: "APPROVED",
    mergeStateStatus: "CLEAN",
    reviewThreads: { nodes: [], pageInfo: { hasNextPage: false } },
    commits: { nodes: [{ commit: { oid: sha, statusCheckRollup: { state: "SUCCESS" } } }] }
  };
  const enterprise = mock("github.merge", { repository, base: "release", method: "squash" },
    [{ data: { repository: { pullRequest: pr } } }, { merged: true, sha: base }],
    JSON.stringify({ repository, id: "1", sha, base }), "mock", "https://example.invalid/api/v3/");
  expect(await enterprise.send()).toMatchObject({ sha: base });
  expect(enterprise.requests.map(request => request.url)).toEqual([
    "https://example.invalid/api/graphql", "https://example.invalid/api/v3/repos/example/project/pulls/1/merge"
  ]);
  expect(enterprise.count()).toBe(1);
  for (const id of [true, [1], "1e0", "01", 0, -1, " 1 ", "2147483648", "9007199254740993"]) {
    const api = mock("github.merge", { repository, base: "release", method: "squash" },
      [{ data: { repository: { pullRequest: pr } } }, { merged: true, sha: base }],
      JSON.stringify({ repository, id, sha, base }));
    await expect(api.send()).rejects.toThrow("Invalid PR");
    expect(api.requests).toHaveLength(0);
    expect(api.count()).toBe(0);
  }
  for (const invalid of [undefined, null, "abc", "z".repeat(40)]) {
    const api = mock("github.merge", { repository, base: "release", method: "squash" },
      [{ data: { repository: { pullRequest: { ...pr, baseRefOid: invalid } } } }, { merged: true, sha: base }],
      JSON.stringify({ repository, id: "1", sha, base: invalid }));
    await expect(api.send()).rejects.toThrow();
    expect(api.requests).toHaveLength(0);
    expect(api.count()).toBe(0);
  }
  const unconfirmed = mock("github.merge", { repository, base: "release", method: "squash" },
    [{ data: { repository: { pullRequest: pr } } }, { merged: "false", sha: base }],
    JSON.stringify({ repository, id: "1", sha, base }));
  await expect(unconfirmed.send()).rejects.toThrow("Merge unconfirmed");
  for (const change of [
    { isDraft: undefined },
    { reviewThreads: { nodes: [], pageInfo: {} } },
    { reviewThreads: { nodes: [{ isResolved: "false" }], pageInfo: { hasNextPage: false } } },
    { headRefOid: base },
    { baseRefOid: sha },
    { baseRefOid: undefined },
    { reviewDecision: "REVIEW_REQUIRED" },
    { reviewThreads: { nodes: [{ isResolved: false }], pageInfo: { hasNextPage: false } } },
    { mergeStateStatus: "BLOCKED" },
    { commits: { nodes: [{ commit: { oid: sha, statusCheckRollup: { state: "PENDING" } } }] } },
    {}
  ]) {
    const api = mock(
      "github.merge",
      { repository, base: "release", method: "squash" },
      [{ data: { repository: { pullRequest: { ...pr, ...change } } } }, { merged: true, sha: base }],
      JSON.stringify({ repository, id: "1", sha, base })
    );
    if (Object.keys(change).length) {
      await expect(api.send()).rejects.toThrow();
      expect(api.count()).toBe(0);
    } else {
      expect(await api.send()).toMatchObject({ sha: base });
      expect(api.requests[1]).toMatchObject({ method: "PUT", body: { sha, merge_method: "squash" } });
      expect(api.count()).toBe(1);
    }
  }
});

test("deployment requires exact verified revision and explicitly names its destination", async () => {
  const settings = {
    repository,
    ref: "release",
    workflow: "release.yml",
    revision_input: "expected_sha",
    environment: "prod",
    from_environment: "stage"
  };
  const evidence = {
    repository,
    sha,
    verified: true,
    environment: "stage",
    health: true,
    migrations: true,
    browser: true
  };
  for (const invalid of [
    { browser: false },
    { migrations: false },
    { health: false },
    { verified: false },
    { environment: "prod" }
  ]) {
    const api = mock("github.deploy", settings, [], JSON.stringify({ ...evidence, ...invalid }));
    await expect(api.send()).rejects.toThrow();
    expect(api.count()).toBe(0);
  }
  for (const workflow_run_id of [true, [1], "01", "1e0", -1, 1.5, Number.MAX_SAFE_INTEGER + 1, "0", " 1 "]) {
    const invalid = mock("github.deploy", settings, [{ sha }, { workflow_run_id, html_url: "https://example.invalid/run" }],
      JSON.stringify(evidence));
    await expect(invalid.send()).rejects.toThrow("Dispatch unconfirmed");
    expect(invalid.count()).toBe(1);
  }
  const api = mock(
    "github.deploy",
    settings,
    [{ sha }, { workflow_run_id: 12, run_url: "https://api.example.invalid/runs/12", html_url: "https://example.invalid/run" }],
    JSON.stringify(evidence)
  );
  expect(await api.send()).toEqual({ id: "12", sha, repository, url: "https://example.invalid/run" });
  expect(api.requests[1]).toEqual({
    method: "POST", version: "2022-11-28",
    url: "https://example.invalid/repos/example/project/actions/workflows/release.yml/dispatches",
    body: { ref: "release", return_run_details: true, inputs: { environment: "prod", expected_sha: sha } }
  });
  const empty = mock("github.deploy", settings, [{ sha }, new Response(null, { status: 204 })], JSON.stringify(evidence));
  await expect(empty.send()).rejects.toThrow("Dispatch unconfirmed");
  expect(empty.count()).toBe(1);
});

test("only correlated deployment lookups can confirm an approved repository and revision", async () => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), "deploy-lookup-"));
  const lookup = path.join(root, "lookup");
  const settings = { repository, ref: "main", workflow: "deploy.yml", revision_input: "revision", correlation_input: "operation",
    from_environment: "stage", environment: "prod" };
  const source = { repository, sha, verified: true, health: true, migrations: true, browser: true, environment: "stage" };
  const digest = "b".repeat(64);
  const proof = { id: "12", url: "https://example.invalid/12", repository, sha, verified: true, idempotencyKey: digest };
  const request = { root, digest, reconcile: true, signal: new AbortController().signal,
    inputs: [{ path: "stage.json", text: JSON.stringify(source), checksum: "test" }] };
  const target = { driver: "github.deploy" as const, settings, reconcile_program: lookup };
  try {
    const respond = (receipt: object) => fs.writeFileSync(lookup,
      "#!/bin/sh\ncat >/dev/null\necho '" + JSON.stringify(receipt) + "'\n", { mode: 0o700 });
    for (const change of [{ sha: base }, { repository: "other/project" }, { sha: undefined }, { repository: undefined }]) {
      respond({ ...proof, ...change });
      await expect(deliver({ ...request, target })).rejects.toThrow();
    }
    respond(proof);
    await expect(deliver({ ...request, target })).resolves.toMatchObject({ id: "12", repository, sha });
    for (const driver of ["slack", "gmail", "jira.create", "github.pr", "github.merge", "github.deploy"] as const) {
      await expect(deliver({ ...request, target: { ...target, driver, settings: { repository } } })).rejects.toThrow();
    }
    const dispatch = mock("github.deploy", settings, [{ sha }, { workflow_run_id: 12, html_url: proof.url }], JSON.stringify(source));
    await dispatch.send();
    expect(dispatch.requests[1]?.body).toMatchObject({ inputs: { operation: sha, revision: sha, environment: "prod" } });
  } finally {
    fs.rmSync(root, { recursive: true, force: true });
  }
});

test("environment checks bind the source and report to the configured repository, including reconciliation", async () => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), "verify-repo-"));
  const program = path.join(root, "verify");
  const digest = "a".repeat(64);
  const settings = { environment: "production", repository };
  const report = { ...settings, sha, health: true, migrations: true, browser: true, id: "1", verified: true };
  try {
    for (const reconcile of [false, true]) {
      const verify = (source: object, proof: object) => {
        fs.writeFileSync(program, "#!/bin/sh\necho called >> trace\ncat >/dev/null\necho '" + JSON.stringify(proof) + "'\n", { mode: 0o700 });
        return deliver({
          target: { driver: "program", settings, program, reconcile_program: program },
          root, digest, signal: new AbortController().signal, reconcile,
          inputs: [{ path: "release.json", text: (reconcile ? "\uFEFF" : "") + JSON.stringify(source), checksum: "test" }]
        });
      };
      const source = { sha, repository };
      const proof = { ...report, ...(reconcile ? { idempotencyKey: digest } : {}) };
      for (const bad of [undefined, "short"]) {
        const trace = path.join(root, "trace");
        const calls = fs.existsSync(trace) ? fs.statSync(trace).size : 0;
        await expect(verify({ ...source, sha: bad }, proof)).rejects.toThrow();
        expect(fs.existsSync(trace) ? fs.statSync(trace).size : 0).toBe(calls);
      }
      expect(await verify(source, proof)).toEqual(report);
      for (const wrong of [undefined, "other/repo"]) {
        await expect(verify({ ...source, repository: wrong }, proof)).rejects.toThrow();
        await expect(verify(source, { ...proof, repository: wrong })).rejects.toThrow();
      }
      if (reconcile) {
        await expect(verify(source, report)).rejects.toThrow("Unverified receipt");
        await expect(verify(source, { ...proof, idempotencyKey: "b".repeat(64) })).rejects.toThrow("Unverified receipt");
        await expect(verify(source, { ...proof, health: false })).rejects.toThrow("Environment checks incomplete");
      }
    }
  } finally {
    fs.rmSync(root, { recursive: true, force: true });
  }
});

test("Slack refuses oversized messages before sending and treats truncation as unconfirmed", async () => {
  const ok = { ok: true, channel: "C1", ts: "1.3" };
  const oversized = mock("slack", { channel: "C1" }, [ok], "x".repeat(40_001));
  await expect(oversized.send()).rejects.toThrow();
  expect(oversized.count()).toBe(0);
  expect(oversized.requests).toHaveLength(0);
  const boundary = mock("slack", { channel: "C1" }, [ok], "🌊".repeat(40_000));
  await expect(boundary.send()).resolves.toMatchObject({ id: "1.3" });
  for (const warning of [{ warning: "message_truncated" }, { response_metadata: { warnings: ["message_truncated"] } }]) {
    const slack = mock("slack", { channel: "C1" }, [{ ...ok, ...warning }]);
    await expect(slack.send()).rejects.toThrow("Message unconfirmed");
    expect(slack.count()).toBe(1);
  }
});

test("communication adapters preserve destinations and never resend on uncertain receipts", async () => {
  const slack = mock("slack", { channel: "C1", thread: "1.2" }, [{ ok: true, channel: "C1", ts: "1.3", message: { thread_ts: "1.2" } }]);
  expect(await slack.send()).toMatchObject({ id: "1.3" });
  expect(slack.requests[0]?.body).toMatchObject({ thread_ts: "1.2", text: "message", channel: "C1" });
  await expect(slack.send(true)).rejects.toThrow();
  expect(slack.count()).toBe(1);
  const mail = mock("gmail", { to: "recipient@example.invalid", subject: "Hello" }, [{ id: "email" }]);
  await mail.send();
  expect(Buffer.from((mail.requests[0]?.body as { raw: string }).raw, "base64url").toString()).toContain(
    "To: recipient@example.invalid"
  );
  const event = { id: sha, htmlLink: "https://example.invalid/invite", summary: "Hello", description: "message",
    start: { dateTime: "2028-02-29T12:00:00Z" }, end: { dateTime: "2028-02-29T13:00:00Z" },
    attendees: [{ email: "test@example.invalid" }] };
  const calendar = mock(
    "calendar",
    { to: "test@example.invalid", calendar: "team", subject: "Hello", meet: "true", start: "2028-02-29T12:00:00Z", end: "2028-02-29T13:00:00Z" },
    [event, { ...event, conferenceData: { createRequest: { status: { statusCode: "pending" } } } },
      { ...event, conferenceData: { createRequest: { status: { statusCode: "failure" } } } },
      { ...event, conferenceData: { createRequest: { status: { statusCode: "success" } } } },
      { ...event, conferenceData: { createRequest: { status: { statusCode: "success" } },
        entryPoints: [{ entryPointType: "video", uri: "https://meet.google.com/abc-defg-hij" }] } }]
  );
  await expect(calendar.send()).rejects.toThrow();
  for (let i = 0; i < 3; i++) await expect(calendar.send(true)).rejects.toThrow();
  expect(await calendar.send(true)).toMatchObject({ meetUrl: "https://meet.google.com/abc-defg-hij" });
  expect(calendar.requests[0]?.body).toMatchObject({ conferenceData: { createRequest: { requestId: sha } } });
  expect(calendar.requests[1]?.method).toBe("GET");
  expect(calendar.count()).toBe(1);
});

test("Jira checks required fields before creation and reads the resulting ticket back", async () => {
  const settings = { project: "EX", type: "1", summary: "task" };
  const meta = { startAt: 0, maxResults: 100, total: 1, fields: [{ fieldId: "environment", required: true, hasDefaultValue: false }] };
  const missing = mock("jira.create", settings, [meta]);
  await expect(missing.send()).rejects.toThrow();
  expect(missing.count()).toBe(0);
  const jira = mock("jira.create", { ...settings, fields: JSON.stringify({ environment: "local" }) }, [
    meta,
    { key: "EX-1" },
    { key: "EX-1" }
  ]);
  expect(await jira.send()).toEqual({ id: "EX-1" });
  expect(jira.requests[2]?.url).toEndWith("/issue/EX-1");
});

test("invalid pinned delivery settings are rejected before running live", () => {
  expect(() => integrationTargets({ bad: { driver: "workspace", program: "/opt/check",
    settings: { base_sha: "short", message: "commit" } } })).toThrow();
  expect(() => integrationTargets({ bad: { driver: "github.deploy", token_env: "KEY",
    settings: { repository, ref: "main", workflow: "deploy.yml", from_environment: "stage",
      environment: "prod", revision_input: "environment" } } })).toThrow();
  expect(() => integrationTargets({ bad: { driver: "jira.create", endpoint: "https://example.invalid", token_env: "KEY",
    settings: { project: "EX", type: "1", summary: "title", fields: "not-json" } } })).toThrow();
});

test("integration endpoints must be strings before pinning", () => {
  const configure = (endpoint: unknown) => integrationTargets({
    chat: { driver: "slack", token_env: "KEY", endpoint, settings: { channel: "team" } }
  }, { send: "chat" });
  expect(() => configure("https://example.invalid")).not.toThrow();
  expect(() => configure(["https://example.invalid"])).toThrow();
  for (const suffix of ["?", "#", "?query", "#fragment"]) {
    expect(() => configure("https://example.invalid/api" + suffix)).toThrow();
  }
  expect(() => configure("https://example.invalid/api%3F%23")).not.toThrow();
});

test("rejects literal credentials, insecure endpoints and inline repository executables", () => {
  expect(() => integrationTargets({ bad: { driver: "program", program: "/opt/check", settings: { environment: "prod" } } })).toThrow();
  expect(() => integrationTargets({ bad: { driver: "gmail", token: "secret" } })).toThrow();
  expect(() =>
    integrationTargets({ bad: { driver: "gmail", token_env: "KEY", endpoint: "http://example.invalid" } })
  ).toThrow();
  expect(() => integrationTargets({}, { send: { driver: "program", program: "/bin/sh" } })).toThrow();
});

test("Jira rejects incomplete or malformed creation metadata before claiming dispatch", async () => {
  const field = { fieldId: "summary", required: true, hasDefaultValue: false };
  const page = { startAt: 0, maxResults: 100, total: 1, fields: [field] };
  for (const meta of [{ fields: [] }, { ...page, startAt: 1 }, { ...page, total: 2 }, { ...page, maxResults: 0 },
    { ...page, fields: [{}] }, { ...page, fields: [{ ...field, required: "yes" }] },
    { ...page, total: 2, fields: [field, field] }]) {
    const jira = mock("jira.create", { project: "EX", type: "1", summary: "task" }, [meta, { key: "EX-1" }, { key: "EX-1" }]);
    await expect(jira.send()).rejects.toThrow();
    expect(jira.count()).toBe(0);
    expect(jira.requests).toHaveLength(1);
  }
});

test("Gmail folds long MIME bodies and UTF-8 subjects without losing characters", async () => {
  const subject = "Release 🧪 café 提交 ".repeat(17);
  const text = "Deployment completed 👋\n".repeat(50);
  const mail = mock("gmail", { to: "recipient@example.invalid", subject }, [{ id: "email" }], text);
  await mail.send();
  const [header, body] = Buffer.from((mail.requests[0]?.body as { raw: string }).raw, "base64url").toString().split("\r\n\r\n");
  expect(body!.split("\r\n").every(line => line.length <= 76)).toBe(true);
  expect(Buffer.from(body!, "base64").toString()).toBe(text);
  expect(header!.split("\r\n").every(line => line.length <= 76)).toBe(true);
  const decoded = [...header!.matchAll(/=\?UTF-8\?B\?([^?]+)\?=/g)].map(match => {
    expect(match[0].length).toBeLessThanOrEqual(75);
    return Buffer.from(match[1]!, "base64").toString();
  }).join("");
  expect(decoded).toBe(subject);
});

test("empty Calendar attendees cannot claim delivery", async () => {
  for (const to of [",a@example.org", "a@example.org, ", "a@example.org, ,b@example.org"]) {
    const settings = { calendar: "team", subject: "Hello", to, start: "2028-02-29T12:00:00Z", end: "2028-02-29T13:00:00Z" };
    const event = mock("calendar", settings, []);
    await expect(event.send()).rejects.toThrow();
    expect(event.count()).toBe(0);
    expect(event.requests).toHaveLength(0);
    expect(() => integrationTargets({ event: { driver: "calendar", token_env: "TOKEN", settings } })).toThrow(/attendee/);
  }
});

test("Calendar validates offset-aware start and end before pinning or dispatch", async () => {
  const settings = { calendar: "team", to: "test@example.invalid", subject: "Hello" };
  const start = "2028-02-29T09:30:00-06:00";
  const end = "2028-02-29T16:00:00Z";
  const configure = (start: string, end: string) => integrationTargets({
    event: { driver: "calendar", token_env: "TOKEN", settings: { ...settings, start, end } }
  });
  expect(() => configure(start, end)).not.toThrow();
  expect(() => configure("2028-02-29T09:30:00.1234-06:00", "2028-02-29T15:30:00.1235Z")).not.toThrow();
  for (const [from, to] of [
    ["today", "tomorrow"], ["2028-02-29T09:30:00", end], ["2027-02-29T12:00:00Z", end],
    ["2028-02-28T24:00:00Z", end], [start, "2028-02-29T15:30:00Z"], [end, start],
    [start, "2028-02-29T18:00:00+00:60"]
  ] as const) {
    expect(() => configure(from, to)).toThrow(/Calendar/);
    const event = mock("calendar", { ...settings, start: from, end: to }, []);
    await expect(event.send()).rejects.toThrow(/Calendar/);
    expect(event.count()).toBe(0);
    expect(event.requests).toHaveLength(0);
  }
});

test("Jira update verifies issue identity and the approved description after a 204", async () => {
  const description = { type: "doc", version: 1, content: [{ type: "paragraph", content: [{ type: "text", text: "message" }] }] };
  const issue = { key: "EX-1", id: "42", fields: { description } };
  const update = (readback: unknown, target = "EX-1") =>
    mock("jira.update", { issue: target }, [new Response(null, { status: 204 }), readback]);
  for (const target of ["EX-1", "42"]) {
    const adapter = update(issue, target);
    expect(await adapter.send()).toEqual({ id: "EX-1" });
    expect(adapter.requests[0]).toMatchObject({ method: "PUT", body: { fields: { description } } });
    expect(adapter.requests[1]?.url).toEndWith("/issue/" + target);
  }
  for (const readback of [{ ...issue, key: "EX-2" }, { ...issue, fields: { description: "old" } }, { key: "EX-1" }]) {
    await expect(update(readback).send()).rejects.toThrow("Issue unconfirmed");
  }
  await expect(update(issue, "43").send()).rejects.toThrow("Issue unconfirmed");
});

test("Gmail rejects a malformed UTF-8 identifier after dispatch", async () => {
  const bytes = Buffer.concat([Buffer.from('{"id":"'), Buffer.from([0xff]), Buffer.from('"}')]);
  const mail = mock("gmail", { to: "a@example.invalid", subject: "Hello" }, [new Response(bytes)]);
  await expect(mail.send()).rejects.toThrow();
  expect(mail.count()).toBe(1);
});

test("Slack requires explicit boolean confirmation", async () => {
  for (const ok of ["false", "true", 1]) {
    const adapter = mock("slack", { channel: "C1" }, [{ ok, channel: "C1", ts: "111.222" }]);
    await expect(adapter.send()).rejects.toThrow("Message unconfirmed");
  }
});

test("Calendar rejects unsupported Meet settings before sending invitations", async () => {
  const settings = { calendar: "team", subject: "Hello", to: "one@example.invalid",
    start: "2028-02-29T12:00:00Z", end: "2028-02-29T13:00:00Z" };
  const configure = (meet: string) => integrationTargets({ event: {
    driver: "calendar", token_env: "TOKEN", settings: { ...settings, meet }
  } });
  for (const meet of ["true", "false"]) expect(() => configure(meet)).not.toThrow();
  for (const meet of ["True", "FALSE", "", "1", "true "]) {
    expect(() => configure(meet)).toThrow(/meet/i);
    const api = mock("calendar", { ...settings, meet }, []);
    await expect(api.send()).rejects.toThrow(/meet/i);
    expect(api.requests).toHaveLength(0);
    expect(api.count()).toBe(0);
  }
});

test("Calendar binds confirmation and reconciliation to the approved invitation", async () => {
  const settings = { calendar: "team", subject: "Hello", to: "one@example.invalid, two@example.invalid",
    start: "2028-02-29T12:00:00Z", end: "2028-02-29T13:00:00Z" };
  const event = { id: sha, htmlLink: "https://example.invalid/invite", summary: "Hello", description: "message",
    start: { dateTime: "2028-02-29T06:00:00-06:00" }, end: { dateTime: "2028-02-29T13:00:00.000Z" },
    attendees: [{ email: "two@example.invalid" }, { email: "ONE@example.invalid", responseStatus: "accepted" }] };
  for (const reconcile of [false, true]) {
    expect(await mock("calendar", settings, [event]).send(reconcile)).toMatchObject({ id: sha });
    const precise = { ...settings, end: "2028-02-29T13:00:00.1234Z" };
    const response = (fraction: string) => mock("calendar", precise, [{
      ...event, end: { dateTime: "2028-02-29T07:00:00." + fraction + "-06:00" }
    }]).send(reconcile);
    expect(await response("123400")).toMatchObject({ id: sha });
    await expect(response("1235")).rejects.toThrow("Event unconfirmed");
    await expect(mock("calendar", settings, [{ ...event, start: { dateTime: [settings.start] } }])
      .send(reconcile)).rejects.toThrow(/Calendar/);
    for (const edit of [{ recurrence: ["RRULE:FREQ=WEEKLY"] }, { recurringEventId: "series" },
      { conferenceData: { conferenceSolution: { key: { type: "hangoutsMeet" } } } },
      { hangoutLink: "https://meet.google.com/abc-defg-hij" }]) {
      for (const approved of [settings, { ...settings, meet: "false" }])
        await expect(mock("calendar", approved, [{ ...event, ...edit }]).send(reconcile)).rejects.toThrow("Event unconfirmed");
    }
    for (const edit of [{ summary: "changed" }, { description: "changed" }, { attendees: [] },
      { attendeesOmitted: true }, { start: event.end }, { end: event.start }, { attendees: [event.attendees[0], event.attendees[0]] }]) {
      await expect(mock("calendar", settings, [{ ...event, ...edit }]).send(reconcile)).rejects.toThrow();
    }
  }
});

test("HTTP confirmations stop reading oversized streams", async () => {
  let cancelled = false;
  let sent = 0;
  const chunk = new Uint8Array(1024 * 1024).fill(32);
  const body = new ReadableStream({
    pull(controller) {
      if (++sent <= 12) controller.enqueue(chunk);
      else {
        controller.enqueue(new TextEncoder().encode('{"id":"sent"}'));
        controller.close();
      }
    },
    cancel() { cancelled = true; }
  });
  const mail = mock("gmail", { to: "a@example.invalid", subject: "Hello" }, [new Response(body)]);
  await expect(mail.send()).rejects.toThrow(/limit/);
  expect(cancelled).toBe(true);
  expect(sent).toBeLessThan(12);
  expect(mail.count()).toBe(1);
});

test("Jira custom fields preserve numeric values and unique nested keys", async () => {
  const settings = { project: "EX", type: "1", summary: "task" };
  const configure = (fields: string) => integrationTargets({ jira: { driver: "jira.create", token_env: "TOKEN",
    endpoint: "https://example.invalid", settings: { ...settings, fields } } });
  expect(() => configure('{"a":[0.1,1.00,2.5e-2,{"id":"9007199254740993"}],"b":{"id":3}}')).not.toThrow();
  for (const fields of ['{"a":9007199254740993}', '{"a":[0.10000000000000001]}', '{"a":1e-400}', '{"a":1e400}',
    '{"a":1,"a":2}', '{"a":[{"id":"first","\\u0069d":"second"}]}', '{"summary":"overridden"}']) {
    expect(() => configure(fields), fields).toThrow();
    const jira = mock("jira.create", { ...settings, fields }, []);
    await expect(jira.send()).rejects.toThrow();
    expect(jira.requests).toHaveLength(0);
  }
});

test("Jira rejects sensitive nested settings before rendering the proposal", () => {
  const configure = (fields: object) => integrationTargets({ jira: { driver: "jira.create", token_env: "TOKEN",
    endpoint: "https://example.invalid", settings: { project: "EX", type: "1", summary: "task", fields: JSON.stringify(fields) } } });
  expect(() => configure({ priority: { id: "3" } })).not.toThrow();
  expect(() => configure({ customfield_12: { password: "sample-value" } })).toThrow(/sensitive/i);
  expect(() => configure({ customfield_12: JSON.stringify({ password: "sample-value" }) })).toThrow(/sensitive/i);
});

test("Slack confirmation must identify the approved thread", async () => {
  for (const message of [undefined, { thread_ts: "other" }]) {
    const reply = mock("slack", { channel: "C1", thread: "1.2" }, [{ ok: true, channel: "C1", ts: "1.3", message }]);
    await expect(reply.send()).rejects.toThrow("Message unconfirmed");
  }
});

test("blank Slack messages are rejected without a delivery claim", async () => {
  for (const text of ["", " \n\t", "\uFEFF"]) {
    const slack = mock("slack", { channel: "C1" }, [], text);
    await expect(slack.send()).rejects.toThrow(/empty/i);
    expect(slack.count()).toBe(0);
    expect(slack.requests).toHaveLength(0);
  }
});

test("program settings reject embedded credential objects before approval", () => {
  const configure = (payload: string) => integrationTargets({ tool: { driver: "program", program: "/installer",
    settings: { payload } } }, { post: "tool" });
  expect(() => configure(JSON.stringify({ destination: "example" }))).not.toThrow();
  expect(() => configure(JSON.stringify({ password: "sample" }))).toThrow(/sensitive integration settings/i);
  expect(() => configure(JSON.stringify({ nested: JSON.stringify({ password: "sample" }) }))).toThrow(/sensitive/i);
});

test("blank Jira text never claims an action or requests metadata", async () => {
  for (const driver of ["jira.create", "jira.update", "jira.comment"] as const) {
    for (const text of ["", " \n\t"]) {
      const jira = mock(driver, { project: "EX", type: "1", summary: "task", issue: "EX-1" }, [], text);
      await expect(jira.send()).rejects.toThrow(/empty/i);
      expect(jira.requests).toHaveLength(0);
      expect(jira.count()).toBe(0);
    }
  }
});

test("GitHub PR checks the exact branch reference and verifies the resulting head", async () => {
  const head = "feature/my-change";
  const branch = { ref: "refs/heads/" + head, object: { type: "commit", sha } };
  const pr = { number: 17, html_url: "https://example.invalid/pr", head: { ref: head, sha }, base: { ref: "main", sha: base } };
  const adapter = (ref: object, response = pr) => mock("github.pr", { repository, head, base: "main", title: "Change" },
    [ref, response], JSON.stringify({ sha }));
  for (const ref of [{ sha }, { ...branch, ref: "refs/tags/" + head },
    { ...branch, object: { type: "tag", sha } }, { ...branch, object: { type: "commit", sha: base } }]) {
    const github = adapter(ref);
    await expect(github.send()).rejects.toThrow();
    expect(github.count()).toBe(0);
    expect(github.requests[0]?.url).toEndWith("/git/ref/heads/feature/my-change");
  }
  const github = adapter(branch);
  expect(await github.send()).toMatchObject({ id: "17", sha, repository });
  expect(github.count()).toBe(1);
  expect(github.requests[1]?.body).toMatchObject({ head });
  const moved = adapter(branch, { ...pr, head: { ref: head, sha: base } });
  await expect(moved.send()).rejects.toThrow("PR head changed");
  expect(moved.count()).toBe(1);
  const retargeted = adapter(branch, { ...pr, base: { ref: "other", sha: base } });
  await expect(retargeted.send()).rejects.toThrow("PR base changed");
  expect(retargeted.count()).toBe(1);
});
