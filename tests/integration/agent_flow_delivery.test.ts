import { expect, test } from "bun:test";
import { deliver } from "../../src/runtime/delivery";
import { integrationTargets, type Target } from "../../src/runtime/integrations";

const sha = "f".repeat(40);
const base = "a".repeat(40);
const repository = "example/project";

function mock(driver: Target["driver"], settings: Record<string, string>, replies: unknown[], text = "message") {
  const requests: Array<{ url: string; method: string; body: unknown }> = [];
  const transport = async (url: string, options: RequestInit) => {
    requests.push({ url, method: options.method!, body: options.body ? JSON.parse(String(options.body)) : null });
    return Response.json(replies.shift() ?? {});
  };
  let writes = 0;
  const send = (reconcile = false) =>
    deliver({
      target: { driver, settings, endpoint: "https://example.invalid" },
      inputs: [{ path: "request", text, checksum: "test" }],
      root: ".",
      signal: new AbortController().signal,
      token: "mock",
      digest: sha,
      reconcile,
      transport: transport as unknown as typeof fetch,
      beforeDispatch() {
        writes++;
      }
    });
  return { requests, send, count: () => writes };
}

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
  for (const change of [
    { headRefOid: base },
    { baseRefOid: sha },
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
  const api = mock(
    "github.deploy",
    settings,
    [{ sha }, { workflow_run_id: 12, html_url: "https://example.invalid/run" }],
    JSON.stringify(evidence)
  );
  expect(await api.send()).toMatchObject({ id: "12", sha });
  expect(api.requests[1]?.body).toEqual({ ref: "release", inputs: { environment: "prod", expected_sha: sha } });
});

test("communication adapters preserve destinations and never resend on uncertain receipts", async () => {
  const slack = mock("slack", { channel: "C1", thread: "1.2" }, [{ ok: true, channel: "C1", ts: "1.3" }]);
  expect(await slack.send()).toMatchObject({ id: "1.3" });
  expect(slack.requests[0]?.body).toMatchObject({ thread_ts: "1.2", text: "message", channel: "C1" });
  await expect(slack.send(true)).rejects.toThrow();
  expect(slack.count()).toBe(1);
  const mail = mock("gmail", { to: "recipient@example.invalid", subject: "Hello" }, [{ id: "email" }]);
  await mail.send();
  expect(Buffer.from((mail.requests[0]?.body as { raw: string }).raw, "base64url").toString()).toContain(
    "To: recipient@example.invalid"
  );
  const event = { id: sha, htmlLink: "https://example.invalid/invite" };
  const calendar = mock(
    "calendar",
    { to: "test@example.invalid", calendar: "team", subject: "Hello", meet: "true", start: "today", end: "tomorrow" },
    [event, event]
  );
  await calendar.send();
  await calendar.send(true);
  expect(calendar.requests[0]?.body).toMatchObject({ conferenceData: { createRequest: { requestId: sha } } });
  expect(calendar.requests[1]?.method).toBe("GET");
  expect(calendar.count()).toBe(1);
});

test("Jira checks required fields before creation and reads the resulting ticket back", async () => {
  const settings = { project: "EX", type: "1", summary: "task" };
  const meta = { total: 1, fields: [{ fieldId: "environment", required: true }] };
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

test("rejects literal credentials, insecure endpoints and inline repository executables", () => {
  expect(() => integrationTargets({ bad: { driver: "gmail", token: "secret" } })).toThrow();
  expect(() =>
    integrationTargets({ bad: { driver: "gmail", token_env: "KEY", endpoint: "http://example.invalid" } })
  ).toThrow();
  expect(() => integrationTargets({}, { send: { driver: "program", program: "/bin/sh" } })).toThrow();
});
