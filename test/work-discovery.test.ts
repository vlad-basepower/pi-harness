import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { it } from "bun:test";
import { loadConfig } from "../src/config.js";
import { ControlPlaneDb } from "../src/control-plane/db.js";
import { findLocalWork } from "../src/control-plane/work-discovery.js";
import { DaemonClient } from "../src/daemon/remote.js";
import { HarnessDaemon } from "../src/daemon/server.js";
import { DirectorSessionStore } from "../src/director/session.js";
import { GOALS_SCHEMA } from "../src/goals/engine.js";
import type { WorkFindPage, WorkFindParams } from "../src/protocol/daemon-rpc.js";
import { withFixtureCatalog } from "./fixtures/launch-config.js";

it("uses ownership, not a shared root or the recent-session limit; pages and searches open requests", () => {
  const db = new ControlPlaneDb(":memory:");
  try {
    db.db.exec(GOALS_SCHEMA);
    const chats = new DirectorSessionStore(db.db);
    const proj = db.projects.ensureProjectForPath(process.cwd());
    const base = { repoRoot: proj.rootPath, profileId: "pi:local", projectId: proj.id };
    const elder = chats.createSession({ ...base, title: "Older Director" }).id;
    chats.appendTurn(elder, "user", "Locate the beryl assets");
    const sibling = chats.createSession({ ...base, title: "Other Director" }).id;
    for (let i = 0; i < 29; i++) chats.createSession({ ...base, title: `Recent Director ${i}` });
    db.db
      .query("UPDATE chat_sessions SET id='space' WHERE id=?")
      .run(chats.createSession({ ...base, title: "Not a Director" }).id);
    const runBase = { repoRoot: proj.rootPath, baseBranch: "main", baseSha: "123", goal: "Drain mail" };
    const r = db.createRun(runBase);
    const orphan = db.createRun({ ...runBase, goal: "No owner" });
    db.createRun({ ...runBase, goal: "Hidden coordinator work", chatSessionId: "space" });
    // Legacy run: no direct owner; only the goal links the run to this Director.
    db.db
      .prepare(
        `INSERT INTO goals(id, chat_session_id, repo_root, title, description, criteria_json, budgets_json,
      status, linked_run_id, created_at, updated_at) VALUES ('goal-1', ?, ?, 'Mail', 'undelivered messages', '[]','{}','executing', ?, 1, 1)`,
      )
      .run(elder, proj.rootPath, r.id);
    const task = db.createTask({
      runId: r.id,
      tier: 1,
      kind: "orchestrator",
      title: "Inspect mailbox",
      objective: "locate missing stamps",
      profileId: "pi:local",
      model: "audit-model",
    });
    const request = db.threads.createRequest({
      kind: "user_question",
      runId: r.id,
      taskId: task.id,
      title: "Which?",
      body: "Which mail queue?",
    });
    const live = { runs: new Set<string>(), chatBusy: () => false, verifying: () => false };
    const find = (input: WorkFindParams) => findLocalWork(db, "this-node", input, live);
    const mine = find({ target: elder, project: proj.name }).matches;
    assert.deepEqual(new Set(mine.map((m) => m.id)), new Set([elder, "goal-1", r.id, task.id, request.id]));
    assert.ok(mine.every((m) => m.address === `local:${elder}` && m.projectId === proj.id));
    assert.equal(mine.find((m) => m.kind === "chat")?.activity, "blocked");
    assert.deepEqual(find({ query: "audit-model" }).matches[0]?.agent, {
      tier: 1,
      kind: "orchestrator",
      profileId: "pi:local",
      model: "audit-model",
    });
    assert.equal(find({ target: sibling }).matches[0]?.activity, "idle");
    assert.deepEqual(
      find({ query: "STAMPS" }).matches.map((m) => m.id),
      [task.id],
    );
    assert.deepEqual(
      find({ query: "undelivered" }).matches.map((m) => m.id),
      ["goal-1"],
    );
    const turnMatch = find({ query: "BERYL" });
    assert.deepEqual(
      turnMatch.matches.map((m) => m.id),
      [elder],
    );
    assert.ok(!JSON.stringify(turnMatch).includes("assets"));
    assert.equal(find({ query: "mail queue" }).matches[0]?.id, request.id);
    assert.equal(find({ query: "No owner" }).matches[0]?.address, null);
    assert.equal(find({ query: "No owner" }).matches[0]?.id, orphan.id);
    assert.deepEqual(find({ query: "Hidden coordinator" }).matches, []);
    db.threads.resolveRequest(request.id, { outcome: "user_answered" });
    assert.deepEqual(find({ query: request.id }).matches, []);
    assert.equal(find({ target: elder }).matches.find((m) => m.kind === "chat")?.activity, "idle");
    live.runs.add(r.id);
    assert.equal(find({ target: elder }).matches.find((m) => m.kind === "chat")?.activity, "active");
    const first = find({ query: "director" });
    assert.ok(first.nextOffset);
    const second = find({ query: "director", offset: first.nextOffset });
    assert.equal(second.nextOffset, null);
    assert.ok(second.matches.some((m) => m.id === elder));
    assert.equal(new Set([...first.matches, ...second.matches].map((m) => m.id)).size, 31);
    assert.throws(() => find({ offset: -1 }), /offset/);

    const bucket = db.createRun({
      ...runBase,
      id: `director-tasks-${sibling}.ws-0123456789ab`,
      goal: "delegation bucket",
    });
    db.db.query("UPDATE runs SET chat_session_id=NULL WHERE id=?").run(bucket.id);
    assert.equal(find({ query: "delegation bucket" }).matches[0]?.chatSessionId, sibling);
  } finally {
    db.close();
  }
});

it("work.find searches only the selected connected daemon, qualifies addresses, and respects reverse permissions", async () => {
  const root = mkdtempSync(join(tmpdir(), "discovery-"));
  const config = (host: string) =>
    withFixtureCatalog({
      ...loadConfig(root),
      stateDir: join(root, host),
      socketPath: join(root, `${host}.sock`),
      remotes: [],
    });
  const aCfg = config("a"),
    bCfg = config("b");
  const a = new HarnessDaemon(aCfg, { hostName: "alpha", dbPath: ":memory:" });
  const b = new HarnessDaemon(bCfg, { hostName: "beta", dbPath: ":memory:" });
  const ac = new DaemonClient(aCfg.socketPath),
    bc = new DaemonClient(bCfg.socketPath);
  try {
    await Promise.all([a.start(), b.start()]);
    await Promise.all([ac.connect(), bc.connect()]);
    const remote = { name: "away", sshTarget: bCfg.socketPath, autoConnect: false };
    a.peers.syncRemotes([remote]);
    await a.peers.connectRemote(remote.name);
    const project = b.db.projects.ensureProjectForPath(root);
    const session = b.director.chats.createSession({
      repoRoot: root,
      projectId: project.id,
      title: "Remote-only job",
      profileId: "pi:local",
    });
    const local = await ac.request<WorkFindPage>("work.find", { query: "Remote-only job" });
    assert.deepEqual(local.coverage, { host: "local", nodeId: a.nodeId, status: "searched" });
    assert.deepEqual(local.matches, []);
    const found = await ac.request<WorkFindPage>("work.find", { target: `away:${session.id}` });
    assert.deepEqual(found.coverage, { host: "away", nodeId: b.nodeId, status: "searched" });
    assert.equal(found.matches[0]?.address, `away:${session.id}`);
    const projects = await ac.request<Array<{ host: string; id: string }>>("project.list", { host: "away" });
    assert.ok(projects.some((p) => p.host === "away" && p.id === project.id));
    const denied = await bc.request<WorkFindPage>("work.find", { host: "alpha" });
    assert.match(denied.coverage.error!, /reverseAccess/);
    a.peers.syncRemotes([{ ...remote, reverseAccess: "full" }]);
    const allowed = await bc.request<WorkFindPage>("work.find", { host: "alpha" });
    assert.deepEqual(allowed.coverage, { host: "alpha", nodeId: a.nodeId, status: "searched" });
    await assert.rejects(
      ac.request("peer.proxy", { op: "work.find", host: "away", params: { target: `alpha:${session.id}` } }),
      /forwarding/,
    );
    a.peers.disconnectRemote(remote.name);
    const offline = await ac.request<WorkFindPage>("work.find", { host: "away" });
    assert.equal(offline.coverage.status, "error");
    assert.match(offline.coverage.error!, /not connected/);
  } finally {
    ac.close();
    bc.close();
    await Promise.all([a.stop(), b.stop()]);
    rmSync(root, { recursive: true, force: true });
  }
});
