import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { it } from "bun:test";
import { loadConfig } from "../src/config.js";
import { DaemonClient } from "../src/daemon/remote.js";
import { HarnessDaemon } from "../src/daemon/server.js";
import { withFixtureCatalog } from "./fixtures/launch-config.js";

it("keeps one projectless Space across restarts and routes both ways without granting Director tools", async () => {
  const root = mkdtempSync(join(tmpdir(), "space-"));
  const stateDir = join(root, "state");
  const socketPath = join(root, "daemon.sock");
  const config = withFixtureCatalog({ ...loadConfig(root), stateDir, socketPath, codeMode: "collapsed" });
  const start = async () => {
    const daemon = new HarnessDaemon(config, {
      customRunnerFactory: () => ({
        run: async (req) => {
          if (req.taskId !== "space") {
            if (req.initialPrompt.includes("Control-plane event (thread.request)"))
              return { text: "Waiting on the operator", stopReason: "completed" };
            await req.executeTool("session_send", {
              target: "local:space",
              message: "The Director has the request",
              expect_reply: false,
            });
            return { text: "Sent report", stopReason: "completed" };
          }
          if (req.initialPrompt.includes("Control-plane event (session.message_received)")) {
            if (req.initialPrompt.includes("Ship or hold?"))
              return { text: "Audit asks: ship or hold?", stopReason: "completed" };
            return { text: "Received Director report", stopReason: "completed" };
          }
          const shared = (await req.executeTool("project_list", {})) as { name: string }[];
          assert.deepEqual(
            shared.map((p) => p.name),
            ["catalog"],
          );
          await assert.rejects(req.executeTool("goal_create", {}), /not available in the Space/);
          await assert.rejects(req.executeTool("session_create", { title: "unbound" }), /project is required/);
          const created = (await req.executeTool("session_create", { project: "catalog", title: "Audit" })) as {
            address: string;
          };
          const work = (await req.executeTool("work_find", { query: "Audit" })) as { matches: { address: string }[] };
          assert.equal(work.matches[0]?.address, created.address);
          const send = (await req.executeTool("session_send", {
            target: created.address,
            message: "Check the catalog",
          })) as { status: string };
          assert.equal(send.status, "delivered");
          return { text: `Dispatched to ${created.address}`, stopReason: "completed" };
        },
      }),
    });
    await daemon.start();
    const client = new DaemonClient(socketPath);
    await client.connect();
    return { daemon, client };
  };
  let { daemon, client } = await start();
  try {
    const open = () =>
      client.request<{
        session: { id: string; projectId: string | null };
        project: unknown;
        history: { content: string }[];
      }>("chat.open", { chatSessionId: "space" });
    assert.equal((await open()).project, null);
    assert.deepEqual(await client.request("project.list"), []);
    await client.request("project.create", { name: "catalog", path: join(root, "catalog") });
    await assert.rejects(
      client.request("chat.set_project", { chatSessionId: "space", project: "catalog" }),
      /spans projects/,
    );
    await client.request("chat.send", { chatSessionId: "space", text: "Start the audit" });
    const deadline = Date.now() + 5000;
    while (!(await open()).history.some((t) => t.content === "Received Director report")) {
      assert.ok(Date.now() < deadline, "the Director's report must wake the Space");
      await Bun.sleep(20);
    }
    client.close();
    await daemon.stop();
    ({ daemon, client } = await start());
    const reopened = await open();
    assert.equal(reopened.session.projectId, null);
    assert.ok(reopened.history.some((t) => t.content === "Dispatched to local:chat-1"));
    const call = (name: string) => client.request("tool.call", { runId: "space", taskId: "space", name, args: {} });
    assert.deepEqual(await call("space_sessions"), { sessions: [{ address: "local:chat-1", title: "Audit" }] });
    await assert.rejects(call("code_exec"), /not available in the Space/);
    const owner = "chat-1";
    const run = daemon.db.createRun({
      repoRoot: join(root, "catalog"),
      goal: "Audit",
      baseBranch: "main",
      baseSha: "none",
      chatSessionId: owner,
    });
    const question = daemon.db.threads.createRequest({
      kind: "user_question",
      runId: run.id,
      taskId: "lead",
      chatSessionId: owner,
      title: "Delivery",
      body: "Ship or hold?",
    });
    daemon.db.emitEvent(run.id, null, "thread.request", { requestId: question.id, phase: "created" });
    const until = Date.now() + 5000;
    while (!(await open()).history.some((t) => t.content === "Audit asks: ship or hold?")) {
      assert.ok(Date.now() < until, "the tracked Director's question must reach the Space");
      await Bun.sleep(20);
    }
  } finally {
    client.close();
    await daemon.stop();
    rmSync(root, { recursive: true, force: true });
  }
}, 20_000);
