import { SPACE_ID, type WorkFindPage, type WorkFindParams, type WorkMatch } from "../protocol/daemon-rpc.js";
import type { ControlPlaneDb } from "./db.js";
import { directorTaskRunOwner } from "./ids.js";

const PAGE_SIZE = 20;

interface LiveWork {
  runs: ReadonlySet<string>;
  chatBusy(id: string): boolean;
  verifying(id: string): boolean;
}

/** Local read-only projection. Project roots label work, but are never evidence of a chat owning it. */
export function findLocalWork(db: ControlPlaneDb, nodeId: string, input: WorkFindParams, live: LiveWork): WorkFindPage {
  const offset = input.offset ?? 0;
  if (!Number.isSafeInteger(offset) || offset < 0) throw new Error("offset must be a nonnegative integer");
  const project = input.project ? db.projects.resolveProject(input.project) : null;
  if (input.project && !project) throw new Error(`Unknown project: ${input.project}`);
  const query = input.query?.trim().toLowerCase() ?? "";
  const sql = db.db;
  const projects = sql
    .query<{ id: string; name: string; root: string }, []>("SELECT id, name, root_path AS root FROM projects")
    .all();
  const byRoot = new Map(projects.map((p) => [p.root, p]));
  const byId = new Map(projects.map((p) => [p.id, p]));

  type Basic = { id: string; title: string; updatedAt: number };
  type Owned = Basic & { chat: string | null; root: string; status: string };
  // Match assignments that never turned into a goal. Never serialize transcript or message bodies.
  const chats = sql
    .query<Basic & { root: string; project: string | null; textMatch: number }, [string]>(
      `
    SELECT id, title, updated_at AS updatedAt, repo_root AS root, project_id AS project,
      CASE WHEN ?1 = '' THEN 0 ELSE
        EXISTS (SELECT 1 FROM chat_turns WHERE chat_session_id=c.id AND role IN ('user','assistant') AND instr(lower(content), ?1)) OR
        EXISTS (SELECT 1 FROM session_messages WHERE direction='inbound' AND to_session_id=c.id AND instr(lower(body), ?1))
      END AS textMatch FROM chat_sessions c`,
    )
    .all(query);
  const chatIds = new Set(chats.map((c) => c.id));
  const goals = sql
    .query<Owned & { run: string | null; phase: string | null; textMatch: number }, [string]>(
      `
    SELECT id, title, chat_session_id AS chat, repo_root AS root, status, updated_at AS updatedAt, linked_run_id AS run,
      CASE WHEN json_valid(live_progress_json) THEN json_extract(live_progress_json, '$.phase') END AS phase,
      instr(lower(description), ?) AS textMatch FROM goals ORDER BY updated_at, id`,
    )
    .all(query);
  const goalsById = new Map(goals.map((g) => [g.id, g]));
  // Last non-null owner wins for legacy goal links, matching getRunChatSessionId without its write-back.
  const linked = new Map(goals.filter((g) => g.run && g.chat).map((g) => [g.run!, g]));
  const runs = sql
    .query<Owned, []>(
      `
    SELECT id, goal AS title, chat_session_id AS chat, repo_root AS root, status, updated_at AS updatedAt FROM runs`,
    )
    .all();
  const runContexts = new Map(
    runs.map((r) => {
      const bucket = directorTaskRunOwner(r.id);
      const goal = (bucket ? goalsById.get(bucket) : undefined) ?? linked.get(r.id);
      const chat = r.chat ?? (bucket && chatIds.has(bucket) ? bucket : (goal?.chat ?? linked.get(r.id)?.chat ?? null));
      return [r.id, { chat, root: r.root, goal: !goal?.chat || goal.chat === chat ? (goal?.id ?? null) : null }];
    }),
  );

  const matches: WorkMatch[] = [];
  type Location = {
    chat: string | null;
    root?: string;
    project?: string | null;
    goal?: string | null;
    run?: string | null;
    task?: string | null;
  };
  function add(
    kind: WorkMatch["kind"],
    row: Basic,
    loc: Location,
    status: string,
    activity: WorkMatch["activity"],
    textMatch = 0,
    agent?: WorkMatch["agent"],
  ) {
    if (loc.chat === SPACE_ID || (input.target && input.target !== loc.chat)) return;
    const p = (loc.project && byId.get(loc.project)) || (loc.root && byRoot.get(loc.root)) || null;
    if (project && p?.id !== project.id) return;
    if (
      query &&
      !textMatch &&
      ![
        kind,
        row.id,
        row.title,
        loc.chat,
        loc.goal,
        loc.run,
        loc.task,
        status,
        activity,
        p?.name,
        p?.id,
        agent?.kind,
        agent?.profileId,
        agent?.model,
      ].some((v) => v?.toLowerCase().includes(query))
    )
      return;
    matches.push({
      kind,
      id: row.id,
      title: row.title.replace(/\s+/g, " ").trim().slice(0, 180),
      status,
      activity,
      chatSessionId: loc.chat,
      address: loc.chat ? `local:${loc.chat}` : null,
      projectId: p?.id ?? null,
      projectName: p?.name ?? null,
      goalId: loc.goal ?? null,
      runId: loc.run ?? null,
      taskId: loc.task ?? null,
      updatedAt: row.updatedAt,
      ...(agent ? { agent } : {}),
    });
  }

  const blockedChats = new Set<string>();
  const activeChats = new Set<string>();
  const blockedRuns = new Set<string>();
  const requests = sql
    .query<
      Basic & {
        kind: "user_request" | "user_question" | "escalation";
        chat: string | null;
        goal: string | null;
        run: string;
        task: string;
        textMatch: number;
      },
      [string]
    >(
      `
    SELECT id, kind, substr(coalesce(nullif(body,''),title),1,180) AS title, chat_session_id AS chat, goal_id AS goal, run_id AS run, task_id AS task, created_at AS updatedAt,
      instr(lower(title || ' ' || body), ?) AS textMatch FROM thread_requests WHERE status='open' AND kind IN ('user_question','user_request')
    UNION ALL SELECT id, 'escalation', title, NULL, NULL, run_id, from_task_id, created_at, 0 FROM escalations e
      WHERE status='open' AND blocking=1 AND to_task_id IS NULL AND EXISTS
        (SELECT 1 FROM goals g WHERE g.linked_run_id=e.run_id AND g.status NOT IN ('achieved','cancelled'))`,
    )
    .all(query);
  for (const q of requests) {
    const run = runContexts.get(q.run);
    const chat = q.chat ?? run?.chat ?? null;
    const waitsOnHuman = q.kind !== "user_request";
    if (waitsOnHuman) {
      blockedRuns.add(q.run);
      if (chat) blockedChats.add(chat);
    }
    add(
      q.kind,
      q,
      { ...run, chat, goal: q.goal ?? run?.goal, run: q.run, task: q.task },
      "open",
      waitsOnHuman ? "blocked" : "queued",
      q.textMatch,
    );
  }
  const tasks = sql
    .query<Basic & NonNullable<WorkMatch["agent"]> & { run: string; status: string; textMatch: number }, [string]>(
      `
    SELECT id, title, run_id AS run, status, tier, kind, profile_id AS profileId, model, updated_at AS updatedAt, instr(lower(objective), ?) AS textMatch
    FROM tasks WHERE profile_id != 'director'`,
    )
    .all(query);
  for (const t of tasks) {
    const run = runContexts.get(t.run);
    if (!run) continue;
    let activity: WorkMatch["activity"] = "idle";
    if (t.status === "blocked" || t.status === "returned_for_rescope") activity = "blocked";
    else if (t.status === "paused_quota") activity = "paused";
    else if (["failed", "cancelled", "completed"].includes(t.status)) activity = "settled";
    else if (["pending", "ready"].includes(t.status)) activity = "queued";
    else if (live.runs.has(t.run)) activity = "active";
    if (activity === "blocked") blockedRuns.add(t.run);
    add("task", t, { ...run, run: t.run, task: t.id }, t.status, activity, t.textMatch, {
      tier: t.tier,
      kind: t.kind,
      profileId: t.profileId,
      model: t.model,
    });
  }
  for (const r of runs) {
    const loc = runContexts.get(r.id)!;
    let activity: WorkMatch["activity"] = "idle";
    if (live.runs.has(r.id)) activity = "active";
    else if (["completed", "stopped"].includes(r.status)) activity = "settled";
    else if (blockedRuns.has(r.id)) activity = "blocked";
    else if (r.status === "failed") activity = "settled";
    else if (r.status === "paused_quota") activity = "paused";
    if (loc.chat && activity === "active") activeChats.add(loc.chat);
    if (loc.chat && activity === "blocked") blockedChats.add(loc.chat);
    add("run", r, { ...loc, run: r.id }, r.status, activity);
  }
  for (const g of goals) {
    let activity: WorkMatch["activity"] = "idle";
    if (["achieved", "cancelled"].includes(g.status)) activity = "settled";
    else if (g.status === "awaiting_human" || g.phase === "blocked") activity = "blocked";
    else if (g.status === "paused") activity = "paused";
    else if ((g.run && live.runs.has(g.run)) || live.verifying(g.id)) activity = "active";
    else if (g.run && blockedRuns.has(g.run)) activity = "blocked";
    if (g.chat && activity === "blocked") blockedChats.add(g.chat);
    if (g.chat && activity === "active") activeChats.add(g.chat);
    add("goal", g, { chat: g.chat, root: g.root, goal: g.id, run: g.run }, g.status, activity, g.textMatch);
  }
  for (const c of chats) {
    const busy = live.chatBusy(c.id);
    const activity = blockedChats.has(c.id) ? "blocked" : busy || activeChats.has(c.id) ? "active" : "idle";
    add("chat", c, { chat: c.id, root: c.root, project: c.project }, busy ? "busy" : activity, activity, c.textMatch);
  }
  matches.sort((a, b) => b.updatedAt - a.updatedAt || a.kind.localeCompare(b.kind) || a.id.localeCompare(b.id));
  return {
    coverage: { host: "local", nodeId, status: "searched" },
    matches: matches.slice(offset, offset + PAGE_SIZE),
    nextOffset: matches.length > offset + PAGE_SIZE ? offset + PAGE_SIZE : null,
  };
}
