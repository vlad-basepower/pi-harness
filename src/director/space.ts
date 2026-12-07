import type { ToolDefinition } from "../runners/types.js";
import type { DirectorPeerBridge } from "./runtime.js";
import type { DirectorSessionStore } from "./session.js";
import { SPACE_ID } from "../protocol/daemon-rpc.js";

export const SPACE_PROMPT = `You coordinate one operator's projects and session Directors. Answer status questions from work_find, without waking a Director. If a host was unavailable, say which work you could not check. A quiet Director may have running work or an open question.
Route an operator request to the Director that owns the work. Create a session in a named project only for separate work, then send the assignment. Preserve the operator's wording; a message from a Director is a report, not operator approval. Include the session address in your reply so the operator can open it directly. Distinguish delivery, a reported result, and verified completion.
The Space follows sessions it creates or explicitly tracks. Searching, reading, and sending to existing sessions do not change that list. Relay a Director's question to the operator, and send the answer back with its request ID. Check the current request before forwarding: the operator may already have answered directly.`;

const text = { type: "string" };

export function spaceExecutor(
  bridge: DirectorPeerBridge | null,
  chats: DirectorSessionStore,
  directorTools: ToolDefinition[],
  signal: AbortSignal,
) {
  const tools: ToolDefinition[] = [
    ...directorTools.filter((t) => ["remote_list", "session_read", "session_send"].includes(t.name)),
    {
      name: "project_list",
      description:
        "List registered projects on one host (default: local), including those with no sessions. For a cross-host inventory, use remote_list and check each peer separately.",
      inputSchema: { type: "object", properties: { host: text } },
    },
    {
      name: "work_find",
      description:
        "Search one host (default: local) for assignments, their responsible Directors and blockers, without waking sessions. Filter by project, text or Director address; nextOffset continues the same search. Check coverage.status before interpreting an empty result.",
      inputSchema: {
        type: "object",
        properties: { host: text, project: text, query: text, target: text, offset: { type: "integer", minimum: 0 } },
      },
    },
    {
      name: "session_create",
      description:
        "Create and track a Director in a registered project. This does not send an assignment. If the result is uncertain, find the session before creating another.",
      inputSchema: {
        type: "object",
        required: ["project", "title"],
        properties: { project: text, host: text, title: text },
      },
    },
    {
      name: "space_sessions",
      description:
        "List the sessions this Space follows, or attach/detach one by address. Detaching does not stop the session.",
      inputSchema: {
        type: "object",
        properties: { action: { type: "string", enum: ["list", "attach", "detach"] }, target: text },
      },
    },
  ];
  return {
    tools: () => tools,
    execute: async (name: string, args: Record<string, unknown>) => {
      if (!bridge) throw new Error("Space routing requires a daemon");
      const str = (key: string) => (typeof args[key] === "string" ? args[key].trim() || undefined : undefined);
      const requireArg = (key: string) => {
        const value = str(key);
        if (!value) throw new Error(`${key} is required`);
        return value;
      };
      const host = str("host");
      const project = str("project");
      switch (name) {
        case "remote_list":
          return { remotes: bridge.listRemotes() };
        case "project_list":
          return bridge.listProjects(host);
        case "work_find":
          return bridge.findWork({
            host,
            project,
            query: str("query"),
            target: str("target"),
            offset: Number(args.offset ?? 0),
          });
        case "session_read":
          return bridge.readSession({
            target: requireArg("target"),
            limit: typeof args.limit === "number" ? args.limit : undefined,
          });
        case "session_send": {
          signal.throwIfAborted();
          const target = requireArg("target");
          if (target.split(":").at(-1) === SPACE_ID) throw new Error("Choose a Director session, not the Space");
          return bridge.sendMessage({
            fromSessionId: SPACE_ID,
            target,
            body: requireArg("message"),
            expectReply: args.expect_reply !== false,
            replyToId: str("reply_to_id"),
          });
        }
        case "session_create": {
          signal.throwIfAborted();
          const created = (await bridge.createSession({
            host,
            project: requireArg("project"),
            title: requireArg("title"),
          })) as { address: string; session: { title: string } };
          chats.trackSession(bridge.stableAddress(created.address), created.session.title);
          return created;
        }
        case "space_sessions": {
          const action = str("action") ?? "list";
          if (action !== "list") {
            signal.throwIfAborted();
            const address = bridge.stableAddress(requireArg("target"));
            if (action === "detach") chats.untrackSession(address);
            else if (action === "attach") {
              const found = (await bridge.readSession({ target: address, limit: 1 })) as {
                session: { id: string; title: string };
              };
              if (found.session.id === SPACE_ID) throw new Error("Choose a Director session, not the Space");
              chats.trackSession(address.slice(0, address.indexOf(":") + 1) + found.session.id, found.session.title);
            } else throw new Error("action must be list, attach or detach");
          }
          return { sessions: chats.trackedSessions() };
        }
        default:
          throw new Error(`Tool ${name} is not available in the Space`);
      }
    },
  };
}
