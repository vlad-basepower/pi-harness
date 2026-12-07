import { randomUUID } from "node:crypto";
import { matchesKey, type Terminal } from "@earendil-works/pi-tui";
import type { ProjectRecord } from "../control-plane/projects.js";
import type { EventRecord, ReplayPage, RunRecord } from "../control-plane/db.js";
import { friendlyIdCandidates } from "../control-plane/ids.js";
import { currentRelease } from "../daemon/release.js";
import type { DaemonClient } from "../daemon/remote.js";
import type { ChatSessionRecord, ChatTurnRecord } from "../director/session.js";
import { qualifyRemoteCliHints } from "../protocol/chat-events.js";
import { SPACE_ID, type DaemonEventFrame, type SessionControlState } from "../protocol/daemon-rpc.js";
import { classifyChatLine, type ClassifiedChatLine } from "./chat-lines.js";
import { ChatQueueModel, type ChatQueueReason, formatQueueItemState } from "./chat-queue.js";
import {
  matchLiveBoundaryRows,
  reconcileAssistantHistory,
  type FrozenSegment,
  type LiveRenderedTool,
  type LiveRenderedUser,
} from "./chat-reconcile.js";
import { createCommandAutocomplete, parseSlashCommand, renderHelp, type TuiMode } from "./commands.js";
import {
  createTheme,
  type TuiEntityRef as EntityRef,
  fillLineBg,
  firstLine,
  fit,
  FixedDock,
  formatDuration,
  formatToolLabel,
  type Hint,
  ImmutableTranscript,
  Navigator,
  parseDurationMs,
  type PinnedAttentionItem,
  RecentRefsRing,
  sanitizeLine,
  TerminalSession,
} from "./core/index.js";
import { type InspectorDeps, openEntityInspector } from "./inspectors.js";
import { foldAgentEvent } from "./live-transcript.js";
import {
  EffortPickerScreen,
  KbBrowserScreen,
  ModelPickerScreen,
  QuotaCostScreen,
  SessionSwitcherScreen,
  SettingsScreen,
} from "./pickers.js";
import { ProjectsScreen } from "./projects.js";
import { type AutoReconnectHandle, installAutoReconnect, type ReconnectPing } from "./reconnect.js";
import { RemotesScreen } from "./remotes.js";
import { consumeReplay } from "./replay.js";
import { type AttachableSession, WorkStore } from "./store.js";
import { extractDisplay, parseToolDisplay } from "./tool-output/index.js";
import { WorkTreeScreen } from "./work-tree.js";

export type TuiExitAction =
  | { kind: "exit" }
  | {
      kind: "switch";
      targetKind: "chat" | "run";
      targetId: string;
      targetHost?: string;
      targetNodeId?: string | null;
      taskId?: string | null;
      title?: string;
      projectId?: string;
      repoRoot?: string;
    };

export interface DirectorChatTuiOptions {
  client: DaemonClient;
  remoteHost?: string | null;
  /** Reconnectable `--remote` selector for CLI hints (saved alias or full ssh:// URL); defaults to `remoteHost`. */
  remoteSelector?: string | null;
  localRemotes?: ReadonlyArray<{ name: string; sshTarget: string }>;
  initialNotice?: { tone: "info" | "warn" | "danger" | "ok"; text: string } | null;
  repoRoot?: string;
  projectId?: string;
  chatSessionId?: string;
  preferLastGlobal?: boolean;
  preferLastProject?: boolean;
  terminal?: Terminal;
}

export interface NativeScrollbackTuiOptions {
  client: DaemonClient;
  remoteHost?: string | null;
  /** Reconnectable `--remote` selector for CLI hints (saved alias or full ssh:// URL); defaults to `remoteHost`. */
  remoteSelector?: string | null;
  localRemotes?: ReadonlyArray<{ name: string; sshTarget: string }>;
  initialNotice?: { tone: "info" | "warn" | "danger" | "ok"; text: string } | null;
  runId: string;
  initialTaskId?: string | null;
  terminal?: Terminal;
}

interface ChatOpenResult {
  session: ChatSessionRecord;
  project?: ProjectRecord | null;
  history: ChatTurnRecord[];
  historyNext?: number | null;
  historyThrough?: number;
  activeTurnId: string | null;
  activeText: string;
  activePartial: string;
  tookOver: boolean;
  control?: SessionControlState;
  busy: boolean;
}

interface AttachRunResult extends ReplayPage {
  attachmentId: string;
  attached: boolean;
  tookOver: boolean;
  control?: SessionControlState;
  run: RunRecord | null;
  taskId?: string | null;
  tasks?: Array<{ id: string }>;
}

interface DaemonStatusResult {
  pid: number;
  uptimeMs: number;
  profiles?: Array<{ id: string; kind: string; billing: string; enabled: boolean }>;
}

interface SharedShellContext {
  mode: TuiMode;
  client: DaemonClient;
  remoteHost?: string | null;
  /** Reconnectable `--remote` selector for CLI hints (saved alias or full ssh:// URL); defaults to `remoteHost`. */
  remoteSelector?: string | null;
  localRemotes?: ReadonlyArray<{ name: string; sshTarget: string }>;
  repoRoot: string;
  projectId?: string | null;
  getProject?: () => { id: string | null; name: string | null; repoRoot: string };
  onSwitchCurrentSessionProject?: (project: ProjectRecord) => Promise<void>;
  sessionId: string;
  chatSessionId?: string;
  runId?: string;
  initialControl?: SessionControlState;
  onControlChanged?: (hasControl: boolean) => void;
  terminal?: Terminal;
  getRightStatus: () => string;
  getIdleBanner: () => string;
  onUserSubmit: (text: string) => Promise<void>;
  onSteerQueued?: (itemId: string) => Promise<void>;
  onCancelActiveTurn: () => Promise<boolean>;
  onBeforeStop?: () => void;
  onModelUpdated?: (sel: { profileId: string; model: string | null; effort: string | null }) => Promise<void>;
  onEffortUpdated?: (effort: string) => Promise<void>;
  getCurrentModel?: () => { profileId?: string; model?: string | null; effort?: string | null };
  onClear?: () => void;
}

/**
 * Unified interactive TUI shell shared by both Director Chat mode and Attached Run mode.
 *
 * Guarantees:
 *  - Strictly append-only immutable transcript above the live tail (never triggers pi-tui scrollback wipes).
 *  - Constant-height dock (separator + work row + status bar + UndoableEditor + 1-line hint strip).
 *  - Zero main-screen mouse tracking (native terminal scrollback & mouse-drag copy always work).
 *  - Every surfaced entity is directly reachable via `Ctrl+G`, `Ctrl+,`, or `Ctrl+X`.
 */
function createSharedShell(spec: SharedShellContext) {
  const theme = createTheme();
  const recentRefs = new RecentRefsRing(80);
  const store = new WorkStore(spec.client, spec.sessionId === SPACE_ID ? {} : {
    chatSessionId: spec.chatSessionId,
    repoRoot: spec.repoRoot,
    runId: spec.runId,
  });

  let exitAction: TuiExitAction = { kind: "exit" };
  let busy = false;
  let phaseText = "Ready";
  let offlineText: string | null = null;
  let transientHint: string | null = null;
  const controlSessionId = spec.initialControl?.sessionId ?? spec.sessionId;
  let hasControl = spec.initialControl?.hasControl ?? true;
  let controllerClientId = spec.initialControl?.controllerClientId ?? null;
  let clientId = spec.initialControl?.clientId ?? null;
  let lastControlSeq = spec.initialControl?.controlSeq ?? 0;
  const READ_ONLY_RECEIPT = "Read-only: take control first (Ctrl+Y or /take).";
  const queue = new ChatQueueModel();
  // Internal (harness bookkeeping) chat lines stay hidden until `/internal` shows them.
  let showInternal = false;
  const MAX_HIDDEN_INTERNAL_LINES = 200;
  const hiddenInternalLines: Array<{ line: ClassifiedChatLine; timestampMs?: number | null }> = [];
  const MAX_PINNED_ALERTS = 20;
  const pinnedAlerts: PinnedAttentionItem[] = [];

  let dock!: FixedDock;
  let navigator!: Navigator;

  const session = new TerminalSession({
    terminal: spec.terminal,
    getComposerText: () => dock?.editor.getText() ?? "",
    clearComposerText: () => {
      dock?.editor.setText("");
      dock?.editor.clearUndoHistory();
      session.tui.requestRender();
    },
    isOverlayOpen: () => navigator?.isOpen ?? false,
    isBusy: () => busy && hasControl,
    onInterrupt: () => {
      if (navigator.isOpen) {
        navigator.pop();
        return "consumed";
      }
      if (busy && hasControl) {
        void spec.onCancelActiveTurn();
        return "consumed";
      }
      return "exit";
    },
    onCancelActiveTurn: () => {
      void spec.onCancelActiveTurn();
    },
    onTransientHint: (msg) => {
      transientHint = msg;
      if (dock) {
        dock.update({ transientHint });
        session.tui.requestRender();
      }
    },
    onBeforeExit: async () => {
      if (exitAction.kind === "exit") {
        await spec.client.request("session.leave").catch(() => {});
      }
    },
  });

  const transcript = new ImmutableTranscript(theme);
  const appendLiveReceipt = (opts: Parameters<ImmutableTranscript["appendReceipt"]>[0]) => {
    transcript.appendReceipt(spec.mode === "chat" ? { timestampMs: Date.now(), ...opts } : opts);
  };
  const resolveLineGlyph = (glyph?: ClassifiedChatLine["glyph"]): string | undefined =>
    glyph ? theme.glyphs[glyph] : undefined;
  const appendClassifiedLine = (
    line: ClassifiedChatLine,
    optsLine?: { timestampMs?: number | null; fromReplay?: boolean },
  ): boolean => {
    if (line.audience === "human") {
      if (line.ref) recentRefs.push(line.ref);
      const glyph = resolveLineGlyph(line.glyph);
      transcript.appendReceipt({
        glyph,
        tone: line.tone,
        tag: line.tag,
        text: line.text,
        ref: line.ref,
        timestampMs: optsLine?.timestampMs,
      });
      if (!optsLine?.fromReplay && transcript.liveTail.isActive) {
        if (pinnedAlerts.length >= MAX_PINNED_ALERTS) pinnedAlerts.shift();
        pinnedAlerts.push({
          glyph,
          tone: line.tone,
          tag: line.tag,
          text: line.text,
        });
        if (dock) syncDock();
      }
      return true;
    }
    if (showInternal) {
      if (line.ref) recentRefs.push(line.ref);
      transcript.appendReceipt({
        glyph: resolveLineGlyph(line.glyph),
        tone: "dim",
        tag: line.tag,
        text: line.text,
        ref: line.ref,
        timestampMs: optsLine?.timestampMs,
      });
      return true;
    }
    if (hiddenInternalLines.length >= MAX_HIDDEN_INTERNAL_LINES) {
      hiddenInternalLines.shift();
    }
    hiddenInternalLines.push({ line, timestampMs: optsLine?.timestampMs });
    return false;
  };
  const flushHiddenInternalLines = (): number => {
    if (!showInternal || hiddenInternalLines.length === 0) return 0;
    const buffered = hiddenInternalLines.splice(0);
    for (const entry of buffered) {
      if (entry.line.ref) recentRefs.push(entry.line.ref);
      transcript.appendReceipt({
        glyph: resolveLineGlyph(entry.line.glyph),
        tone: "dim",
        tag: entry.line.tag,
        text: entry.line.text,
        ref: entry.line.ref,
        timestampMs: entry.timestampMs,
      });
    }
    return buffered.length;
  };
  navigator = new Navigator(session.tui, session.terminal, theme, {
    onChange: () => {
      if (!navigator.isOpen) {
        session.tui.setFocus(dock.editor);
        flushHiddenInternalLines();
        if (dock) syncDock();
      }
    },
  });

  const switchTo = (
    targetKind: "chat" | "run",
    targetId: string,
    extra?: { targetHost?: string; targetNodeId?: string | null; taskId?: string | null; title?: string; projectId?: string; repoRoot?: string },
  ) => {
    exitAction = {
      kind: "switch",
      targetKind,
      targetId,
      ...(extra?.targetHost ? { targetHost: extra.targetHost } : {}),
      ...(extra?.targetNodeId ? { targetNodeId: extra.targetNodeId } : {}),
      ...(extra?.taskId !== undefined ? { taskId: extra.taskId } : {}),
      ...(extra?.title ? { title: extra.title } : {}),
      ...(extra?.projectId ? { projectId: extra.projectId } : {}),
      ...(extra?.repoRoot ? { repoRoot: extra.repoRoot } : {}),
    };
    void session.stop();
  };

  const currentRepoRoot = () => spec.getProject?.().repoRoot ?? spec.repoRoot;

  const inspectorDeps: InspectorDeps = {
    client: spec.client,
    store,
    repoRoot: spec.repoRoot,
    onAttachRun: (runId, taskId) => switchTo("run", runId, { taskId }),
  };

  const openRemotes = () => {
    navigator.push(
      new RemotesScreen(spec.client, {
        currentHost: spec.remoteHost ?? null,
        localRemotes: spec.localRemotes,
        onSwitchHost: (host) => {
          switchTo("chat", "__host__", { targetHost: host });
        },
      }),
    );
  };

  const openProjects = () => {
    const cur = spec.getProject?.() ?? { id: spec.projectId ?? null, name: null, repoRoot: spec.repoRoot };
    navigator.push(
      new ProjectsScreen(spec.client, {
        currentHost: spec.remoteHost ?? null,
        currentProjectId: cur.id,
        currentRepoRoot: cur.repoRoot,
        canSwitchCurrentSession: Boolean(spec.onSwitchCurrentSessionProject) && hasControl,
        onOpenProject: (project) => {
          const targetHost = project.host && project.host !== "local" ? project.host : undefined;
          switchTo("chat", "__project__", {
            projectId: project.id,
            repoRoot: project.rootPath,
            ...(targetHost ? { targetHost } : {}),
            ...(project.nodeId ? { targetNodeId: project.nodeId } : {}),
          });
        },
        onSwitchCurrentSession: spec.onSwitchCurrentSessionProject
          ? async (project) => {
              await spec.onSwitchCurrentSessionProject!(project);
              inspectorDeps.repoRoot = project.rootPath;
              store.setScope({ chatSessionId: spec.chatSessionId, repoRoot: project.rootPath, runId: spec.runId });
              void store.refresh();
              syncDock();
            }
          : undefined,
        onOpenRemotes: () => openRemotes(),
      }),
    );
  };

  const openWork = () => {
    inspectorDeps.repoRoot = currentRepoRoot();
    navigator.push(new WorkTreeScreen(inspectorDeps));
  };

  const openEntity = (ref: EntityRef) => {
    openEntityInspector(ref, inspectorDeps, {
      navigator,
      theme,
      requestRender: () => session.tui.requestRender(),
      writeTerminal: (seq) => {
        try {
          session.terminal.write(seq);
        } catch {
          // ignore
        }
      },
    });
  };

  const openModels = () => {
    if (!spec.onModelUpdated) return;
    if (!hasControl) {
      transcript.appendReceipt({ tone: "warn", tag: "control", text: READ_ONLY_RECEIPT });
      session.tui.requestRender();
      return;
    }
    const cur = spec.getCurrentModel?.() ?? {};
    navigator.push(
      new ModelPickerScreen(spec.client, {
        chatSessionId: spec.chatSessionId,
        cwd: spec.repoRoot,
        currentProfileId: cur.profileId,
        currentModel: cur.model,
        currentEffort: cur.effort,
        onSelected: (sel) => {
          void spec.onModelUpdated?.(sel).catch((err) => {
            appendLiveReceipt({
              tone: "danger",
              tag: "model",
              text: err instanceof Error ? err.message : String(err),
            });
            session.tui.requestRender();
          });
        },
      }),
    );
  };

  const openEffort = () => {
    if (!spec.onEffortUpdated) return;
    if (!hasControl) {
      transcript.appendReceipt({ tone: "warn", tag: "control", text: READ_ONLY_RECEIPT });
      session.tui.requestRender();
      return;
    }
    const cur = spec.getCurrentModel?.() ?? {};
    const label = `${cur.profileId ?? "auto"} · ${cur.model ?? "CLI default"}`;
    navigator.push(
      new EffortPickerScreen({
        currentEffort: cur.effort,
        modelLabel: label,
        onSelected: (effort) => {
          void spec.onEffortUpdated?.(effort).catch((err) => {
            appendLiveReceipt({
              tone: "danger",
              tag: "effort",
              text: err instanceof Error ? err.message : String(err),
            });
            session.tui.requestRender();
          });
        },
      }),
    );
  };

  const openQuota = () => {
    navigator.push(
      new QuotaCostScreen(spec.client, {
        chatSessionId: spec.chatSessionId,
        runId: spec.runId,
        repoRoot: spec.repoRoot,
      }),
    );
  };

  const openKb = (initialQuery?: string) => {
    navigator.push(new KbBrowserScreen(spec.client, spec.repoRoot, initialQuery));
  };

  const openSessions = () => {
    navigator.push(
      new SessionSwitcherScreen(
        spec.client,
        spec.sessionId,
        (picked) =>
          switchTo(picked.kind, picked.id, {
            ...(picked.host && picked.host !== "local" ? { targetHost: picked.host } : {}),
            ...(picked.nodeId ? { targetNodeId: picked.nodeId } : {}),
            ...(picked.projectId ? { projectId: picked.projectId } : {}),
            ...(picked.repoRoot ? { repoRoot: picked.repoRoot } : {}),
          }),
        () => switchTo("chat", "__new__"),
      ),
    );
  };

  const openSettings = () => {
    navigator.push(new SettingsScreen(spec.client, { repoRoot: spec.repoRoot }));
  };

  const stopAllAgents = async (reason?: string) => {
    try {
      spec.onBeforeStop?.();
      await spec.onCancelActiveTurn();
      const res = await spec.client.request<{
        stoppedRunIds?: string[];
        cancelledChats?: number;
        cancelledReviews?: number;
        cancelledTimers?: number;
      }>("runs.stop_all", {
        reason: reason || "Stopped by user (/stop)",
      });
      const runsStopped = res.stoppedRunIds?.length ?? 0;
      const chatsCancelled = res.cancelledChats ?? 0;
      const reviewsCancelled = res.cancelledReviews ?? 0;
      const timersCancelled = res.cancelledTimers ?? 0;
      const summaryParts: string[] = [];
      if (runsStopped > 0) {
        const ids = res.stoppedRunIds!.slice(0, 3).join(", ");
        summaryParts.push(runsStopped > 3 ? `${ids} and ${runsStopped - 3} more run(s)` : ids);
      }
      if (chatsCancelled > 0) summaryParts.push(`${chatsCancelled} chat turn(s)`);
      if (reviewsCancelled > 0) summaryParts.push(`${reviewsCancelled} review(s)`);
      if (timersCancelled > 0) summaryParts.push(`${timersCancelled} pending resume timer(s)`);
      appendLiveReceipt({
        glyph: theme.glyphs.cross,
        tone: "warn",
        tag: "stop",
        text:
          summaryParts.length > 0
            ? `Stopped ${summaryParts.join(", ")}. Nothing restarts by itself; resume with \`pi-harness resume <run-id>${remoteFlag(spec.remoteSelector ?? spec.remoteHost)}\` or ask the Director to continue.`
            : "No active runs, chats, or reviews were running.",
      });
      await store.refresh();
    } catch (err) {
      appendLiveReceipt({
        glyph: theme.glyphs.cross,
        tone: "danger",
        tag: "stop",
        text: `Failed to stop agents: ${err instanceof Error ? err.message : String(err)}`,
      });
    }
    session.tui.requestRender();
  };

  const dockHints: Hint[] = [
    { key: "Ctrl+P", label: "Projects" },
    { key: "Ctrl+G", label: "Work" },
    { key: "Ctrl+,", label: "Settings" },
    { key: "Ctrl+X", label: "Inspect" },
    { key: "/stop", label: "Stop all" },
    { key: "/help", label: "Help" },
  ];

  const readOnlyHints: Hint[] = [
    { key: "Ctrl+Y", label: "Take control" },
    { key: "Ctrl+P", label: "Projects" },
    { key: "Ctrl+G", label: "Work" },
    { key: "/sessions", label: "Switch" },
    { key: "/quit", label: "Detach" },
  ];

  const effectivePhaseText = () =>
    offlineText
      ? offlineText
      : hasControl
        ? phaseText
        : `READ-ONLY: ${controllerClientId ? "another terminal has control" : "no terminal has control"} · Ctrl+Y take control`;

  const applyControl = (nextControllerId: string | null, nextControlSeq?: number) => {
    if (typeof nextControlSeq === "number" && Number.isFinite(nextControlSeq)) {
      if (nextControlSeq < lastControlSeq) return;
      if (nextControlSeq === lastControlSeq && lastControlSeq > 0) return;
      lastControlSeq = nextControlSeq;
    }
    const next = clientId !== null && nextControllerId === clientId;
    const changed = next !== hasControl || (!next && nextControllerId !== controllerClientId);
    hasControl = next;
    controllerClientId = nextControllerId;
    if (changed) {
      if (hasControl) {
        transcript.appendReceipt({
          glyph: theme.glyphs.check,
          tone: "ok",
          tag: "control",
          text: "You have control of this session.",
        });
      } else if (controllerClientId) {
        transcript.appendReceipt({
          tone: "warn",
          tag: "control",
          text: "Control moved to another terminal. This terminal is read-only. Ctrl+Y or /take takes control back. Ctrl+P or /sessions switches to another project or session.",
        });
      } else {
        transcript.appendReceipt({
          tone: "warn",
          tag: "control",
          text: "The controlling terminal disconnected. No terminal has control. Ctrl+Y or /take takes control.",
        });
      }
    }
    syncDock();
    spec.onControlChanged?.(hasControl);
  };

  const resetControl = (state?: SessionControlState) => {
    if (!state) return;
    clientId = state.clientId;
    controllerClientId = state.controllerClientId;
    hasControl = state.hasControl;
    lastControlSeq = state.controlSeq ?? 0;
    syncDock();
    spec.onControlChanged?.(hasControl);
  };

  const setOffline = (text: string | null) => {
    offlineText = text;
    syncDock();
  };

  const takeControl = async () => {
    try {
      const res = await spec.client.request<SessionControlState>("session.take_control", { sessionId: controlSessionId });
      if (!clientId && res.clientId) clientId = res.clientId;
      applyControl(res.controllerClientId, res.controlSeq);
    } catch (err) {
      transcript.appendReceipt({
        tone: "danger",
        tag: "control",
        text: err instanceof Error ? err.message : String(err),
      });
      session.tui.requestRender();
    }
  };

  const handleSlash = async (raw: string): Promise<boolean> => {
    const parsed = parseSlashCommand(raw);
    if (!parsed) return false;
    if (!hasControl && ["model", "effort", "resume", "steer", "send"].includes(parsed.name)) {
      transcript.appendReceipt({ tone: "warn", tag: "control", text: READ_ONLY_RECEIPT });
      session.tui.requestRender();
      return true;
    }
    switch (parsed.name) {
      case "take": {
        if (hasControl) {
          transcript.appendReceipt({ tone: "info", tag: "control", text: "This terminal already has control." });
          session.tui.requestRender();
          return true;
        }
        await takeControl();
        return true;
      }
      case "projects": {
        const arg = parsed.args.trim();
        if (!arg) {
          openProjects();
          return true;
        }
        const addMatch = arg.match(/^add\s+(\S+)(?:\s+(.+))?$/i);
        if (addMatch) {
          const created = await spec.client.request<ProjectRecord>("project.create", {
            path: addMatch[1]!,
            name: addMatch[2]?.trim() || undefined,
            createDir: true,
          });
          appendLiveReceipt({
            glyph: theme.glyphs.check,
            tone: "ok",
            tag: "project",
            text: `Registered project ${created.name} (${created.rootPath}). Use /project ${created.name} to open it.`,
          });
          session.tui.requestRender();
          return true;
        }
        const swMatch = arg.match(/^switch\s+(.+)$/i);
        if (swMatch && spec.onSwitchCurrentSessionProject) {
          const target = await spec.client.request<ProjectRecord>("project.get", { projectId: swMatch[1]!.trim() });
          await spec.onSwitchCurrentSessionProject(target);
          inspectorDeps.repoRoot = target.rootPath;
          store.setScope({ chatSessionId: spec.chatSessionId, repoRoot: target.rootPath, runId: spec.runId });
          void store.refresh();
          syncDock();
          return true;
        }
        // `<host>:<project>` opens a project on a configured remote or connected peer host.
        const hostMatch = arg.match(/^([^:\s/]+):(.+)$/);
        if (hostMatch) {
          const wanted = hostMatch[1]!.toLowerCase();
          let host = spec.localRemotes?.find((r) => r.name.toLowerCase() === wanted)?.name;
          if (!host) {
            const peers = await spec.client.request<Array<{ name: string }>>("remote.list").catch(() => []);
            host = peers.find((r) => r.name.toLowerCase() === wanted)?.name;
          }
          if (host) {
            const remote = await spec.client.request<ProjectRecord & { nodeId?: string | null }>("project.get", {
              projectId: hostMatch[2]!.trim(),
              host,
            });
            switchTo("chat", "__project__", {
              projectId: remote.id,
              repoRoot: remote.rootPath,
              targetHost: host,
              ...(remote.nodeId ? { targetNodeId: remote.nodeId } : {}),
            });
            return true;
          }
        }
        const target = await spec.client.request<ProjectRecord>("project.get", { projectId: arg });
        switchTo("chat", "__project__", { projectId: target.id, repoRoot: target.rootPath });
        return true;
      }
      case "remotes": {
        const sub = parsed.args.trim();
        if (!sub) {
          openRemotes();
          return true;
        }
        const parts = sub.split(/\s+/);
        const verb = parts[0]!.toLowerCase();
        if (spec.remoteHost && ["add", "connect", "disconnect", "rm", "remove"].includes(verb)) {
          appendLiveReceipt({
            tone: "warn",
            tag: "remote",
            text: `Switch to local (/remotes use local) before running /remotes ${verb}`,
          });
          session.tui.requestRender();
          return true;
        }
        if (verb === "add" && parts.length >= 3) {
          const [, name, sshTarget, ...bridgeRest] = parts;
          const added = await spec.client.request<{ name: string; status: string; lastError?: string | null }>("remote.add", {
            name,
            sshTarget,
            ...(bridgeRest.length > 0 ? { bridgeCommand: bridgeRest.join(" ") } : {}),
            autoConnect: true,
          });
          appendLiveReceipt({
            tone: added.status === "connected" ? "ok" : "warn",
            tag: "remote",
            text:
              added.status === "connected"
                ? `Connected remote "${added.name}"`
                : `Saved remote "${added.name}" (${added.lastError ?? added.status})`,
          });
          session.tui.requestRender();
          return true;
        }
        if ((verb === "connect" || verb === "disconnect") && parts[1]) {
          const st = await spec.client.request<{ name: string; status: string }>(`remote.${verb}`, { name: parts[1] });
          appendLiveReceipt({ tone: st.status === "connected" ? "ok" : "info", tag: "remote", text: `${st.name}: ${st.status}` });
          session.tui.requestRender();
          return true;
        }
        if ((verb === "rm" || verb === "remove") && parts[1]) {
          await spec.client.request("remote.remove", { name: parts[1] });
          appendLiveReceipt({ tone: "warn", tag: "remote", text: `Removed remote "${parts[1]}"` });
          session.tui.requestRender();
          return true;
        }
        if (verb === "use" || verb === "switch") {
          const host = parts[1];
          if (host) {
            switchTo("chat", "__host__", { targetHost: host });
            return true;
          }
        }
        openRemotes();
        return true;
      }
      case "send": {
        const m = parsed.args.match(/^(\S+)\s+([\s\S]+)$/);
        if (!m) {
          appendLiveReceipt({ tone: "warn", tag: "send", text: "Usage: /send <host:chat-id|chat-id> <message>" });
        } else {
          const res = await spec.client.request<{ target: string; status: string; woke?: boolean; note?: string }>(
            "session.send_message",
            {
              fromSessionId: spec.chatSessionId ?? spec.sessionId,
              target: m[1],
              body: m[2],
              expectReply: true,
            },
          );
          appendLiveReceipt({
            tone: res.status === "delivered" ? "ok" : "warn",
            tag: "peer",
            text:
              res.status === "delivered"
                ? `Sent to ${res.target}${res.woke ? " (woke recipient)" : ""}`
                : res.note ?? `Queued for ${res.target}`,
          });
        }
        session.tui.requestRender();
        return true;
      }
      case "work":
        openWork();
        return true;
      case "stop":
        await stopAllAgents(parsed.args || undefined);
        return true;
      case "model":
        openModels();
        return true;
      case "effort":
        if (parsed.args && spec.onEffortUpdated) {
          try {
            await spec.onEffortUpdated(parsed.args);
          } catch (err) {
            appendLiveReceipt({
              tone: "danger",
              tag: "effort",
              text: err instanceof Error ? err.message : String(err),
            });
            session.tui.requestRender();
          }
          return true;
        }
        openEffort();
        return true;
      case "quota":
      case "cost":
        openQuota();
        return true;
      case "kb":
        openKb(parsed.args || undefined);
        return true;
      case "sessions": {
        if (parsed.args) {
          const [first, remoteId] = parsed.args.trim().split(":");
          const targetId = remoteId || first!;
          if (remoteId && first !== "local") {
            switchTo(targetId.startsWith("run-") ? "run" : "chat", targetId, { targetHost: first });
            return true;
          }
          if (targetId === spec.sessionId) {
            appendLiveReceipt({ tone: "info", tag: "sessions", text: `Already attached to ${targetId}` });
            session.tui.requestRender();
            return true;
          }
          try {
            const list = await spec.client.request<AttachableSession[]>("sessions.list");
            const found = (list ?? []).find((s) => s.id === targetId);
            if (found) {
              switchTo(found.kind, found.id);
              return true;
            }
          } catch {
            // fallback to prefix heuristic
          }
          const inferredKind = targetId.startsWith("run-") ? "run" : "chat";
          switchTo(inferredKind, targetId);
          return true;
        }
        openSessions();
        return true;
      }
      case "new":
        switchTo("chat", "__new__", parsed.args ? { title: parsed.args } : undefined);
        return true;
      case "space":
        if (spec.sessionId !== SPACE_ID) switchTo("chat", SPACE_ID);
        return true;
      case "settings":
        openSettings();
        return true;
      case "status": {
        const [daemonSt] = await Promise.all([
          spec.client.request<DaemonStatusResult>("status").catch(() => null),
          store.refresh(),
        ]);
        const work = store.workSummary();
        const enabledClis = (daemonSt?.profiles ?? []).filter((p) => p.enabled).map((p) => p.id);
        const curModel = spec.getCurrentModel?.();
        const modelStr = curModel
          ? `${curModel.profileId ?? "auto"}/${curModel.model ?? "CLI default"}${curModel.effort ? ` (${curModel.effort})` : ""}`
          : spec.getRightStatus();
        const daemonLine = daemonSt
          ? `daemon PID ${daemonSt.pid} (up ${formatDuration(daemonSt.uptimeMs)}) · CLIs: ${enabledClis.join(", ") || "none"}`
          : "daemon connected";
        appendLiveReceipt({
          glyph: theme.glyphs.diamond,
          tone: "info",
          tag: "daemon",
          text: `${daemonLine} · model: ${modelStr}`,
        });
        appendLiveReceipt({
          glyph: theme.glyphs.bullet,
          tone: work.blocked > 0 ? "warn" : "info",
          tag: "work",
          text: `${work.active} active agent(s) · ${work.blocked} blocked — Ctrl+G Work`,
        });
        session.tui.requestRender();
        return true;
      }
      case "steer": {
        const m = parsed.args.match(/^(\S+)\s+([\s\S]+)$/);
        if (!m) {
          appendLiveReceipt({ tone: "warn", tag: "steer", text: "Usage: /steer <task-id> <message>" });
        } else {
          try {
            const res = await spec.client.request<{ steered?: boolean }>("task.steer", {
              taskId: m[1],
              message: m[2],
            });
            appendLiveReceipt({
              tone: res?.steered ? "ok" : "warn",
              tag: "steer",
              text: res?.steered
                ? `Steered ${m[1]}`
                : `${m[1]} is not actively running (steer not delivered)`,
            });
          } catch (err) {
            appendLiveReceipt({
              tone: "danger",
              tag: "steer",
              text: err instanceof Error ? err.message : String(err),
            });
          }
        }
        session.tui.requestRender();
        return true;
      }
      case "resume": {
        if (!spec.runId) {
          openWork();
          return true;
        }
        try {
          const inMatch = parsed.args.match(/^in\s+(.+)$/i);
          if (inMatch) {
            const delayMs = parseDurationMs(inMatch[1]!);
            if (!delayMs) {
              appendLiveReceipt({ tone: "warn", tag: "resume", text: `Invalid duration: ${inMatch[1]}` });
            } else {
              await spec.client.request("run.schedule_resume", { runId: spec.runId, delayMs });
              appendLiveReceipt({ tone: "ok", tag: "resume", text: `Scheduled resume in ${formatDuration(delayMs)}` });
            }
          } else {
            const res = await spec.client.request<{ resumed?: boolean; outcome?: string; message?: string } | null>("run.resume", {
              runId: spec.runId,
              message: parsed.args || undefined,
            });
            appendLiveReceipt({ ...resumeReceipt(res, spec.runId, spec.remoteSelector ?? spec.remoteHost), tag: "resume" });
          }
        } catch (err) {
          appendLiveReceipt({
            tone: "danger",
            tag: "resume",
            text: err instanceof Error ? err.message : String(err),
          });
        }
        session.tui.requestRender();
        return true;
      }
      case "now": {
        if (!spec.onSteerQueued) {
          appendLiveReceipt({ tone: "warn", tag: "queue", text: "/now is only available in Director chat mode." });
          session.tui.requestRender();
          return true;
        }
        if (!hasControl) {
          appendLiveReceipt({ tone: "warn", tag: "control", text: READ_ONLY_RECEIPT });
          session.tui.requestRender();
          return true;
        }
        const arg = parsed.args.trim();
        const items = queue.list();
        if (items.length === 0) {
          appendLiveReceipt({ tone: "muted", tag: "queue", text: "No queued messages to send." });
          session.tui.requestRender();
          return true;
        }
        if (arg === "") {
          const next = queue.peekNextQueued();
          if (!next) {
            appendLiveReceipt({ tone: "muted", tag: "queue", text: "No queued messages ready to send." });
            session.tui.requestRender();
            return true;
          }
          await spec.onSteerQueued(next.id);
          return true;
        }
        const idx = /^\d+$/.test(arg) ? Number.parseInt(arg, 10) : Number.NaN;
        if (!Number.isFinite(idx) || idx < 1 || idx > items.length) {
          appendLiveReceipt({ tone: "warn", tag: "queue", text: `Usage: /now [n] (1..${items.length})` });
          session.tui.requestRender();
          return true;
        }
        const target = items[idx - 1]!;
        if (target.state === "sending") {
          appendLiveReceipt({ tone: "muted", tag: "queue", text: `Message #${idx} is already sending.` });
          session.tui.requestRender();
          return true;
        }
        if (target.state === "unconfirmed") {
          appendLiveReceipt({
            tone: "warn",
            tag: "queue",
            text: `Message #${idx} may already have been delivered. Recall with Ctrl+R to resend or /drop ${idx} to dismiss.`,
          });
          session.tui.requestRender();
          return true;
        }
        await spec.onSteerQueued(target.id);
        return true;
      }
      case "queue": {
        const items = queue.list();
        if (items.length === 0) {
          appendLiveReceipt({ tone: "muted", tag: "queue", text: "Queue is empty." });
        } else {
          const lines = [
            `Queue (${items.length}):`,
            ...items.map((item, i) => `  ${i + 1}. [${formatQueueItemState(item)}] ${sanitizeLine(item.text)}`),
          ];
          transcript.appendLines(["", ...lines, ""]);
        }
        session.tui.requestRender();
        return true;
      }
      case "drop": {
        const arg = parsed.args.trim().toLowerCase();
        if (!arg) {
          const dropped = queue.popLatest();
          if (!dropped) {
            appendLiveReceipt({ tone: "muted", tag: "queue", text: "No queued messages to drop." });
          }
          syncDock();
          return true;
        }
        if (arg === "all") {
          const dropped = queue.clearQueued();
          if (dropped.length === 0) {
            appendLiveReceipt({ tone: "muted", tag: "queue", text: "No queued messages to drop." });
          }
          syncDock();
          return true;
        }
        const idx = Number.parseInt(arg, 10);
        if (!Number.isFinite(idx) || idx < 1 || idx > queue.length) {
          appendLiveReceipt({ tone: "warn", tag: "queue", text: "Usage: /drop [n|all]" });
          session.tui.requestRender();
          return true;
        }
        const target = queue.list()[idx - 1];
        if (target?.state === "sending") {
          appendLiveReceipt({ tone: "warn", tag: "queue", text: `Message #${idx} is already sending and cannot be dropped.` });
          session.tui.requestRender();
          return true;
        }
        queue.removeAt(idx - 1);
        syncDock();
        return true;
      }
      case "internal": {
        showInternal = !showInternal;
        const pendingCount = showInternal ? hiddenInternalLines.length : 0;
        appendLiveReceipt({
          tone: "info",
          tag: "internal",
          text: showInternal
            ? pendingCount > 0
              ? `Internal lines: shown (${pendingCount} earlier hidden line${pendingCount === 1 ? "" : "s"} appended below).`
              : "Internal lines: shown."
            : "Internal lines: hidden (use /internal to show).",
        });
        if (showInternal) flushHiddenInternalLines();
        syncDock();
        return true;
      }
      case "clear":
        transcript.clearAll();
        hiddenInternalLines.length = 0;
        pinnedAlerts.length = 0;
        spec.onClear?.();
        syncDock();
        return true;
      case "help":
        transcript.appendLines(["", ...renderHelp(spec.mode), ""]);
        session.tui.requestRender();
        return true;
      case "quit":
        exitAction = { kind: "exit" };
        void session.stop();
        return true;
      default:
        appendLiveReceipt({ tone: "warn", tag: "cmd", text: `Unknown command /${parsed.name}. Try /help.` });
        session.tui.requestRender();
        return true;
    }
  };

  const dockWork = () => {
    const w = store.workSummary();
    const b = w.firstBlocked;
    return { active: w.active, blocked: w.blocked, blockedLabel: b ? `${b.id} ${b.activity || b.status}` : null };
  };
  dock = new FixedDock(session.tui, theme, {
    autocomplete: createCommandAutocomplete(spec.mode),
    initialState: {
      work: dockWork(),
      idleBanner: spec.getIdleBanner(),
      busy: false,
      phaseText: effectivePhaseText(),
      remoteHost: spec.remoteHost ?? null,
      transientHint: null,
      rightStatus: spec.getRightStatus(),
      queuedCount: 0,
      pinnedAlerts: [],
      queuedItems: [],
      canSteerQueued: Boolean(spec.onSteerQueued),
      hints: hasControl ? dockHints : readOnlyHints,
    },
    onSubmit: (raw) => {
      const text = raw.trim();
      if (!text) return;
      if (pinnedAlerts.length > 0) {
        pinnedAlerts.length = 0;
        syncDock();
      }
      if (text.startsWith("/")) {
        void handleSlash(text).catch((err) => {
          appendLiveReceipt({
            tone: "danger",
            tag: "cmd",
            text: err instanceof Error ? err.message : String(err),
          });
          session.tui.requestRender();
        });
        return;
      }
      if (!hasControl) {
        dock.editor.setText(raw);
        transcript.appendReceipt({ tone: "warn", tag: "control", text: READ_ONLY_RECEIPT });
        session.tui.requestRender();
        return;
      }
      void spec.onUserSubmit(text).catch((err) => {
        appendLiveReceipt({
          tone: "danger",
          tag: "error",
          text: err instanceof Error ? err.message : String(err),
        });
        session.tui.requestRender();
      });
    },
  });

  const syncDock = () => {
    dock.update({
      work: dockWork(),
      idleBanner: spec.getIdleBanner(),
      busy,
      phaseText: effectivePhaseText(),
      remoteHost: spec.remoteHost ?? null,
      transientHint,
      rightStatus: spec.getRightStatus(),
      queuedCount: queue.queuedLength,
      pinnedAlerts: [...pinnedAlerts],
      queuedItems: queue.list(),
      canSteerQueued: Boolean(spec.onSteerQueued),
      hints: hasControl ? dockHints : readOnlyHints,
    });
    session.tui.requestRender();
  };

  session.tui.addChild(transcript);
  session.tui.addChild(dock);
  session.tui.setFocus(dock.editor);

  // Float slash-command autocomplete above the dock so typing `/` never shifts the input up or leaves blank rows below!
  dock.editor.floatAutocomplete = true;
  session.tui.setFloatingPopupProvider((width) => {
    const acLines = dock.editor.getFloatingAutocompleteLines();
    if (acLines.length === 0) return null;
    const w = Math.max(12, Math.floor(width));
    const g = theme.glyphs;
    const innerW = Math.max(4, w - 4);
    const bdr = theme.borderFocused;
    const framed: string[] = [
      fillLineBg(bdr(`${g.boxTL}${g.barH.repeat(Math.max(1, w - 2))}${g.boxTR}`), w, theme.surfaceBg),
      ...acLines.map((l) => fillLineBg(`${bdr(g.barV)} ${fit(l.trimEnd(), innerW)} ${bdr(g.barV)}`, w, theme.surfaceBg)),
      fillLineBg(bdr(`${g.boxBL}${g.barH.repeat(Math.max(1, w - 2))}${g.boxBR}`), w, theme.surfaceBg),
    ];
    return { lines: framed, bottomOffset: dock.renderedHeight };
  });

  const unsubStore = store.subscribe(syncDock);

  const spinTimer = setInterval(() => {
    if (dock.tickSpinner()) session.tui.requestRender();
  }, 120);
  spinTimer.unref?.();

  // Gentle live telemetry poll ONLY while goals/agents are in flight so currentAction stays fresh between status transitions.
  const hudPollTimer = setInterval(() => {
    if (store.hasLiveWork()) void store.refresh();
  }, 3000);
  hudPollTimer.unref?.();

  // Global keyboard shortcuts when no overlay is open
  session.start((data) => {
    if (navigator.isOpen) return undefined;

    if (matchesKey(data, "ctrl+p")) {
      openProjects();
      return { consume: true };
    }
    if (matchesKey(data, "ctrl+g")) {
      openWork();
      return { consume: true };
    }
    if (matchesKey(data, "ctrl+,")) {
      openSettings();
      return { consume: true };
    }
    if (matchesKey(data, "ctrl+x")) {
      const latest = recentRefs.latest();
      if (latest) openEntity(latest);
      else openWork();
      return { consume: true };
    }

    if (matchesKey(data, "ctrl+y") && !hasControl) {
      void takeControl();
      return { consume: true };
    }

    // Queue follow-up draft while busy or offline (`Ctrl+Q` or `Alt+Enter`)
    if (
      hasControl &&
      (busy || offlineText !== null) &&
      (data === "\x11" || data === "\x1b\r" || matchesKey(data, "ctrl+q") || matchesKey(data, "alt+enter"))
    ) {
      const draft = dock.editor.getText().trim();
      if (draft) {
        const reason: ChatQueueReason = offlineText !== null ? "reconnect" : "after_turn";
        queue.enqueue(draft, { state: "queued", reason });
        dock.editor.setText("");
        dock.editor.clearUndoHistory();
        syncDock();
        return { consume: true };
      }
    }

    // Recall latest queued or unconfirmed draft back into composer (`Ctrl+R`)
    if (matchesKey(data, "ctrl+r") && queue.removableLength > 0) {
      const recalled = queue.popLatest();
      if (recalled) {
        dock.editor.setText(recalled.text);
        syncDock();
        return { consume: true };
      }
    }

    // Drop latest queued or unconfirmed draft without sending (`Alt+Q`)
    if ((data === "\x1bq" || matchesKey(data, "alt+q")) && queue.removableLength > 0) {
      queue.popLatest();
      syncDock();
      return { consume: true };
    }

    // Steer first queued message into the live turn now (`Alt+S`)
    if (
      hasControl &&
      spec.onSteerQueued &&
      (data === "\x1bs" || matchesKey(data, "alt+s")) &&
      queue.queuedLength > 0
    ) {
      const next = queue.peekNextQueued();
      if (next) {
        void spec.onSteerQueued(next.id).catch((err) => {
          appendLiveReceipt({
            tone: "danger",
            tag: "error",
            text: err instanceof Error ? err.message : String(err),
          });
          session.tui.requestRender();
        });
        return { consume: true };
      }
    }

    return undefined;
  });

  const recordRef = (ref: EntityRef) => {
    recentRefs.push(ref);
  };

  return {
    theme,
    session,
    transcript,
    dock,
    navigator,
    store,
    recentRefs,
    queue,
    appendClassifiedLine,
    recordRef,
    openEntity,
    openWork,
    hasControl: () => hasControl,
    clientId: () => clientId,
    applyControl,
    resetControl,
    setOffline,
    setStatus(nextBusy: boolean, nextPhase: string) {
      busy = nextBusy;
      phaseText = nextPhase;
      syncDock();
    },
    syncDock,
    async waitAndCleanup(): Promise<TuiExitAction> {
      await session.done;
      clearInterval(spinTimer);
      clearInterval(hudPollTimer);
      unsubStore();
      store.dispose();
      return exitAction;
    },
  };
}

/* ───────────────────────────── Director Chat TUI ──────────────────────────── */

async function loadAllChatHistory(client: DaemonClient, opened: ChatOpenResult): Promise<ChatTurnRecord[]> {
  const all = [...(opened.history ?? [])];
  let afterSeq = opened.historyNext;
  const throughSeq = opened.historyThrough;
  while (afterSeq != null && throughSeq != null) {
    const page = await client.request<{ history: ChatTurnRecord[]; historyNext?: number | null }>("chat.history", {
      chatSessionId: opened.session.id,
      afterSeq,
      throughSeq,
    });
    if (page.historyNext != null && page.historyNext <= afterSeq) break;
    for (const row of page.history ?? []) all.push(row);
    afterSeq = page.historyNext ?? null;
  }
  return all;
}

function sourceTimestampMs(raw: unknown): number | null {
  return typeof raw === "number" && Number.isFinite(raw) && raw > 0 ? raw : null;
}

export async function runDirectorChatTui(opts: DirectorChatTuiOptions): Promise<TuiExitAction> {
  // Register event listener BEFORE chat.open so zero early frames are missed during handshake/pagination!
  const earlyBuffer: DaemonEventFrame[] = [];
  let buffering = true;
  let liveHandler: ((ev: DaemonEventFrame) => void) | null = null;
  const detachEvents = opts.client.onEvent((ev) => {
    if (buffering) earlyBuffer.push(ev);
    else liveHandler?.(ev);
  });

  let opened: ChatOpenResult;
  let fullHistory: ChatTurnRecord[];
  try {
    opened = await opts.client.request<ChatOpenResult>("chat.open", {
      ...(opts.repoRoot ? { repoRoot: opts.repoRoot } : {}),
      ...(opts.projectId ? { projectId: opts.projectId } : {}),
      ...(opts.chatSessionId ? { chatSessionId: opts.chatSessionId } : {}),
      ...(opts.preferLastGlobal ? { preferLastGlobal: true } : {}),
      ...(opts.preferLastProject ? { preferLastProject: true } : {}),
    });
    fullHistory = await loadAllChatHistory(opts.client, opened);
  } catch (err) {
    detachEvents();
    throw err;
  }

  let chatSession = opened.session;
  let activeProject: ProjectRecord | null = opened.project ?? null;
  let activeTurnId: string | null = opened.activeTurnId;
  let sending = opened.busy;
  let syncedThroughSeq = opened.historyThrough ?? 0;
  let reloadingBlocked = false;
  let incompatibleMessage: string | null = null;
  let incompatibleDraft = "";
  let stopped = false;
  let lastDaemonPid: number | null = null;
  const selfReleaseId = currentRelease().releaseId;
  const notedMismatchReleases = new Set<string>();
  const settledTurns = new Set<string>();
  type CancelOrigin = "user" | "restart" | "reconnect" | null;
  let cancelOrigin: CancelOrigin = null;
  type PendingChatSend = { itemId: string; turnId: string; text: string; timestampMs: number };
  let pendingSend: PendingChatSend | null = null;
  const inFlightSteers = new Map<string, { turnId: string; text: string }>();
  const unconfirmedMeta = new Map<string, { turnId: string | null; timestampMs: number }>();
  const MATCHING_TRANSCRIPT_HINT = "a matching message is in the transcript; drop if same";
  const renderedSeqs = new Set<number>();
  const turnRenderedUsers: LiveRenderedUser[] = [];
  const turnFrozenSegments: FrozenSegment[] = [];
  const turnRenderedTools: LiveRenderedTool[] = [];
  let turnLiveBoundaryCount = 0;
  let turnHasAssistantHeader = false;

  const toolOutputFingerprint = (display: unknown): string => JSON.stringify(display);
  const rowToolFingerprint = (turn: ChatTurnRecord): string => {
    const display = parseToolDisplay(turn.display);
    return display ? toolOutputFingerprint(display) : (turn.content || turn.toolName || "tool output");
  };
  const resetTurnLiveTrackers = () => {
    turnRenderedUsers.length = 0;
    turnFrozenSegments.length = 0;
    turnRenderedTools.length = 0;
    turnLiveBoundaryCount = 0;
    turnHasAssistantHeader = false;
  };
  const recordFrozenText = (frozen: string | null) => {
    if (frozen && frozen.trim()) {
      turnFrozenSegments.push({ text: frozen, afterBoundaryCount: turnLiveBoundaryCount });
      turnHasAssistantHeader = true;
    }
  };

  const modelBadge = () => {
    const m = chatSession.model ?? "CLI default";
    const e = chatSession.effort ? ` (${chatSession.effort})` : "";
    return `${chatSession.profileId ?? "director"} · ${m}${e}`;
  };

  let shell!: ReturnType<typeof createSharedShell>;
  let reconnect!: AutoReconnectHandle;

  const confirmPendingSend = (turnId: string | null, optsConfirm?: { skipUserCard?: boolean }): boolean => {
    if (pendingSend) {
      if (turnId && pendingSend.turnId !== turnId) return false;
      const ps = pendingSend;
      pendingSend = null;
      shell.queue.removeById(ps.itemId);
      if (!optsConfirm?.skipUserCard) {
        shell.transcript.appendUserTurn(ps.text, ps.timestampMs);
        turnRenderedUsers.push({ content: ps.text, boundaryOrdinal: null });
      }
      shell.syncDock();
      return true;
    }
    if (turnId) {
      for (const [itemId, meta] of unconfirmedMeta) {
        if (meta.turnId !== turnId) continue;
        const item = shell.queue.get(itemId);
        unconfirmedMeta.delete(itemId);
        if (!item) continue;
        shell.queue.removeById(itemId);
        if (!optsConfirm?.skipUserCard) {
          shell.transcript.appendUserTurn(item.text, meta.timestampMs);
          turnRenderedUsers.push({ content: item.text, boundaryOrdinal: null });
        }
        shell.syncDock();
        return true;
      }
    }
    return false;
  };

  const requeuePendingSend = (turnId: string, reason: ChatQueueReason): boolean => {
    if (!pendingSend || pendingSend.turnId !== turnId) return false;
    const ps = pendingSend;
    pendingSend = null;
    if (shell.queue.get(ps.itemId)) {
      shell.queue.markQueued(ps.itemId, reason);
    } else {
      shell.queue.enqueue(ps.text, { state: "queued", reason, front: true });
    }
    return true;
  };

  const abortUnconfirmedTurn = (turnId: string) => {
    if (activeTurnId === turnId) {
      shell.transcript.liveTail.clear();
      resetTurnLiveTrackers();
      sending = false;
      activeTurnId = null;
      shell.setStatus(false, "Ready");
    }
  };

  const settleTurn = (
    turnId: string | null,
    optsSettle: {
      finalText?: string;
      error?: string;
      cancelled?: boolean;
      cancelCause?: CancelOrigin;
      timestampMs?: number | null;
      skipDrain?: boolean;
      discardLiveText?: boolean;
    },
  ) => {
    if (turnId) {
      if (settledTurns.has(turnId)) return;
      settledTurns.add(turnId);
      if (settledTurns.size > 128) {
        const first = settledTurns.values().next().value;
        if (first) settledTurns.delete(first);
      }
      // Never let a stale turn clobber a newer active turn!
      if (activeTurnId && activeTurnId !== turnId) return;
    }

    const settleTs = sourceTimestampMs(optsSettle.timestampMs);
    const effectiveCancelOrigin: CancelOrigin =
      optsSettle.cancelCause ??
      cancelOrigin ??
      (reconnect?.expectingRestart || reloadingBlocked ? "restart" : null);
    cancelOrigin = null;

    const settled = shell.transcript.settleLiveTurn({
      finalText: optsSettle.finalText,
      modelLabel: modelBadge(),
      timestampMs: settleTs,
      discardLiveText: optsSettle.discardLiveText,
    });
    resetTurnLiveTrackers();

    if (settled.tools.length > 0) {
      const failedCount = settled.tools.filter((t) => t.status === "error").length;
      const ref: EntityRef = {
        kind: "tool_call",
        id: `tools-${Date.now()}`,
        label: `${settled.tools.length} tool call(s): ${settled.tools.map((t) => t.label).join(", ")}`,
        payload: settled.tools,
      };
      shell.recordRef(ref);
      shell.transcript.appendReceipt({
        glyph: shell.theme.glyphs.check,
        tone: failedCount > 0 ? "warn" : "muted",
        tag: "tools",
        text: `${settled.tools.length} ${settled.tools.length === 1 ? "call" : "calls"}${failedCount > 0 ? ` · ${failedCount} failed` : ""}`,
        ref,
        timestampMs: settleTs,
      });
    }
    if (optsSettle.error) {
      shell.transcript.appendReceipt({
        glyph: shell.theme.glyphs.cross,
        tone: "danger",
        tag: "error",
        text: optsSettle.error,
        timestampMs: settleTs,
      });
    } else if (optsSettle.cancelled) {
      if (effectiveCancelOrigin === "user") {
        shell.transcript.appendReceipt({
          glyph: shell.theme.glyphs.bullet,
          tone: "muted",
          tag: "stopped",
          text: "Stopped.",
          timestampMs: settleTs,
        });
      } else if (effectiveCancelOrigin === "restart") {
        const hasQueued = shell.queue.queuedLength > 0;
        shell.transcript.appendReceipt({
          glyph: shell.theme.glyphs.bullet,
          tone: "muted",
          tag: "turn",
          text: hasQueued
            ? "Turn ended early: harnessd restarted. Queued messages send next."
            : "Turn ended early: harnessd restarted.",
          timestampMs: settleTs,
        });
      } else if (effectiveCancelOrigin === "reconnect") {
        const hasQueued = shell.queue.queuedLength > 0;
        shell.transcript.appendReceipt({
          glyph: shell.theme.glyphs.bullet,
          tone: "muted",
          tag: "turn",
          text: hasQueued
            ? "Turn ended while disconnected. Queued messages send next."
            : "Turn ended while disconnected.",
          timestampMs: settleTs,
        });
      } else {
        shell.appendClassifiedLine(
          {
            audience: "internal",
            tag: "turn",
            text: "Turn ended before completion.",
            tone: "dim",
            glyph: "bullet",
          },
          { timestampMs: settleTs },
        );
      }
    }

    sending = false;
    activeTurnId = null;
    shell.setStatus(false, "Ready");
    void shell.store.refresh();
    if (!optsSettle.skipDrain) drainQueue();
  };

  /** Adds a user message to the pinned queue strip immediately (no RPC awaited). */
  const enqueuePrompt = (
    text: string,
    optsQueue?: { state?: "sending" | "queued"; reason?: ChatQueueReason; front?: boolean },
  ) => {
    const item = shell.queue.enqueue(text, optsQueue);
    shell.syncDock();
    return item;
  };

  /** Attempts to deliver an already-queued item immediately via `chat.steer`. */
  const tryDeliverQueuedBySteer = async (itemId: string): Promise<void> => {
    const current = shell.queue.get(itemId);
    if (!current || current.state === "unconfirmed") return;
    if (reconnect?.offline || reconnect?.expectingRestart || reloadingBlocked) {
      const reason: ChatQueueReason = reconnect?.offline ? "reconnect" : "restart";
      shell.queue.markQueued(itemId, reason);
      shell.syncDock();
      return;
    }
    if (!activeTurnId) {
      shell.queue.markQueued(itemId, "after_turn");
      shell.syncDock();
      if (!sending) drainQueue();
      return;
    }

    const turnId = activeTurnId;
    shell.queue.markSending(itemId);
    inFlightSteers.set(itemId, { turnId, text: current.text });
    shell.syncDock();
    try {
      const res = await opts.client.request<{ steered?: boolean }>("chat.steer", {
        chatSessionId: chatSession.id,
        turnId,
        message: current.text,
      });
      const stillInFlight = inFlightSteers.delete(itemId);
      if (res?.steered) {
        if (!stillInFlight) return;
        confirmPendingSend(turnId);
        shell.queue.removeById(itemId);
        const steeredAt = Date.now();
        recordFrozenText(shell.transcript.freezeLiveText(steeredAt));
        shell.transcript.appendUserTurn(current.text, steeredAt);
        turnLiveBoundaryCount += 1;
        turnRenderedUsers.push({ content: current.text, boundaryOrdinal: turnLiveBoundaryCount });
        shell.transcript.appendReceipt({
          tone: "info",
          tag: "steered",
          text: "Delivered live steering to Director",
          timestampMs: steeredAt,
        });
        shell.syncDock();
        return;
      }
      if (shell.queue.get(itemId)) {
        shell.queue.markQueued(itemId, "after_turn");
        shell.syncDock();
      }
      // If the active turn ended or cancelled while `chat.steer` was in flight, drain immediately!
      if (!sending) drainQueue();
    } catch (err) {
      inFlightSteers.delete(itemId);
      const msg = err instanceof Error ? err.message : String(err);
      if (msg.startsWith("DAEMON_RELOADING: ")) {
        reloadingBlocked = true;
        shell.queue.markQueued(itemId, "restart");
        shell.transcript.appendReceipt({
          glyph: shell.theme.glyphs.cross,
          tone: "danger",
          tag: "error",
          text: "Not sent: harnessd is restarting. Queued for resend.",
          timestampMs: Date.now(),
        });
        shell.syncDock();
        return;
      }
      if (isPreWriteTransportError(msg)) {
        shell.queue.markQueued(itemId, "reconnect");
        shell.syncDock();
        return;
      }
      if (isTransportLossError(msg)) {
        // Lost-reply rule: keep in strip as `unconfirmed`, never resend automatically.
        shell.queue.markUnconfirmed(itemId);
        unconfirmedMeta.set(itemId, { turnId: null, timestampMs: Date.now() });
        shell.transcript.appendReceipt({
          glyph: shell.theme.glyphs.cross,
          tone: "danger",
          tag: "error",
          text: "Connection to harnessd was lost while sending. The message may not have been delivered.",
          timestampMs: Date.now(),
        });
        shell.syncDock();
        return;
      }
      if (isReadOnlyRejection(msg)) {
        shell.queue.markQueued(itemId, "control");
        shell.transcript.appendReceipt({
          tone: "warn",
          tag: "control",
          text: msg,
          timestampMs: Date.now(),
        });
        shell.syncDock();
        return;
      }
      // Other rejection: keep queued in strip
      if (shell.queue.get(itemId)) {
        shell.queue.markQueued(itemId, "after_turn");
        shell.syncDock();
      }
      if (!sending) drainQueue();
    }
  };

  const dispatchPrompt = async (text: string, existingItemId?: string): Promise<void> => {
    if (!existingItemId) {
      if (reconnect?.offline || reconnect?.expectingRestart || reloadingBlocked) {
        const reason: ChatQueueReason = reconnect?.offline ? "reconnect" : "restart";
        enqueuePrompt(text, { state: "queued", reason });
        return;
      }

      // Busy Enter only queues the message in the pinned strip (no chat.steer or chat.cancel RPC).
      if (sending) {
        enqueuePrompt(text, { state: "queued", reason: "after_turn" });
        return;
      }
    }

    const itemId = existingItemId ?? shell.queue.enqueue(text, { state: "sending", reason: "after_turn" }).id;
    if (existingItemId) {
      shell.queue.markSending(existingItemId);
    }

    sending = true;
    cancelOrigin = null;
    const turnId = `turn-${randomUUID().slice(0, 8)}`;
    activeTurnId = turnId;
    resetTurnLiveTrackers();
    const sentAt = Date.now();
    pendingSend = { itemId, turnId, text, timestampMs: sentAt };
    shell.transcript.beginLiveTurn(modelBadge());
    shell.setStatus(true, "Director thinking...");

    try {
      await opts.client.request("chat.send", {
        chatSessionId: chatSession.id,
        text,
        turnId,
      });
      confirmPendingSend(turnId);
    } catch (err) {
      const msg = err instanceof Error ? err.message : String(err);
      if (msg.startsWith("DAEMON_RELOADING: ")) {
        reloadingBlocked = true;
        if (requeuePendingSend(turnId, "restart")) {
          abortUnconfirmedTurn(turnId);
          shell.transcript.appendReceipt({
            glyph: shell.theme.glyphs.cross,
            tone: "danger",
            tag: "error",
            text: "Not sent: harnessd is restarting. Queued for resend.",
            timestampMs: Date.now(),
          });
          shell.syncDock();
          return;
        }
        settleTurn(turnId, {
          error: "Not sent: harnessd is restarting.",
          timestampMs: Date.now(),
          skipDrain: true,
        });
        return;
      }
      if (isReadOnlyRejection(msg)) {
        if (requeuePendingSend(turnId, "control")) {
          abortUnconfirmedTurn(turnId);
          shell.transcript.appendReceipt({
            tone: "warn",
            tag: "control",
            text: msg,
            timestampMs: Date.now(),
          });
          shell.syncDock();
          return;
        }
        settleTurn(turnId, {
          error: msg,
          timestampMs: Date.now(),
          skipDrain: true,
        });
        return;
      }
      if (isPreWriteTransportError(msg)) {
        if (requeuePendingSend(turnId, "reconnect")) {
          abortUnconfirmedTurn(turnId);
          shell.syncDock();
          return;
        }
        return;
      }
      if (isTransportLossError(msg)) {
        // Transport loss is not turn completion: keep activeTurnId and liveTail until
        // resyncChat reconciles against the daemon snapshot or the real chat.turn.end arrives.
        if (pendingSend?.turnId === turnId) {
          const ps = pendingSend;
          pendingSend = null;
          shell.queue.markUnconfirmed(ps.itemId);
          unconfirmedMeta.set(ps.itemId, { turnId: ps.turnId, timestampMs: ps.timestampMs });
          shell.transcript.appendReceipt({
            glyph: shell.theme.glyphs.cross,
            tone: "danger",
            tag: "error",
            text: "Connection to harnessd was lost while sending. The message may not have been delivered.",
            timestampMs: Date.now(),
          });
          shell.syncDock();
        }
        return;
      }
      if (msg.includes("Director is already responding")) {
        if (requeuePendingSend(turnId, "after_turn")) {
          abortUnconfirmedTurn(turnId);
          shell.syncDock();
          return;
        }
      }
      if (pendingSend?.turnId === turnId) {
        shell.queue.removeById(pendingSend.itemId);
        pendingSend = null;
        shell.syncDock();
      }
      // Idempotent settlement: if `chat.turn.end` already settled this turn, this is a safe no-op
      settleTurn(turnId, { error: msg, timestampMs: Date.now() });
    }
  };

  const drainQueue = () => {
    if (
      !shell.hasControl() ||
      sending ||
      reconnect?.offline ||
      reconnect?.expectingRestart ||
      reloadingBlocked ||
      shell.queue.queuedLength === 0
    ) {
      return;
    }
    const next = shell.queue.peekNextQueued();
    if (!next) return;
    void dispatchPrompt(next.text, next.id);
  };

  shell = createSharedShell({
    mode: "chat",
    client: opts.client,
    remoteHost: opts.remoteHost ?? null,
    remoteSelector: opts.remoteSelector ?? null,
    localRemotes: opts.localRemotes,
    repoRoot: chatSession.repoRoot || opts.repoRoot || process.cwd(),
    projectId: activeProject?.id ?? chatSession.projectId,
    initialControl: opened.control,
    onControlChanged: (has) => {
      if (has) drainQueue();
    },
    getProject: () => ({
      id: activeProject?.id ?? chatSession.projectId,
      name: activeProject?.name ?? null,
      repoRoot: chatSession.repoRoot,
    }),
    onSwitchCurrentSessionProject: chatSession.id === SPACE_ID ? undefined : async (project) => {
      const res = await opts.client.request<{ session: ChatSessionRecord; project: ProjectRecord }>("chat.set_project", {
        chatSessionId: chatSession.id,
        projectId: project.id,
      });
      chatSession = res.session;
      activeProject = res.project;
      shell.transcript.appendReceipt({
        glyph: shell.theme.glyphs.check,
        tone: "ok",
        tag: "project",
        text: `Switched ${chatSession.id} → ${project.name} (${project.rootPath})`,
        timestampMs: Date.now(),
      });
      shell.syncDock();
    },
    sessionId: chatSession.id,
    chatSessionId: chatSession.id,
    terminal: opts.terminal,
    getRightStatus: modelBadge,
    getIdleBanner: () => {
      const pTag = activeProject ? `[${activeProject.name}] · ` : "";
      return `${pTag}${chatSession.id} · ${sanitizeLine(chatSession.title || "Director Chat")} (Ctrl+P Projects · Ctrl+G Work)`;
    },
    onUserSubmit: dispatchPrompt,
    onSteerQueued: tryDeliverQueuedBySteer,
    onCancelActiveTurn: async () => {
      if (!activeTurnId) return false;
      const id = activeTurnId;
      cancelOrigin = "user";
      await opts.client.request("chat.cancel", { chatSessionId: chatSession.id, turnId: id }).catch(() => {});
      return true;
    },
    onBeforeStop: () => {
      if (activeTurnId || sending) cancelOrigin = "user";
    },
    getCurrentModel: () => ({
      profileId: chatSession.profileId,
      model: chatSession.model,
      effort: chatSession.effort,
    }),
    onModelUpdated: async (sel) => {
      const updated = await opts.client.request<ChatSessionRecord>("chat.update", {
        chatSessionId: chatSession.id,
        profileId: sel.profileId,
        model: sel.model,
        effort: sel.effort,
      });
      chatSession = updated;
      shell.transcript.appendReceipt({
        glyph: shell.theme.glyphs.check,
        tone: "ok",
        tag: "model",
        text: `Switched to ${sel.profileId} / ${sel.model ?? "CLI default"}${sel.effort ? ` (${sel.effort})` : ""}`,
        timestampMs: Date.now(),
      });
      shell.syncDock();
    },
    onEffortUpdated: async (effort) => {
      // Updates effort independently without changing model/profile (works on CLI-default sessions too!)
      const updated = await opts.client.request<ChatSessionRecord>("chat.update", {
        chatSessionId: chatSession.id,
        effort,
      });
      chatSession = updated;
      shell.transcript.appendReceipt({
        glyph: shell.theme.glyphs.check,
        tone: "ok",
        tag: "effort",
        text: `Reasoning effort set to ${effort} (${modelBadge()})`,
        timestampMs: Date.now(),
      });
      shell.syncDock();
    },
  });

  // Top session banner (prominently flags `[REMOTE: <host>]` whenever attached to a remote host)
  const remotePrefix = opts.remoteHost ? `[REMOTE: ${opts.remoteHost}] ` : "";
  const projectLabel = activeProject ? `${activeProject.name} (${chatSession.repoRoot})` : chatSession.repoRoot || opts.repoRoot || "";
  shell.transcript.appendBanner(
    `${remotePrefix}pi-harness · ${chatSession.id}${activeProject ? ` · [${activeProject.name}]` : ""}`,
    modelBadge(),
    chatSession.id === SPACE_ID
      ? "Across projects · Ask who is working on what, or send a Director an assignment. · /sessions"
      : `project: ${projectLabel}  ·  Ctrl+P Projects · /remotes · Ctrl+G Work · /help`,
  );
  if (opts.initialNotice) {
    shell.transcript.appendReceipt({ tone: opts.initialNotice.tone, tag: "host", text: opts.initialNotice.text });
  }

  type ReplayResult = {
    renderedAssistantCount: number;
    renderedToolCount: number;
  };

  const renderHistoryRows = (
    rows: ChatTurnRecord[],
    optsReplay?: {
      firstAssistantMeta?: string;
      skipUserIndices?: ReadonlySet<number>;
      skipToolIndices?: ReadonlySet<number>;
      skipAssistantIndices?: ReadonlySet<number>;
    },
  ): ReplayResult => {
    let nextAssistantMeta = optsReplay?.firstAssistantMeta;
    const skipUserIndices = optsReplay?.skipUserIndices;
    const skipToolIndices = optsReplay?.skipToolIndices;
    const skipAssistantIndices = optsReplay?.skipAssistantIndices;
    let renderedAssistantCount = 0;
    let renderedToolCount = 0;

    for (let i = 0; i < rows.length; i += 1) {
      const turn = rows[i]!;
      if (typeof turn.seq === "number" && turn.seq > 0) {
        if (renderedSeqs.has(turn.seq)) continue;
        renderedSeqs.add(turn.seq);
      }
      const turnTs = sourceTimestampMs(turn.createdAt);
      if (turn.role === "user") {
        if (skipUserIndices?.has(i)) continue;
        shell.transcript.appendUserTurn(turn.content, turnTs);
      } else if (turn.role === "assistant") {
        if (skipAssistantIndices?.has(i)) continue;
        const content = turn.content;
        if (content.trim()) {
          const meta = nextAssistantMeta;
          nextAssistantMeta = undefined;
          shell.transcript.appendAssistantTurn(content, meta, turnTs);
          renderedAssistantCount += 1;
        }
      } else if (turn.role === "tool_output") {
        if (skipToolIndices?.has(i)) continue;
        const display = parseToolDisplay(turn.display);
        if (display) {
          shell.transcript.appendToolOutput(display, turnTs, { freeze: false });
        } else {
          shell.transcript.appendToolOutputNote(turn.content || turn.toolName || "tool output", turnTs);
        }
        renderedToolCount += 1;
      } else if (turn.role === "system_notice") {
        const classified = classifyChatLine(
          { source: "replay", turn },
          { remoteHost: opts.remoteSelector ?? opts.remoteHost },
        );
        if (classified) {
          shell.appendClassifiedLine(classified, { timestampMs: turnTs, fromReplay: true });
        }
      }
    }
    return {
      renderedAssistantCount,
      renderedToolCount,
    };
  };

  // Hydrate ALL paginated chat history cleanly as immutable blocks (preserving source timestamps; undated rows never stamped now)
  renderHistoryRows(fullHistory);

  if (opened.busy) {
    sending = true;
    shell.transcript.beginLiveTurn(modelBadge());
    // Seed strictly from `activePartial` (only the unpersisted tail since last mid-turn flush).
    // Never fall back to cumulative `activeText`, which retains already-flushed segments.
    const seed = typeof opened.activePartial === "string" ? opened.activePartial : "";
    if (seed) shell.transcript.liveTail.appendText(seed);
    shell.setStatus(true, "Director responding...");
  }

  const controlSessionId = opened.control?.sessionId ?? chatSession.id;

  const handleChatEvent = (ev: DaemonEventFrame) => {
    if (ev.watchId) return;
    const p = (ev.payload ?? {}) as Record<string, unknown>;
    const evTs = sourceTimestampMs(ev.createdAt);

    if (ev.type === "session.control_changed") {
      const sid = typeof p.sessionId === "string" ? p.sessionId : ev.runId;
      if (sid && sid !== controlSessionId && sid !== chatSession.id) return;
      shell.applyControl(
        typeof p.controllerClientId === "string" ? p.controllerClientId : null,
        typeof p.controlSeq === "number" ? p.controlSeq : undefined,
      );
      return;
    }

    if (ev.type === "session.message_received" && ev.runId === chatSession.id) {
      const classified = classifyChatLine(
        { source: "live", event: ev },
        { remoteHost: opts.remoteSelector ?? opts.remoteHost },
      );
      if (classified && shell.appendClassifiedLine(classified, { timestampMs: evTs })) {
        shell.session.tui.requestRender();
      }
      return;
    }

    if (ev.type === "daemon.reload" && p.phase === "draining" && (sending || activeTurnId !== null)) {
      cancelOrigin = "restart";
    }
    if (ev.type === "daemon.stopping" && (sending || activeTurnId !== null)) {
      cancelOrigin = "restart";
    }
    if (handleDaemonLifecycleEvent(ev, reconnect, shell, true)) return;

    // Strict chatSessionId + turnId scoping for all chat.* frames
    if (ev.type.startsWith("chat.")) {
      const evChatId = typeof p.chatSessionId === "string" ? p.chatSessionId : ev.runId;
      if (evChatId !== chatSession.id) return;
      const evTurnId = typeof p.turnId === "string" ? p.turnId : null;

      if (ev.type === "chat.turn.start") {
        sending = true;
        cancelOrigin = null;
        activeTurnId = evTurnId ?? activeTurnId;
        resetTurnLiveTrackers();
        if (p.reason === "user" && typeof p.text === "string") {
          shell.transcript.appendUserTurn(p.text);
          turnRenderedUsers.push({ content: p.text, boundaryOrdinal: null });
        }
        shell.transcript.beginLiveTurn(modelBadge());
        shell.setStatus(true, "Director responding...");
        return;
      }

      if (activeTurnId && evTurnId && evTurnId !== activeTurnId) return;

      if (ev.type === "chat.delta") {
        confirmPendingSend(evTurnId ?? activeTurnId);
        const delta = String(p.delta ?? "");
        if (delta) {
          shell.transcript.liveTail.appendText(delta, evTs);
          shell.session.tui.requestRender();
        }
        return;
      }

      if (ev.type === "chat.steered") {
        confirmPendingSend(evTurnId ?? activeTurnId);
        const msg = typeof p.message === "string" ? firstLine(p.message, 80) : "";
        if (p.role === "user") {
          const origin = typeof p.originClientId === "string" ? p.originClientId : null;
          const fromOther = origin ? origin !== shell.clientId() : !shell.hasControl();
          if (!fromOther && typeof p.message === "string") {
            for (const [steerId, meta] of inFlightSteers) {
              if ((!evTurnId || meta.turnId === evTurnId) && meta.text === p.message) {
                inFlightSteers.delete(steerId);
                shell.queue.removeById(steerId);
                const steeredAt = evTs ?? Date.now();
                recordFrozenText(shell.transcript.freezeLiveText(steeredAt));
                shell.transcript.appendUserTurn(meta.text, steeredAt);
                turnLiveBoundaryCount += 1;
                turnRenderedUsers.push({ content: meta.text, boundaryOrdinal: turnLiveBoundaryCount });
                shell.transcript.appendReceipt({
                  tone: "info",
                  tag: "steered",
                  text: "Delivered live steering to Director",
                  timestampMs: steeredAt,
                });
                shell.syncDock();
                break;
              }
            }
          } else if (fromOther && typeof p.message === "string") {
            recordFrozenText(shell.transcript.freezeLiveText(evTs));
            shell.transcript.appendUserTurn(p.message);
            turnLiveBoundaryCount += 1;
            turnRenderedUsers.push({ content: p.message, boundaryOrdinal: turnLiveBoundaryCount });
            shell.session.tui.requestRender();
          }
        } else if (msg) {
          recordFrozenText(shell.transcript.freezeLiveText(evTs));
          shell.transcript.appendReceipt({
            tone: "info",
            tag: "steer",
            text: msg,
            timestampMs: evTs,
          });
          shell.session.tui.requestRender();
        }
        return;
      }

      if (ev.type === "chat.tool") {
        confirmPendingSend(evTurnId ?? activeTurnId);
        // Structured tool-output cards (`present_result`, `goals_table`, `goal_detail`, `run_activity`)
        const display = extractDisplay(p);
        if (display) {
          recordFrozenText(shell.transcript.freezeLiveText(evTs));
          shell.transcript.appendToolOutput(display, evTs, { freeze: false });
          turnLiveBoundaryCount += 1;
          turnRenderedTools.push({ ordinal: turnLiveBoundaryCount, fingerprint: toolOutputFingerprint(display) });
          shell.session.tui.requestRender();
          return;
        }

        const id = String(p.id ?? p.toolCallId ?? randomUUID().slice(0, 8));
        const label = formatToolLabel(String(p.name ?? p.title ?? "tool"));
        const rawStatus = String(p.status ?? "running");
        const status =
          rawStatus === "completed" || rawStatus === "ok"
            ? "ok"
            : rawStatus === "error" || rawStatus === "failed"
              ? "error"
              : "running";
        const detail = typeof p.summary === "string" ? p.summary : undefined;
        shell.transcript.liveTail.upsertTool({ id, label, status, detail }, evTs);
        if (status !== "running") {
          shell.recordRef({
            kind: "tool_call",
            id,
            label: `${label}${detail ? `: ${detail}` : ""}`,
            payload: p,
          });
        }
        shell.setStatus(true, `Running ${label}...`);
        return;
      }

      if (ev.type === "chat.turn.end") {
        confirmPendingSend(evTurnId ?? activeTurnId);
        const assistantTurn = p.assistantTurn as ChatTurnRecord | undefined;
        const assistantSeq = typeof assistantTurn?.seq === "number" && assistantTurn.seq > 0 ? assistantTurn.seq : 0;
        const alreadySynced =
          assistantSeq > 0 && (assistantSeq <= syncedThroughSeq || renderedSeqs.has(assistantSeq));
        if (assistantSeq > 0) renderedSeqs.add(assistantSeq);
        syncedThroughSeq = Math.max(syncedThroughSeq, Number(p.historyThrough ?? assistantSeq));
        settleTurn(evTurnId ?? activeTurnId, {
          finalText: alreadySynced ? undefined : assistantTurn?.content,
          discardLiveText: alreadySynced,
          error: typeof p.error === "string" && p.error ? p.error : undefined,
          cancelled: Boolean(p.cancelled),
          timestampMs: sourceTimestampMs(assistantTurn?.createdAt) ?? evTs,
        });
        return;
      }
      return;
    }

    // Live control-plane notices (escalations, goal lifecycle, quota pause/resume)
    if (
      ev.type === "escalation.created" ||
      ev.type.startsWith("goal.") ||
      ev.type.startsWith("quota.")
    ) {
      const classified = classifyChatLine(
        { source: "live", event: ev },
        { remoteHost: opts.remoteSelector ?? opts.remoteHost },
      );
      if (classified && shell.appendClassifiedLine(classified, { timestampMs: evTs })) {
        shell.session.tui.requestRender();
      }
    }
  };

  void shell.session.done.then(() => {
    stopped = true;
  });

  const resyncChat = async (ping: ReconnectPing) => {
    const hadControl = shell.hasControl();
    const resyncEpoch = opts.client.connectionEpoch;
    buffering = true;
    earlyBuffer.length = 0;
    try {
      const reopened = await opts.client.request<ChatOpenResult>("chat.open", {
        chatSessionId: chatSession.id,
        control: hadControl ? "take" : "view",
      });

      const fetchedRows: ChatTurnRecord[] = [];
      const throughSeq = reopened.historyThrough ?? syncedThroughSeq;
      let afterSeq: number | null = syncedThroughSeq;
      while (afterSeq !== null && afterSeq < throughSeq) {
        const page: { history: ChatTurnRecord[]; historyNext?: number | null } = await opts.client.request("chat.history", {
          chatSessionId: reopened.session.id,
          afterSeq,
          throughSeq,
        });
        for (const row of page.history ?? []) {
          if (row.seq > syncedThroughSeq) fetchedRows.push(row);
        }
        const next: number | null = page.historyNext ?? null;
        if (next === null || next <= afterSeq) break;
        afterSeq = next;
      }

      if (stopped) return;
      if (opts.client.connected === false || opts.client.connectionEpoch !== resyncEpoch) {
        throw new Error("Disconnected from harnessd");
      }

      const prevDaemonPid = lastDaemonPid;
      const nextDaemonPid = typeof ping.pid === "number" && ping.pid > 0 ? ping.pid : null;
      if (nextDaemonPid !== null) {
        lastDaemonPid = nextDaemonPid;
      }
      // When both pre-disconnect and reconnect daemon PIDs are known, process identity decides
      // whether harnessd actually restarted (a draining daemon with the same PID ended any
      // completed turn itself). Fall back to intent signals only when either PID is unknown.
      const intentRestartEvidence =
        cancelOrigin === "restart" || Boolean(reconnect?.expectingRestart) || reloadingBlocked;
      const daemonRestarted =
        prevDaemonPid !== null && nextDaemonPid !== null
          ? nextDaemonPid !== prevDaemonPid
          : intentRestartEvidence;

      chatSession = reopened.session;
      activeProject = reopened.project ?? activeProject;
      shell.resetControl(reopened.control);

      // 1. Detach the stale live tail BEFORE replaying persisted rows so replay never freezes stale text.
      const prevSnap = shell.transcript.liveTail.snapshot();
      const prevTurnId = activeTurnId;
      const wasActive = sending || activeTurnId !== null;
      const hadLiveAssistantBeforeReplay = turnHasAssistantHeader;
      shell.transcript.liveTail.clear();

      // 2. Reconcile sends strictly by identity (turn ID), never by history text equality.
      // Matching user rows in history only prevent a second user card on turn-ID confirmation
      // or attach a corroborating hint to unconfirmed items without removing them.
      for (const id of [...unconfirmedMeta.keys()]) {
        if (!shell.queue.get(id)) unconfirmedMeta.delete(id);
      }
      const pendingUsersCopy = [...turnRenderedUsers];
      const unmatchedFetchedUsers: string[] = [];
      for (const row of fetchedRows) {
        if (typeof row.seq === "number" && row.seq > 0 && renderedSeqs.has(row.seq)) continue;
        if (row.role !== "user") continue;
        if (pendingUsersCopy.length > 0 && pendingUsersCopy[0]!.content === row.content) {
          pendingUsersCopy.shift();
        } else {
          unmatchedFetchedUsers.push(row.content);
        }
      }

      let unconfirmedTurnNotDelivered = false;
      if (pendingSend) {
        const ps = pendingSend;
        if (reopened.busy && reopened.activeTurnId === ps.turnId) {
          const replayRowIdx = unmatchedFetchedUsers.indexOf(ps.text);
          if (replayRowIdx >= 0) {
            unmatchedFetchedUsers.splice(replayRowIdx, 1);
            confirmPendingSend(ps.turnId, { skipUserCard: true });
          } else {
            confirmPendingSend(ps.turnId);
          }
        } else {
          pendingSend = null;
          shell.queue.markUnconfirmed(ps.itemId);
          unconfirmedMeta.set(ps.itemId, { turnId: ps.turnId, timestampMs: ps.timestampMs });
        }
      }
      for (const item of shell.queue.list()) {
        if (item.state !== "unconfirmed") continue;
        const meta = unconfirmedMeta.get(item.id);
        if (meta?.turnId && reopened.busy && reopened.activeTurnId === meta.turnId) {
          shell.queue.removeById(item.id);
          unconfirmedMeta.delete(item.id);
          const replayRowIdx = unmatchedFetchedUsers.indexOf(item.text);
          if (replayRowIdx >= 0) {
            unmatchedFetchedUsers.splice(replayRowIdx, 1);
          } else {
            shell.transcript.appendUserTurn(item.text, meta.timestampMs);
            turnRenderedUsers.push({ content: item.text, boundaryOrdinal: null });
          }
        } else {
          if (unmatchedFetchedUsers.includes(item.text)) {
            shell.queue.markUnconfirmed(item.id, MATCHING_TRANSCRIPT_HINT);
          }
          if (meta?.turnId && meta.turnId === prevTurnId && !reopened.busy) {
            unconfirmedTurnNotDelivered = true;
          }
        }
      }

      // 3. Reconcile unseen persisted assistant rows against live-frozen text and the detached tail,
      // then replay fetched rows without touching live state.
      const unseenRows: ChatTurnRecord[] = [];
      const seenBatchSeqs = new Set<number>();
      for (const row of fetchedRows) {
        if (typeof row.seq === "number" && row.seq > 0) {
          if (renderedSeqs.has(row.seq) || seenBatchSeqs.has(row.seq)) continue;
          seenBatchSeqs.add(row.seq);
        }
        unseenRows.push(row);
      }

      const liveMatch = wasActive
        ? matchLiveBoundaryRows(unseenRows, turnRenderedTools, turnRenderedUsers, rowToolFingerprint)
        : {
            matches: [],
            skipToolIndices: new Set<number>(),
            skipUserIndices: new Set<number>(),
            remainingLiveTools: [],
            remainingLiveUsers: [...turnRenderedUsers],
          };
      if (wasActive) {
        turnRenderedTools.splice(0, turnRenderedTools.length, ...liveMatch.remainingLiveTools);
        turnRenderedUsers.splice(0, turnRenderedUsers.length, ...liveMatch.remainingLiveUsers);
      }

      const reconciled = reconcileAssistantHistory({
        frozen: wasActive ? turnFrozenSegments : [],
        tail: wasActive ? prevSnap.text : "",
        rows: unseenRows,
        busy: reopened.busy,
        daemonRestarted,
        liveBoundaryMatches: liveMatch.matches,
      });
      if (wasActive) {
        turnFrozenSegments.splice(0, turnFrozenSegments.length, ...reconciled.remainingFrozen);
      }

      const replay =
        unseenRows.length > 0
          ? renderHistoryRows(unseenRows, {
              firstAssistantMeta:
                wasActive && !hadLiveAssistantBeforeReplay ? (prevSnap.modelLabel ?? modelBadge()) : undefined,
              skipUserIndices: liveMatch.skipUserIndices,
              skipToolIndices: liveMatch.skipToolIndices,
              skipAssistantIndices: reconciled.skipIndices,
            })
          : { renderedAssistantCount: 0, renderedToolCount: 0 };
      if (wasActive && replay.renderedAssistantCount > 0) {
        turnHasAssistantHeader = true;
      }
      syncedThroughSeq = Math.max(syncedThroughSeq, throughSeq);

      // 4. Rebuild live tail or settle using reconciled unpersisted tail remainder (R3).
      if (wasActive && !reopened.busy) {
        if (reconciled.tailRemainder) {
          settleTurn(prevTurnId, {
            finalText: reconciled.tailRemainder,
            cancelled: true,
            cancelCause: "restart",
            timestampMs: Date.now(),
            discardLiveText: false,
          });
        } else {
          const persistedTurnOutput =
            hadLiveAssistantBeforeReplay ||
            liveMatch.skipToolIndices.size > 0 ||
            replay.renderedAssistantCount > 0 ||
            replay.renderedToolCount > 0;
          const shouldReportEarlyEnd =
            daemonRestarted || (!unconfirmedTurnNotDelivered && !persistedTurnOutput);
          settleTurn(prevTurnId, {
            cancelled: shouldReportEarlyEnd,
            cancelCause: shouldReportEarlyEnd ? (daemonRestarted ? "restart" : "reconnect") : undefined,
            timestampMs: Date.now(),
            discardLiveText: true,
          });
        }
      } else if (reopened.busy) {
        const sameTurn = prevTurnId !== null && reopened.activeTurnId === prevTurnId;
        if (!sameTurn) resetTurnLiveTrackers();
        activeTurnId = reopened.activeTurnId;
        sending = true;
        // `activePartial` is authoritative for the current post-flush segment (never fall back to cumulative `activeText`).
        const seed = typeof reopened.activePartial === "string" ? reopened.activePartial : "";
        shell.transcript.resyncLiveTurn({
          modelLabel: modelBadge(),
          seedText: seed,
        });
        shell.setStatus(true, "Director responding...");
      } else {
        shell.syncDock();
      }

      appendReconnectReceipts(shell, ping, selfReleaseId, notedMismatchReleases, true);
      buffering = false;
      for (const ev of earlyBuffer.splice(0)) handleChatEvent(ev);
      shell.session.tui.requestRender();
    } catch (err) {
      buffering = false;
      earlyBuffer.length = 0;
      throw err;
    }
  };

  reconnect = installAutoReconnect({
    client: opts.client,
    remoteHost: opts.remoteHost,
    isStopped: () => stopped,
    resync: resyncChat,
    onStatus: (s) => {
      if (s.phase === "reconnecting" || s.phase === "waiting_stopped") {
        shell.setOffline(s.message);
      } else if (s.phase === "restored") {
        reloadingBlocked = false;
        shell.setOffline(null);
        void shell.store.refresh();
        drainQueue();
      } else if (s.phase === "incompatible") {
        incompatibleMessage = s.message;
        incompatibleDraft = shell.dock.editor.getText();
        reconnect.dispose();
        opts.client.close();
        void shell.session.stop();
      }
    },
  });

  // Switch from buffering to live delivery and flush early events
  liveHandler = handleChatEvent;
  buffering = false;
  for (const ev of earlyBuffer.splice(0)) handleChatEvent(ev);

  // Non-blocking startup PID probe (after reconnect is installed and initial history is rendered)
  // so first-reconnect crash detection sees pidChanged without delaying first render or missing a close.
  const startupProbeEpoch = opts.client.connectionEpoch;
  void opts.client
    .request<ReconnectPing>("ping")
    .then((initialPing) => {
      if (
        !stopped &&
        lastDaemonPid === null &&
        opts.client.connected !== false &&
        opts.client.connectionEpoch === startupProbeEpoch &&
        typeof initialPing?.pid === "number" &&
        initialPing.pid > 0
      ) {
        lastDaemonPid = initialPing.pid;
      }
    })
    .catch(() => {
      // Unanswered, rejected, or late startup probes change nothing.
    });

  await shell.store.refresh();
  const action = await shell.waitAndCleanup();
  detachEvents();
  reconnect.dispose();
  if (incompatibleMessage) {
    printIncompatibleExit(incompatibleMessage, incompatibleDraft);
    return { kind: "exit" };
  }
  return action;
}

/* ──────────────────────────── Attached Run TUI ────────────────────────────── */

export async function runNativeScrollbackTui(opts: NativeScrollbackTuiOptions): Promise<TuiExitAction> {
  // Register event listener BEFORE attach so early frames are buffered cleanly!
  const earlyBuffer: DaemonEventFrame[] = [];
  let buffering = true;
  let liveHandler: ((ev: DaemonEventFrame) => void) | null = null;
  const detachEvents = opts.client.onEvent((ev) => {
    if (ev.watchId) return;
    if (buffering) earlyBuffer.push(ev);
    else liveHandler?.(ev);
  });

  let attached: AttachRunResult;
  try {
    attached = await opts.client.request<AttachRunResult>("attach", {
      runId: opts.runId,
      ...(opts.initialTaskId ? { taskId: opts.initialTaskId } : {}),
    });
  } catch (err) {
    detachEvents();
    throw err;
  }

  const runId = attached.run?.id ?? attached.control?.sessionId ?? opts.runId;
  const controlSessionId = attached.control?.sessionId ?? runId;
  const requestedTaskId = opts.initialTaskId?.trim() || null;
  const boundTaskId =
    attached.taskId ??
    (requestedTaskId
      ? (() => {
          const candidates = friendlyIdCandidates(requestedTaskId, "t");
          return attached.tasks?.find((t) => candidates.includes(t.id))?.id ?? requestedTaskId;
        })()
      : null);
  const repoRoot = attached.run?.repoRoot ?? process.cwd();
  let lastEventSeq = 0;
  let reloadingBlocked = false;
  let runQueueDraining = false;
  let incompatibleMessage: string | null = null;
  let incompatibleDraft = "";
  const selfReleaseId = currentRelease().releaseId;
  const notedMismatchReleases = new Set<string>();
  let shell!: ReturnType<typeof createSharedShell>;
  let reconnect!: AutoReconnectHandle;

  const sendRunMessage = async (
    text: string,
  ): Promise<{ outcome: "accepted" | "failed" | "unconfirmed" } | { outcome: "requeue"; reason: ChatQueueReason }> => {
    try {
      if (boundTaskId) {
        const res = await opts.client.request<{ steered?: boolean }>("task.steer", {
          taskId: boundTaskId,
          message: text,
        });
        shell.transcript.appendUserTurn(text);
        shell.transcript.appendReceipt({
          tone: res?.steered ? "ok" : "warn",
          tag: "steered",
          text: res?.steered ? `Sent to ${boundTaskId}` : `${boundTaskId} is not actively running`,
        });
      } else {
        const res = await opts.client.request<{ resumed?: boolean; outcome?: string; message?: string; noteDelivered?: boolean } | null>(
          "run.resume",
          { runId, message: text },
        );
        shell.transcript.appendUserTurn(text);
        // Report what the daemon did: an already-completed or no-op resume does not deliver the guidance.
        if (res?.resumed || res?.outcome === "resumed" || res?.noteDelivered) {
          shell.transcript.appendReceipt({ tone: "ok", tag: "run", text: `Sent guidance to ${runId}` });
        } else {
          const receipt = resumeReceipt(res, runId, opts.remoteSelector ?? opts.remoteHost);
          shell.transcript.appendReceipt({ ...receipt, tag: "run", text: `Guidance not delivered: ${receipt.text}` });
        }
      }
      shell.session.tui.requestRender();
      return { outcome: "accepted" };
    } catch (err) {
      const msg = err instanceof Error ? err.message : String(err);
      if (msg.startsWith("DAEMON_RELOADING: ")) {
        reloadingBlocked = true;
        shell.transcript.appendReceipt({
          glyph: shell.theme.glyphs.cross,
          tone: "danger",
          tag: "error",
          text: "Not sent: harnessd is restarting. Queued for resend.",
        });
        shell.session.tui.requestRender();
        return { outcome: "requeue", reason: "restart" };
      }
      if (isReadOnlyRejection(msg)) {
        shell.transcript.appendReceipt({
          tone: "warn",
          tag: "control",
          text: msg,
        });
        shell.session.tui.requestRender();
        return { outcome: "requeue", reason: "control" };
      }
      if (isPreWriteTransportError(msg)) {
        return { outcome: "requeue", reason: "reconnect" };
      }
      if (isTransportLossError(msg)) {
        shell.transcript.appendReceipt({
          glyph: shell.theme.glyphs.cross,
          tone: "danger",
          tag: "error",
          text: "Connection to harnessd was lost while sending. The message may not have been delivered.",
        });
        shell.session.tui.requestRender();
        return { outcome: "unconfirmed" };
      }
      shell.transcript.appendUserTurn(text);
      shell.transcript.appendReceipt({
        glyph: shell.theme.glyphs.cross,
        tone: "danger",
        tag: "error",
        text: msg,
      });
      shell.session.tui.requestRender();
      return { outcome: "failed" };
    }
  };

  const drainRunQueue = () => {
    if (
      runQueueDraining ||
      !shell.hasControl() ||
      reconnect?.offline ||
      reconnect?.expectingRestart ||
      reloadingBlocked ||
      shell.queue.queuedLength === 0
    ) {
      return;
    }
    runQueueDraining = true;
    void (async () => {
      try {
        while (
          shell.hasControl() &&
          !reconnect?.offline &&
          !reconnect?.expectingRestart &&
          !reloadingBlocked &&
          shell.queue.queuedLength > 0
        ) {
          // Keep item in place in FIFO order while sending; mark queued again on requeue.
          const next = shell.queue.peekNextQueued();
          if (!next) break;
          shell.queue.markSending(next.id);
          shell.syncDock();
          const res = await sendRunMessage(next.text);
          if (res.outcome === "requeue") {
            shell.queue.markQueued(next.id, res.reason);
            shell.syncDock();
            break;
          }
          if (res.outcome === "unconfirmed") {
            shell.queue.markUnconfirmed(next.id);
            shell.syncDock();
            break;
          }
          shell.queue.removeById(next.id);
          shell.syncDock();
          if (
            res.outcome === "failed" &&
            (!shell.hasControl() || reconnect?.offline || reconnect?.expectingRestart || reloadingBlocked)
          ) {
            break;
          }
        }
      } finally {
        runQueueDraining = false;
      }
    })();
  };

  const dispatchRunSubmit = async (text: string): Promise<void> => {
    if (reconnect?.offline || reconnect?.expectingRestart || reloadingBlocked) {
      const reason: ChatQueueReason = reconnect?.offline ? "reconnect" : "restart";
      shell.queue.enqueue(text, { state: "queued", reason });
      shell.syncDock();
      return;
    }
    if (runQueueDraining || shell.queue.queuedLength > 0) {
      shell.queue.enqueue(text, { state: "queued", reason: "after_turn" });
      shell.syncDock();
      drainRunQueue();
      return;
    }
    const item = shell.queue.enqueue(text, { state: "sending", reason: "after_turn" });
    shell.syncDock();
    const res = await sendRunMessage(text);
    if (res.outcome === "requeue") {
      shell.queue.markQueued(item.id, res.reason);
      shell.syncDock();
      return;
    }
    if (res.outcome === "unconfirmed") {
      shell.queue.markUnconfirmed(item.id);
      shell.syncDock();
      return;
    }
    shell.queue.removeById(item.id);
    shell.syncDock();
  };

  shell = createSharedShell({
    mode: "run",
    client: opts.client,
    remoteHost: opts.remoteHost ?? null,
    remoteSelector: opts.remoteSelector ?? null,
    localRemotes: opts.localRemotes,
    repoRoot,
    sessionId: runId,
    runId,
    initialControl: attached.control,
    onControlChanged: (has) => {
      if (has) drainRunQueue();
    },
    terminal: opts.terminal,
    getRightStatus: () => `run ${runId}${boundTaskId ? ` / ${boundTaskId}` : ""}`,
    getIdleBanner: () => `${runId} (${attached.run?.status ?? "active"}) · Ctrl+G Work · /resume · /stop`,
    onUserSubmit: dispatchRunSubmit,
    onCancelActiveTurn: async () => {
      await opts.client.request("run.stop", { runId, reason: "Stopped from TUI" }).catch(() => {});
      return true;
    },
  });

  const runRemotePrefix = opts.remoteHost ? `[REMOTE: ${opts.remoteHost}] ` : "";
  shell.transcript.appendBanner(
    `${runRemotePrefix}Attached Run · ${runId}${boundTaskId ? ` / ${boundTaskId}` : ""}`,
    attached.run?.status ?? "active",
    `Ctrl+G Work · /remotes · /resume · /stop`,
  );
  if (opts.initialNotice) {
    shell.transcript.appendReceipt({ tone: opts.initialNotice.tone, tag: "host", text: opts.initialNotice.text });
  }

  let liveTaskId: string | null = null;
  const flushRunTail = () => {
    const snap = shell.transcript.liveTail.snapshot();
    if (snap.text.trim()) {
      shell.transcript.liveTail.clear();
      shell.transcript.appendAssistantTurn(snap.text, snap.modelLabel || undefined);
    }
    liveTaskId = null;
  };

  const renderEventToTranscript = (ev: EventRecord | DaemonEventFrame) => {
    if ("watchId" in ev && ev.watchId) return;
    if (ev.runId !== runId) return;
    if (boundTaskId && ev.taskId && ev.taskId !== boundTaskId) return;
    if (typeof ev.seq === "number" && ev.seq > 0) {
      if (ev.seq <= lastEventSeq) return;
      lastEventSeq = ev.seq;
    }

    const p = (ev.payload ?? {}) as Record<string, unknown>;
    const who = ev.taskId ?? ev.runId;

    const f = foldAgentEvent(ev);
    if (f) {
      switch (f.kind) {
        case "text":
          if (f.delta) {
            if (liveTaskId && liveTaskId !== who) {
              flushRunTail();
            }
            if (!shell.transcript.liveTail.isActive) {
              shell.transcript.liveTail.begin(who);
            }
            liveTaskId = who;
            shell.transcript.liveTail.appendText(f.delta);
            shell.session.tui.requestRender();
          }
          return;

        case "thought":
          if (f.delta) {
            shell.transcript.liveTail.appendThought(f.delta);
            shell.session.tui.requestRender();
          }
          return;

        case "turn_end":
          flushRunTail();
          shell.session.tui.requestRender();
          return;

        case "tool": {
          if (f.legacy) return;
          const id = f.id ?? `${who}:${String(f.payload.name ?? f.payload.title ?? "tool")}`;
          const detail =
            typeof f.payload.error === "string"
              ? f.payload.error
              : typeof f.payload.result === "string"
                ? firstLine(f.payload.result, 60)
                : typeof f.payload.args === "string"
                  ? firstLine(f.payload.args, 60)
                  : undefined;
          shell.transcript.liveTail.upsertTool({ id, label: `${who}: ${f.label}`, status: f.status, detail });
          if (f.status !== "running") {
            shell.recordRef({
              kind: "tool_call",
              id,
              runId: ev.runId,
              label: `${who} ${f.label}${detail ? `: ${detail}` : ""}`,
              payload: f.payload,
            });
          }
          shell.session.tui.requestRender();
          return;
        }

        case "notice":
          flushRunTail();
          shell.transcript.appendReceipt({
            tone: f.tone,
            glyph: f.glyph ? shell.theme.glyphs[f.glyph] : undefined,
            tag: f.tag.startsWith("quota:") ? f.tag : `${who} ${f.tag}`,
            text: f.text,
          });
          shell.session.tui.requestRender();
          return;
      }
    }

    if (ev.type === "escalation.created") {
      flushRunTail();
      shell.transcript.appendReceipt({
        glyph: shell.theme.glyphs.warn,
        tone: "danger",
        tag: String(p.id ?? p.escalationId ?? "") || "escalation",
        text: String(p.title ?? "Escalation"),
      });
      shell.session.tui.requestRender();
      return;
    }

    if (ev.type === "task.status" || ev.type === "run.status") {
      flushRunTail();
      const status = String(p.to ?? p.status ?? "");
      const ref: EntityRef = ev.taskId
        ? { kind: "task", id: ev.taskId, runId: ev.runId, label: ev.taskId }
        : { kind: "run", id: ev.runId, label: ev.runId };
      shell.recordRef(ref);
      shell.transcript.appendReceipt({
        tone: status === "failed" || status === "blocked" ? "danger" : status === "completed" ? "ok" : "info",
        tag: who,
        text:
          `${ev.type}: ${status}${p.summary ? ` — ${sanitizeLine(String(p.summary))}` : ""}` +
          (ev.type === "run.status" && p.reason ? ` — ${sanitizeLine(String(p.reason))}` : "") +
          (ev.type === "run.status" && status === "stopped" ? ` (resume: pi-harness resume ${ev.runId}${remoteFlag(opts.remoteSelector ?? opts.remoteHost)})` : ""),
        ref,
      });
      shell.session.tui.requestRender();
    }
  };

  // Drain ALL paginated replay events (`attached.replay` + `replay.page` + fragments), aborting immediately on detach
  let closed = false;
  void shell.session.done.then(() => {
    closed = true;
  });

  const handleRunEvent = (ev: DaemonEventFrame) => {
    if (handleDaemonLifecycleEvent(ev, reconnect, shell, false)) return;
    if (ev.type === "session.control_changed") {
      const p = (ev.payload ?? {}) as Record<string, unknown>;
      const sid = typeof p.sessionId === "string" ? p.sessionId : ev.runId;
      if (sid && sid !== controlSessionId && sid !== runId) return;
      shell.applyControl(
        typeof p.controllerClientId === "string" ? p.controllerClientId : null,
        typeof p.controlSeq === "number" ? p.controlSeq : undefined,
      );
      return;
    }
    renderEventToTranscript(ev);
  };

  const resyncRun = async (ping: ReconnectPing) => {
    const hadControl = shell.hasControl();
    const resyncEpoch = opts.client.connectionEpoch;
    buffering = true;
    earlyBuffer.length = 0;
    try {
      const reattached = await opts.client.request<AttachRunResult>("attach", {
        runId,
        ...(boundTaskId ? { taskId: boundTaskId } : {}),
        sinceSeq: lastEventSeq,
        control: hadControl ? "take" : "view",
      });
      attached = reattached;
      shell.resetControl(reattached.control);
      await consumeReplay(
        opts.client,
        reattached,
        { attachmentId: reattached.attachmentId },
        (ev) => renderEventToTranscript(ev),
        () => closed,
      );
      if (closed) return;
      if (opts.client.connected === false || opts.client.connectionEpoch !== resyncEpoch) {
        throw new Error("Disconnected from harnessd");
      }
      liveHandler = handleRunEvent;
      buffering = false;
      for (const ev of earlyBuffer.splice(0)) handleRunEvent(ev);
      appendReconnectReceipts(shell, ping, selfReleaseId, notedMismatchReleases, false);
      shell.session.tui.requestRender();
    } catch (err) {
      buffering = false;
      earlyBuffer.length = 0;
      throw err;
    }
  };

  reconnect = installAutoReconnect({
    client: opts.client,
    remoteHost: opts.remoteHost,
    isStopped: () => closed,
    resync: resyncRun,
    onStatus: (s) => {
      if (s.phase === "reconnecting" || s.phase === "waiting_stopped") {
        shell.setOffline(s.message);
      } else if (s.phase === "restored") {
        reloadingBlocked = false;
        shell.setOffline(null);
        void shell.store.refresh();
        drainRunQueue();
      } else if (s.phase === "incompatible") {
        incompatibleMessage = s.message;
        incompatibleDraft = shell.dock.editor.getText();
        reconnect.dispose();
        opts.client.close();
        void shell.session.stop();
      }
    },
  });

  try {
    try {
      await consumeReplay(
        opts.client,
        attached,
        { attachmentId: attached.attachmentId },
        (ev) => renderEventToTranscript(ev),
        () => closed,
      );
    } catch (err) {
      if (closed || opts.client.closedByUser || opts.client.connected !== false) throw err;
    }

    if (!closed) {
      liveHandler = handleRunEvent;
      if (opts.client.connected !== false) {
        buffering = false;
        for (const ev of earlyBuffer.splice(0)) handleRunEvent(ev);
        await shell.store.refresh();
      }
    }
    const action = await shell.waitAndCleanup();
    if (incompatibleMessage) {
      printIncompatibleExit(incompatibleMessage, incompatibleDraft);
      return { kind: "exit" };
    }
    return action;
  } catch (err) {
    closed = true;
    await shell.session.stop();
    await shell.waitAndCleanup().catch(() => {});
    throw err;
  } finally {
    closed = true;
    detachEvents();
    reconnect.dispose();
  }
}

function isPreWriteTransportError(msg: string): boolean {
  return msg.includes("DaemonClient not connected") || msg.includes("Failed to write request");
}

function isTransportLossError(msg: string): boolean {
  return msg.includes("Disconnected from harnessd") || msg.startsWith("SSH bridge exited (");
}

function isReadOnlyRejection(msg: string): boolean {
  return msg.includes("Session is read-only");
}

function handleDaemonLifecycleEvent(
  ev: DaemonEventFrame,
  reconnect: AutoReconnectHandle,
  shell: ReturnType<typeof createSharedShell>,
  withTimestamp: boolean,
): boolean {
  const p = (ev.payload ?? {}) as Record<string, unknown>;
  const ts = withTimestamp ? sourceTimestampMs(ev.createdAt) : undefined;
  if (ev.type === "daemon.reload") {
    reconnect.noteDaemonEvent(ev);
    const phase = typeof p.phase === "string" ? p.phase : "";
    if (phase === "scheduled") {
      const dueAt = typeof p.dueAt === "number" && Number.isFinite(p.dueAt) ? new Date(p.dueAt).toLocaleTimeString() : "soon";
      if (
        shell.appendClassifiedLine(
          {
            audience: "internal",
            tag: "daemon",
            text: `harnessd restarts for an update at ${dueAt}`,
            tone: "dim",
            glyph: "bullet",
          },
          { ...(withTimestamp ? { timestampMs: ts } : {}) },
        )
      ) {
        shell.session.tui.requestRender();
      }
    } else if (phase === "draining") {
      const toRelease = typeof p.toReleaseId === "string" && p.toReleaseId ? p.toReleaseId : "new";
      shell.transcript.appendReceipt({
        tone: "warn",
        tag: "daemon",
        text: `harnessd is restarting for an update (release ${toRelease}). Messages are queued until it is back.`,
        ...(withTimestamp ? { timestampMs: ts } : {}),
      });
      shell.session.tui.requestRender();
    }
    return true;
  }
  if (ev.type === "daemon.stopping") {
    reconnect.noteDaemonEvent(ev);
    if (p.restart === false) {
      shell.transcript.appendReceipt({
        tone: "warn",
        tag: "daemon",
        text: "harnessd is stopping.",
        ...(withTimestamp ? { timestampMs: ts } : {}),
      });
      shell.session.tui.requestRender();
    }
    return true;
  }
  return false;
}

function appendReconnectReceipts(
  shell: ReturnType<typeof createSharedShell>,
  ping: ReconnectPing,
  selfReleaseId: string,
  notedMismatchReleases: Set<string>,
  withTimestamp: boolean,
): void {
  const nowTs = withTimestamp ? Date.now() : undefined;
  const releaseLabel = ping.releaseId ?? "unknown";
  shell.transcript.appendReceipt({
    glyph: shell.theme.glyphs.check,
    tone: "ok",
    tag: "daemon",
    text: `Reconnected to harnessd (release ${releaseLabel})`,
    ...(withTimestamp ? { timestampMs: nowTs } : {}),
  });
  if (ping.releaseId && ping.releaseId !== selfReleaseId && !notedMismatchReleases.has(ping.releaseId)) {
    notedMismatchReleases.add(ping.releaseId);
    shell.transcript.appendReceipt({
      tone: "warn",
      tag: "daemon",
      text: `harnessd runs release ${ping.releaseId}. This terminal still runs ${selfReleaseId}. Restart it to load the new UI.`,
      ...(withTimestamp ? { timestampMs: nowTs } : {}),
    });
  }
}

function printIncompatibleExit(message: string, draft: string): void {
  console.error(message);
  if (draft.trim()) {
    console.error(`Unsent draft:\n${draft}`);
  }
}

function remoteFlag(remoteHost?: string | null): string {
  return remoteHost ? ` --remote ${remoteHost}` : "";
}

/** Receipt for a run.resume reply: success only when the daemon reports it resumed something. */
function resumeReceipt(
  res: { resumed?: boolean; outcome?: string; message?: string } | null | undefined,
  runId: string,
  remoteSelector?: string | null,
): { tone: "ok" | "info" | "warn"; text: string } {
  const outcome = res?.outcome ?? (res?.resumed ? "resumed" : undefined);
  const message = res?.message ? qualifyRemoteCliHints(res.message.trim(), remoteSelector) : undefined;
  if (outcome === "resumed") return { tone: "ok", text: message || `Resumed ${runId}` };
  if (outcome === "already_active" || outcome === "already_queued" || outcome === "already_completed" || outcome === "waiting") {
    return { tone: "info", text: message || `${runId}: ${outcome.replace(/_/g, " ")}` };
  }
  return { tone: "warn", text: message || `${runId} was not resumed${outcome ? ` (${outcome.replace(/_/g, " ")})` : " (no reply from the daemon)"}` };
}
