import { randomUUID } from "node:crypto";
import { accessSync, closeSync, constants, existsSync, fstatSync, ftruncateSync, lstatSync, mkdirSync, openSync, readSync, realpathSync, statSync, writeFileSync } from "node:fs";
import { open as openFile } from "node:fs/promises";
import { homedir } from "node:os";
import { basename, dirname, isAbsolute, join, relative, resolve, sep } from "node:path";
import { fileURLToPath } from "node:url";
import { attachNotices } from "../advisories/message.js";
import { REJECTIONS, rejection } from "../advisories/rejections.js";
import { buildDirectorSubject } from "../advisories/subject.js";
import type { Subject } from "../advisories/types.js";
import {
  compareSemanticVersions,
  parseClaudeFamilyVersion,
  recommendModelsByTaskKind,
  type CompiledModelEntry,
  type ModelCatalogCompiler,
} from "../catalog/compiler.js";
import { vendorSuccessors } from "../catalog/lifecycle.js";
import { createCodeModeExecutor, effectiveCodeMode } from "../code-mode/index.js";
import type { HarnessConfig } from "../config.js";
import { resolveLaunchRoute } from "../control-plane/launch-route.js";
import { compactTaskHandoff, isReadOnlyKind } from "../control-plane/tools.js";
import { toolsForRole } from "../tool-descriptions/registry.js";
import { findRunDossier, readRunDossier, writeCodeOutput, writeTaskDossier } from "../control-plane/dossiers.js";
import type { AdmissionLane, QueuePositionInput } from "../control-plane/admission-queue.js";
import type { ArtifactRecord, ControlPlaneDb, EscalationRecord, EventRecord, RunRecord } from "../control-plane/db.js";
import {
  RunStartStoppedError,
  type CustomRunnerFactory,
  type HarnessOrchestrator,
  type ResumeRunResult,
  type ResumeTaskResult,
  type SteerTaskResult,
} from "../control-plane/orchestrator.js";
import { directorTaskRunOwner } from "../control-plane/ids.js";
import {
  collectDirectorOpenItems,
  formatDirectorOpenItemsBanner,
  formatForwardedRequest,
  formatUserAnswer,
  formatWaitingOnUserFooter,
  shouldAppendWaitingFooter,
} from "./requests.js";
import { canonicalProjectPath, type ProjectRecord } from "../control-plane/projects.js";
import { buildRunActivitySummary } from "../control-plane/telemetry.js";
import { recordCostInvocation, summarizeCost } from "../cost/ledger.js";
import { timerMatchesGoalSettlement, type TimerFireMeta, type TimerRecord } from "../control-plane/timers.js";
import {
  GoalEngine,
  parseGoalCriterionPatches,
  shouldRunIndependentReview,
  StaleReviewError,
  validateVerifyRef,
  type CriterionEvaluation,
  type GateLocation,
  type GoalAcceptOverrideAudit,
  type GoalAmendmentDelta,
  type GoalBudgets,
  type GoalCriterion,
  type GoalRecord,
  type GoalReviewVerdict,
  type GoalStatus,
  type ReviewerDiagnostics,
  type ReviewerStopReason,
  type VerificationMode,
} from "../goals/engine.js";
import { isAuthoritativeSource, isBlockedPhase, isCurrentClaim, type GoalLiveProgress, type GoalProgressSource } from "../goals/live-progress.js";
import {
  formatChatEventForModel,
  formatChatEventSummary,
  isReviewInvalidated,
  type ChatControlEvent,
} from "../protocol/chat-events.js";
import {
  buildGoalDetailDisplay,
  buildGoalsTableDisplay,
  buildRunActivityDisplay,
  codeExecEventSink,
  deriveGoalVerificationLabel,
  reconcileGoalWithLiveRun,
  summarizeToolDisplay,
  type ToolDisplayPayload,
} from "../protocol/tool-display.js";
import type { QuotaClient } from "../quota/client.js";
import { AcpRunner } from "../runners/acp-runner.js";
import { PiRunner } from "../runners/pi-runner.js";
import type { RunnerCallbacks, RunnerExecutionHandle, ToolDefinition } from "../runners/types.js";
import { ensureDirsUnderRoot } from "../storage/data-dir/fs-utils.js";
import {
  describeMergedRefFallback,
  describeMissingMergedRef,
  mergedRefCandidates,
  type RunNameRef,
} from "../storage/names.js";
import {
  legacyStoragePaths,
  storagePaths,
  type GoalRef,
  type OwnerRef,
  type RunRef,
  type StorageLayout,
  type StoragePaths,
} from "../storage/paths.js";
import { storageText, type WriteNoteTextRoots } from "../storage/text.js";
import { nativeToolsPathDirs, resolveExternalMcpServers } from "../tools/native-tools.js";
import { runGit } from "../worktree/manager.js";
import {
  buildGateActivityEvent,
  detectGitPush,
  goalGateState,
  isShellToolEvent,
  looksLikeGitPush,
  type GoalGate,
} from "./gate-activity.js";
import {
  buildGoalGetResult,
  buildGoalListResult,
  GOAL_GET_LIMITS,
  GOAL_GET_TOOL,
  GOAL_LIST_TOOL,
  parseGoalGetOptions,
  parseGoalListOptions,
  type GoalActiveVerification,
} from "./goal-get.js";
import {
  buildDirectorSystemPrompt,
  DIRECTOR_DIRECT_TOOLS,
  DirectorSessionStore,
  type ChatSessionRecord,
  type ChatTurnRecord,
} from "./session.js";
import { SPACE_PROMPT, spaceExecutor } from "./space.js";
import { SPACE_ID, type WorkFindPage, type WorkFindParams } from "../protocol/daemon-rpc.js";

const READ_FILE_DEFAULT_PAGE_BYTES = 32 * 1024;
// One page must fit a 16 MiB code_exec IPC frame even if JSON escaping expands every byte sixfold.
const READ_FILE_MAX_PAGE_BYTES = 2 * 1024 * 1024;
const READ_FILE_SCAN_BYTES = 1024 * 1024;

function resolvedExtraWriteRoots(config: HarnessConfig): string[] {
  const seen = new Set<string>();
  const resolved: string[] = [];
  for (const raw of config.worktree.extraWriteRoots ?? []) {
    const trimmed = raw.trim();
    if (!trimmed) continue;
    const expanded =
      trimmed === "~"
        ? homedir()
        : trimmed.startsWith("~/")
          ? resolve(homedir(), trimmed.slice(2))
          : resolve(trimmed);
    const canonical = existsSync(expanded) ? realpathSync(expanded) : expanded;
    if (!seen.has(canonical)) {
      seen.add(canonical);
      resolved.push(canonical);
    }
  }
  return resolved;
}

function mergedRefFallbackSentence(): string {
  try {
    return describeMergedRefFallback();
  } catch {
    return describeMergedRefFallback("legacy");
  }
}

function runMergedRefCandidates(run: RunNameRef, layout?: StorageLayout): string[] {
  try {
    return mergedRefCandidates(run, layout);
  } catch {
    return mergedRefCandidates(run, "legacy");
  }
}

function formatMissingMergedRef(run: RunNameRef, latestMergedSha?: string | null, layout?: StorageLayout): string {
  try {
    return describeMissingMergedRef(run, latestMergedSha, layout);
  } catch {
    return describeMissingMergedRef(run, latestMergedSha, "legacy");
  }
}

function writeNoteToolWithRoots(
  tool: ToolDefinition,
  roots: WriteNoteTextRoots,
  layout?: StorageLayout,
): ToolDefinition {
  const text = storageText(layout);
  const schema = tool.inputSchema as { properties?: Record<string, Record<string, unknown>> };
  const pathProp = schema.properties?.path;
  return {
    ...tool,
    description: text.writeNoteTool(roots),
    inputSchema: {
      ...tool.inputSchema,
      ...(schema.properties
        ? {
            properties: {
              ...schema.properties,
              ...(pathProp
                ? {
                    path: {
                      ...pathProp,
                      description: text.writeNotePathParam(roots),
                    },
                  }
                : {}),
            },
          }
        : {}),
    },
  };
}

function formatGateRefSha(location: GateLocation): string {
  const sha7 = location.sha ? location.sha.slice(0, 7) : "unknown";
  return `${location.ref}@${sha7}`;
}

/** Thrown when a failed run's required deterministic gates still fail; the goal goes to a human without a review cycle. */
class FailedRunGatesError extends Error {
  constructor(
    readonly failedIds: string[],
    readonly evidenceTail: string,
    readonly location: GateLocation,
    readonly workersCompleted: boolean,
    readonly completedWorkerCount = 0,
  ) {
    super(
      `required deterministic gate(s) still fail after the run failed (${failedIds.join(", ")}) at ${formatGateRefSha(location)} in ${location.cwd}${evidenceTail ? `: ${evidenceTail}` : ""}`,
    );
    this.name = "FailedRunGatesError";
  }
}

/** Thrown when verification cannot resolve verify_ref or run.baseBranch (and no merged-commit fallback exists). */
class VerifyCheckoutError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "VerifyCheckoutError";
  }
}

export { StaleReviewError };

/** Thrown when the independent Done-Reviewer exhausts its attempts without a structured verdict; no review cycle is consumed. */
export class ReviewerFailedError extends Error {
  constructor(
    readonly attempts: number,
    readonly detail: string,
    readonly attemptFailures: string[] = [],
    readonly diagnostics?: ReviewerDiagnostics,
  ) {
    super(
      `Reviewer failed to return a structured verdict after ${attempts} ${attempts === 1 ? "attempt" : "attempts"}; review cycle not consumed${detail ? `: ${detail}` : ""}`,
    );
    this.name = "ReviewerFailedError";
  }
}

export interface ActiveReviewInfo {
  inflightId: string;
  kind: "review" | "accept";
  goalVersion: number;
  cycle: number;
  phase: "gates" | "reviewer";
  reviewerTaskId: string | null;
  runId: string | null;
  startedAt: number;
  reviewEpoch: number;
}

function formatChangesRequestedSteer(goal: GoalRecord, review: GoalReviewVerdict): string {
  const unmet = review.criteriaResults.filter((c) => !c.passed);
  return [
    `[INDEPENDENT REVIEW #${review.cycle}: CHANGES REQUESTED for ${goal.id} v${review.goalVersion}]`,
    `Summary: ${review.summary}`,
    ...unmet.map((u) => `- ${u.criterionId}: ${u.evidence}${u.remediation ? ` | Fix: ${u.remediation}` : ""}`),
    ...review.blockingIssues.map((b) => `- Blocker: ${b}`),
  ].join("\n");
}

/** Thrown when a review is already in flight for a goal (includes in-flight metadata and wait instructions). */
export class ReviewInProgressError extends Error {
  constructor(
    readonly goalId: string,
    readonly inFlight: ActiveReviewInfo,
    readonly superseded: boolean,
  ) {
    super(
      `Review already in progress for ${goalId}: ${inFlight.inflightId}, ` +
        `reviewer task ${inFlight.reviewerTaskId ?? "none yet"}, ` +
        `goal v${inFlight.goalVersion} cycle ${inFlight.cycle}, phase ${inFlight.phase}. ` +
        `Wait with goal_wait({ goal_id: "${goalId}" }) (blocks until the in-flight review settles) or poll goal_get.`,
    );
    this.name = "ReviewInProgressError";
  }
}

/** Thrown when a review cannot start because maxReviewCycles is exhausted or a max-cycles escalation is open. */
export class ReviewBudgetExhaustedError extends Error {
  constructor(
    readonly goalId: string,
    readonly reason: string,
  ) {
    super(
      `Review budget exhausted for ${goalId}: ${reason}. ` +
        "Amend the goal (goal_amend), accept it with evidence (goal_accept), or re-trigger explicitly with override_review_budget: true.",
    );
    this.name = "ReviewBudgetExhaustedError";
  }
}

/** Thrown when a review is requested while an amendment steer is still unacknowledged; the goal state is left untouched. */
class PendingAmendmentError extends Error {
  constructor(goalId: string, version: number, reason: string) {
    super(`Goal ${goalId} v${version} has an unacknowledged amendment (${reason})`);
    this.name = "PendingAmendmentError";
  }
}

/** Thrown by a wake turn whose event was invalidated before it was persisted or delivered; nothing was written. */
export class StaleWakeEventError extends Error {
  constructor(message = "Wake event invalidated before delivery") {
    super(message);
    this.name = "StaleWakeEventError";
  }
}

export interface AffectedAmendmentTask {
  taskId: string;
  tier: 2 | 3;
  boundVersion: number | null;
  action: "delivered" | "queued" | "refused";
  delivered: boolean;
  mode?: SteerTaskResult["mode"];
  live?: boolean;
  reason?: string;
  scopeHit: string[];
}

export function formatAmendmentDelta(
  goal: Pick<GoalRecord, "id" | "version" | "description" | "nonGoals">,
  delta: GoalAmendmentDelta,
  opts?: {
    boundVersion?: number | null;
    audience?: "orchestrator" | "worker";
    readOnly?: boolean;
    affectedTasksSummary?: string;
  },
): string {
  const audience = opts?.audience ?? "orchestrator";
  const descCap = audience === "worker" ? 1500 : 4000;
  const cap = (text: string, max: number) => (text.length > max ? `${text.slice(0, max)}... [truncated]` : text);
  const header =
    audience === "worker" && opts?.boundVersion != null
      ? `[GOAL AMENDED: ${goal.id} v${delta.fromVersion} -> v${delta.toVersion}] You were started on v${opts.boundVersion}.`
      : `[GOAL AMENDED: ${goal.id} v${delta.fromVersion} -> v${delta.toVersion}]`;

  const workerGuidance = opts?.readOnly
    ? `If the amendment removes or contradicts your assigned work, stop now and call return_task({ status: "completed", partial: true, summary, sources }) naming what you dropped. Otherwise continue against v${goal.version}.`
    : `If the amendment removes or contradicts your assigned work, stop now: commit what is useful and call return_task({ status: "completed", partial: true, summary }) naming what you dropped. Otherwise continue against v${goal.version}.`;

  return [
    header,
    `Rationale: ${delta.rationale}`,
    delta.descriptionMode === "append" && delta.appendedDescription
      ? `Description extended (existing text unchanged). Appended:\n${cap(delta.appendedDescription, descCap)}`
      : null,
    delta.descriptionMode === "replace"
      ? `Description REPLACED (${delta.previousDescriptionLength ?? "?"} -> ${delta.descriptionLength ?? goal.description.length} chars). New description:\n${cap(goal.description, descCap)}\nPrevious description: blackboard goal_contract_v${delta.fromVersion}.`
      : null,
    delta.nonGoalsChanged ? `Non-goals now: ${goal.nonGoals.length ? goal.nonGoals.join("; ") : "(none)"}` : null,
    delta.addedCriteria.length
      ? `Added criteria: ${delta.addedCriteria.map((c) => `${c.id}: ${c.description}`).join("; ")}`
      : null,
    delta.removedCriteriaIds.length ? `Removed criteria: ${delta.removedCriteriaIds.join(", ")}` : null,
    delta.modifiedCriteria.length
      ? `Modified criteria: ${delta.modifiedCriteria.map((c) => `${c.id}: ${c.description}`).join("; ")}`
      : null,
    `Full current contract: blackboard_get({ key: "goal_contract_v${goal.version}" }).`,
    audience === "orchestrator" && opts?.affectedTasksSummary ? opts.affectedTasksSummary : null,
    audience === "worker"
      ? workerGuidance
      : "Reconcile active Tier 2/3 tasks: KEEP unaffected tasks, STEER adjustable tasks, or CANCEL_AND_REPLACE invalidated tasks with cancel_child (especially any marked not delivered).",
  ]
    .filter(Boolean)
    .join("\n");
}

const VERIFY_REF_DESC =
  "Branch, tag, origin/<branch> or SHA whose tree deterministic gates and the Done-Reviewer verify. Set it when the goal's work is pushed to a branch other than the run's base branch, which happens when workers push their own branch instead of merging through the queue. Resolves a local ref first, then origin/<ref>, fetching from origin if needed. Fails if it still does not resolve. Default: the run's base branch.";

const DIRECTOR_REQUEST_TOOLS: readonly string[] = ["send_request", "resolve_request", "list_requests"];

const DIRECTOR_TOOLS: ToolDefinition[] = [
  {
    name: "goal_create",
    description:
      "Draft a structured, versioned Goal Contract with concrete deterministic check commands and behavioral/architectural acceptance criteria. " +
      "Deterministic criteria run as shell commands in a detached `_verify` git worktree that the harness creates and cleans up. " +
      "It checks out verify_ref when set, otherwise the linked run's base branch (the branch the primary checkout had when the run started). " +
      "Without a run or resolvable base branch, commands run in the primary checkout itself, and results say so; the harness never switches the primary checkout's branch or modifies it itself. " +
      "Commands get HARNESS_REPO_ROOT (primary checkout path), HARNESS_VERIFY_REF, HARNESS_VERIFY_SHA, HARNESS_GOAL_ID and HARNESS_GOAL_EVIDENCE_DIR. " +
      "Each gate result records the cwd, ref and SHA it ran at (goal_get reviews[].criteriaResults[].gate).",
    inputSchema: {
      type: "object",
      required: ["title", "description", "criteria"],
      properties: {
        title: { type: "string" },
        description: { type: "string" },
        criteria: {
          type: "array",
          items: {
            type: "object",
            required: ["description", "kind"],
            properties: {
              id: { type: "string" },
              description: { type: "string" },
              kind: { type: "string", enum: ["deterministic", "behavioral", "architectural"] },
              command: { type: "string" },
              required: { type: "boolean" },
            },
          },
        },
        non_goals: { type: "array", items: { type: "string" } },
        max_review_cycles: { type: "number" },
        verification_mode: {
          type: "string",
          enum: ["auto", "none", "deterministic", "independent_review"],
          description:
            "Verification depth chosen by the agent based on risk (default 'auto': runs deterministic checks and only spawns an independent LLM reviewer if required behavioral/architectural criteria exist).",
        },
        verify_ref: { type: "string", description: VERIFY_REF_DESC },
        commit_immediately: { type: "boolean", description: "Start autonomous Tier 1 execution with the selected model" },
        model: { type: "string", minLength: 1, description: "Required for immediate commit. Select from list_models." },
        profile_id: { type: "string" },
        effort: { type: "string" },
      },
    },
  },
  {
    name: "goal_commit",
    description:
      "Commit a draft Goal Contract and launch its autonomous Tier 1 Run-Until-Done Orchestrator. If maxConcurrentGoals is full (and force_start is not set), enqueues the goal cleanly in the unified admission queue at `position` (defaults to back) and starts it automatically as soon as capacity opens. Safe to repeat and never creates a second run: a launching, running or queued goal returns its current state (`outcome`, `runId`, `goalStatus`), and a paused or stopped goal resumes its existing linked run in place.",
    inputSchema: {
      type: "object",
      required: ["goal_id", "model"],
      properties: {
        goal_id: { type: "string" },
        profile_id: { type: "string" },
        model: { type: "string" },
        effort: { type: "string" },
        position: { description: "Optional queue position when at maxConcurrentGoals: 1-based integer (1 = front), 'front', or 'back'." },
        force_start: {
          type: "boolean",
          description: "Emergency override: start immediately bypassing maxConcurrentGoals. Do NOT abuse — use only for urgent work or explicit user requests.",
        },
      },
    },
  },
  {
    name: "queue_list",
    description: "Inspect the unified Goal & Worker admission queue (queued items, 1-based positions, active counts, and live concurrency limits).",
    inputSchema: {
      type: "object",
      properties: {
        lane: { type: "string", enum: ["goal", "worker"], description: "Optional lane filter ('goal' or 'worker')." },
      },
    },
  },
  {
    name: "queue_reorder",
    description: "Move a queued goal or worker to any 1-based position in the unified admission queue ('front', 'back', or integer >= 1).",
    inputSchema: {
      type: "object",
      required: ["target_id", "position"],
      properties: {
        lane: { type: "string", enum: ["goal", "worker"], description: "Queue lane (defaults to 'goal' for goal-* IDs, 'worker' for t-* IDs)." },
        target_id: { type: "string", description: "Queued goal ID (e.g. goal-3) or worker task ID (e.g. t-4)." },
        position: { description: "Target position: 1-based integer (1 = next up), 'front', or 'back'." },
      },
    },
  },
  {
    name: "queue_force_start",
    description:
      "Emergency override: force-start a queued goal or worker immediately bypassing maxConcurrentGoals/maxConcurrentWorkers (and optionally bypassing a quota pause when bypass_quota=true). WARNING: Do NOT abuse — use only for urgent high-priority work or explicit user requests.",
    inputSchema: {
      type: "object",
      required: ["target_id"],
      properties: {
        lane: { type: "string", enum: ["goal", "worker"], description: "Queue lane (auto-detected from goal-* vs t-* ID if omitted)." },
        target_id: { type: "string", description: "Goal ID (e.g. goal-3) or worker task ID (e.g. t-4)." },
        bypass_quota: { type: "boolean", description: "If true, also force-resume a quota-paused goal/worker despite quota exhaustion (use sparingly!)." },
        reason: { type: "string", description: "Brief justification for bypassing the concurrency or quota limit." },
      },
    },
  },
  {
    name: "goal_accept",
    description:
      "Explicit Director acceptance/override for a Goal based on verified evidence (e.g. when a review was obstructed or human approved). Requires a clear reason and concrete, readable evidence_paths (files or directories, e.g. under the goal's evidenceDir; .git, task worktrees and harness-internal state are refused). Required deterministic gates are re-run first and a failure rejects the accept unless override_deterministic is true. If the gate checkout cannot be prepared (e.g. base branch deleted), the accept proceeds and the audit records gatesNotRun. Recorded permanently with an audit trail in goal review history; auto-resolves open escalations.",
    inputSchema: {
      type: "object",
      required: ["goal_id", "reason", "evidence_paths"],
      properties: {
        goal_id: { type: "string" },
        reason: { type: "string", minLength: 1, description: "Explicit rationale for accepting the goal." },
        evidence_paths: {
          type: "array",
          minItems: 1,
          items: { type: "string" },
          description: "Concrete readable file/directory paths proving completion (repo-relative, absolute, or ~/).",
        },
        override_deterministic: {
          type: "boolean",
          description: "Accept even if required deterministic gates still fail (default false). The failing ids are recorded in the audit.",
        },
      },
    },
  },
  {
    name: "steer_task",
    description: "Deliver a live steering message to any running Tier 1/2/3 task across active Goal runs in this workspace.",
    inputSchema: {
      type: "object",
      required: ["task_id", "message"],
      properties: {
        task_id: { type: "string" },
        message: { type: "string" },
      },
    },
  },
  {
    name: "write_note",
    description: storageText().writeNoteTool(),
    inputSchema: {
      type: "object",
      required: ["path", "content", "reason"],
      properties: {
        path: { type: "string", description: storageText().writeNotePathParam() },
        content: { type: "string", description: "Markdown/text content to write." },
        reason: { type: "string", description: "Concise logged reason for writing this note." },
      },
    },
  },
  {
    name: "goal_amend",
    description:
      "Amend an active or draft Goal Contract (vN -> vN+1), invalidating stale reviews and notifying the running Tier 1 Orchestrator with the exact delta. description REPLACES the entire description; use append_description to add instructions while keeping the existing text. add_criteria adds, update_criteria merges by id, remove_criteria_ids removes. Amending supersedes this goal's open verification_failed escalations only; other escalations stay open. Updating only verify_ref is a metadata change (does not bump version, change status, or steer running tasks); call goal_trigger_review to re-run gates. Budget-only changes (max_review_cycles / max_no_progress_cycles) do not bump the version or reset the review cycle; raising a budget answers an open max-cycles or no-progress escalation and continues the goal.",
    inputSchema: {
      type: "object",
      required: ["goal_id", "rationale"],
      properties: {
        goal_id: { type: "string" },
        rationale: { type: "string" },
        title: { type: "string" },
        description: {
          type: "string",
          description:
            "FULL REPLACEMENT of the goal description; anything not repeated here is discarded. A replacement shorter than the current description is rejected unless confirm_replace_description is true. To add instructions use append_description.",
        },
        append_description: {
          type: "string",
          description: "Text appended to the existing description after a blank line; the existing description is kept. Cannot be combined with description.",
        },
        confirm_replace_description: {
          type: "boolean",
          description: "Confirms that description intentionally replaces a longer existing description.",
        },
        add_criteria: { type: "array", items: { type: "object" } },
        update_criteria: {
          type: "array",
          description: "Partial updates merged into existing criteria by id; omitted fields keep their current values. An unknown id is rejected.",
          items: {
            type: "object",
            required: ["id"],
            properties: {
              id: { type: "string", description: "Id of an existing criterion, such as c1." },
              description: { type: "string" },
              kind: { type: "string", enum: ["deterministic", "behavioral", "architectural"] },
              command: { type: "string", description: "Shell command; required when the resulting kind is deterministic." },
              required: { type: "boolean" },
            },
          },
        },
        remove_criteria_ids: { type: "array", items: { type: "string" } },
        non_goals: { type: "array", items: { type: "string" } },
        verify_ref: {
          type: "string",
          description: `${VERIFY_REF_DESC} Pass "" to clear verify_ref and fall back to the run's base branch.`,
        },
        max_review_cycles: {
          type: "number",
          description:
            "Update max Done-Review cycles (non-negative integer). Budget-only changes do not bump version or reset review_cycle; raising above the current cycle answers an open max-cycles escalation and continues an awaiting_human goal.",
        },
        max_no_progress_cycles: {
          type: "number",
          description:
            "Update the no-progress circuit-breaker threshold (positive integer). Budget-only changes do not bump version or reset no_progress_streak; raising above the current streak answers an open no-progress escalation and continues an awaiting_human goal.",
        },
      },
    },
  },
  GOAL_LIST_TOOL,
  {
    name: "project_list",
    description: "List all registered projects on this daemon host with their paths, git status/branch, and active session/goal counts.",
    inputSchema: { type: "object", properties: {} },
  },
  {
    name: "project_switch",
    description:
      "Rebind this chat session to another registered project (by project ID, name, or path), preserving conversation history while switching workspace cwd. " +
      "Takes effect immediately for later tool calls in the same turn. Goals and delegated tasks created earlier stay with the project they were created in.",
    inputSchema: {
      type: "object",
      properties: {
        project: { type: "string", description: "Project ID (e.g. proj-1), name, or path on the daemon host." },
      },
      required: ["project"],
    },
  },
  {
    name: "project_remove",
    description:
      "Unregister a project from this daemon host's local project registry (by project ID, name, or path). Only the registry entry is removed: " +
      "files, chat history, goals, runs and tasks are untouched and stay tied to the path. The project's name, description and default profile/model/effort are lost. " +
      "The path is registered again (with a new ID) the next time a chat is opened or created there. Removing this chat's own project keeps the chat working in the same path.",
    inputSchema: {
      type: "object",
      properties: {
        project: { type: "string", description: "Project ID (e.g. proj-1), name, or path on the daemon host." },
      },
      required: ["project"],
    },
  },
  GOAL_GET_TOOL,
  {
    name: "present_result",
    description:
      "Show one native card or table in the user's chat using a presentation_id from a result in this turn. Select the desired result from a batch and pass its ID directly. The original operation is already complete, and each ID can be used once.",
    inputSchema: {
      type: "object",
      required: ["presentation_id"],
      properties: { presentation_id: { type: "string" } },
    },
  },
  {
    name: "report_goal_progress",
    description:
      "Record live progress, verification status, or checked criterion results on a Goal so the Goals table and detail cards dynamically reflect actual work. Phase 'blocked' means the goal cannot proceed without a human: automatic verification is skipped when its run settles and the Director is woken with the summary and remediation; use it only for genuine blockers. verification_status 'failed' prevents automatic approval of this revision until progress is reported again.",
    inputSchema: {
      type: "object",
      required: ["goal_id", "summary"],
      properties: {
        goal_id: { type: "string" },
        summary: { type: "string" },
        phase: { type: "string" },
        verification_status: { type: "string", enum: ["not_needed", "in_progress", "passed", "failed"] },
        criteria_results: {
          type: "array",
          items: {
            type: "object",
            required: ["criterion_id", "passed", "evidence"],
            properties: {
              criterion_id: { type: "string" },
              passed: { type: "boolean" },
              evidence: { type: "string" },
              remediation: { type: "string" },
            },
          },
        },
      },
    },
  },
  {
    name: "goal_wait",
    description:
      "Event-driven wait for a Goal's linked autonomous run to settle (or raise a P0 escalation) without token polling. Only call when the user explicitly asks to block until completion — normally end your turn after goal_commit so the user stays unblocked and the daemon wakes you automatically. Any new user message immediately unblocks this wait without stopping background subagents.",
    inputSchema: {
      type: "object",
      required: ["goal_id"],
      properties: {
        goal_id: { type: "string" },
        fallback_interval_s: {
          type: "number",
          description: "Optional fallback wakeup interval in seconds in case the run dies silently (default: config.events.fallbackWakeupIntervalSec, 600s).",
        },
      },
    },
  },
  {
    name: "goal_trigger_review",
    description:
      `Verify and settle a Goal at the chosen verification depth (defaults to the Goal's verification_mode: 'auto' runs deterministic checks and only spawns an independent LLM reviewer when required behavioral/architectural criteria exist; 'deterministic' runs checks only; 'none' approves directly). ${mergedRefFallbackSentence()}`,
    inputSchema: {
      type: "object",
      required: ["goal_id"],
      properties: {
        goal_id: { type: "string" },
        verification_mode: { type: "string", enum: ["auto", "none", "deterministic", "independent_review"] },
        summary: { type: "string", description: "Optional concise completion summary when verification_mode is 'none'." },
        override_review_budget: {
          type: "boolean",
          description:
            "Explicitly run an additional review cycle when budgets.maxReviewCycles is reached or a 'Max review cycles reached' escalation is open.",
        },
      },
    },
  },
  {
    name: "goal_pause",
    description: "Pause an active Goal and stop its in-flight execution cleanly without discarding artifacts.",
    inputSchema: {
      type: "object",
      required: ["goal_id"],
      properties: { goal_id: { type: "string" } },
    },
  },
  {
    name: "goal_cancel",
    description: "Cancel a Goal permanently and stop its linked run.",
    inputSchema: {
      type: "object",
      required: ["goal_id"],
      properties: { goal_id: { type: "string" } },
    },
  },
  {
    name: "resolve_escalation",
    description:
      "Resolve one open or acknowledged escalation on a run owned by this chat's goals and record the reason in the audit trail. Works after the run settled or its orchestrator exited. Use it only when the finding is handled or no longer applies. The reason is steered to the run's live orchestrator and to the raising task when it is live; it does not resume the run.",
    inputSchema: {
      type: "object",
      required: ["escalation_id", "reason"],
      properties: {
        escalation_id: { type: "string", description: "Escalation id, such as esc-29." },
        reason: { type: "string", description: "Why the escalation is handled or no longer applies." },
      },
    },
  },
  // The request ledger between the user, this Director, and the lead threads (text and schemas live in the registry).
  ...toolsForRole("director").filter((tool) => DIRECTOR_REQUEST_TOOLS.includes(tool.name)),
  ...toolsForRole("director")
    .filter((tool) => ["spawn_task", "wait_tasks", "wait_children", "cancel_task", "artifact_read"].includes(tool.name))
    .map((tool) => {
      if (tool.name === "spawn_task") {
        return {
          ...tool,
          description:
            "Spawn a read-only Tier 3 research, plan, or verify task. No turn limit. When your turn ends and events.wakeDirectorOnGoalSettle is enabled (default on), the daemon wakes this chat when a task you spawned completes, fails, blocks, or returns for re-scope (not on cancel or quota pause); results you already read with wait_tasks do not wake you again. A task that cannot finish hands back a partial result that says what is done and what remains.",
        };
      }
      if (tool.name === "wait_tasks" || tool.name === "wait_children") {
        return {
          ...tool,
          description: `${tool.description} Waits only within this turn; if you end your turn instead, the daemon wakes this chat only when events.wakeDirectorOnGoalSettle is enabled (default on) and the task completes, fails, blocks, or returns for re-scope (not on cancel or quota pause).`,
        };
      }
      return tool;
    }),
  {
    name: "read_file",
    description: "Read a UTF-8 text file: any workspace file, harness goals, notes, and artifacts, or any other file on this machine that the operator's account can read (absolute or ~/ path). Returns one page (default 32768 bytes, up to 2097152 with max_bytes) that ends on a line boundary when possible. Select lines with start_line and end_line, or page by bytes with offset. When hasMore is true, call again with offset set to nextOffset to continue to end of file. .git internals, task worktrees, and harness-internal state are refused. Binary files and directories are not supported.",
    inputSchema: {
      type: "object",
      required: ["path"],
      properties: {
        path: { type: "string", description: "Workspace-relative, absolute, or ~/ path." },
        start_line: { type: "number", description: "1-based first line to return. Cannot be combined with offset." },
        end_line: { type: "number", description: "1-based last line to return, inclusive. Defaults to as many lines as fit in the page." },
        offset: { type: "number", description: "Byte offset to start from (default 0). Pass the previous result's nextOffset to continue. A negative value counts back from end of file." },
        max_bytes: { type: "number", description: "Page size in bytes (default 32768, maximum 2097152)." },
        max_chars: { type: "number", description: "Optional: trim the page to at most this many UTF-16 characters (minimum 1; never splits a surrogate pair)." },
        exception_reason: { type: "string", description: "Optional note recorded with the read in the session log." },
      },
    },
  },
  {
    name: "kb_search",
    description: "Search the workspace Knowledge Base for architectural invariants, decisions, and gotchas.",
    inputSchema: {
      type: "object",
      properties: { query: { type: "string" }, path_globs: { type: "array", items: { type: "string" } } },
    },
  },
  {
    name: "list_models",
    description:
      "Inspect enabled latest-per-family models with coding rankings, cost/time/task, live subscription quota capacity, recommendedByKind, and any per-session model selection context.",
    inputSchema: { type: "object", properties: { exclude_exhausted: { type: "boolean" } } },
  },
  {
    name: "set_model_selection_context",
    description:
      "Set or clear concise per-session model selection context based on the user's preferences (e.g. using a specific model for a kind of task or utilizing a model family more). Empty by default; returned to users and spawned agents when listing models.",
    inputSchema: {
      type: "object",
      required: ["context"],
      properties: {
        context: {
          type: "string",
          description: "Concise per-session model routing guidance, or an empty string to clear.",
        },
      },
    },
  },
  {
    name: "run_status",
    description:
      "Inspect run and subagent telemetry. Pass the returned presentation_id to present_result to show the Run Activity card.",
    inputSchema: {
      type: "object",
      properties: {
        run_id: { type: "string", description: "Run ID to inspect." },
        goal_id: { type: "string", description: "Goal ID whose linked run should be inspected." },
      },
    },
  },
  {
    name: "steer_run",
    description: "Forward human steering guidance to an active Goal's Tier 1 Orchestrator.",
    inputSchema: {
      type: "object",
      required: ["goal_id", "message"],
      properties: { goal_id: { type: "string" }, message: { type: "string" } },
    },
  },
  {
    name: "resume_task",
    description:
      "Resume a failed, crashed, cancelled, or stopped task in-place (same task ID, artifacts, and a deterministic recovery handoff) instead of spawning a new duplicate task. A Worker keeps its worktree and WIP commits while that worktree still exists; a cancelled Worker's worktree was archived, so it restarts on a fresh worktree from the base branch and the result message names the archived ref. When the task belongs to a goal that does not hold a slot and no goal slot is free, it queues in the goal admission queue instead of bypassing the cap (returning a queued outcome with `queuePosition`; `queue_force_start` is the only bypass). Safe to repeat: a task that is already running, queued or completed returns its current state (`outcome`) and nothing is restarted. Resuming does not reset or impose any turn limit.",
    inputSchema: {
      type: "object",
      required: ["task_id"],
      properties: {
        task_id: { type: "string", description: "Task ID to resume (e.g. t-2)." },
        note: { type: "string", description: "Optional guidance for the resumed task." },
        model: { type: "string", description: "Optional replacement model ID from list_models." },
        effort: { type: "string", description: "Optional reasoning effort override." },
        profile_id: { type: "string", description: "Optional ACP/Pi profile override." },
      },
    },
  },
  {
    name: "resume_run",
    description:
      "Resume a failed, crashed, stopped, quota-paused, or awaiting_human run (or Goal's linked run) in-place, restarting the orchestrator and interrupted tasks with their preserved worktrees/handoffs while keeping completed work untouched. Tasks cancelled by a stop are not revived. When resuming a Goal whose run does not hold a slot and no goal slot is free, it waits in the goal admission queue and returns `outcome: 'queued'` with `queuePosition` (`queue_force_start` is the only bypass). Safe to repeat: an already running run returns its current state (`outcome`).",
    inputSchema: {
      type: "object",
      properties: {
        run_id: { type: "string", description: "Run ID to resume (e.g. run-1)." },
        goal_id: { type: "string", description: "Goal ID whose linked run should be resumed (e.g. goal-1)." },
        note: { type: "string", description: "Optional guidance for resumed tasks." },
      },
    },
  },
  {
    name: "schedule_timer",
    description:
      "Schedule a durable non-blocking timer (survives daemon restarts) to wake the Director after a delay or at an ISO timestamp (e.g. a model quota reset time), optionally pausing a Goal now and auto-resuming it when the timer fires. Work productively by default — use timers for self-pacing around usage/reset limits when instructed by the user or sessionModelContext, or for explicit reminders. End your turn after scheduling so the user stays unblocked.",
    inputSchema: {
      type: "object",
      required: ["reason"],
      properties: {
        delay_seconds: { type: "number", description: "Seconds from now until the timer fires." },
        wake_at: { type: "string", description: "ISO-8601 UTC timestamp to wake at (e.g. quota resetsAt)." },
        reason: { type: "string", description: "Concise description of what to resume or check when the timer fires." },
        goal_id: {
          type: "string",
          description:
            "Goal ID (e.g. goal-1) this timer is bound to. Required for wake_on_event 'goal_settled' and for pause_goal/resume_goal. With 'any' it limits the goal-settlement trigger to this Goal.",
        },
        pause_goal: {
          type: "boolean",
          description: "If true (with goal_id), cleanly pause the Goal now while waiting for the timer.",
        },
        resume_goal: {
          type: "boolean",
          description: "If true (with goal_id), automatically resume the Goal's run when the timer fires.",
        },
        wake_on_event: {
          type: "string",
          enum: ["none", "user_message", "goal_settled", "any"],
          description:
            "Early cancel trigger (default: 'none'). 'user_message': a new user message supersedes the timer. 'goal_settled': requires goal_id; the timer is cancelled when that Goal's run settles, and settlement handling takes over. 'any': a user message, or goal_id settling; without goal_id, ANY Goal of this chat settling.",
        },
      },
    },
  },
  {
    name: "list_timers",
    description: "List pending or recent durable timers for this Director session.",
    inputSchema: {
      type: "object",
      properties: { status: { type: "string", enum: ["pending", "fired", "cancelled"] } },
    },
  },
  {
    name: "cancel_timer",
    description: "Cancel a pending durable timer by ID (e.g. timer-1).",
    inputSchema: {
      type: "object",
      required: ["timer_id"],
      properties: { timer_id: { type: "string" }, reason: { type: "string" } },
    },
  },
  {
    name: "remote_list",
    description: "List configured and connected remote peer hosts, their connection statuses, and queued outbound message counts.",
    inputSchema: { type: "object", properties: {} },
  },
  {
    name: "session_list",
    description: "List active Director chat sessions across this host AND all connected remote peer hosts. Each entry includes a unified `address` (`local:chat-1` or `gpu-box:chat-4`) usable directly in `session_send` and `session_read`.",
    inputSchema: {
      type: "object",
      properties: {
        host: { type: "string", description: "Optional filter: 'local' or a specific remote host alias." },
      },
    },
  },
  {
    name: "session_create",
    description: "Create a new Director chat session on this host or a connected remote peer host (optionally bound to a project on that host).",
    inputSchema: {
      type: "object",
      properties: {
        host: { type: "string", description: "Target host ('local' or a connected remote host alias; defaults to local)." },
        project: {
          type: "string",
          description: "Optional project ID, name, or path on the target host. A local session without one opens in this chat's current workspace.",
        },
        title: { type: "string", description: "Optional session title." },
      },
    },
  },
  {
    name: "session_send",
    description: "Unified cross-session messaging primitive. Send a message to another local session (`chat-2` or `local:chat-2`) or a remote peer host session (`gpu-box:chat-4`). Delivers immediately and wakes the recipient if online, or queues durably in SQLite if the remote host is offline.",
    inputSchema: {
      type: "object",
      required: ["target", "message"],
      properties: {
        target: { type: "string", description: "Target session address: `chat-2`, `local:chat-2`, or `<remote-host>:<chat-id>`." },
        message: { type: "string", description: "Message body to deliver to the target session." },
        expect_reply: { type: "boolean", description: "Set to false when sending a final answer/update so the recipient does not ping-pong back." },
        reply_to_id: { type: "string", description: "Optional message ID being replied to." },
      },
    },
  },
  {
    name: "session_read",
    description: "Read recent transcript turns and peer message history from a local (`chat-2`) or remote (`gpu-box:chat-4`) session.",
    inputSchema: {
      type: "object",
      required: ["target"],
      properties: {
        target: { type: "string", description: "Target session address: `chat-2`, `local:chat-2`, or `<remote-host>:<chat-id>`." },
        limit: { type: "number", description: "Max recent turns to return (default 12, max 50)." },
      },
    },
  },
];

export interface DirectorPeerBridge {
  findWork(input: WorkFindParams): Promise<WorkFindPage>;
  listProjects(host?: string): Promise<unknown>;
  stableAddress(target: string): string;
  listRemotes(): unknown[];
  listSessions(host?: string): Promise<unknown[]>;
  /** `localFallbackRepoRoot` is used only for a local session without a project; it is never sent to a peer. */
  createSession(input: { host?: string; project?: string; title?: string; localFallbackRepoRoot?: string }): Promise<unknown>;
  sendMessage(input: {
    fromSessionId: string;
    target: string;
    body: string;
    expectReply?: boolean;
    replyToId?: string;
  }): Promise<unknown>;
  readSession(input: { target: string; limit?: number }): Promise<unknown>;
}

/** Result of a start-or-resume goal commit; `goal.linkedRunId` is the one run the goal uses. */
export interface GoalCommitResult {
  goal: GoalRecord;
  outcome:
    | "started"
    | "queued"
    | "already_active"
    | "resumed"
    | "already_settled"
    | "already_completed"
    | "nothing_to_resume"
    | "stopped";
  message: string;
  /** Set when the goal's linked run was resumed (or found live) in place. */
  runStatus?: RunRecord["status"];
  resumedTaskIds?: string[];
  queuePosition?: number;
  runResult?: ResumeRunResult;
  taskResult?: ResumeTaskResult;
}

interface QueuedGoalResumeOpts {
  note?: string;
  userMessage?: string;
  trigger?: "manual" | "auto_timer" | "quota_recovered" | "user_timer";
  continueCompleted?: boolean;
  allowCompleted?: boolean;
  allowStopped?: boolean;
  stoppedRunStopSeq?: number;
  goalVersion?: number;
  quotaOnly?: boolean;
  taskId?: string;
  model?: string;
  effort?: string;
  profileId?: string;
}

type QueuedGoalLaunchOpts = {
  profileId?: string;
  model?: string;
  effort?: string;
  resume?: QueuedGoalResumeOpts;
};

/** Stop and pause epochs captured when a commit began; a later /stop, pause or cancel stops its launch. */
interface GoalLaunchFence {
  stop: { global: number; repo: number };
  pauseEpoch: number;
  runId?: string;
  runStopEpoch?: number;
}

interface ChatSelection {
  repoRoot: string;
  projectId?: string | null;
  profileId?: string;
  model?: string | null;
  effort?: string | null;
  title?: string;
}

interface DirectorTurnState {
  subject: Subject;
}

interface ActiveChat {
  abort: AbortController;
  settled: Promise<void>;
  partial: string;
  flushedText: string;
  handle?: RunnerExecutionHandle;
  executor: ReturnType<typeof createCodeModeExecutor>;
  onToolEvent: RunnerCallbacks["onToolEvent"];
  waitInterrupts: Set<(message: string, role: "user" | "system_notice") => void>;
}

/**
 * Tier 0 Interactive Director Runtime + Independent Goal Verification & Done-Review Coordinator.
 * Keeps conversational human UX completely decoupled from Tier 1 autonomous DAG rollovers.
 */
export class DirectorRuntime {
  readonly chats: DirectorSessionStore;
  readonly goals: GoalEngine;
  private activeChats = new Map<string, ActiveChat>();
  private activeReviews = new Map<string, AbortController>();
  private activeReviewInfo = new Map<string, ActiveReviewInfo>();
  private reviewSettledListeners = new Map<string, Set<() => void>>();
  private repoFetchLocks = new Map<string, Promise<void>>();
  private activeReviewerTools = new Map<
    string,
    { tools: ToolDefinition[]; execute: (name: string, args: Record<string, unknown>) => Promise<unknown> }
  >();
  private unsubRunEvents: (() => void) | null = null;
  private unsubGoalQueue: (() => void) | null = null;
  private disposed = false;
  private syncingQueuedProgress = false;
  private wakeHandler: ((chatSessionId: string, event: ChatControlEvent) => void) | null = null;
  private peerBridge: DirectorPeerBridge | null = null;
  private notifiedSettledGoals = new Set<string>();
  /** Open P0 escalations per run whose arrival already woke the Director; consumed only by the blocked settlement they cause. */
  private notifiedP0Escalations = new Map<string, Set<string>>();
  /** Runs whose escalation is being created by a path that wakes the Director itself; skips the P0 wake. */
  private suppressEscalationWakeRuns = new Set<string>();
  /** In-flight launches; joiners receive the launch's actual outcome (started, stopped, already_active ...). */
  private launchingGoals = new Map<string, Promise<GoalCommitResult>>();
  /** Bumped by every explicit goal pause or cancel, so a pause issued during a launch wins over it. */
  private goalPauseEpoch = new Map<string, number>();
  /** Epochs captured when a goal resume was enqueued; any later stop or pause invalidates that queued entry. */
  private queuedResumeEpochs = new Map<string, { runId: string; pauseEpoch: number; runStopEpoch: number }>();
  /** Bumped on amend, pause, cancel, or settled-run resume/relaunch so resumed goals cannot resurrect older review transitions or queued notices. */
  private goalReviewEpoch = new Map<string, number>();

  getReviewInvalidationEpoch(goalId: string): number {
    return this.goalReviewEpoch.get(goalId) ?? 0;
  }

  /** Returns live in-process verification/review metadata for a goal, or null when idle. */
  getActiveVerification(goalId: string): GoalActiveVerification | null {
    const info = this.activeReviewInfo.get(goalId);
    if (!info) return null;
    const goal = this.goals.getGoal(goalId);
    const currentEpoch = this.getReviewInvalidationEpoch(goalId);
    const elapsedMs = Math.max(0, Date.now() - info.startedAt);
    const stale =
      info.reviewEpoch !== currentEpoch || (goal !== null && info.goalVersion < goal.version);
    return {
      inflightId: info.inflightId,
      kind: info.kind,
      phase: info.phase,
      goalVersion: info.goalVersion,
      cycle: info.cycle,
      reviewerTaskId: info.reviewerTaskId,
      runId: info.runId,
      startedAt: info.startedAt,
      elapsedMs,
      reviewEpoch: info.reviewEpoch,
      currentEpoch,
      stale,
    };
  }

  private bumpReviewInvalidationEpoch(goalId: string): void {
    this.goalReviewEpoch.set(goalId, (this.goalReviewEpoch.get(goalId) ?? 0) + 1);
  }
  /**
   * Amendments whose steer has not been acknowledged by the run's Tier 1; recovered once the run settles.
   * `inFlight` marks a live steer still awaiting its answer: a settlement arriving meanwhile is deferred until it resolves.
   */
  private readonly undeliveredAmendments = new Map<
    string,
    { attemptId: number; version: number; steerMsg: string; reason: string; inFlight?: boolean; deferredSettlementEvent?: EventRecord }
  >();
  private nextAmendmentAttemptId = 1;
  private pendingDrainRepos = new Set<string>();
  private pendingDrainAll = false;
  /** Director-spawned task settlements (`id:generation`) already read via wait_tasks/wait_children so they do not wake again. */
  private seenTaskSettlements = new Set<string>();
  /** Pending shell tool calls whose title/args look like `git push`, keyed by `${taskId}:${toolCallId}` (cap 256). */
  private pendingPushCommands = new Map<string, string>();
  /** Gate-activity dedupe keys already delivered (cap 2000). */
  private notifiedGateActivity = new Set<string>();

  constructor(
    private readonly db: ControlPlaneDb,
    private config: HarnessConfig,
    private catalog: ModelCatalogCompiler,
    private quota: QuotaClient,
    private readonly orchestrator: HarnessOrchestrator,
    private readonly customRunnerFactory?: CustomRunnerFactory,
  ) {
    this.chats = new DirectorSessionStore(db.db);
    this.goals = new GoalEngine(
      db.db,
      (id) => {
        this.bumpReviewInvalidationEpoch(id);
        const info = this.activeReviewInfo.get(id);
        const latestGoal = this.goals.getGoal(id);
        if (info && latestGoal && info.goalVersion < latestGoal.version) {
          const eventRunId = latestGoal.linkedRunId ?? info.runId;
          if (eventRunId) {
            this.db.emitEvent(eventRunId, info.reviewerTaskId, "goal.review_superseded", {
              goalId: id,
              inflightId: info.inflightId,
              fromVersion: info.goalVersion,
              toVersion: latestGoal.version,
              reviewerTaskId: info.reviewerTaskId,
            });
          }
        }
        this.activeReviews.get(id)?.abort(new Error("Goal changed during review"));
      },
      config.goals,
      () => {
        // Startup reconciliation frees slots held by settled runs; refresh queued progress and admit waiting goals.
        if (this.disposed) return;
        this.syncQueuedGoalProgress();
        void this.drainGoalQueue().catch(() => {});
      },
      {
        stateDir: config.stateDir,
        onGoalSettled: (goal) => {
          if (!goal.linkedRunId) return;
          this.db.resolveOpenEscalationsForRun(goal.linkedRunId, `Auto-resolved: goal ${goal.id} ${goal.status}`, {
            resolvedBy: "goal_settled",
            goalId: goal.id,
            goalStatus: goal.status,
          });
        },
        onGoalAmended: (goal, delta) => {
          if (!goal.linkedRunId) return [];
          return this.db
            .resolveOpenEscalationsForRun(
              goal.linkedRunId,
              `Superseded by goal ${goal.id} amendment v${delta.fromVersion} -> v${delta.toVersion}: ${delta.rationale.slice(0, 200)}`,
              {
                supersededByAmendment: true,
                resolvedBy: "amendment",
                goalId: goal.id,
                fromVersion: delta.fromVersion,
                toVersion: delta.toVersion,
              },
              { categories: ["verification_failed"] },
            )
            .map((e) => e.id);
        },
      },
      this.storage,
    );
    this.unsubRunEvents = this.db.onEvent((ev) => this.handleControlPlaneEvent(ev));
    this.unsubGoalQueue = this.db.admissionQueue.onChange((lane) => {
      if (!this.disposed && (!lane || lane === "goal")) this.syncQueuedGoalProgress();
    });
    this.db.timers.setOnFire((timer, wakeReason, meta) => {
      void this.handleTimerFired(timer, wakeReason, meta);
    });
  }

  private get storage(): StoragePaths {
    return storagePaths(this.config);
  }

  private ownerRef(repoRoot: string, chatSessionId?: string | null): OwnerRef {
    return { repoRoot, chatSessionId: chatSessionId ?? null };
  }

  private goalRef(goal: Pick<GoalRecord, "repoRoot" | "id" | "chatSessionId" | "linkedRunId">): GoalRef {
    return {
      repoRoot: goal.repoRoot,
      id: goal.id,
      chatSessionId: goal.chatSessionId,
      linkedRunId: goal.linkedRunId,
    };
  }

  /** The goal linked to this run, if any (missing goals table/columns or no row means no partner; other DB errors propagate). */
  private resolveLinkedGoalIdForRun(runId: string): string | null {
    try {
      const row = this.db.db
        .prepare("SELECT id FROM goals WHERE linked_run_id = ? LIMIT 1")
        .get(runId) as { id?: string } | null;
      return row?.id ? String(row.id) : null;
    } catch (err) {
      const msg = err instanceof Error ? err.message : "";
      if (
        /\bno such table:\s*(?:main\.)?goals(?:\b|$)/i.test(msg) ||
        /\bno such column:\s*(?:goals\.)?(?:id|linked_run_id)(?:\b|$)/i.test(msg)
      ) {
        return null;
      }
      throw err;
    }
  }

  private runRef(run: RunRecord, linkedGoalId?: string | null): RunRecord & RunRef {
    const chatSessionId = run.chatSessionId ?? this.db.getRunChatSessionId(run.id);
    const resolvedGoalId = linkedGoalId !== undefined ? linkedGoalId : this.resolveLinkedGoalIdForRun(run.id);
    return { ...run, chatSessionId, linkedGoalId: resolvedGoalId };
  }

  private mapWaitTasksPaths(res: unknown): unknown {
    if (this.storage.layout !== "data-dir" || !isPlainObject(res) || !Array.isArray(res.children)) return res;
    const children = res.children.map((entry) => {
      if (!isPlainObject(entry) || typeof entry.id !== "string") return entry;
      const task = this.db.getTask(entry.id);
      const run = task ? this.db.getRun(task.runId) : null;
      if (!run) return entry;
      const owner = this.runRef(run);
      const mapPath = (p: string) => this.storage.resolveLegacyPath(run.repoRoot, p, owner) ?? p;
      const artifactPaths = Array.isArray(entry.artifact_paths)
        ? entry.artifact_paths.map((p) => (typeof p === "string" ? mapPath(p) : p))
        : entry.artifact_paths;
      const fullSummary =
        isPlainObject(entry.full_summary) && typeof entry.full_summary.path === "string"
          ? { ...entry.full_summary, path: mapPath(entry.full_summary.path) }
          : entry.full_summary;
      return {
        ...entry,
        ...(artifactPaths !== undefined ? { artifact_paths: artifactPaths } : {}),
        ...(fullSummary !== undefined ? { full_summary: fullSummary } : {}),
      };
    });
    return { ...res, children };
  }

  setWakeHandler(handler: (chatSessionId: string, event: ChatControlEvent) => void): void {
    this.wakeHandler = handler;
  }

  setPeerBridge(bridge: DirectorPeerBridge): void {
    this.peerBridge = bridge;
  }

  hasActiveReviewer(taskId: string): boolean {
    return this.activeReviewerTools.has(taskId);
  }

  async executeReviewerMcpTool(taskId: string, name: string, args: Record<string, unknown>): Promise<unknown> {
    const entry = this.activeReviewerTools.get(taskId);
    if (!entry) throw new Error(`No active Done-Reviewer tool executor for ${taskId}`);
    if (name === "__list_tools") return entry.tools;
    return await entry.execute(name, args);
  }

  dispose(): void {
    this.disposed = true;
    this.unsubRunEvents?.();
    this.unsubRunEvents = null;
    this.unsubGoalQueue?.();
    this.unsubGoalQueue = null;
    for (const [chatId, active] of [...this.activeChats.entries()]) {
      active.abort.abort(new Error("Daemon shutting down"));
      void active.handle?.cancel("daemon_shutdown").catch(() => {});
      this.activeChats.delete(chatId);
    }
    for (const [goalId, abort] of [...this.activeReviews.entries()]) {
      abort.abort(new Error("Daemon shutting down"));
      this.activeReviews.delete(goalId);
      this.activeReviewInfo.delete(goalId);
      this.notifyReviewSettled(goalId);
    }
    this.activeReviewerTools.clear();
  }

  private async handleTimerFired(timer: TimerRecord, wakeReason: string, meta?: TimerFireMeta): Promise<void> {
    if (timer.ownerKind === "task") {
      // A timer awaited via wait_timer delivers its wakeup through the wait_timer tool result;
      // steering the task would race with that in-flight tool call.
      if (meta?.deliveredToWaiter) return;
      // Deliver scheduled timer wakeup to the owning Tier 1/2 agent
      const msg = `[SCHEDULED TIMER ${timer.id} FIRED (${wakeReason})]: ${timer.reason}`;
      await this.orchestrator.steerTask(timer.ownerId, msg).catch(() => {});
      return;
    }
    if (timer.ownerKind !== "chat") return;
    let resumedGoal = false;
    if (timer.resumeGoal && timer.goalId) {
      try {
        const g = this.goals.getGoal(timer.goalId);
        if (g && g.status === "paused") {
          const commitRes = await this.commitGoalDetailed(g.id, { trigger: "user_timer" });
          resumedGoal = commitRes.outcome === "started" || commitRes.outcome === "resumed";
        }
      } catch {
        resumedGoal = false;
      }
    }
    const event: ChatControlEvent = {
      kind: "timer.fired",
      timerId: timer.id,
      reason: timer.reason,
      wakeReason,
      ...(timer.goalId ? { goalId: timer.goalId } : {}),
      ...(resumedGoal ? { resumedGoal: true } : {}),
    };
    this.wakeHandler?.(timer.ownerId, event);
  }

  /**
   * Hands text to a lead thread: steered into its live session, or, when it has ended its turn, resumed in place
   * with the text as its resume note (through goal admission when the goal no longer holds a slot).
   */
  private async deliverToLead(leadTaskId: string, text: string): Promise<{ delivered: boolean; mode: string; detail?: string }> {
    const task = this.db.getTask(leadTaskId);
    if (!task) return { delivered: false, mode: "unknown_task" };
    const steer = await this.orchestrator.steerTaskDetailed(task.id, text).catch(() => null);
    if (steer?.steered) return { delivered: true, mode: steer.mode };
    try {
      this.assertRunGoalNotTerminal(task.runId);
      const goal = this.goalForRun(task.runId);
      if (!goal || this.isGoalOccupyingSlot(goal)) {
        const priorRunStatus = this.orchestrator.getEffectiveRun(task.runId)?.status;
        const res = await this.orchestrator.resumeTaskDetailed(task.id, { allowCompleted: true, note: text });
        this.onRunResumed(res.task.runId, priorRunStatus, res.outcome === "resumed");
        const delivered = res.outcome === "resumed" || res.noteDelivered === true;
        return { delivered, mode: `resume:${res.outcome}`, ...(delivered ? {} : { detail: res.message }) };
      }
      const res = await this.commitGoalDetailed(goal.id, { resumeTaskId: task.id, allowCompleted: true, continueCompleted: true, note: text });
      const delivered = res.outcome === "resumed" || res.taskResult?.outcome === "resumed" || res.taskResult?.noteDelivered === true;
      return { delivered, mode: `goal:${res.outcome}`, ...(delivered ? {} : { detail: res.message }) };
    } catch (err) {
      return { delivered: false, mode: "failed", detail: (err instanceof Error ? err.message : String(err)).slice(0, 300) };
    }
  }

  private goalForRun(runId: string): GoalRecord | null {
    const row = this.db.db
      .prepare("SELECT id FROM goals WHERE linked_run_id = ? ORDER BY updated_at DESC LIMIT 1")
      .get(runId) as { id: string } | undefined;
    return row ? this.goals.getGoal(row.id) : null;
  }

  /**
   * Keeps a goal's status in sync when its linked run resumes on any path (quota auto/manual resume,
   * run.resume, resume_task). Uses the raw DB run row rather than getEffectiveRun because quota.run_resumed
   * and task.resumed fire right before launchTaskLoop registers the task in memory; syncQueuedGoalProgress
   * is deferred by the caller to a microtask once the task is live.
   */
  private syncGoalWithResumedRun(runId: string, why: string): void {
    const goal = this.goalForRun(runId);
    if (!goal) return;
    if (goal.status !== "awaiting_human" && goal.status !== "paused") return;
    const rawRun = this.db.getRun(runId);
    if (!rawRun || (rawRun.status !== "active" && rawRun.status !== "paused_quota")) return;
    this.goals.setStatus(goal.id, "executing", `Linked run resumed (${why})`);
    this.bumpReviewInvalidationEpoch(goal.id);
    this.db.admissionQueue.remove("goal", goal.id);
  }

  private notifyGateActivity(
    runId: string,
    dedupeKey: string,
    buildEvent: (goal: GoalRecord, gate: GoalGate) => ChatControlEvent,
  ): void {
    if (this.notifiedGateActivity.has(dedupeKey)) return;
    const goal = this.goalForRun(runId);
    if (!goal?.chatSessionId) return;
    const gate = goalGateState(goal, this.db.listEscalations(runId, "unresolved"));
    if (!gate) return;
    if (this.notifiedGateActivity.size >= 2000) {
      const oldest = this.notifiedGateActivity.values().next().value;
      if (oldest !== undefined) this.notifiedGateActivity.delete(oldest);
    }
    this.notifiedGateActivity.add(dedupeKey);
    const event = buildEvent(goal, gate);
    if (this.wakeHandler && this.config.events?.wakeDirectorOnGoalSettle) {
      this.wakeHandler(goal.chatSessionId, event);
    } else {
      this.chats.appendTurn(
        goal.chatSessionId,
        "system_notice",
        formatChatEventSummary(event),
        undefined,
        event,
      );
    }
  }

  private handleControlPlaneEvent(ev: EventRecord): void {
    // Goal settlement and queue admission always run; only Director wakeups are gated by this setting.
    const wakeOnSettle = Boolean(this.config.events?.wakeDirectorOnGoalSettle);

    // Wake any subagent task timers waiting early on a child settlement, and wake the owning Director chat
    // when a Director-spawned Tier 3 task settles.
    if (ev.type === "task.status" && ev.taskId) {
      const payload = ev.payload as { to?: string; status?: string } | null;
      const st = String(payload?.to ?? payload?.status ?? "");
      if (st === "cancelled") {
        this.invalidateQueuedResumeForTask(ev.taskId);
      }
      if (["completed", "failed", "cancelled", "blocked", "returned_for_rescope", "paused_quota"].includes(st)) {
        const child = this.db.getTask(ev.taskId);
        if (child?.parentId) {
          this.db.timers.triggerEarly(
            (t) =>
              t.ownerKind === "task" &&
              t.ownerId === child.parentId &&
              (t.wakeOnEvent === "child_settled" || t.wakeOnEvent === "any"),
            `child_settled:${child.id}`,
          );
        }
        if (
          wakeOnSettle &&
          child &&
          child.tier === 3 &&
          (st === "completed" || st === "failed" || st === "blocked" || st === "returned_for_rescope")
        ) {
          const owner = directorTaskRunOwner(ev.runId);
          if (owner && !this.seenTaskSettlements.has(`${child.id}:${child.generation}`)) {
            const handoffRun = this.db.getRun(child.runId);
            const handoff = compactTaskHandoff(
              child,
              [],
              handoffRun
                ? { repoRoot: handoffRun.repoRoot, chatSessionId: this.runRef(handoffRun).chatSessionId, storage: this.storage }
                : undefined,
            );
            const summary = (handoff.summary ?? child.summary ?? "").replace(/\s+/g, " ").trim().slice(0, 300);
            this.wakeHandler?.(owner, {
              kind: "task.settled",
              taskId: child.id,
              generation: child.generation,
              runId: ev.runId,
              title: child.title,
              status: st,
              summary,
              ...("partial" in handoff && handoff.partial ? { partial: true } : {}),
            });
          }
        }
      }
    }

    // Gate-activity: notify the Director when a gated goal's run spawns a Tier 2 worker or pushes to a remote.
    // Tier 3 spawn_task calls are intentionally not counted as worker_spawned (read-only scouts / worker sub-steps).
    // Paths deliberately not covered (design 1.3): deterministic gate commands run by the Director in a `_verify`
    // worktree (Director-configured, not orchestrator activity) and remote pushes made outside the harness.
    if (ev.type === "task.created" && ev.taskId) {
      if (directorTaskRunOwner(ev.runId) !== null) return;
      const p = ev.payload as { tier?: number; kind?: string; title?: string } | null;
      if (p?.tier === 2 && p?.kind === "worker") {
        this.notifyGateActivity(ev.runId, `spawn:${ev.taskId}`, (goal, gate) =>
          buildGateActivityEvent(goal, gate, "worker_spawned", {
            runId: ev.runId,
            taskId: ev.taskId!,
            taskTier: 2,
            ...(typeof p.title === "string" && p.title ? { title: p.title } : {}),
          }),
        );
      }
      return;
    }

    if (ev.type === "agent.tool" && ev.taskId) {
      if (directorTaskRunOwner(ev.runId) !== null) return;
      const p = ev.payload as {
        id?: string;
        name?: string;
        kind?: string;
        status?: string;
        title?: string;
        args?: unknown;
        result?: unknown;
        error?: unknown;
        denied?: unknown;
      } | null;
      if (!p || typeof p.status !== "string") return;
      const callId = typeof p.id === "string" && p.id ? p.id : null;
      const cacheKey = callId ? `${ev.taskId}:${callId}` : null;
      const rawTitle = typeof p.title === "string" ? p.title.trim() : "";
      const titleCmdText = rawTitle.replace(/^(?:bash|sh|zsh|shell|terminal|execute|run)(?::\s+|\s+(?=(?:[A-Za-z_]\w*=\S*\s+)*(?:\/\S*\/)?git\b))/i, "");
      const argsText =
        typeof p.args === "string" ? p.args : p.args && typeof p.args === "object" ? JSON.stringify(p.args) : "";
      const ownText = [argsText, titleCmdText].filter(Boolean).join("\n");
      const stringifyOutput = (v: unknown): string | undefined =>
        typeof v === "string" ? v : v && typeof v === "object" ? JSON.stringify(v) : undefined;
      const hasExplicitNonShellKind = typeof p.kind === "string" && p.kind.trim().length > 0 && !isShellToolEvent(p);

      if (p.status === "pending" || p.status === "in_progress") {
        if (!isShellToolEvent(p)) return;
        if (cacheKey && ownText && looksLikeGitPush(ownText)) {
          if (this.pendingPushCommands.has(cacheKey)) {
            this.pendingPushCommands.delete(cacheKey);
          } else if (this.pendingPushCommands.size >= 256) {
            const oldest = this.pendingPushCommands.keys().next().value;
            if (oldest !== undefined) this.pendingPushCommands.delete(oldest);
          }
          this.pendingPushCommands.set(cacheKey, ownText);
        }
        return;
      }

      if (p.status === "failed" || p.status === "error" || p.status === "cancelled") {
        const cachedText = cacheKey ? this.pendingPushCommands.get(cacheKey) : undefined;
        if (cacheKey) this.pendingPushCommands.delete(cacheKey);
        if (p.status === "cancelled" || p.denied || hasExplicitNonShellKind) return;
        if (!cachedText && !isShellToolEvent(p)) return;
        const commandText = ownText && looksLikeGitPush(ownText) ? ownText : cachedText ?? ownText;
        if (!commandText || !looksLikeGitPush(commandText)) return;
        const failureText = [stringifyOutput(p.result), stringifyOutput(p.error)].filter(Boolean).join("\n");
        if (!failureText) return;
        const push = detectGitPush(commandText, failureText);
        if (!push || !push.confirmed) return;
        const taskTier = this.db.getTask(ev.taskId)?.tier ?? 2;
        const toolCallId = callId ?? String(ev.seq);
        const dedupeKey = `push:${ev.taskId}:${toolCallId}`;
        this.notifyGateActivity(ev.runId, dedupeKey, (goal, gate) =>
          buildGateActivityEvent(goal, gate, "remote_push", {
            runId: ev.runId,
            taskId: ev.taskId!,
            taskTier,
            command: push.command,
            remote: push.remote,
            refs: push.refs,
            confirmed: push.confirmed,
            toolCallId,
          }),
        );
        return;
      }

      if (p.status === "completed") {
        const cachedText = cacheKey ? this.pendingPushCommands.get(cacheKey) : undefined;
        if (cacheKey) this.pendingPushCommands.delete(cacheKey);
        if (hasExplicitNonShellKind || (!cachedText && !isShellToolEvent(p))) return;
        const commandText = ownText && looksLikeGitPush(ownText) ? ownText : cachedText ?? ownText;
        if (!commandText || !looksLikeGitPush(commandText)) return;
        const resultText = stringifyOutput(p.result);
        const push = detectGitPush(commandText, resultText);
        if (!push) return;
        const taskTier = this.db.getTask(ev.taskId)?.tier ?? 2;
        const toolCallId = callId ?? String(ev.seq);
        const dedupeKey = `push:${ev.taskId}:${toolCallId}`;
        this.notifyGateActivity(ev.runId, dedupeKey, (goal, gate) =>
          buildGateActivityEvent(goal, gate, "remote_push", {
            runId: ev.runId,
            taskId: ev.taskId!,
            taskTier,
            command: push.command,
            remote: push.remote,
            refs: push.refs,
            confirmed: push.confirmed,
            toolCallId,
          }),
        );
      }
      return;
    }

    // Request ledger: a lead asked the user, sent work back, or decided a forwarded request. The owning Director chat
    // is woken for everything it must act on or relay; an accepted or delegated request is only recorded.
    if (ev.type === "thread.request") {
      const p = ev.payload as { requestId?: string; phase?: string; outcome?: string; routedRequestId?: string } | null;
      const request = p?.requestId ? this.db.threads.getRequest(p.requestId) : null;
      if (!request?.chatSessionId || !this.chats.getSession(request.chatSessionId)) return;
      const outcome = p?.outcome;
      const event: ChatControlEvent = {
        kind: "thread.request",
        requestId: request.id,
        requestKind: request.kind,
        phase: p?.phase === "triaged" ? "triaged" : "created",
        ...(outcome === "accepted" || outcome === "delegated" || outcome === "answered" || outcome === "declined" ? { outcome } : {}),
        goalId: request.goalId,
        runId: request.runId,
        taskId: request.taskId,
        title: request.title,
        body: request.body.slice(0, 2000),
        ...(request.resolution ? { resolution: request.resolution.slice(0, 2000) } : {}),
        ...(typeof p?.routedRequestId === "string" ? { routedRequestId: p.routedRequestId } : {}),
      };
      const informational = outcome === "accepted" || outcome === "delegated";
      if (this.wakeHandler && wakeOnSettle && !informational) {
        this.wakeHandler(request.chatSessionId, event);
      } else {
        this.chats.appendTurn(request.chatSessionId, "system_notice", formatChatEventSummary(event), undefined, event);
      }
      return;
    }

    // Record bucket-owner escalations on their Director chat, and wake Director on P0 escalations for linked Goals
    if (ev.type === "escalation.created") {
      const p = ev.payload as {
        id?: string;
        severity?: string;
        category?: string;
        title?: string;
        fromTaskId?: string;
        toTaskId?: string | null;
      } | null;
      const bucketSessionId = directorTaskRunOwner(ev.runId);
      if (bucketSessionId && p?.toTaskId) {
        const owner = this.db.listTasks(ev.runId, { parentId: null })[0];
        if (owner && p.toTaskId === owner.id && this.chats.getSession(bucketSessionId)) {
          const escId = String(p.id ?? "unknown");
          const sev = String(p.severity ?? "P1");
          const cat = p.category ? `/${p.category}` : "";
          const from = String(p.fromTaskId ?? ev.taskId ?? "unknown");
          const title = String(p.title ?? "Escalation raised");
          this.chats.appendTurn(
            bucketSessionId,
            "system_notice",
            `Escalation ${escId} [${sev}${cat}] from ${from}: ${title} (close with resolve_escalation).`,
          );
        }
      }
      if (!wakeOnSettle) return;
      // The caller creating this escalation wakes the Director itself (blocked settle or review transition).
      if (this.suppressEscalationWakeRuns.has(ev.runId)) return;
      if (p?.severity !== "P0") return;
      const row = this.db.db
        .prepare("SELECT id FROM goals WHERE linked_run_id = ? ORDER BY updated_at DESC LIMIT 1")
        .get(ev.runId) as { id: string } | undefined;
      if (!row) return;
      const goal = this.goals.getGoal(row.id);
      if (!goal?.chatSessionId || ["achieved", "cancelled"].includes(goal.status)) return;
      const openEsc = this.db.listEscalations(ev.runId, "open");
      // This wake already reports the P0; a "failed" settlement blocked on this escalation must not wake again.
      // Only that settlement is matched: no generic settlement is marked processed.
      if (p.id) {
        const ids = this.notifiedP0Escalations.get(ev.runId) ?? new Set<string>();
        ids.add(String(p.id));
        this.notifiedP0Escalations.set(ev.runId, ids);
      }
      // An escalation is not a settlement: report the run's real status (a plain read; getEffectiveRun reconciles and emits).
      this.wakeHandler?.(goal.chatSessionId, {
        kind: "goal.escalated",
        goalId: goal.id,
        goalVersion: goal.version,
        goalTitle: goal.title,
        runId: ev.runId,
        runStatus: this.db.getRun(ev.runId)?.status ?? "unknown",
        escalationId: String(p.id ?? "unknown"),
        severity: "P0",
        title: p.title ?? "human input required",
        openEscalations: openEsc.length,
      });
      return;
    }

    if (ev.type === "quota.run_paused") {
      if (!wakeOnSettle) return;
      const p = ev.payload as { mode?: string; reason?: string } | null;
      if (p?.mode !== "manual") return;
      const row = this.db.db
        .prepare("SELECT id FROM goals WHERE linked_run_id = ? ORDER BY updated_at DESC LIMIT 1")
        .get(ev.runId) as { id: string } | undefined;
      if (!row) return;
      const goal = this.goals.getGoal(row.id);
      if (!goal?.chatSessionId || ["achieved", "cancelled", "paused"].includes(goal.status)) return;
      this.wakeHandler?.(goal.chatSessionId, {
        kind: "goal.settled",
        goalId: goal.id,
        goalVersion: goal.version,
        goalTitle: goal.title,
        runId: ev.runId,
        runStatus: "stopped",
        openEscalations: this.db.listEscalations(ev.runId, "open").length,
        detail: `paused_quota (manual): ${p.reason ?? this.orchestrator.getRunQuotaStatus(ev.runId)?.reason ?? "quota limit reached"}`,
        cause: "quota_paused",
      });
      return;
    }

    if (ev.type === "quota.run_resumed" || ev.type === "run.resumed" || ev.type === "task.resumed") {
      const payload = ev.payload as { trigger?: string } | null;
      const why =
        ev.type === "quota.run_resumed"
          ? `quota:${payload?.trigger ?? "resumed"}`
          : ev.type === "run.resumed"
            ? `run:${payload?.trigger ?? "resumed"}`
            : "task.resumed";
      this.syncGoalWithResumedRun(ev.runId, why);
      // The run may already have been active, so no run.status event refreshes queued progress.
      // Deferred like the run.status case below because launchTaskLoop runs right after the event.
      queueMicrotask(() => this.syncQueuedGoalProgress());
      return;
    }
    if (ev.type !== "run.status") return;
    const status = String((ev.payload as { status?: string } | null)?.status ?? "");
    const cause = (ev.payload as { cause?: string } | null)?.cause;
    if (status === "active" || status === "paused_quota") {
      // A resumed run can settle again with the same goal version; let that settlement through.
      if (status === "active") {
        for (const key of this.notifiedSettledGoals) if (key.includes(`:${ev.runId}:`)) this.notifiedSettledGoals.delete(key);
        this.notifiedP0Escalations.delete(ev.runId);
      }
      // Deferred: a resume reactivates the run before its task is relaunched, and counting slots
      // in between would derive the run as settled again from its not-yet-live tasks.
      queueMicrotask(() => this.syncQueuedGoalProgress());
      return;
    }
    if (status !== "completed" && status !== "failed" && status !== "stopped") return;

    // Find any active Goal linked to this run and either run deterministic verification automatically
    // or wake its owning Director session!
    const row = this.db.db
      .prepare("SELECT id FROM goals WHERE linked_run_id = ? ORDER BY updated_at DESC LIMIT 1")
      .get(ev.runId) as { id: string } | undefined;
    if (!row) return;
    const goal = this.goals.getGoal(row.id);
    if (!goal) return;
    if (status === "stopped") {
      const stopReason = (ev.payload as { reason?: string } | null)?.reason?.trim() || "Run stopped";
      this.invalidateQueuedResumeForRun(ev.runId, stopReason);
    }
    if (["achieved", "cancelled", "paused"].includes(goal.status)) this.undeliveredAmendments.delete(goal.id);
    if (["achieved", "cancelled", "paused", "verifying", "reviewing"].includes(goal.status)) return;
    // While a review (even an aborted one still unwinding) owns this goal's review slot for this run,
    // defer settlement consumption so verifyAndReviewGoal's finally block replays it without burning its dedupe key.
    const activeReview = this.activeReviewInfo.get(goal.id);
    if (this.activeReviews.has(goal.id) && activeReview?.kind === "review" && activeReview.runId === ev.runId) {
      return;
    }

    // Cancel this chat's timers whose settlement subscription covers this goal (we're handling settlement now).
    // A timer bound to a Goal matches only that Goal; only an unbound `any` timer matches every Goal of the chat.
    // Timers are cancelled only when settlement wakes are enabled; otherwise the timer remains the chat's wake.
    if (wakeOnSettle && goal.chatSessionId) {
      for (const t of this.db.timers.list({ ownerKind: "chat", ownerId: goal.chatSessionId, status: "pending" })) {
        if (timerMatchesGoalSettlement(t, goal)) {
          this.db.timers.cancel(t.id, `goal_settled:${goal.id}`);
        }
      }
    }

    // An explicit blocker (blocked phase or blocked task) goes to a human without running verification gates.
    const blocker =
      (status === "completed" || status === "failed") && goal.status === "executing" && cause !== "daemon_restart"
        ? this.detectExplicitBlocker(goal, ev.runId)
        : null;

    // The run settled on a contract its Tier 1 never acknowledged: relaunch it on the amendment instead of verifying stale work.
    // Checked before deduplication so the relaunched run's own settlement (same key) still counts as a first notice.
    const pendingAmend = this.undeliveredAmendments.get(goal.id);
    if (
      pendingAmend &&
      pendingAmend.version === goal.version &&
      goal.status === "executing" &&
      !blocker &&
      cause !== "daemon_restart" &&
      (status === "completed" || status === "failed")
    ) {
      // A live steer still awaiting its answer decides: accepted replays this settlement, refused relaunches Tier 1.
      if (pendingAmend.inFlight) pendingAmend.deferredSettlementEvent = ev;
      else queueMicrotask(() => void this.recoverUndeliveredAmendment(goal.id, goal.version).catch(() => {}));
      return;
    }

    const dedupeKey = `${goal.id}:v${goal.version}:c${goal.reviewCycle}:${ev.runId}:${status}`;
    // Deduplicates verification launches and wakeups only; slot hand-off and queue admission always run.
    // A settlement blocked on a P0 whose arrival already woke the Director is reported by that wake.
    const notifiedP0 = this.notifiedP0Escalations.get(ev.runId);
    // Matched by identity: every escalation actually blocking the run must be a P0 already reported, so an unrelated
    // open P0 never hides a distinct blocking escalation.
    const blockedOnNotifiedP0 =
      status === "failed" && cause === "blocked_escalation" && Boolean(notifiedP0) &&
      (() => {
        const blockedIds = new Set(
          this.db
            .listTasks(ev.runId)
            .filter((t) => t.profileId !== "director" && (t.status === "blocked" || t.status === "returned_for_rescope"))
            .map((t) => t.id),
        );
        const blocking = this.db.listEscalations(ev.runId, "open").filter((e) => e.blocking && blockedIds.has(e.fromTaskId));
        return blocking.length > 0 && blocking.every((e) => e.severity === "P0" && notifiedP0!.has(e.id));
      })();
    const firstNotice = !blockedOnNotifiedP0 && !this.notifiedSettledGoals.has(dedupeKey);
    this.notifiedSettledGoals.add(dedupeKey);

    // A daemon restart interrupted the run: not a failure. Hand the goal to a human (non-terminal, frees the slot)
    // without verification; resume continues the same run in place.
    if (status === "failed" && cause === "daemon_restart") {
      const reason = `Run ${ev.runId} was interrupted by a daemon restart; resume continues it in place`;
      if (goal.status === "executing" && !this.activeReviews.has(goal.id)) this.goals.setStatus(goal.id, "awaiting_human", reason);
      void this.drainGoalQueue(goal.repoRoot).catch(() => {});
      this.syncQueuedGoalProgress();
      if (!firstNotice || !wakeOnSettle || !goal.chatSessionId) return;
      this.wakeHandler?.(goal.chatSessionId, {
        kind: "goal.settled",
        goalId: goal.id,
        goalVersion: goal.version,
        goalTitle: goal.title,
        runId: ev.runId,
        runStatus: "failed",
        openEscalations: this.db.listEscalations(ev.runId, "open").length,
        detail: reason,
        cause: "daemon_restart",
      });
      return;
    }

    if (blocker && firstNotice) this.parkBlockedGoal(goal, ev.runId, blocker);

    const budgetExhaustedReason = this.reviewBudgetExhausted(goal);

    // Control-plane-driven automatic verification on run completion (removes LLM single point of failure)
    if (
      !blocker &&
      !budgetExhaustedReason &&
      status === "completed" &&
      this.config.goals?.autoVerifyOnSettle !== false &&
      goal.verificationMode !== "none" &&
      !this.activeReviews.has(goal.id)
    ) {
      if (!this.unsubRunEvents || !firstNotice) return; // daemon disposed or already launched
      const reviewLaunch = { reviewEpoch: this.getReviewInvalidationEpoch(goal.id), aborted: false };
      void this.verifyAndReviewGoal(goal.id, undefined, {
        autoTriggered: true,
        onInvalidatedAbort: () => {
          reviewLaunch.aborted = true;
        },
      }).catch((err) => this.notifyAutoVerifyFailure(goal, ev.runId, err, reviewLaunch));
      return;
    }

    // A failed run whose required deterministic gates may already pass is checked once; failing gates go to a human
    // without a review cycle. Never over a pending P0 (a human decision) or an explicit blocked phase.
    if (
      !blocker &&
      !budgetExhaustedReason &&
      status === "failed" &&
      cause !== "blocked_escalation" &&
      this.config.goals?.autoVerifyOnSettle !== false &&
      goal.status === "executing" &&
      goal.verificationMode !== "none" &&
      goal.criteria.some((c) => c.required && c.kind === "deterministic") &&
      goal.liveProgress?.phase !== "blocked" &&
      !this.activeReviews.has(goal.id) &&
      !this.db.listEscalations(ev.runId, "unresolved").some((e) => e.severity === "P0")
    ) {
      if (!this.unsubRunEvents || !firstNotice) return;
      const reviewLaunch = { reviewEpoch: this.getReviewInvalidationEpoch(goal.id), aborted: false };
      void this.verifyAndReviewGoal(goal.id, undefined, {
        autoTriggered: true,
        settledRunStatus: "failed",
        onInvalidatedAbort: () => {
          reviewLaunch.aborted = true;
        },
      }).catch((err) => this.notifyAutoVerifyFailure(goal, ev.runId, err, reviewLaunch));
      return;
    }

    // A settled run no longer occupies a goal slot: hand the goal to a human and admit queued goals.
    // Open escalations stay open here; they are counted in the hand-off and disposed of explicitly.
    const openEscalations = this.db.listEscalations(ev.runId, "unresolved").length;
    // The recorded stop/failure cause travels with the hand-off note and the Director wake.
    const recordedCause = status === "completed" ? null : this.orchestrator.describeRunCause(ev.runId);
    const explicitStopReason = status === "stopped" ? ((ev.payload as { reason?: string } | null)?.reason?.trim() || null) : null;
    if (blocker) {
      // Parked above: awaiting_human with the blocker's escalation.
    } else if (goal.status === "executing" && !this.activeReviews.has(goal.id)) {
      if (status === "failed" || status === "stopped") {
        const ended = status === "stopped" ? "was stopped" : "failed";
        this.goals.setStatus(
          goal.id,
          "awaiting_human",
          openEscalations > 0
            ? `Linked run ${ev.runId} ${ended} with ${openEscalations} open escalation(s)` +
                `${recordedCause ? ` (${recordedCause})` : ""}; resolve them, then resume or review.`
            : `Linked run ${ev.runId} ${ended} before goal verification ` +
                `(${recordedCause ?? `no cause was recorded; inspect with \`pi-harness tree ${ev.runId}\``}). ` +
                `Nothing restarts automatically; \`pi-harness resume ${ev.runId}\` or goal_commit continues the same run in place, or review the goal.`,
        );
      } else {
        // Completed and automatic verification did not launch (budget exhausted, disabled, or verification_mode=none).
        this.goals.setStatus(
          goal.id,
          "awaiting_human",
          budgetExhaustedReason
            ? `Review budget exhausted (${budgetExhaustedReason}); amend, goal_accept, or goal_trigger_review with override_review_budget.`
            : goal.verificationMode === "none"
              ? "Linked run completed (verification_mode=none); review or accept to finish."
              : goal.reviewCycle > 0
                ? undefined
                : "Linked run completed (auto-verify disabled); trigger review or accept to finish.",
        );
      }
    }
    void this.drainGoalQueue(goal.repoRoot).catch(() => {});
    this.syncQueuedGoalProgress();

    if (!firstNotice || !wakeOnSettle || !goal.chatSessionId) return;

    const budgetExhaustedDetail =
      status === "completed" && budgetExhaustedReason
        ? `review budget exhausted (${budgetExhaustedReason}); amend, goal_accept, or goal_trigger_review with override_review_budget`
        : null;
    const event: ChatControlEvent = {
      kind: "goal.settled",
      goalId: goal.id,
      goalVersion: goal.version,
      goalTitle: goal.title,
      runId: ev.runId,
      runStatus: status,
      openEscalations,
      ...(cause === "blocked_escalation" && status === "failed"
        ? {
            // Recoverable: the run derived "failed" only because tasks are blocked on open escalations.
            detail: blocker
              ? blockerDetail(blocker)
              : (recordedCause ?? (ev.payload as { reason?: string } | null)?.reason ?? "blocked on open escalation(s)"),
            cause: "blocked_escalation",
          }
        : blocker
        ? { detail: blockerDetail(blocker), cause: "escalation" }
        : {
            ...(budgetExhaustedDetail ? { detail: budgetExhaustedDetail } : recordedCause ? { detail: recordedCause } : {}),
            // Only a stop with a recorded operator reason is explicit; a stop derived from settled tasks is not.
            ...(status !== "completed"
              ? { cause: status === "failed" ? "run_failed" : explicitStopReason ? "explicit_stop" : "derived_stopped" }
              : {}),
          }),
    };
    this.wakeHandler?.(goal.chatSessionId, event);
  }

  /** Wakes the Director when automatic verification of a settled run could not finish, with the run's real status. */
  private notifyAutoVerifyFailure(
    goal: GoalRecord,
    runId: string,
    err: unknown,
    launch?: { reviewEpoch: number; aborted: boolean },
  ): void {
    // A premature review leaves the pending amendment to decide the settlement; it is not a verification failure.
    if (err instanceof PendingAmendmentError) return;
    if (err instanceof StaleReviewError || err instanceof ReviewBudgetExhaustedError) return;
    // A review superseded by a stop, resume or pause is not a verification failure either.
    if (launch?.aborted) return;
    if (!this.unsubRunEvents || !goal.chatSessionId || !this.config.events?.wakeDirectorOnGoalSettle) return;
    const runStatus = this.db.getRun(runId)?.status;
    // A resumed run notifies again when it next settles.
    if (runStatus !== "completed" && runStatus !== "failed" && runStatus !== "stopped") return;
    const latest = this.goals.getGoal(goal.id);
    if (!latest || latest.version !== goal.version || ["achieved", "cancelled", "paused"].includes(latest.status)) return;
    if (launch && this.getReviewInvalidationEpoch(goal.id) !== launch.reviewEpoch) return;
    let openEscCount = 0;
    try {
      openEscCount = this.db.listEscalations(runId, "unresolved").length;
    } catch {
      return; // DB may be closing
    }
    const gates = err instanceof FailedRunGatesError;
    const reviewerFailed = err instanceof ReviewerFailedError;
    const msg = err instanceof Error ? err.message : String(err);
    const detailPrefix = gates
      ? err.workersCompleted
        ? "blocked_on_verification: "
        : "deterministic_gates_failed: "
      : reviewerFailed
        ? "reviewer_failed: "
        : "verification_error: ";
    this.wakeHandler?.(goal.chatSessionId, {
      kind: "goal.settled",
      goalId: goal.id,
      goalVersion: goal.version,
      goalTitle: goal.title,
      runId,
      runStatus,
      openEscalations: openEscCount,
      cause: gates ? "gates_failed" : "verification_error",
      detail: detailPrefix + (err instanceof VerifyCheckoutError ? msg : msg.slice(0, 240)),
    });
  }

  updateConfig(next: HarnessConfig, catalog = this.orchestrator.catalog, quota = this.orchestrator.quota): void {
    this.config = next;
    this.catalog = catalog;
    this.quota = quota;
    this.goals.updateConfig(next.goals);
    void this.drainGoalQueue().catch(() => {});
  }

  private async resolveChatSelection(input: ChatSelection) {
    const { profile, model } = await resolveLaunchRoute(this.config, {
      tier: 0, cwd: input.repoRoot, profileId: input.profileId, model: input.model, catalog: this.catalog, quota: this.quota,
    });
    return { ...input, profileId: profile.id, model };
  }

  async createChat(input: ChatSelection) {
    return (await this.createChatDetailed(input)).session;
  }

  async openSpace() {
    const existing = this.chats.getSession(SPACE_ID);
    if (existing) return existing;
    const repoRoot = join(this.config.stateDir, "space");
    mkdirSync(repoRoot, { recursive: true });
    const selection = await this.resolveChatSelection({ repoRoot, title: "Space" });
    // Another client may have opened the singleton while model routing was running.
    return this.chats.getSession(SPACE_ID) ?? this.chats.createSession({ ...selection, space: true });
  }

  /** createChat that also reports whether it registered the workspace as a new project (and noted it in the chat). */
  async createChatDetailed(input: ChatSelection): Promise<{ session: ChatSessionRecord; projectRegistered: boolean }> {
    const known = input.projectId ? this.db.projects.resolveProject(input.projectId) : this.db.projects.getByPath(input.repoRoot);
    const selection = await this.resolveChatSelection({
      ...input,
      repoRoot: known?.rootPath ?? canonicalProjectPath(input.repoRoot),
      projectId: known?.id ?? input.projectId ?? null,
      profileId: input.profileId ?? known?.defaultProfileId ?? undefined,
      model: input.model !== undefined ? input.model : known?.defaultModel ?? undefined,
      effort: input.effort !== undefined ? input.effort : known?.defaultEffort ?? undefined,
    });
    // Register an unknown path only after its launch route resolved, so a failed create registers nothing.
    const ensured = input.projectId ? null : this.db.projects.ensureProjectForPathWithStatus(input.repoRoot);
    const project = ensured?.project ?? known;
    if (project) this.db.projects.touchProject(project.id);
    const session = this.chats.createSession({
      ...selection,
      repoRoot: project?.rootPath ?? selection.repoRoot,
      projectId: project?.id ?? selection.projectId,
    });
    if (ensured?.created) this.noteProjectRegistered(session.id, ensured.project);
    return { session, projectRegistered: Boolean(ensured?.created) };
  }

  /** Appends the one-time receipt for a workspace that was just registered as a project. */
  noteProjectRegistered(chatSessionId: string, project: ProjectRecord): void {
    this.chats.appendTurn(
      chatSessionId,
      "system_notice",
      `Registered project ${project.name} (${project.id}) for ${project.rootPath}. Files are untouched; remove it with /projects, 'pi-harness project rm ${project.name}' or the project_remove tool.`,
    );
  }

  /**
   * Reconciles a persisted chat session's `model` against the current compiled catalog.
   * When an unambiguous migration exists on the same profile (e.g. legacy `anthropic/opus` -> `anthropic/claude-opus-5-5`,
   * renamed canonical prefix for the same model slug, or vendor-documented successor), persists the updated model and
   * appends a one-line system notice. When no unambiguous match exists and `strict` is true, throws an actionable `/model` error.
   */
  async resolveOrMigrateSessionModel(
    session: ChatSessionRecord,
    opts?: { strict?: boolean },
  ): Promise<ChatSessionRecord> {
    const oldModel = session.model?.trim();
    if (!oldModel) return session;

    const profile = this.config.profiles.find((p) => p.enabled !== false && p.id === session.profileId);
    if (!profile) return session;

    const catalog = await this.catalog.getCatalog({ cwd: session.repoRoot });
    if (catalog.models.length === 0) return session;

    const profileEntries = catalog.models
      .map((entry) => {
        const routes = [entry.preferredRoute, ...entry.alternateRoutes].filter((r) => r?.profileId === session.profileId);
        return routes.length > 0 ? { entry, routes } : null;
      })
      .filter((x): x is { entry: (typeof catalog.models)[number]; routes: Array<(typeof catalog.models)[number]["preferredRoute"]> } => x !== null);

    const alreadyValid = profileEntries.some(({ entry, routes }) => {
      const bareId = entry.id.slice(entry.id.lastIndexOf("/") + 1);
      return oldModel === entry.id || oldModel === bareId || routes.some((r) => r.wireModelId === oldModel);
    });
    if (alreadyValid) return session;

    let migrated: string | null = null;

    // 1. Bare Claude family alias (`anthropic/opus`, `opus`, `claude-opus`) -> highest-versioned `anthropic/claude-<family>-*` on same profile
    const claudeAlias = oldModel.match(/^(?:anthropic\/)?(?:claude-)?(opus|sonnet|haiku|fable)$/i);
    if (claudeAlias) {
      const family = claudeAlias[1]!.toLowerCase();
      const familyCandidates = profileEntries
        .map(({ entry }) => ({ entry, parsed: parseClaudeFamilyVersion(entry.id) }))
        .filter(
          (x): x is { entry: (typeof catalog.models)[number]; parsed: NonNullable<ReturnType<typeof parseClaudeFamilyVersion>> } =>
            x.parsed !== null && x.parsed.family === family,
        )
        .sort((a, b) => compareSemanticVersions(b.parsed.version, a.parsed.version));
      if (familyCandidates.length > 0) {
        migrated = familyCandidates[0]!.entry.id;
      }
    }

    // 2. Same model slug under a renamed canonical prefix (or dot/hyphen normalized slug) matching uniquely on same profile
    if (!migrated) {
      const oldSlug = (oldModel.includes("/") ? oldModel.slice(oldModel.lastIndexOf("/") + 1) : oldModel).toLowerCase();
      const oldSlugDash = oldSlug.replace(/\./g, "-");
      const slugMatches = profileEntries.filter(({ entry, routes }) => {
        const entrySlug = entry.id.slice(entry.id.lastIndexOf("/") + 1).toLowerCase();
        return (
          entrySlug === oldSlug ||
          entrySlug.replace(/\./g, "-") === oldSlugDash ||
          routes.some((r) => r.wireModelId.toLowerCase() === oldSlug)
        );
      });
      if (slugMatches.length === 1) {
        migrated = slugMatches[0]!.entry.id;
      }
    }

    // 3. Vendor-documented successor chain on the same profile
    if (!migrated) {
      const byLowerId = new Map(profileEntries.map(({ entry }) => [entry.id.toLowerCase(), entry.id]));
      let cursor = oldModel.toLowerCase();
      const visited = new Set<string>([cursor]);
      while (true) {
        const next = vendorSuccessors.get(cursor);
        if (!next || visited.has(next.toLowerCase())) break;
        visited.add(next.toLowerCase());
        const hit = byLowerId.get(next.toLowerCase());
        if (hit) {
          migrated = hit;
          break;
        }
        cursor = next.toLowerCase();
      }
    }

    if (migrated) {
      const updated = this.chats.updateSession(session.id, { model: migrated, resetAcpSession: true });
      this.chats.appendTurn(updated.id, "system_notice", `Migrated session model from ${oldModel} to ${migrated}`);
      return updated;
    }

    if (opts?.strict) {
      throw new Error(
        `Session model "${oldModel}" is no longer available in the current catalog on profile "${session.profileId}". Run /model to select an available model.`,
      );
    }
    return session;
  }

  async openDefaultChat(input: ChatSelection) {
    return (await this.openDefaultChatDetailed(input)).session;
  }

  /** openDefaultChat that also reports whether it registered the workspace as a new project (and noted it in the chat). */
  async openDefaultChatDetailed(input: ChatSelection): Promise<{ session: ChatSessionRecord; projectRegistered: boolean }> {
    const known = input.projectId ? this.db.projects.resolveProject(input.projectId) : this.db.projects.getByPath(input.repoRoot);
    const repoRoot = known?.rootPath ?? canonicalProjectPath(input.repoRoot);
    const knownId = known?.id ?? input.projectId ?? null;
    const existing = (knownId ? this.chats.getProjectSession(knownId) : null) ?? this.chats.getWorkspaceSession(repoRoot);
    const selection = existing
      ? null
      : await this.resolveChatSelection({
          ...input,
          repoRoot,
          projectId: knownId,
          profileId: input.profileId ?? known?.defaultProfileId ?? undefined,
          model: input.model !== undefined ? input.model : known?.defaultModel ?? undefined,
          effort: input.effort !== undefined ? input.effort : known?.defaultEffort ?? undefined,
        });
    // Register an unknown path only after its launch route resolved, so a failed open registers nothing.
    const ensured = input.projectId ? null : this.db.projects.ensureProjectForPathWithStatus(input.repoRoot);
    const project = ensured?.project ?? known;
    const projectId = project?.id ?? input.projectId ?? null;
    if (project) this.db.projects.touchProject(project.id);
    const projectRegistered = Boolean(ensured?.created);
    if (existing) {
      const bound =
        projectId && existing.projectId !== projectId
          ? this.chats.updateSession(existing.id, { projectId, repoRoot: project?.rootPath ?? repoRoot })
          : existing;
      // Note the registration before the model reconciliation await, so a failed reconciliation cannot lose it.
      if (projectRegistered) this.noteProjectRegistered(bound.id, ensured!.project);
      return { session: await this.resolveOrMigrateSessionModel(bound), projectRegistered };
    }
    const session = this.chats.getOrCreateDefault({ ...selection!, repoRoot: project?.rootPath ?? repoRoot, projectId });
    if (projectRegistered) this.noteProjectRegistered(session.id, ensured!.project);
    return { session, projectRegistered };
  }

  switchChatProject(chatSessionId: string, projectRef: string): { session: ChatSessionRecord; project: ReturnType<ControlPlaneDb["projects"]["resolveProject"]> } {
    if (chatSessionId === SPACE_ID) throw new Error("The Space spans projects. Open a project's Director chat instead.");
    const session = this.chats.getSession(chatSessionId);
    if (!session) throw new Error(`Unknown chat session ${chatSessionId}`);
    const project = this.db.projects.resolveProject(projectRef);
    if (!project) throw new Error(`Unknown project "${projectRef}". Use /projects or \`pi-harness project add <path>\` first.`);
    this.db.projects.touchProject(project.id);
    const updated = this.chats.updateSession(session.id, {
      projectId: project.id,
      repoRoot: project.rootPath,
      resetAcpSession: true,
    });
    this.chats.appendTurn(
      updated.id,
      "system_notice",
      `Switched session project → ${project.name} (${project.rootPath})`,
    );
    return { session: updated, project };
  }

  activeChatCount(): number {
    return this.activeChats.size;
  }

  activeReviewCount(): number {
    return this.activeReviews.size;
  }

  isChatBusy(chatSessionId: string): boolean {
    return this.activeChats.has(chatSessionId);
  }

  private isRunOccupyingGoalSlot(runId: string | null): boolean {
    if (!runId) return false;
    const run = this.orchestrator.getEffectiveRun(runId);
    return run !== null && (run.status === "active" || run.status === "paused_quota");
  }

  /** A goal holds a concurrency slot while it is launching, its run is live, or an in-process review is running for it. */
  private isGoalOccupyingSlot(goal: GoalRecord): boolean {
    if (this.launchingGoals.has(goal.id) || this.activeReviews.has(goal.id)) return true;
    if (goal.status !== "executing") return false;
    return this.isRunOccupyingGoalSlot(goal.linkedRunId);
  }

  private countActiveGoals(repoRoot: string): number {
    // Reconcile effective runs first: settling a stale run can synchronously drain the queue and
    // reserve another goal, which a single pass over an earlier snapshot would miss.
    for (const g of this.goals.listGoals({ repoRoot })) {
      if (g.status === "executing" && g.linkedRunId) this.orchestrator.getEffectiveRun(g.linkedRunId);
    }
    return this.goals.listGoals({ repoRoot }).filter((g) => this.isGoalOccupyingSlot(g)).length;
  }

  /**
   * Rewrites queued goals' progress from the live queue order and slot usage; clears it for goals no longer queued.
   * Covers every repo so callers holding a non-canonical repo path never miss or wrongly clear entries.
   */
  syncQueuedGoalProgress(): void {
    if (this.disposed || this.syncingQueuedProgress) return;
    this.syncingQueuedProgress = true;
    try {
      const limit = Math.max(1, this.config.goals.maxConcurrentGoals ?? 4);
      const entries = this.db.admissionQueue.list({ lane: "goal" });
      const activeByRepo = new Map<string, number>();
      for (const entry of entries) {
        const goal = this.goals.getGoal(entry.targetId);
        if (!goal) continue;
        let activeCount = activeByRepo.get(entry.repoRoot);
        if (activeCount === undefined) {
          activeCount = this.countActiveGoals(entry.repoRoot);
          activeByRepo.set(entry.repoRoot, activeCount);
        }
        const summary = `Queued at #${entry.position} (${activeCount}/${limit} concurrent goals active)`;
        if (goal.liveProgress?.phase !== "queued" || goal.liveProgress?.summary !== summary) {
          this.goals.reportProgress(goal.id, { phase: "queued", summary }, "system");
        }
      }
      const queuedIds = new Set(entries.map((e) => e.targetId));
      for (const g of this.goals.listGoals()) {
        const phase = g.liveProgress?.phase;
        // A draft keeps its launch error so the user sees why it left the queue.
        const stale = phase === "queued" || (phase === "queue_launch_error" && g.status !== "draft");
        if (stale && !queuedIds.has(g.id)) this.goals.clearQueuedProgress(g.id);
      }
    } finally {
      this.syncingQueuedProgress = false;
    }
  }

  /**
   * Launches a committed goal's run. Single-flight per goal: concurrent callers share one in-flight
   * launch and receive the linked GoalRecord, so no second run or queue entry is ever created.
   */
  private launchCommittedGoal(
    goal: GoalRecord,
    opts?: { profileId?: string; model?: string; effort?: string },
    fromQueueDrain = false,
    entryFence?: GoalLaunchFence,
  ): Promise<GoalCommitResult> {
    const inflight = this.launchingGoals.get(goal.id);
    if (inflight) return inflight;
    let settle!: { resolve: (g: GoalCommitResult) => void; reject: (err: unknown) => void };
    const slot = new Promise<GoalCommitResult>((resolve, reject) => {
      settle = { resolve, reject };
    });
    slot.catch(() => {});
    // Claim the slot before the first await so concurrent admission decisions and commits see it.
    this.launchingGoals.set(goal.id, slot);
    this.launchCommittedGoalBody(goal, opts, fromQueueDrain, slot, entryFence).then(settle.resolve, settle.reject);
    return slot;
  }

  private async launchCommittedGoalBody(
    goal: GoalRecord,
    opts: { profileId?: string; model?: string; effort?: string } | undefined,
    fromQueueDrain: boolean,
    slot: Promise<GoalCommitResult>,
    entryFence?: GoalLaunchFence,
  ): Promise<GoalCommitResult> {
    let started: GoalRecord;
    let runId: string;
    let launched = false;
    // Captured synchronously at launch start (or at the committing call's entry, when given): only a stop, pause or
    // cancel issued after this point stops the launch; a goal that was already paused before its first launch starts cleanly.
    const stopFence = entryFence?.stop ?? this.orchestrator.launchStopFence(goal.repoRoot);
    const pauseEpochBefore = entryFence?.pauseEpoch ?? this.goalPauseEpoch.get(goal.id) ?? 0;
    try {
      this.db.admissionQueue.remove("goal", goal.id);
      // A goal another caller already launched or settled is never launched a second time.
      const current = this.goals.getGoal(goal.id) ?? goal;
      if (["executing", "verifying", "reviewing"].includes(current.status)) {
        return { goal: current, outcome: "already_active", message: `Goal ${current.id} is already ${current.status}${current.linkedRunId ? ` on run ${current.linkedRunId}` : ""}; nothing was started again.` };
      }
      if (current.status === "achieved" || current.status === "cancelled") {
        return { goal: current, outcome: "already_settled", message: `Goal ${current.id} is ${current.status}; nothing was started.` };
      }
      // Tier 1 launches with the revision current when its rows are created; its exact text becomes the blackboard
      // baseline below. An amendment during the launch's awaits is read by resolveGoal instead of being steered later.
      const initialVersion = current.version;
      let launchedGoal = current;
      let run: RunRecord;
      let orchestratorTaskId: string;
      const prevLinkedRunId = current.linkedRunId ?? null;
      let linkedEarly: string | null = null;
      try {
        let orchestratorTask: { id: string };
        ({ run, orchestratorTask } = await this.orchestrator.startRun({
          goal: goalRunObjective(launchedGoal, this.storage).objective,
          repoRoot: goal.repoRoot,
          chatSessionId: launchedGoal.chatSessionId,
          profileId: opts?.profileId,
          model: opts?.model,
          effort: opts?.effort,
          stopFence,
          // Link before Tier 1 launches so its workers see the goal (evidence dir, write scope, env) from turn one.
          // Status stays untouched here: the checks below still decide between executing, paused and cancelled.
          onRunCreated: (created) => {
            this.db.db.prepare("UPDATE goals SET linked_run_id = ?, updated_at = ? WHERE id = ?").run(created.id, Date.now(), goal.id);
            linkedEarly = created.id;
          },
          resolveGoal: () => {
            launchedGoal = this.goals.getGoal(goal.id) ?? launchedGoal;
            const { title, objective } = goalRunObjective(launchedGoal, this.storage);
            return { goal: objective, taskTitle: title };
          },
        }));
        orchestratorTaskId = orchestratorTask.id;
      } catch (err) {
        if (linkedEarly) {
          this.db.db
            .prepare("UPDATE goals SET linked_run_id = ? WHERE id = ? AND linked_run_id = ?")
            .run(prevLinkedRunId, goal.id, linkedEarly);
        }
        if (!(err instanceof RunStartStoppedError)) throw err;
        // /stop arrived before the run existed: nothing was created and the goal keeps its status.
        return {
          goal: this.goals.getGoal(goal.id) ?? goal,
          outcome: "stopped",
          message: `Goal ${goal.id} was not started: a stop was issued while its run was starting, so no run was created. Commit the goal again to start it.`,
        };
      }

      // An explicit /stop, pause or cancel issued while the run was starting wins over this older launch:
      // stop the new run, keep the link so a later commit resumes it in place, and keep the goal's status.
      const after = this.goals.getGoal(goal.id);
      const stoppedAll = this.orchestrator.launchFenceBroken(goal.repoRoot, stopFence);
      const pausedSince = (this.goalPauseEpoch.get(goal.id) ?? 0) !== pauseEpochBefore;
      if (!after) {
        await this.orchestrator.stopRun(run.id, `Goal ${goal.id} was deleted while its run was starting`);
        throw new Error(`Goal ${goal.id} was deleted while its run was starting; run ${run.id} was stopped.`);
      }
      if (stoppedAll || pausedSince || after.status === "cancelled") {
        const keep = after.status === "cancelled" ? "cancelled" : "paused";
        const reason = stoppedAll
          ? `All runs were stopped while goal ${goal.id}'s run was starting`
          : `Goal ${goal.id} was ${keep} while its run was starting`;
        this.goals.linkRunAndStart(goal.id, run.id);
        started = this.goals.setStatus(
          goal.id,
          keep,
          keep === "paused"
            ? `${reason}; run ${run.id} was stopped. goal_commit or \`pi-harness resume ${run.id}\` continues it in place.`
            : `${reason}; run ${run.id} was stopped.`,
        );
        await this.orchestrator.stopRun(run.id, reason);
        return {
          goal: started,
          outcome: "stopped",
          message: `Goal ${goal.id} was ${keep === "paused" ? "paused or stopped" : "cancelled"} while its run was starting; run ${run.id} was stopped and nothing is left running.`,
        };
      }

      // A fresh run starts on the current contract; amendments pending for an older run no longer apply.
      this.undeliveredAmendments.delete(goal.id);
      started = this.goals.linkRunAndStart(goal.id, run.id);
      this.db.updateTask(orchestratorTaskId, { goalVersion: launchedGoal.version });
      this.bumpReviewInvalidationEpoch(goal.id);
      runId = run.id;
      launched = true;
      const contractValue = (g: Pick<GoalRecord, "version" | "title" | "description" | "criteria" | "nonGoals">, delta: unknown) => ({
        version: g.version,
        title: g.title,
        description: g.description,
        criteria: g.criteria,
        nonGoals: g.nonGoals,
        delta,
      });
      try {
        // The launched contract is what Tier 1 received. When it was amended during the launch, earlier revisions
        // since the committed version are backfilled so the amendment's baseline stays readable.
        const revisions = launchedGoal.version > initialVersion ? this.goals.listRevisions(goal.id) : [];
        for (const rev of revisions) {
          if (rev.version < initialVersion || rev.version >= launchedGoal.version) continue;
          this.db.blackboardSet(run.id, `goal_contract_v${rev.version}`, contractValue(rev, rev.delta), orchestratorTaskId);
        }
        const launchedDelta = revisions.find((r) => r.version === launchedGoal.version)?.delta ?? null;
        this.db.blackboardSet(run.id, `goal_contract_v${launchedGoal.version}`, contractValue(launchedGoal, launchedDelta), orchestratorTaskId);
      } catch {
        // Blackboard is advisory; the run is already launched.
      }
      // An amendment that landed after the run's rows were created: deliver it to the live run, or hand the goal off.
      const latestAfterLaunch = this.goals.getGoal(goal.id);
      if (latestAfterLaunch && latestAfterLaunch.version > launchedGoal.version) {
        const { title: updatedTitle, objective: updatedObjective } = goalRunObjective(latestAfterLaunch, this.storage);
        this.db.updateRunGoal(run.id, updatedObjective);
        this.db.updateTask(orchestratorTaskId, {
          title: updatedTitle,
          objective: updatedObjective,
        });
        const latestKey = `goal_contract_v${latestAfterLaunch.version}`;
        try {
          const revisionDelta = this.goals.listRevisions(goal.id).find((r) => r.version === latestAfterLaunch.version)?.delta ?? null;
          this.db.blackboardSet(run.id, latestKey, contractValue(latestAfterLaunch, revisionDelta), orchestratorTaskId);
        } catch {
          // Blackboard is advisory; the steer below still carries the full objective.
        }
        const steerMsg = [
          `[GOAL AMENDED: ${goal.id} v${launchedGoal.version} -> v${latestAfterLaunch.version}]`,
          "The goal was amended while this run was starting; your launch objective is outdated. Current contract:",
          updatedObjective,
          `Full current contract: blackboard_get({ key: "${latestKey}" }); launch baseline: goal_contract_v${launchedGoal.version}.`,
        ].join("\n");
        const tracker = this.trackAmendmentDelivery(goal.id, latestAfterLaunch.version, run.id, orchestratorTaskId, steerMsg);
        // Armed before the await: a run settling while the steer awaits its answer must not verify the stale contract.
        if (latestAfterLaunch.status === "executing") tracker.armInFlight();
        const res = await this.orchestrator
          .deliverOrQueueLiveSteer(orchestratorTaskId, steerMsg, { onOutcome: tracker.onOutcome })
          .catch(() => ({ delivered: false, mode: "none" as const }));
        let delivered = res.delivered;
        const isStillLatestExecuting = () => {
          const g = this.goals.getGoal(goal.id);
          return g !== null && g.version === latestAfterLaunch.version && g.status === "executing";
        };
        if (delivered) {
          tracker.markDelivered();
        } else if (res.mode === "queued_before_handle") {
          tracker.armQueued();
        } else {
          tracker.markAnswered();
          if (isStillLatestExecuting()) {
            const orch = this.db.getTask(orchestratorTaskId);
            if (orch && ["completed", "failed", "cancelled", "blocked", "returned_for_rescope"].includes(orch.status)) {
              delivered = await this.orchestrator
                .resumeTaskDetailed(orchestratorTaskId, { allowCompleted: true, note: steerMsg, validateBeforeActivate: isStillLatestExecuting })
                .then(
                  (r) => r.outcome === "resumed" || (r.noteDelivered === true && r.noteDelivery?.mode === "native" && r.noteDelivery?.live === true),
                  () => false,
                );
            }
            if (delivered) {
              this.clearUndeliveredAmendment(goal.id, latestAfterLaunch.version);
              tracker.bindOrchVersion();
            }
          }
        }
        if (!delivered && res.mode !== "queued_before_handle") {
          tracker.markUndelivered("mid-launch amendment could not be delivered to its run");
          started = this.handOffStrandedGoal(latestAfterLaunch, "mid-launch amendment could not be delivered to its run");
        } else {
          started = this.goals.getGoal(goal.id) ?? started;
        }
      }
    } finally {
      if (this.launchingGoals.get(goal.id) === slot) this.launchingGoals.delete(goal.id);
      if (!launched) {
        // The released slot must reach queued waiters; a queue drain handles its own failures.
        this.syncQueuedGoalProgress();
        if (!fromQueueDrain) void this.drainGoalQueue(goal.repoRoot).catch(() => {});
      }
    }
    this.syncQueuedGoalProgress();
    if (started.chatSessionId) {
      const committedEvent: ChatControlEvent = {
        kind: "goal.committed",
        goalId: started.id,
        goalVersion: started.version,
        goalTitle: started.title,
        runId,
        criteriaCount: started.criteria.length,
      };
      this.chats.appendTurn(
        started.chatSessionId,
        "system_notice",
        formatChatEventSummary(committedEvent),
        undefined,
        committedEvent,
      );
    }
    this.db.emitEvent(runId, null, "goal.committed", { goalId: started.id, version: started.version, title: started.title });
    return { goal: started, outcome: "started", message: `Goal ${started.id} started on run ${runId}.` };
  }

  async commitGoal(
    goalId: string,
    opts?: { profileId?: string; model?: string; effort?: string; position?: QueuePositionInput; forceStart?: boolean },
  ): Promise<GoalRecord> {
    return (await this.commitGoalDetailed(goalId, opts)).goal;
  }

  /**
   * Resumes a goal's linked run in place. Single-flight per goal via `launchingGoals`, so concurrent
   * commits and queue admission checks observe the occupied slot synchronously before the first await.
   */
  private resumeLinkedGoalRun(
    goal: GoalRecord,
    linked: RunRecord,
    opts?: QueuedGoalResumeOpts,
    entryFence?: GoalLaunchFence,
    fromQueueDrain = false,
    validateBeforeActivate?: () => boolean,
  ): Promise<GoalCommitResult> {
    const inflight = this.launchingGoals.get(goal.id);
    if (inflight) return inflight;
    let settle!: { resolve: (g: GoalCommitResult) => void; reject: (err: unknown) => void };
    const slot = new Promise<GoalCommitResult>((resolve, reject) => {
      settle = { resolve, reject };
    });
    slot.catch(() => {});
    this.launchingGoals.set(goal.id, slot);
    this.resumeLinkedGoalRunBody(goal, linked, opts, entryFence, fromQueueDrain, slot, validateBeforeActivate).then(settle.resolve, settle.reject);
    return slot;
  }

  private async resumeLinkedGoalRunBody(
    goal: GoalRecord,
    linked: RunRecord,
    opts: QueuedGoalResumeOpts | undefined,
    entryFence: GoalLaunchFence | undefined,
    fromQueueDrain: boolean,
    slot: Promise<GoalCommitResult>,
    validateBeforeActivate?: () => boolean,
  ): Promise<GoalCommitResult> {
    const stopFence = entryFence?.stop ?? this.orchestrator.launchStopFence(goal.repoRoot);
    const pauseEpochBefore = entryFence?.pauseEpoch ?? this.goalPauseEpoch.get(goal.id) ?? 0;
    const runStopEpochBefore = entryFence?.runId === linked.id ? entryFence.runStopEpoch : undefined;
    const isFenceBroken = () =>
      (this.goalPauseEpoch.get(goal.id) ?? 0) !== pauseEpochBefore ||
      (runStopEpochBefore !== undefined && this.orchestrator.getRunStopEpoch(linked.id) !== runStopEpochBefore) ||
      this.orchestrator.launchFenceBroken(goal.repoRoot, stopFence);
    let resumedActive = false;
    try {
      this.db.admissionQueue.remove("goal", goal.id);
      this.queuedResumeEpochs.delete(goal.id);
      const current = this.goals.getGoal(goal.id) ?? goal;
      if (current.status === "achieved" || current.status === "cancelled") {
        return {
          goal: current,
          outcome: "already_settled",
          message: `Goal ${current.id} is ${current.status}; nothing was started.`,
        };
      }
      if (isFenceBroken()) {
        return {
          goal: current,
          outcome: "stopped",
          message: `Goal ${goal.id} was paused or stopped while resuming; nothing was started.`,
        };
      }

      const note = (opts?.note ?? opts?.userMessage)?.trim() || undefined;
      if (opts?.taskId) {
        const taskRes = await this.orchestrator.resumeTaskDetailed(opts.taskId, {
          ...(note ? { note } : {}),
          ...(opts.allowCompleted ? { allowCompleted: true } : {}),
          ...(validateBeforeActivate ? { validateBeforeActivate } : {}),
          ...(opts.model ? { model: opts.model } : {}),
          ...(opts.effort ? { effort: opts.effort } : {}),
          ...(opts.profileId ? { profileId: opts.profileId } : {}),
        });
        const runAfter = this.orchestrator.getEffectiveRun(linked.id) ?? this.db.getRun(linked.id);
        const extra = {
          runStatus: runAfter?.status ?? linked.status,
          resumedTaskIds: taskRes.outcome === "resumed" ? [taskRes.task.id] : [],
          taskResult: taskRes,
        };
        if (taskRes.outcome === "resumed" || taskRes.outcome === "already_active") {
          resumedActive = true;
          // Clear Tier 1's pending amendment and advance its bound goalVersion only when Tier 1 itself resumed.
          if (
            taskRes.outcome === "resumed" &&
            taskRes.task.tier === 1 &&
            taskRes.task.profileId !== "director"
          ) {
            const latestGoal = this.goals.getGoal(goal.id);
            if (latestGoal) {
              this.clearUndeliveredAmendment(goal.id, latestGoal.version);
              if (taskRes.task.goalVersion == null || taskRes.task.goalVersion < latestGoal.version) {
                this.db.updateTask(taskRes.task.id, { goalVersion: latestGoal.version });
              }
            }
          }
          this.onRunResumed(linked.id, linked.status, taskRes.outcome === "resumed");
          const fresh = this.goals.getGoal(goal.id)!;
          const pausedSince = isFenceBroken();
          const keep =
            pausedSince ||
            ["executing", "verifying", "reviewing", "cancelled", "achieved"].includes(fresh.status);
          const updated = keep ? fresh : this.goals.setStatus(goal.id, "executing", "Resumed in place");
          if (!keep) this.bumpReviewInvalidationEpoch(goal.id);
          return {
            goal: updated,
            outcome: taskRes.outcome === "resumed" ? "resumed" : "already_active",
            message: `Goal ${goal.id}: ${taskRes.message}`,
            ...extra,
          };
        }
        const fresh = this.goals.getGoal(goal.id) ?? goal;
        if (taskRes.outcome === "already_completed") {
          return { goal: fresh, outcome: "already_completed", message: `Goal ${goal.id}: ${taskRes.message}`, ...extra };
        }
        return {
          goal: fresh,
          outcome: taskRes.outcome === "already_queued" ? "queued" : "nothing_to_resume",
          message: `Goal ${goal.id}: ${taskRes.message}`,
          ...(taskRes.queuePosition !== undefined ? { queuePosition: taskRes.queuePosition } : {}),
          ...extra,
        };
      }

      if (opts?.quotaOnly) {
        const freshRun = this.orchestrator.getEffectiveRun(linked.id) ?? this.db.getRun(linked.id);
        if (!freshRun || freshRun.status === "stopped") {
          return {
            goal: current,
            outcome: "stopped",
            message: `Goal ${goal.id}: linked run ${linked.id} is stopped; quota recovery skipped.`,
            runStatus: freshRun?.status ?? linked.status,
            resumedTaskIds: [],
          };
        }
        const hasPausedQuota = this.db.listTasks(linked.id).some((t) => t.status === "paused_quota");
        if (!hasPausedQuota) {
          return {
            goal: current,
            outcome: "nothing_to_resume",
            message: `Goal ${goal.id}: no quota-paused tasks left to resume.`,
            runStatus: freshRun.status,
            resumedTaskIds: [],
          };
        }
        const quotaRes = await this.orchestrator.resumeRunFromQuota(linked.id, {
          trigger: opts.trigger ?? "quota_recovered",
          ...(note ? { userMessage: note } : {}),
          bypassAdmission: true,
        });
        const extra = { runStatus: quotaRes.run.status, resumedTaskIds: quotaRes.resumedTaskIds };
        if (quotaRes.resumed) {
          resumedActive = true;
          const orch = this.db.listTasks(linked.id).find((t) => t.tier === 1 && t.profileId !== "director");
          if (orch && quotaRes.resumedTaskIds.includes(orch.id)) {
            const latestGoal = this.goals.getGoal(goal.id);
            if (latestGoal) {
              this.clearUndeliveredAmendment(goal.id, latestGoal.version);
              if (orch.goalVersion == null || orch.goalVersion < latestGoal.version) {
                this.db.updateTask(orch.id, { goalVersion: latestGoal.version });
              }
            }
          }
          this.onRunResumed(linked.id, linked.status, true);
          const fresh = this.goals.getGoal(goal.id)!;
          const pausedSince = isFenceBroken();
          const keep =
            pausedSince ||
            ["executing", "verifying", "reviewing", "cancelled", "achieved"].includes(fresh.status);
          const updated = keep ? fresh : this.goals.setStatus(goal.id, "executing", "Resumed from quota pause");
          if (!keep) this.bumpReviewInvalidationEpoch(goal.id);
          return {
            goal: updated,
            outcome: "resumed",
            message: `Goal ${goal.id}: resumed quota-paused tasks (${quotaRes.resumedTaskIds.join(", ")}).`,
            ...extra,
          };
        }
        return {
          goal: this.goals.getGoal(goal.id) ?? goal,
          outcome: "nothing_to_resume",
          message: `Goal ${goal.id}: no quota-paused tasks left to resume.`,
          ...extra,
        };
      }

      const res = await this.orchestrator.resumeRun(linked.id, {
        trigger: opts?.trigger ?? "manual",
        ...(note ? { note } : {}),
        ...(opts?.continueCompleted ? { resumeCompletedOrchestrator: true } : {}),
      });
      const extra = { runStatus: res.runStatus, resumedTaskIds: res.resumedTaskIds, runResult: res };
      if (res.outcome === "resumed" || res.outcome === "already_active") {
        resumedActive = true;
        // Clear Tier 1's pending amendment only if Tier 1 itself resumed (not when only a quota-paused child resumed).
        if (res.outcome === "resumed") {
          const orch = this.db.listTasks(linked.id).find((t) => t.tier === 1 && t.profileId !== "director");
          if (orch && res.resumedTaskIds.includes(orch.id)) {
            const latestGoal = this.goals.getGoal(goal.id);
            if (latestGoal) {
              this.clearUndeliveredAmendment(goal.id, latestGoal.version);
              if (orch.goalVersion == null || orch.goalVersion < latestGoal.version) {
                this.db.updateTask(orch.id, { goalVersion: latestGoal.version });
              }
            }
          }
        }
        // Every in-place resume (RPC, Director tool, timer) starts the new epoch here, before the goal is re-read.
        this.onRunResumed(linked.id, linked.status, res.outcome === "resumed");
        const fresh = this.goals.getGoal(goal.id)!;
        // A pause or cancel that arrived while resuming wins; its own stopRun stops the run again.
        const pausedSince = isFenceBroken();
        const keep =
          pausedSince ||
          ["executing", "verifying", "reviewing", "cancelled", "achieved"].includes(fresh.status);
        const updated = keep ? fresh : this.goals.setStatus(goal.id, "executing", "Resumed in place");
        // Leaving human review for execution invalidates earlier review notices even when no new run generation started.
        if (!keep) this.bumpReviewInvalidationEpoch(goal.id);
        return {
          goal: updated,
          outcome: res.outcome === "resumed" ? "resumed" : "already_active",
          message: `Goal ${goal.id}: ${res.message}`,
          ...extra,
        };
      }
      if (res.outcome === "nothing_to_resume") {
        return {
          goal: this.goals.getGoal(goal.id) ?? goal,
          outcome: "nothing_to_resume",
          message: `Goal ${goal.id}: ${res.message}`,
          ...extra,
        };
      }
      // already_completed: the run finished meanwhile.
      const fresh = this.goals.getGoal(goal.id) ?? goal;
      const completedMsg =
        `Goal ${fresh.id}'s linked run ${fresh.linkedRunId} already completed and the goal is awaiting review; nothing was started. ` +
        "Review it (goal_trigger_review), accept it (goal_accept), or amend the goal to start follow-up work.";
      return {
        goal: fresh,
        outcome: "already_completed",
        message: fresh.status === "awaiting_human" ? completedMsg : `Goal ${goal.id}: ${res.message}`,
        ...extra,
      };
    } finally {
      if (this.launchingGoals.get(goal.id) === slot) this.launchingGoals.delete(goal.id);
      this.syncQueuedGoalProgress();
      if (!resumedActive && !fromQueueDrain) {
        void this.drainGoalQueue(goal.repoRoot).catch(() => {});
      }
    }
  }

  /**
   * Start-or-resume, safe to repeat. A launching, live, queued or settled goal returns its current state;
   * a paused, awaiting_human or stopped goal with an unfinished linked run resumes that same run in place
   * through the admission queue. Only a goal without a resumable linked run starts a new run.
   */
  async commitGoalDetailed(
    goalId: string,
    opts?: {
      profileId?: string;
      model?: string;
      effort?: string;
      position?: QueuePositionInput;
      forceStart?: boolean;
      /** Guidance for the resumed orchestrator when the linked run is resumed in place. */
      note?: string;
      userMessage?: string;
      trigger?: "manual" | "auto_timer" | "quota_recovered" | "user_timer";
      /** Explicit resume callers opt in to continuing a completed Tier 1 orchestrator on an awaiting_human goal. */
      continueCompleted?: boolean;
      /** When set alongside resumeTaskId, allows resuming a completed task (e.g. internal Tier 1 relaunches). */
      allowCompleted?: boolean;
      /** When set, only quota-paused tasks may be resumed; if none remain at activation, drop without starting other tasks. */
      quotaOnly?: boolean;
      /** When set, resume this specific task in the goal's linked run instead of calling resumeRun. */
      resumeTaskId?: string;
      /** Runtime-only guard checked right before activating a task resume (never persisted to the queue). */
      validateBeforeActivate?: () => boolean;
    },
  ): Promise<GoalCommitResult> {
    let goal = this.goals.getGoal(goalId);
    if (!goal) throw new Error(`Unknown goal ${goalId}`);
    // Captured synchronously before any await: a /stop, pause or cancel issued after this commit began wins over it.
    const targetGoalId = goal.id;
    const targetRepoRoot = goal.repoRoot;
    const entryFence: GoalLaunchFence = {
      stop: this.orchestrator.launchStopFence(targetRepoRoot),
      pauseEpoch: this.goalPauseEpoch.get(targetGoalId) ?? 0,
      ...(goal.linkedRunId
        ? { runId: goal.linkedRunId, runStopEpoch: this.orchestrator.getRunStopEpoch(goal.linkedRunId) }
        : {}),
    };
    const isEntryFenceBroken = () =>
      (this.goalPauseEpoch.get(targetGoalId) ?? 0) !== entryFence.pauseEpoch ||
      (entryFence.runId !== undefined &&
        this.orchestrator.getRunStopEpoch(entryFence.runId) !== entryFence.runStopEpoch) ||
      this.orchestrator.launchFenceBroken(targetRepoRoot, entryFence.stop);
    const result = (g: GoalRecord, outcome: GoalCommitResult["outcome"], message: string): GoalCommitResult => ({
      goal: g,
      outcome,
      message,
    });
    const activeMessage = (g: GoalRecord) =>
      `Goal ${g.id} is already ${g.status}${g.linkedRunId ? ` on run ${g.linkedRunId}` : ""}; nothing was started again.`;

    // A concurrent commit shares the in-flight launch/resume's actual outcome, never a guessed one.
    const inflight = this.launchingGoals.get(goal.id);
    if (inflight) return inflight;
    if (goal.status === "achieved" || goal.status === "cancelled") {
      return result(
        goal,
        "already_settled",
        `Goal ${goal.id} is ${goal.status}; nothing was started. Create a new goal with goal_create for follow-up work.`,
      );
    }
    const linked = goal.linkedRunId ? this.orchestrator.getEffectiveRun(goal.linkedRunId) : null;
    // A completed linked run awaiting human review is finished work: goal_commit never starts a duplicate run over it.
    // Explicit resume callers pass continueCompleted (or resumeTaskId) to continue the same run in place.
    const completedMessage = (g: GoalRecord) =>
      `Goal ${g.id}'s linked run ${g.linkedRunId} already completed and the goal is awaiting review; nothing was started. ` +
      "Review it (goal_trigger_review), accept it (goal_accept), or amend the goal to start follow-up work.";
    if (linked?.status === "completed" && goal.status === "awaiting_human" && !opts?.continueCompleted && !opts?.resumeTaskId) {
      return { ...result(goal, "already_completed", completedMessage(goal)), runStatus: linked.status };
    }
    const hasPausedQuotaTask = Boolean(
      linked && this.db.listTasks(linked.id).some((t) => t.status === "paused_quota"),
    );
    if (opts?.quotaOnly && (!linked || !hasPausedQuotaTask)) {
      this.db.admissionQueue.remove("goal", goal.id);
      this.queuedResumeEpochs.delete(goal.id);
      return {
        ...result(goal, "nothing_to_resume", `Goal ${goal.id}: no quota-paused tasks left to resume.`),
        ...(linked ? { runStatus: linked.status } : {}),
        resumedTaskIds: [],
      };
    }
    const linkedResumable = Boolean(
      linked &&
        (opts?.quotaOnly
          ? hasPausedQuotaTask
          : opts?.resumeTaskId ||
            hasPausedQuotaTask ||
            (linked.status !== "active" && (linked.status !== "completed" || opts?.continueCompleted))),
    );
    const shouldResumeLinked = Boolean(linked && (linkedResumable || (!opts?.quotaOnly && linked.status === "active")));
    const buildQueuedLaunchOpts = (g: GoalRecord): QueuedGoalLaunchOpts => {
      const allowStopped = Boolean(linked && linked.status === "stopped" && !opts?.quotaOnly);
      const resumeLaunchOpts: QueuedGoalResumeOpts | undefined = shouldResumeLinked
        ? {
            ...(opts?.note?.trim() ? { note: opts.note.trim() } : {}),
            ...(opts?.userMessage?.trim() ? { userMessage: opts.userMessage.trim() } : {}),
            ...(opts?.trigger ? { trigger: opts.trigger } : {}),
            ...(opts?.continueCompleted ? { continueCompleted: true } : {}),
            ...(opts?.allowCompleted ? { allowCompleted: true } : {}),
            ...(allowStopped && linked ? { allowStopped: true, stoppedRunStopSeq: this.db.getLatestRunStopSeq(linked.id) } : {}),
            goalVersion: g.version,
            ...(opts?.quotaOnly ? { quotaOnly: true } : {}),
            ...(opts?.resumeTaskId ? { taskId: opts.resumeTaskId } : {}),
            ...(opts?.model ? { model: opts.model } : {}),
            ...(opts?.effort ? { effort: opts.effort } : {}),
            ...(opts?.profileId ? { profileId: opts.profileId } : {}),
          }
        : undefined;
      return {
        ...(opts?.profileId ? { profileId: opts.profileId } : {}),
        ...(opts?.model ? { model: opts.model } : {}),
        ...(opts?.effort ? { effort: opts.effort } : {}),
        ...(resumeLaunchOpts ? { resume: resumeLaunchOpts } : {}),
      };
    };
    if (
      !opts?.resumeTaskId &&
      (goal.status === "verifying" ||
        goal.status === "reviewing" ||
        (goal.status === "executing" && !linkedResumable))
    ) {
      return result(goal, "already_active", activeMessage(goal));
    }
    const queued = this.db.admissionQueue.get("goal", goal.id);
    if (queued && !opts?.position && !opts?.forceStart) {
      const queuedResume = ((queued.launchOpts ?? null) as QueuedGoalLaunchOpts | null)?.resume;
      const incomingNote = opts?.note?.trim() || undefined;
      const isSameTaskAmendmentRefresh = Boolean(
        opts?.resumeTaskId &&
          opts?.allowCompleted &&
          queuedResume?.taskId === opts.resumeTaskId &&
          ((queuedResume.goalVersion ?? 0) < goal.version ||
            (incomingNote !== undefined && incomingNote !== queuedResume.note) ||
            queued.note !== goal.title),
      );
      const shouldUpgradeQueuedIntent = Boolean(
        shouldResumeLinked &&
          !opts?.quotaOnly &&
          (queuedResume?.quotaOnly ||
            (opts?.resumeTaskId && opts?.allowCompleted && queuedResume?.taskId !== opts.resumeTaskId) ||
            isSameTaskAmendmentRefresh),
      );
      let position = queued.position;
      if (shouldUpgradeQueuedIntent && linked) {
        const updatedEntry = this.db.admissionQueue.enqueue({
          lane: "goal",
          repoRoot: goal.repoRoot,
          targetId: goal.id,
          launchOpts: buildQueuedLaunchOpts(goal),
          note: goal.title,
        });
        position = updatedEntry.position;
        this.queuedResumeEpochs.set(goal.id, {
          runId: linked.id,
          pauseEpoch: entryFence.pauseEpoch,
          runStopEpoch: entryFence.runStopEpoch ?? this.orchestrator.getRunStopEpoch(linked.id),
        });
        this.syncQueuedGoalProgress();
      }
      return {
        ...result(goal, "queued", `Goal ${goal.id} is already queued at #${position}; nothing was enqueued again.`),
        queuePosition: position,
      };
    }

    const holdsSlot = this.isGoalOccupyingSlot(goal);
    const repoRoot = goal.repoRoot;
    // Counting slots can synchronously settle runs and drain the queue, which may admit this goal itself.
    const refreshUnlessAdmitted = (): GoalRecord | null => {
      const fresh = this.goals.getGoal(goalId);
      if (!fresh) throw new Error(`Unknown goal ${goalId}`);
      goal = fresh;
      return this.isGoalOccupyingSlot(fresh) || fresh.status === "verifying" || fresh.status === "reviewing"
        ? fresh
        : null;
    };
    const admittedResult = async (g: GoalRecord): Promise<GoalCommitResult> => {
      const launching = this.launchingGoals.get(g.id);
      if (launching) return launching;
      return result(g, "started", `Goal ${g.id} started${g.linkedRunId ? ` on run ${g.linkedRunId}` : ""}.`);
    };

    if (!opts?.forceStart && !holdsSlot) {
      const limit = Math.max(1, this.config.goals.maxConcurrentGoals ?? 4);
      let activeCount = this.countActiveGoals(repoRoot);
      let admitted = refreshUnlessAdmitted();
      if (admitted) return admittedResult(admitted);
      const listQueuedAhead = () =>
        this.db.admissionQueue.list({ lane: "goal", repoRoot }).filter((e) => e.targetId !== goalId);
      let queuedAhead = listQueuedAhead();
      if (activeCount < limit && queuedAhead.length > 0) {
        // Free slots go to goals already waiting (FIFO) before this goal decides whether to queue.
        await this.drainGoalQueue(repoRoot);
        admitted = refreshUnlessAdmitted();
        if (admitted) return admittedResult(admitted);
        activeCount = this.countActiveGoals(repoRoot);
        admitted = refreshUnlessAdmitted();
        if (admitted) return admittedResult(admitted);
        queuedAhead = listQueuedAhead();
      }

      // Neither queue nor launch a goal whose commit was overtaken by a /stop, pause or cancel.
      const beforeAdmission = this.goals.getGoal(goal.id) ?? goal;
      if (isEntryFenceBroken() || beforeAdmission.status === "cancelled") {
        return result(
          beforeAdmission,
          "stopped",
          `Goal ${goal.id} was not started: a stop, pause or cancel was issued while it was being committed, so no run was created and it was not queued. Commit the goal again to start it.`,
        );
      }

      if (activeCount >= limit || queuedAhead.length > 0) {
        const launchOpts = buildQueuedLaunchOpts(beforeAdmission);
        this.db.admissionQueue.enqueue({
          lane: "goal",
          repoRoot: goal.repoRoot,
          targetId: goal.id,
          position: opts?.position,
          forceStart: false,
          launchOpts,
          note: goal.title,
        });
        if (shouldResumeLinked && linked) {
          this.queuedResumeEpochs.set(goal.id, {
            runId: linked.id,
            pauseEpoch: entryFence.pauseEpoch,
            runStopEpoch: entryFence.runStopEpoch ?? this.orchestrator.getRunStopEpoch(linked.id),
          });
        } else {
          this.queuedResumeEpochs.delete(goal.id);
        }
        this.syncQueuedGoalProgress();
        const entry = this.db.admissionQueue.get("goal", goal.id);
        return {
          ...result(
            this.goals.getGoal(goal.id)!,
            "queued",
            `Goal ${goal.id} is queued${entry ? ` at #${entry.position}` : ""} (${activeCount}/${limit} concurrent goals active); it starts automatically when a slot frees.`,
          ),
          ...(entry ? { queuePosition: entry.position } : {}),
        };
      }
    } else {
      const beforeAdmission = this.goals.getGoal(goal.id) ?? goal;
      if (isEntryFenceBroken() || beforeAdmission.status === "cancelled") {
        return result(
          beforeAdmission,
          "stopped",
          `Goal ${goal.id} was not started: a stop, pause or cancel was issued while it was being committed, so no run was created and it was not queued. Commit the goal again to start it.`,
        );
      }
    }

    const freshLinked = goal.linkedRunId ? this.orchestrator.getEffectiveRun(goal.linkedRunId) : null;
    const freshHasPausedQuota = Boolean(
      freshLinked && this.db.listTasks(freshLinked.id).some((t) => t.status === "paused_quota"),
    );
    if (opts?.quotaOnly) {
      if (!freshLinked || !freshHasPausedQuota) {
        this.db.admissionQueue.remove("goal", goal.id);
        this.queuedResumeEpochs.delete(goal.id);
        return {
          ...result(goal, "nothing_to_resume", `Goal ${goal.id}: no quota-paused tasks left to resume.`),
          ...(freshLinked ? { runStatus: freshLinked.status } : {}),
          resumedTaskIds: [],
        };
      }
      return this.resumeLinkedGoalRun(
        goal,
        freshLinked,
        {
          note: opts.note,
          userMessage: opts.userMessage,
          trigger: opts.trigger,
          quotaOnly: true,
          model: opts.model,
          effort: opts.effort,
          profileId: opts.profileId,
        },
        entryFence,
        false,
        opts.validateBeforeActivate,
      );
    }
    const canResumeNow = Boolean(
      freshLinked &&
        (opts?.resumeTaskId ||
          freshHasPausedQuota ||
          freshLinked.status === "active" ||
          freshLinked.status !== "completed" ||
          opts?.continueCompleted),
    );
    if (canResumeNow && freshLinked) {
      return this.resumeLinkedGoalRun(
        goal,
        freshLinked,
        {
          note: opts?.note,
          userMessage: opts?.userMessage,
          trigger: opts?.trigger,
          continueCompleted: opts?.continueCompleted,
          allowCompleted: opts?.allowCompleted,
          taskId: opts?.resumeTaskId,
          model: opts?.model,
          effort: opts?.effort,
          profileId: opts?.profileId,
        },
        entryFence,
        false,
        opts?.validateBeforeActivate,
      );
    }
    if (freshLinked?.status === "completed" && goal.status === "awaiting_human" && !opts?.continueCompleted) {
      return { ...result(goal, "already_completed", completedMessage(goal)), runStatus: freshLinked.status };
    }

    return this.launchCommittedGoal(goal, opts, false, entryFence);
  }

  /**
   * Shared goal resume contract (Director and daemon RPC): the same idempotent start-or-resume as a commit,
   * with continueCompleted enabled and an optional note for the resumed orchestrator.
   */
  async resumeGoalDetailed(goalId: string, opts?: { note?: string }): Promise<GoalCommitResult> {
    return this.commitGoalDetailed(goalId, {
      continueCompleted: true,
      ...(opts?.note?.trim() ? { note: opts.note.trim() } : {}),
    });
  }

  /**
   * Run-level resume entry point for Director tools and daemon RPCs.
   * Routes runs linked to a non-terminal goal that does not hold a slot through commitGoalDetailed
   * so admission caps, FIFO queueing, and goal status sync apply uniformly.
   */
  async resumeRunDetailed(
    runId: string,
    opts?: {
      trigger?: "manual" | "auto_timer" | "quota_recovered" | "user_timer";
      userMessage?: string;
      note?: string;
    },
  ): Promise<ResumeRunResult & { goalId?: string; goalStatus?: GoalStatus; queuePosition?: number }> {
    this.assertRunGoalNotTerminal(runId);
    const goal = this.goalForRun(runId);
    const note = (opts?.note ?? opts?.userMessage)?.trim() || undefined;
    if (!goal || this.isGoalOccupyingSlot(goal)) {
      const priorRunStatus = this.orchestrator.getEffectiveRun(runId)?.status;
      const res = await this.orchestrator.resumeRun(runId, {
        trigger: opts?.trigger ?? "manual",
        ...(note ? { note } : {}),
        ...(goal && (goal.status === "awaiting_human" || goal.status === "verifying" || goal.status === "reviewing")
          ? { resumeCompletedOrchestrator: true }
          : {}),
      });
      this.onRunResumed(res.run.id, priorRunStatus, res.outcome === "resumed");
      const freshGoal = goal ? this.goals.getGoal(goal.id) : null;
      return {
        ...res,
        ...(freshGoal ? { goalId: freshGoal.id, goalStatus: freshGoal.status } : {}),
      };
    }

    const commitRes = await this.commitGoalDetailed(goal.id, {
      trigger: opts?.trigger ?? "manual",
      ...(note ? { note } : {}),
      continueCompleted: true,
    });
    const run = commitRes.runResult?.run ?? this.orchestrator.getEffectiveRun(runId) ?? this.db.getRun(runId)!;
    if (commitRes.outcome === "queued") {
      return {
        resumed: false,
        resumedTaskIds: [],
        run,
        outcome: "queued",
        runStatus: run.status,
        message: commitRes.message,
        reason: "queued_for_goal_slot",
        ...(commitRes.queuePosition !== undefined ? { queuePosition: commitRes.queuePosition } : {}),
        goalId: commitRes.goal.id,
        goalStatus: commitRes.goal.status,
      };
    }
    if (commitRes.runResult) {
      return {
        ...commitRes.runResult,
        goalId: commitRes.goal.id,
        goalStatus: commitRes.goal.status,
      };
    }
    const mappedOutcome: ResumeRunResult["outcome"] =
      commitRes.outcome === "resumed" || commitRes.outcome === "started"
        ? "resumed"
        : commitRes.outcome === "already_active"
          ? "already_active"
          : commitRes.outcome === "already_completed"
            ? "already_completed"
            : "nothing_to_resume";
    return {
      resumed: mappedOutcome === "resumed",
      resumedTaskIds: commitRes.resumedTaskIds ?? [],
      run,
      outcome: mappedOutcome,
      runStatus: commitRes.runStatus ?? run.status,
      message: commitRes.message,
      ...(mappedOutcome === "already_active" ? { alreadyRunning: true, reason: "already_running" as const } : {}),
      goalId: commitRes.goal.id,
      goalStatus: commitRes.goal.status,
    };
  }

  /**
   * Task-level resume entry point for Director tools and daemon RPCs.
   * Routes tasks belonging to a goal that does not hold a slot through commitGoalDetailed so goal admission applies.
   */
  async resumeTaskForCaller(
    taskId: string,
    opts?: {
      note?: string;
      model?: string;
      effort?: string;
      profileId?: string;
    },
  ): Promise<ResumeTaskResult & { goalId?: string; goalStatus?: GoalStatus }> {
    const taskBefore = this.db.getTask(taskId);
    if (!taskBefore) {
      return this.orchestrator.resumeTaskDetailed(taskId, opts);
    }
    this.assertRunGoalNotTerminal(taskBefore.runId);
    const goal = this.goalForRun(taskBefore.runId);
    if (!goal || this.isGoalOccupyingSlot(goal)) {
      const priorRunStatus = this.orchestrator.getEffectiveRun(taskBefore.runId)?.status;
      const res = await this.orchestrator.resumeTaskDetailed(taskId, opts);
      this.onRunResumed(res.task.runId, priorRunStatus, res.outcome === "resumed");
      const freshGoal = goal ? this.goals.getGoal(goal.id) : null;
      return {
        ...res,
        ...(freshGoal ? { goalId: freshGoal.id, goalStatus: freshGoal.status } : {}),
      };
    }

    const commitRes = await this.commitGoalDetailed(goal.id, {
      resumeTaskId: taskId,
      continueCompleted: true,
      ...(opts?.note ? { note: opts.note } : {}),
      ...(opts?.model ? { model: opts.model } : {}),
      ...(opts?.effort ? { effort: opts.effort } : {}),
      ...(opts?.profileId ? { profileId: opts.profileId } : {}),
    });
    if (commitRes.outcome === "queued") {
      const freshTask = this.db.getTask(taskId) ?? taskBefore;
      return {
        task: freshTask,
        outcome: "already_queued",
        message: commitRes.message,
        ...(commitRes.queuePosition !== undefined ? { queuePosition: commitRes.queuePosition } : {}),
        ...(opts?.note?.trim() ? { noteDelivered: false } : {}),
        goalId: commitRes.goal.id,
        goalStatus: commitRes.goal.status,
      };
    }
    if (commitRes.taskResult) {
      return {
        ...commitRes.taskResult,
        goalId: commitRes.goal.id,
        goalStatus: commitRes.goal.status,
      };
    }
    const freshTask = this.db.getTask(taskId) ?? taskBefore;
    const outcome: ResumeTaskResult["outcome"] =
      commitRes.outcome === "resumed"
        ? "resumed"
        : commitRes.outcome === "already_active"
          ? "already_active"
          : commitRes.outcome === "already_completed"
            ? "already_completed"
            : "waiting";
    return {
      task: freshTask,
      outcome,
      message: commitRes.message,
      goalId: commitRes.goal.id,
      goalStatus: commitRes.goal.status,
    };
  }

  /**
   * Invalidates any queued resume intent for a run's linked goal (called on run.stop / run.status -> stopped).
   * Bumps goalPauseEpoch to fence in-flight commits, clears pending undelivered amendments, cancels resume timers,
   * and removes the goal from the admission queue without altering goal.status.
   */
  invalidateQueuedResumeForRun(runId: string, reason = "Run stopped"): boolean {
    const goal = this.goalForRun(runId);
    if (!goal) return false;
    this.goalPauseEpoch.set(goal.id, (this.goalPauseEpoch.get(goal.id) ?? 0) + 1);
    this.queuedResumeEpochs.delete(goal.id);
    this.undeliveredAmendments.delete(goal.id);
    for (const t of this.db.timers.list({ ownerKind: "chat", status: "pending" })) {
      if (t.resumeGoal === true && t.goalId === goal.id) this.db.timers.cancel(t.id, reason);
    }
    const removed = this.db.admissionQueue.remove("goal", goal.id);
    if (removed) this.syncQueuedGoalProgress();
    return removed;
  }

  /**
   * Invalidates a task-specific queued resume intent when that task is cancelled (task.cancel / task.status -> cancelled).
   * Leaves run-level or other-task queued intents untouched.
   */
  invalidateQueuedResumeForTask(taskId: string, _reason = "Task cancelled"): boolean {
    const task = this.db.getTask(taskId);
    if (!task) return false;
    const goal = this.goalForRun(task.runId);
    if (!goal) return false;
    const entry = this.db.admissionQueue.get("goal", goal.id);
    const launchOpts = (entry?.launchOpts ?? null) as QueuedGoalLaunchOpts | null;
    if (!entry || launchOpts?.resume?.taskId !== taskId) return false;
    this.goalPauseEpoch.set(goal.id, (this.goalPauseEpoch.get(goal.id) ?? 0) + 1);
    this.queuedResumeEpochs.delete(goal.id);
    const removed = this.db.admissionQueue.remove("goal", goal.id);
    if (removed) this.syncQueuedGoalProgress();
    return removed;
  }

  /**
   * Admission gate for quota recovery (`auto_timer`, `quota_recovered`, `user_timer`, or manual `resumeRunFromQuota`).
   * Preserves the fast path for runs with no linked goal or executing goals that already hold a quota slot;
   * routes non-slot-holders through `commitGoalDetailed` so `maxConcurrentGoals` and FIFO ordering apply before activation.
   */
  async admitQuotaResume(
    runId: string,
    opts?: { trigger?: "manual" | "auto_timer" | "quota_recovered" | "user_timer"; userMessage?: string },
  ): Promise<
    | { mode: "fast_path" }
    | {
        mode: "handled";
        resumed: boolean;
        queued: boolean;
        queuePosition?: number;
        resumedTaskIds: string[];
        run: RunRecord;
        goalId: string;
        goalStatus: GoalStatus;
      }
  > {
    const goal = this.goalForRun(runId);
    if (!goal || this.isGoalOccupyingSlot(goal)) {
      return { mode: "fast_path" };
    }
    const rawRun = this.db.getRun(runId);
    if (!rawRun) throw new Error(`Unknown run ${runId}`);
    if (goal.status === "achieved" || goal.status === "cancelled") {
      return {
        mode: "handled",
        resumed: false,
        queued: false,
        resumedTaskIds: [],
        run: rawRun,
        goalId: goal.id,
        goalStatus: goal.status,
      };
    }
    const trigger = opts?.trigger ?? "quota_recovered";
    // Automatic quota recovery must not resurrect an explicitly paused goal; user_timer/manual still go through admission.
    if (goal.status === "paused" && (trigger === "auto_timer" || trigger === "quota_recovered")) {
      return {
        mode: "handled",
        resumed: false,
        queued: false,
        resumedTaskIds: [],
        run: rawRun,
        goalId: goal.id,
        goalStatus: goal.status,
      };
    }
    const hasPausedQuota = this.db.listTasks(runId).some((t) => t.status === "paused_quota");
    if (!hasPausedQuota) {
      return {
        mode: "handled",
        resumed: false,
        queued: false,
        resumedTaskIds: [],
        run: rawRun,
        goalId: goal.id,
        goalStatus: goal.status,
      };
    }
    const commitRes = await this.commitGoalDetailed(goal.id, {
      trigger,
      quotaOnly: true,
      ...(opts?.userMessage ? { userMessage: opts.userMessage } : {}),
    });
    const runAfter =
      commitRes.runResult?.run ?? this.orchestrator.getEffectiveRun(runId) ?? this.db.getRun(runId) ?? rawRun;
    return {
      mode: "handled",
      resumed: commitRes.outcome === "resumed",
      queued: commitRes.outcome === "queued",
      ...(commitRes.queuePosition !== undefined ? { queuePosition: commitRes.queuePosition } : {}),
      resumedTaskIds: commitRes.resumedTaskIds ?? [],
      run: runAfter,
      goalId: commitRes.goal.id,
      goalStatus: commitRes.goal.status,
    };
  }

  /**
   * Explicit pause (or cancel) of a goal: wins over any launch or resume already in flight, cancels pending chat
   * timers that would resume it, leaves the admission queue, stops its linked run and admits queued goals.
   */
  async pauseGoal(goalId: string, reason: string, status: "paused" | "cancelled" = "paused"): Promise<GoalRecord> {
    this.noteGoalPaused(goalId, reason);
    this.queuedResumeEpochs.delete(goalId);
    this.undeliveredAmendments.delete(goalId);
    this.db.admissionQueue.remove("goal", goalId);
    const g = this.goals.setStatus(goalId, status, reason);
    if (g.linkedRunId) {
      await this.orchestrator.stopRun(g.linkedRunId, status === "paused" ? "Goal paused" : "Goal cancelled");
      if (status === "cancelled") this.autoResolveGoalEscalations(g.linkedRunId, `Auto-resolved: goal ${g.id} cancelled`);
    }
    void this.drainGoalQueue(g.repoRoot).catch(() => {});
    return g;
  }

  /** Bumps the goal's pause epoch and cancels earlier pending chat timers that would resume it. Returns the cancelled count. */
  noteGoalPaused(goalId: string, reason: string): number {
    this.goalPauseEpoch.set(goalId, (this.goalPauseEpoch.get(goalId) ?? 0) + 1);
    this.bumpReviewInvalidationEpoch(goalId);
    let cancelled = 0;
    for (const t of this.db.timers.list({ ownerKind: "chat", status: "pending" })) {
      if (t.resumeGoal === true && t.goalId === goalId && this.db.timers.cancel(t.id, reason)) cancelled++;
    }
    return cancelled;
  }

  /** Tool result for goal_commit / goal_create(commit_immediately): the goal plus its idempotent start-or-resume state. */
  private goalCommitToolResult(res: GoalCommitResult, presentationId: string | undefined): Record<string, unknown> {
    const qEntry = this.db.admissionQueue.get("goal", res.goal.id);
    return {
      ...res.goal,
      ...(qEntry ? { queued: true, queuePosition: qEntry.position } : {}),
      evidenceDir: goalEvidenceDirOrNull(res.goal, this.storage),
      runId: res.goal.linkedRunId,
      goalStatus: res.goal.status,
      outcome: res.outcome,
      message: res.message,
      presentation_id: presentationId,
    };
  }

  private drainingGoals = false;

  /** Admits queued goals in strict queue order whenever capacity opens or `maxConcurrentGoals` increases. */
  async drainGoalQueue(repoRoot?: string): Promise<string[]> {
    if (this.disposed) return [];
    if (this.drainingGoals) {
      // Rerun once the current drain finishes so capacity freed meanwhile is not missed.
      if (repoRoot) this.pendingDrainRepos.add(repoRoot);
      else this.pendingDrainAll = true;
      return [];
    }
    this.drainingGoals = true;
    const startedIds: string[] = [];
    try {
      const limit = Math.max(1, this.config.goals.maxConcurrentGoals ?? 4);
      const repos = repoRoot
        ? [repoRoot]
        : [...new Set(this.db.admissionQueue.list({ lane: "goal" }).map((e) => e.repoRoot))];
      for (const repo of repos) {
        while (!this.disposed) {
          const next = this.db.admissionQueue.peekNext("goal", repo);
          if (!next) break;
          const goal = this.goals.getGoal(next.targetId);
          if (
            !goal ||
            this.launchingGoals.has(goal.id) ||
            ["achieved", "cancelled", "executing", "verifying", "reviewing"].includes(goal.status)
          ) {
            this.db.admissionQueue.remove("goal", next.targetId);
            continue;
          }
          const activeCount = this.countActiveGoals(repo);
          if (!next.forceStart && activeCount >= limit) break;
          const launchOpts = (next.launchOpts ?? {}) as QueuedGoalLaunchOpts;
          try {
            const hasQueuedResume = launchOpts.resume !== undefined;
            const linked = goal.linkedRunId ? this.orchestrator.getEffectiveRun(goal.linkedRunId) : null;
            const queuedEpoch = this.queuedResumeEpochs.get(goal.id);
            const invalidatedByStopOrPause =
              queuedEpoch !== undefined &&
              (queuedEpoch.pauseEpoch !== (this.goalPauseEpoch.get(goal.id) ?? 0) ||
                (linked !== null &&
                  queuedEpoch.runId === linked.id &&
                  queuedEpoch.runStopEpoch !== this.orchestrator.getRunStopEpoch(linked.id)));
            if (invalidatedByStopOrPause) {
              this.db.admissionQueue.remove("goal", next.targetId);
              this.queuedResumeEpochs.delete(goal.id);
              continue;
            }
            if (linked?.status === "stopped") {
              const allowStopped = Boolean(launchOpts.resume?.allowStopped && !launchOpts.resume?.quotaOnly);
              const stoppedSeqChanged =
                launchOpts.resume?.stoppedRunStopSeq !== undefined &&
                this.db.getLatestRunStopSeq(linked.id) !== launchOpts.resume.stoppedRunStopSeq;
              const stoppedSinceRestart =
                queuedEpoch === undefined &&
                ((this.goalPauseEpoch.get(goal.id) ?? 0) > 0 || this.orchestrator.getRunStopEpoch(linked.id) > 0);
              if (!allowStopped || stoppedSeqChanged || stoppedSinceRestart) {
                // Never restart a stopped run from a pre-stop or stale queue entry (preserves goal-30 stop fences).
                this.db.admissionQueue.remove("goal", next.targetId);
                this.queuedResumeEpochs.delete(goal.id);
                continue;
              }
            }
            if (launchOpts.resume?.quotaOnly) {
              const trigger = launchOpts.resume.trigger ?? "quota_recovered";
              const blockedByPause =
                goal.status === "paused" && (trigger === "auto_timer" || trigger === "quota_recovered");
              const hasPausedQuota = Boolean(
                linked && this.db.listTasks(linked.id).some((t) => t.status === "paused_quota"),
              );
              if (!linked || !hasPausedQuota || blockedByPause) {
                // Quota-recovery intent must only resume quota-paused tasks; drop when none remain without starting other tasks.
                this.db.admissionQueue.remove("goal", next.targetId);
                this.queuedResumeEpochs.delete(goal.id);
                continue;
              }
            }
            let res: GoalCommitResult;
            if (linked) {
              const canResumeLinked =
                Boolean(launchOpts.resume?.taskId) ||
                Boolean(launchOpts.resume?.quotaOnly) ||
                linked.status === "active" ||
                linked.status === "paused_quota" ||
                linked.status === "failed" ||
                (linked.status === "stopped" && Boolean(launchOpts.resume?.allowStopped)) ||
                (linked.status === "completed" && Boolean(launchOpts.resume?.continueCompleted));
              if (!canResumeLinked) {
                // Completed linked run without opt-in to continue: drop stale queue entry without creating a fresh run.
                this.db.admissionQueue.remove("goal", next.targetId);
                this.queuedResumeEpochs.delete(goal.id);
                continue;
              }
              // When the linked run became active (or is resumable), re-evaluate in place rather than starting a fresh run.
              res = await this.resumeLinkedGoalRun(goal, linked, launchOpts.resume, undefined, true);
            } else if (hasQueuedResume) {
              // Durable resume intent without a linked run must not turn into a fresh run launch.
              this.db.admissionQueue.remove("goal", next.targetId);
              this.queuedResumeEpochs.delete(goal.id);
              continue;
            } else {
              res = await this.launchCommittedGoal(goal, launchOpts, true);
            }
            if (res.outcome === "started" || res.outcome === "resumed") startedIds.push(goal.id);
          } catch (err) {
            this.db.admissionQueue.remove("goal", next.targetId);
            this.queuedResumeEpochs.delete(goal.id);
            this.goals.reportProgress(goal.id, {
              phase: "queue_launch_error",
              summary: `Failed to launch from queue: ${err instanceof Error ? err.message : String(err)}`,
            }, "system");
          }
        }
        this.syncQueuedGoalProgress();
      }
    } finally {
      this.drainingGoals = false;
      if (!this.disposed && (this.pendingDrainAll || this.pendingDrainRepos.size > 0)) {
        const repos = [...this.pendingDrainRepos];
        const drainAll = this.pendingDrainAll || repos.length > 1;
        this.pendingDrainAll = false;
        this.pendingDrainRepos.clear();
        void this.drainGoalQueue(drainAll ? undefined : repos[0]).catch(() => {});
      }
    }
    return startedIds;
  }

  /** Emergency force-start for a queued/paused goal or worker (optionally bypassing quota pause). */
  async forceStartQueuedItem(input: {
    lane?: AdmissionLane;
    targetId: string;
    bypassQuota?: boolean;
    reason?: string;
  }): Promise<Record<string, unknown>> {
    const targetId = input.targetId.trim();
    const lane: AdmissionLane =
      input.lane ?? (targetId.startsWith("goal-") || this.goals.getGoal(targetId) ? "goal" : "worker");
    const warning = "Force-start bypasses admission/quota protections; use sparingly for urgent work only.";

    if (lane === "worker") {
      return await this.orchestrator.forceStartWorker(targetId, {
        bypassQuota: input.bypassQuota,
        reason: input.reason,
      });
    }

    const goal = this.goals.getGoal(targetId);
    if (!goal) throw new Error(`Unknown goal ${targetId}`);

    // If the goal is queued in the admission queue, verify quota override before marking forced and launching.
    const qEntry = this.db.admissionQueue.get("goal", goal.id);
    if (qEntry) {
      const launchOpts = (qEntry.launchOpts ?? {}) as QueuedGoalLaunchOpts;
      const resumeOpts = launchOpts.resume;
      if (goal.linkedRunId) {
        const run = this.orchestrator.getEffectiveRun(goal.linkedRunId) ?? this.db.getRun(goal.linkedRunId);
        const quotaSt = this.orchestrator.getRunQuotaStatus(goal.linkedRunId);
        const hasPausedQuota = this.db.listTasks(goal.linkedRunId).some((t) => t.status === "paused_quota");
        const isQuotaPaused = Boolean(
          run &&
            run.status !== "stopped" &&
            (run.status === "paused_quota" ||
              quotaSt ||
              (resumeOpts?.taskId ? this.db.getTask(resumeOpts.taskId)?.status === "paused_quota" : hasPausedQuota)),
        );
        if (isQuotaPaused && !input.bypassQuota) {
          throw new Error(
            `Goal ${goal.id} (${goal.linkedRunId}) is paused on quota; pass bypass_quota: true to force-start despite quota.`,
          );
        }
      }
      this.db.admissionQueue.markForceStart("goal", goal.id);
      const res = await this.commitGoalDetailed(goal.id, {
        profileId: resumeOpts?.profileId ?? launchOpts.profileId,
        model: resumeOpts?.model ?? launchOpts.model,
        effort: resumeOpts?.effort ?? launchOpts.effort,
        ...(resumeOpts?.note ? { note: resumeOpts.note } : {}),
        ...(resumeOpts?.userMessage ? { userMessage: resumeOpts.userMessage } : {}),
        ...(resumeOpts?.trigger ? { trigger: resumeOpts.trigger } : {}),
        ...(resumeOpts?.continueCompleted ? { continueCompleted: true } : {}),
        ...(resumeOpts?.allowCompleted ? { allowCompleted: true } : {}),
        ...(resumeOpts?.quotaOnly ? { quotaOnly: true } : {}),
        ...(resumeOpts?.taskId ? { resumeTaskId: resumeOpts.taskId } : {}),
        forceStart: true,
      });
      const started = res.outcome === "started" || res.outcome === "resumed";
      return {
        goal: res.goal,
        outcome: res.outcome,
        message: res.message,
        action: started ? "force_started_queued_goal" : `force_start_${res.outcome}`,
        warning,
      };
    }

    // If the goal's linked run is quota-paused and bypassQuota is true, force-resume it immediately bypassing admission.
    if (goal.linkedRunId) {
      this.assertRunGoalNotTerminal(goal.linkedRunId);
      const run = this.orchestrator.getEffectiveRun(goal.linkedRunId) ?? this.db.getRun(goal.linkedRunId);
      const quotaSt = this.orchestrator.getRunQuotaStatus(goal.linkedRunId);
      const hasPausedQuota = this.db.listTasks(goal.linkedRunId).some((t) => t.status === "paused_quota");
      if (run && run.status !== "stopped" && (run.status === "paused_quota" || quotaSt || hasPausedQuota)) {
        if (!input.bypassQuota) {
          throw new Error(`Goal ${goal.id} (${goal.linkedRunId}) is paused on quota; pass bypass_quota: true to force-start despite quota.`);
        }
        if (!hasPausedQuota) {
          return {
            goal: this.goals.getGoal(goal.id)!,
            resumed: { resumed: false, resumedTaskIds: [], run },
            outcome: "nothing_to_resume",
            action: "force_start_nothing_to_resume",
            warning,
          };
        }
        const pauseEpochBefore = this.goalPauseEpoch.get(goal.id) ?? 0;
        const runStopEpochBefore = this.orchestrator.getRunStopEpoch(goal.linkedRunId);
        const resumed = await this.orchestrator.resumeRunFromQuota(goal.linkedRunId, {
          trigger: "manual",
          userMessage: input.reason ?? "Force-started bypassing quota pause",
          bypassAdmission: true,
        });
        const freshAfterResume = this.goals.getGoal(goal.id)!;
        const pausedOrStoppedSince =
          (this.goalPauseEpoch.get(goal.id) ?? 0) !== pauseEpochBefore ||
          this.orchestrator.getRunStopEpoch(goal.linkedRunId) !== runStopEpochBefore ||
          (goal.status !== "paused" && freshAfterResume.status === "paused") ||
          freshAfterResume.status === "cancelled" ||
          freshAfterResume.status === "achieved";
        if (pausedOrStoppedSince) {
          const liveRun = this.orchestrator.getEffectiveRun(goal.linkedRunId) ?? this.db.getRun(goal.linkedRunId);
          if (liveRun && liveRun.status === "active") {
            const stopReason =
              freshAfterResume.status === "cancelled"
                ? "Goal cancelled"
                : freshAfterResume.status === "paused"
                  ? "Goal paused"
                  : "Stopped during force-start";
            await this.orchestrator.stopRun(goal.linkedRunId, stopReason);
          }
          this.syncQueuedGoalProgress();
          const settledGoal = this.goals.getGoal(goal.id) ?? freshAfterResume;
          const settledRun =
            this.orchestrator.getEffectiveRun(goal.linkedRunId) ?? this.db.getRun(goal.linkedRunId) ?? resumed.run;
          return {
            goal: settledGoal,
            resumed: { resumed: false, resumedTaskIds: [], run: settledRun },
            outcome: "stopped",
            action: "force_start_stopped",
            warning,
          };
        }
        if (resumed.resumed) {
          const orch = this.db.listTasks(goal.linkedRunId).find((t) => t.tier === 1 && t.profileId !== "director");
          if (orch && resumed.resumedTaskIds.includes(orch.id)) {
            const latestGoal = this.goals.getGoal(goal.id);
            if (latestGoal) {
              this.clearUndeliveredAmendment(goal.id, latestGoal.version);
              if (orch.goalVersion == null || orch.goalVersion < latestGoal.version) {
                this.db.updateTask(orch.id, { goalVersion: latestGoal.version });
              }
            }
          }
          this.onRunResumed(goal.linkedRunId, run.status, true);
          const fresh = this.goals.getGoal(goal.id)!;
          if (!["executing", "verifying", "reviewing", "cancelled", "achieved", "paused"].includes(fresh.status)) {
            this.goals.setStatus(goal.id, "executing", "Force-resumed from quota pause");
            this.bumpReviewInvalidationEpoch(goal.id);
          }
          this.syncQueuedGoalProgress();
        }
        return {
          goal: this.goals.getGoal(goal.id)!,
          resumed,
          outcome: resumed.resumed ? "resumed" : "nothing_to_resume",
          action: resumed.resumed ? "force_resumed_goal_from_quota" : "force_start_nothing_to_resume",
          warning,
        };
      }
    }

    throw new Error(`Goal ${goal.id} (status: ${goal.status}) is neither queued nor paused on quota.`);
  }

  /**
   * Refuses to resume a run whose linked goal is already achieved or cancelled: resuming would reactivate the run
   * of a finished goal. Runs with no linked goal are unaffected.
   */
  assertRunGoalNotTerminal(runId: string): void {
    const row = this.db.db
      .prepare("SELECT id FROM goals WHERE linked_run_id = ? ORDER BY updated_at DESC LIMIT 1")
      .get(runId) as { id: string } | null;
    const goal = row ? this.goals.getGoal(row.id) : null;
    if (goal && (goal.status === "achieved" || goal.status === "cancelled")) {
      throw new Error(
        `Cannot resume run ${runId}: goal ${goal.id} is already ${goal.status}. Create a new goal with goal_create for follow-up work.`,
      );
    }
  }

  /**
   * Pre-validates combined goal amendment inputs (contract patch, budget patch, and/or verifyRef)
   * before any engine write occurs, preventing partial persistence on rejection.
   */
  private validateGoalAmendInputs(
    goalId: string,
    input: {
      contractPatch?: Parameters<GoalEngine["amendGoal"]>[1];
      budgetPatch?: { maxReviewCycles?: number; maxNoProgressCycles?: number };
      hasVerifyRef?: boolean;
      verifyRefVal?: string | null;
    },
  ): void {
    const cur = this.goals.getGoal(goalId);
    if (!cur) throw new Error(`Unknown goal ${goalId}`);

    if (input.hasVerifyRef) {
      if (cur.status === "cancelled") throw new Error("Cannot amend a cancelled goal");
      validateVerifyRef(input.verifyRefVal);
    }

    if (input.budgetPatch) {
      if (cur.status === "achieved" || cur.status === "cancelled") {
        throw new Error(`Cannot update budgets on a ${cur.status} goal`);
      }
      if (input.budgetPatch.maxReviewCycles !== undefined) {
        if (
          typeof input.budgetPatch.maxReviewCycles !== "number" ||
          !Number.isInteger(input.budgetPatch.maxReviewCycles) ||
          input.budgetPatch.maxReviewCycles < 0
        ) {
          throw new Error(
            `budgets.maxReviewCycles must be a non-negative integer (got ${String(input.budgetPatch.maxReviewCycles)})`,
          );
        }
      }
      if (input.budgetPatch.maxNoProgressCycles !== undefined) {
        if (
          typeof input.budgetPatch.maxNoProgressCycles !== "number" ||
          !Number.isInteger(input.budgetPatch.maxNoProgressCycles) ||
          input.budgetPatch.maxNoProgressCycles < 1
        ) {
          throw new Error(
            `budgets.maxNoProgressCycles must be a positive integer (got ${String(input.budgetPatch.maxNoProgressCycles)})`,
          );
        }
      }
    }

    if (input.contractPatch) {
      const patch = input.contractPatch;
      if (cur.status === "cancelled") throw new Error("Cannot amend a cancelled goal");
      const removedSet = new Set(patch.removeCriteriaIds ?? []);
      let nextCriteria = cur.criteria.filter((c) => !removedSet.has(c.id));
      for (const upd of patch.updateCriteria ?? []) {
        const idx = nextCriteria.findIndex((c) => c.id === upd.id);
        if (idx >= 0) {
          const existing = nextCriteria[idx]!;
          nextCriteria[idx] = {
            id: existing.id,
            description: upd.description !== undefined ? upd.description : existing.description,
            kind: upd.kind !== undefined ? upd.kind : existing.kind,
            command: upd.command !== undefined ? upd.command : existing.command,
            required: upd.required !== undefined ? upd.required : existing.required,
          };
        } else {
          throw new Error(
            `Unknown criterion id '${upd.id}' in updateCriteria (current: ${nextCriteria.map((c) => c.id).join(", ")})`,
          );
        }
      }
      const addedCriteria: GoalCriterion[] = (patch.addCriteria ?? []).map((c, idx) => ({
        id: c.id ?? `c${cur.version + 1}_${idx + 1}`,
        description: c.description,
        kind: c.kind,
        command: c.command,
        required: c.required !== false,
      }));
      nextCriteria = [...nextCriteria, ...addedCriteria];
      if (nextCriteria.length === 0 && (cur.verificationMode !== "none" || cur.criteria.length > 0)) {
        throw new Error("Goal amendment cannot remove all acceptance criteria");
      }
      for (const c of nextCriteria) {
        if (c.kind === "deterministic" && !c.command?.trim()) {
          throw new Error(
            `Deterministic criterion '${c.id}' requires a non-empty shell 'command' (or change kind to 'behavioral'/'architectural').`,
          );
        }
      }
      if (patch.description !== undefined && patch.appendDescription !== undefined) {
        throw new Error("Provide either description (full replacement) or appendDescription (extend), not both.");
      }
      if (patch.appendDescription !== undefined) {
        if (!patch.appendDescription.trim()) throw new Error("appendDescription must be a non-empty string.");
      } else if (patch.description !== undefined) {
        const replaced = patch.description.trim();
        if (!replaced) {
          throw new Error("description replacement cannot be empty; omit it to keep the current description.");
        }
        if (replaced !== cur.description && replaced.length < cur.description.length && !patch.confirmReplaceDescription) {
          throw new Error(
            `Refusing to replace goal ${cur.id} description (${cur.description.length} chars) with shorter text (${replaced.length} chars). "description" replaces the whole description. Use append_description/appendDescription to add instructions, or pass confirm_replace_description/confirmReplaceDescription: true.`,
          );
        }
      }
    }
  }

  async amendGoal(
    goalId: string,
    patch: Parameters<GoalEngine["amendGoal"]>[1],
    opts?: {
      source?: "director" | "user" | "external";
      actorChatSessionId?: string;
      budgets?: { maxReviewCycles?: number; maxNoProgressCycles?: number };
      hasVerifyRef?: boolean;
      verifyRef?: string | null;
    },
  ): Promise<{
    goal: GoalRecord;
    delta: ReturnType<GoalEngine["amendGoal"]>["delta"];
    delivery: { delivered: boolean; via: "steer" | "resume" | "none"; reason?: string };
    affectedTasks: AffectedAmendmentTask[];
    supersededEscalationIds: string[];
    openEscalations: Array<Pick<EscalationRecord, "id" | "severity" | "category" | "title">>;
    budgetsBefore?: GoalBudgets;
    budgetsAfter?: GoalBudgets;
  }> {
    this.validateGoalAmendInputs(goalId, {
      contractPatch: patch,
      budgetPatch: opts?.budgets,
      hasVerifyRef: opts?.hasVerifyRef,
      verifyRefVal: opts?.verifyRef,
    });
    const preAmendGoal = this.goals.getGoal(goalId);
    const heldSlotBeforeAmend = preAmendGoal ? this.isGoalOccupyingSlot(preAmendGoal) : false;
    const budgetsBefore = opts?.budgets ? this.goals.updateBudgets(goalId, opts.budgets).before : undefined;
    const { goal: amendedBase, delta, supersededEscalationIds } = this.goals.amendGoal(goalId, patch);
    const wantsExecution = amendedBase.status === "executing";
    // A non-slot-holder must not acquire a slot or appear executing before admission succeeds;
    // keep it in awaiting_human synchronously so slot counts and admission checks reflect pre-amend ownership.
    const deferredActivation = !heldSlotBeforeAmend && wantsExecution;
    const postAmendGoal = deferredActivation
      ? this.goals.setStatus(amendedBase.id, "awaiting_human")
      : amendedBase;
    const goal = opts?.hasVerifyRef ? this.goals.setVerifyRef(postAmendGoal.id, opts.verifyRef ?? null) : postAmendGoal;
    const source = opts?.source ?? "external";
    let amendedGoal = goal;
    let delivery: { delivered: boolean; via: "steer" | "resume" | "none"; reason?: string } = { delivered: false, via: "none" };
    const affectedTasks: AffectedAmendmentTask[] = [];
    const strand = (reason: string) => {
      delivery = { delivered: false, via: "none", reason };
      amendedGoal = this.handOffStrandedGoal(goal, reason);
    };

    if (goal.linkedRunId) {
      // Persist updated Goal Contract text onto runs.goal and Blackboard so rollovers/resumes never see stale v1 requirements
      const criteriaSummary = goal.criteria
        .map((c) => `- [${c.id}] (${c.kind}${c.required ? ", required" : ""}): ${c.description}${c.command ? ` [cmd: ${c.command}]` : ""}`)
        .join("\n");
      const updatedObjective = [
        `GOAL ${goal.id} (v${goal.version}): ${goal.title}`,
        goal.description,
        "",
        "Acceptance Criteria:",
        criteriaSummary,
        ...(goal.nonGoals.length ? ["", "Non-Goals:", ...goal.nonGoals.map((n) => `- ${n}`)] : []),
        ...evidenceDirLines(goal, this.storage),
      ].join("\n");
      this.db.updateRunGoal(goal.linkedRunId, updatedObjective);

      this.db.emitEvent(goal.linkedRunId, null, "goal.amended", { goalId: goal.id, delta, source });
      // Steer active Tier 1 Orchestrator (or relaunch in-place if settled!) with the structured vN -> vN+1 delta
      const allRunTasks = this.db.listTasks(goal.linkedRunId);
      const orch = allRunTasks.find((t) => t.tier === 1);
      if (orch) {
        // Refresh Tier 1's title, objective, and stored handoff goalInvariants so rollovers never replay stale v1 constraints.
        // Keep T1's bound goalVersion at its old version until live delivery or hydration of goal.version is confirmed.
        let updatedHandoffJson = orch.handoffJson;
        if (orch.handoffJson) {
          try {
            const parsed = JSON.parse(orch.handoffJson) as {
              goalInvariants?: string[];
              architecturalDecisions?: Array<{ decision: string; rationale: string }>;
              activeRisks?: string[];
              nextActions?: string[];
            };
            parsed.goalInvariants = [updatedObjective];
            updatedHandoffJson = JSON.stringify(parsed);
          } catch {
            // keep existing handoffJson if unparseable
          }
        }
        this.db.updateTask(orch.id, {
          title: `Goal ${goal.id} v${goal.version}: ${goal.title}`,
          objective: updatedObjective,
          ...(orch.goalVersion == null ? { goalVersion: delta.fromVersion } : {}),
          ...(updatedHandoffJson !== orch.handoffJson ? { handoffJson: updatedHandoffJson } : {}),
        });
        try {
          // Runs launched before contracts were written at launch get their previous version backfilled from revisions.
          const prevKey = `goal_contract_v${delta.fromVersion}`;
          if (!this.db.blackboardGet(goal.linkedRunId, prevKey)[prevKey]) {
            const prev = this.goals.listRevisions(goal.id).find((r) => r.version === delta.fromVersion);
            if (prev) {
              this.db.blackboardSet(
                goal.linkedRunId,
                prevKey,
                { version: prev.version, title: prev.title, description: prev.description, criteria: prev.criteria, nonGoals: prev.nonGoals, delta: prev.delta },
                orch.id,
              );
            }
          }
        } catch {
          // Backfill is best effort.
        }
        this.db.blackboardSet(
          goal.linkedRunId,
          `goal_contract_v${goal.version}`,
          { version: goal.version, title: goal.title, description: goal.description, criteria: goal.criteria, nonGoals: goal.nonGoals, delta },
          orch.id,
        );

        // Arm the in-flight amendment guard synchronously before the first await / worker fanout, so Tier 1 cannot
        // settle or trigger verification against the prior contract while worker steers are awaiting.
        const baseSteerMsg = formatAmendmentDelta(goal, delta, { audience: "orchestrator" });
        const tracker = this.trackAmendmentDelivery(goal.id, goal.version, goal.linkedRunId, orch.id, baseSteerMsg);
        if (wantsExecution) tracker.armInFlight();

        const terminalStatuses = new Set(["completed", "failed", "cancelled", "blocked", "returned_for_rescope"]);
        const isCurrentAmendment = () => {
          const latest = this.goals.getGoal(goal.id);
          return latest !== null && latest.version === goal.version && latest.status === goal.status;
        };

        // Deliver the amendment delta directly to every live tier 2/3 task bound to an older (or NULL) goal version.
        const liveAmendStatuses = new Set(["running", "waiting_children", "ready", "pending", "draining"]);
        const changedCriterionIds = [
          ...new Set([...delta.removedCriteriaIds, ...delta.modifiedCriteria.map((c) => c.id)]),
        ];
        const escapeRe = (s: string) => s.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
        const candidateWorkers = allRunTasks.filter(
          (t) =>
            (t.tier === 2 || t.tier === 3) &&
            liveAmendStatuses.has(t.status) &&
            (t.goalVersion == null || t.goalVersion < delta.toVersion),
        );
        // Record an observed upper-bound version on linked workers that ran across migration with NULL goal_version
        // before awaiting steers; tasks outside goal-linked runs are never touched and stay NULL.
        for (const worker of candidateWorkers) {
          if (worker.goalVersion == null) {
            this.db.updateTask(worker.id, { goalVersion: delta.fromVersion });
          }
        }
        for (const worker of candidateWorkers) {
          if (!isCurrentAmendment()) break;
          const freshWorker = this.db.getTask(worker.id);
          if (freshWorker && freshWorker.goalVersion != null && freshWorker.goalVersion >= delta.toVersion) continue;
          const expectedGeneration = freshWorker?.generation ?? worker.generation;
          const hay = `${worker.objective}\n${worker.criteria}`;
          const scopeHit = changedCriterionIds.filter((id) =>
            new RegExp(`(?:^|[^A-Za-z0-9_-])${escapeRe(id)}(?:$|[^A-Za-z0-9_-])`).test(hay),
          );
          const observedBoundVersion = worker.goalVersion ?? delta.fromVersion;
          const workerMsg = formatAmendmentDelta(goal, delta, {
            boundVersion: worker.goalVersion ?? null,
            audience: "worker",
            readOnly: worker.readOnly || isReadOnlyKind(worker.kind),
          });
          const steerRes = await this.orchestrator.steerTaskDetailed(worker.id, workerMsg);
          const stillCurrent = isCurrentAmendment();
          let action: AffectedAmendmentTask["action"];
          if (steerRes.steered && steerRes.live === true) {
            action = "delivered";
            const curWorker = this.db.getTask(worker.id);
            if (
              stillCurrent &&
              curWorker &&
              !terminalStatuses.has(curWorker.status) &&
              curWorker.generation === expectedGeneration &&
              (curWorker.goalVersion == null || curWorker.goalVersion < goal.version)
            ) {
              this.db.updateTask(worker.id, { goalVersion: goal.version });
            }
          } else if (steerRes.steered) {
            action = "queued";
            if (stillCurrent) this.orchestrator.setAmendBindOnDrain(worker.id, goal.version);
          } else {
            action = "refused";
          }
          const entry: AffectedAmendmentTask = {
            taskId: worker.id,
            tier: worker.tier as 2 | 3,
            boundVersion: observedBoundVersion,
            action,
            delivered: action === "delivered",
            mode: steerRes.mode,
            live: steerRes.live === true,
            ...(steerRes.reason ? { reason: steerRes.reason } : {}),
            scopeHit,
          };
          affectedTasks.push(entry);
          if (stillCurrent) {
            this.db.emitEvent(goal.linkedRunId, worker.id, "goal.amendment_task", {
              goalId: goal.id,
              fromVersion: delta.fromVersion,
              toVersion: delta.toVersion,
              ...entry,
            });
          }
          if (!stillCurrent) break;
        }

        if (!isCurrentAmendment()) {
          this.clearUndeliveredAmendment(goal.id, goal.version);
          delivery = { delivered: false, via: "none", reason: "superseded before orchestrator delivery" };
          amendedGoal = this.goals.getGoal(goal.id) ?? goal;
        } else {
          const affectedTasksSummary =
            affectedTasks.length > 0
              ? [
                  "Affected running tasks (tier 2/3):",
                  ...affectedTasks.map(
                    (a) =>
                      `- ${a.taskId} (T${a.tier}, bound v${a.boundVersion ?? "?"}): ${a.action}` +
                      ` [${a.mode ?? "unknown"}, ${a.live ? "live" : "not delivered"}]` +
                      (a.scopeHit.length ? ` scopeHit=[${a.scopeHit.join(", ")}]` : "") +
                      (a.reason ? ` — ${a.reason}` : ""),
                  ),
                ].join("\n")
              : undefined;

          const steerMsg = formatAmendmentDelta(goal, delta, {
            audience: "orchestrator",
            affectedTasksSummary,
          });
          tracker.setSteerMsg(steerMsg);
          // A Tier 1 still launching reads the updated row in its initial prompt; one spawning gets the steer queued and
          // reports its acknowledgement later, so it is not counted as delivered here.
          const res = await this.orchestrator
            .deliverOrQueueLiveSteer(orch.id, steerMsg, { onOutcome: tracker.onOutcome })
            .catch(() => ({ delivered: false, mode: "none" as const }));
          if (!isCurrentAmendment()) {
            this.clearUndeliveredAmendment(goal.id, goal.version);
            delivery = { delivered: false, via: "none", reason: "superseded before orchestrator delivery" };
            amendedGoal = this.goals.getGoal(goal.id) ?? goal;
          } else if (res.delivered) {
            tracker.markDelivered();
            delivery = { delivered: true, via: "steer" };
          } else if (res.mode === "queued_before_handle") {
            const reason = "queued for runner handle; awaiting acknowledgement";
            tracker.armQueued();
            delivery = { delivered: false, via: "none", reason };
          } else {
            tracker.markAnswered();
            let delivered = false;
            let queuedForSlot = false;
            // A live Tier 1 that refused the steer is never resumed: its fallback only queues the note for a turn
            // the stale generation may never take. Its settlement relaunches it with the amendment instead.
            const freshOrch = this.db.getTask(orch.id);
            if (
              wantsExecution &&
              isCurrentAmendment() &&
              freshOrch &&
              terminalStatuses.has(freshOrch.status)
            ) {
              if (!heldSlotBeforeAmend) {
                const commitRes = await this.commitGoalDetailed(goal.id, {
                  resumeTaskId: orch.id,
                  allowCompleted: true,
                  continueCompleted: true,
                  note: steerMsg,
                  validateBeforeActivate: isCurrentAmendment,
                });
                const taskRes = commitRes.taskResult;
                // Only report delivery when this Tier 1 itself resumed or acknowledged a live native steer.
                const orchDelivered = Boolean(
                  (taskRes &&
                    taskRes.task.id === orch.id &&
                    (taskRes.outcome === "resumed" ||
                      (taskRes.noteDelivered === true &&
                        taskRes.noteDelivery?.mode === "native" &&
                        taskRes.noteDelivery?.live === true))) ||
                    (!taskRes &&
                      commitRes.outcome === "resumed" &&
                      (commitRes.resumedTaskIds ?? []).includes(orch.id)),
                );
                if (orchDelivered) {
                  delivered = true;
                  amendedGoal = commitRes.goal;
                } else if (commitRes.outcome === "queued") {
                  queuedForSlot = true;
                  // Keep parked in awaiting_human while queued for a slot so drainGoalQueue admits it when capacity opens.
                  amendedGoal = this.goals.setStatus(
                    goal.id,
                    "awaiting_human",
                    `Amended; queued for a goal slot (#${commitRes.queuePosition ?? "?"}); the run resumes on the amended contract when admitted`,
                  );
                  tracker.markUndelivered("queued for a goal slot");
                  this.syncQueuedGoalProgress();
                  delivery = { delivered: false, via: "none", reason: "queued for a goal slot" };
                }
              } else {
                delivered = await this.orchestrator
                  .resumeTaskDetailed(orch.id, { allowCompleted: true, note: steerMsg, validateBeforeActivate: isCurrentAmendment })
                  // An idempotent "already active" return delivers the note only when the live session took it natively.
                  .then(
                    (r) => r.outcome === "resumed" || (r.noteDelivered === true && r.noteDelivery?.mode === "native" && r.noteDelivery?.live === true),
                    () => false,
                  );
              }
            }
            if (delivered) {
              this.clearUndeliveredAmendment(goal.id, goal.version);
              tracker.bindOrchVersion();
              delivery = { delivered: true, via: "resume" };
            } else if (!queuedForSlot) {
              tracker.markUndelivered("amendment could not be delivered to its run");
              strand("amendment could not be delivered to its run");
            }
          }
        }
      } else {
        strand("linked run has no orchestrator to apply the amendment");
      }
    } else {
      strand("no linked run to apply the amendment");
    }

    if (goal.chatSessionId) {
      const amendedEvent: ChatControlEvent = {
        kind: "goal.amended",
        goalId: goal.id,
        fromVersion: delta.fromVersion,
        toVersion: delta.toVersion,
        rationale: delta.rationale,
        source,
      };
      // The owning Director learns of an amendment it did not make itself in a wake turn (which records the event);
      // its own amendment, or one made with wakes disabled, is only recorded in the transcript.
      const selfAmend = source === "director" && opts?.actorChatSessionId === goal.chatSessionId;
      if (this.wakeHandler && this.config.events?.wakeDirectorOnGoalSettle && !selfAmend) {
        this.wakeHandler(goal.chatSessionId, amendedEvent);
      } else {
        this.chats.appendTurn(
          goal.chatSessionId,
          "system_notice",
          formatChatEventSummary(amendedEvent),
          undefined,
          amendedEvent,
        );
      }
    }

    let openEscalations: Array<Pick<EscalationRecord, "id" | "severity" | "category" | "title">> = [];
    if (goal.linkedRunId) {
      try {
        openEscalations = this.db
          .listEscalations(goal.linkedRunId, "unresolved")
          .map((e) => ({ id: e.id, severity: e.severity, category: e.category, title: e.title }));
      } catch {
        // Escalations table may be absent.
      }
    }
    return {
      goal: amendedGoal,
      delta,
      delivery,
      affectedTasks,
      supersededEscalationIds,
      openEscalations,
      ...(budgetsBefore ? { budgetsBefore, budgetsAfter: amendedGoal.budgets } : {}),
    };
  }

  /**
   * Budget-only amendment (maxReviewCycles / maxNoProgressCycles): updates budgets without bumping goal.version
   * or resetting review_cycle / no_progress_streak. Raising a budget above its current counter resolves matching
   * open verification_failed escalations and continues an awaiting_human goal via admission or auto-review.
   */
  async amendGoalBudgets(
    goalId: string,
    budgets: { maxReviewCycles?: number; maxNoProgressCycles?: number },
    rationale: string,
    opts?: { source?: "director" | "user" | "external"; actorChatSessionId?: string },
  ): Promise<{
    goal: GoalRecord;
    budgetsBefore: GoalBudgets;
    budgetsAfter: GoalBudgets;
    resolvedEscalationIds: string[];
    continuation: {
      action: "resumed" | "review_started" | "queued" | "none";
      message: string;
      queuePosition?: number;
    };
  }> {
    const { goal, before: budgetsBefore } = this.goals.updateBudgets(goalId, budgets);
    const budgetsAfter = goal.budgets;

    const changedParts: string[] = [];
    if (budgets.maxReviewCycles !== undefined && budgetsAfter.maxReviewCycles !== budgetsBefore.maxReviewCycles) {
      changedParts.push(`max_review_cycles ${budgetsBefore.maxReviewCycles} -> ${budgetsAfter.maxReviewCycles}`);
    }
    if (budgets.maxNoProgressCycles !== undefined && budgetsAfter.maxNoProgressCycles !== budgetsBefore.maxNoProgressCycles) {
      changedParts.push(`max_no_progress_cycles ${budgetsBefore.maxNoProgressCycles} -> ${budgetsAfter.maxNoProgressCycles}`);
    }
    const cleanRationale = rationale.trim();
    const deltaText = changedParts.length > 0 ? changedParts.join(", ") : "budgets unchanged";
    const resolutionText = `Answered by goal_amend: ${deltaText}.${cleanRationale ? ` ${cleanRationale}` : ""}`;

    const resolvedEscalationIds: string[] = [];
    if (goal.linkedRunId) {
      const unresolved = this.db.listEscalations(goal.linkedRunId, "unresolved");
      for (const esc of unresolved) {
        if (esc.category !== "verification_failed") continue;
        const matchesMaxCycles =
          esc.title.startsWith("Max review cycles reached") &&
          budgets.maxReviewCycles !== undefined &&
          budgetsAfter.maxReviewCycles > budgetsBefore.maxReviewCycles &&
          budgetsAfter.maxReviewCycles > goal.reviewCycle;
        const matchesNoProgress =
          esc.title.startsWith("No-progress circuit breaker tripped") &&
          budgets.maxNoProgressCycles !== undefined &&
          budgetsAfter.maxNoProgressCycles > budgetsBefore.maxNoProgressCycles &&
          budgetsAfter.maxNoProgressCycles > goal.noProgressStreak;
        if (!matchesMaxCycles && !matchesNoProgress) continue;
        const { escalation: updated, transitioned } = this.db.tryResolveEscalation(esc.id, resolutionText, {
          resolvedBy: "amendment",
          budgetAmendment: true,
          goalId: goal.id,
          goalVersion: goal.version,
        });
        if (!transitioned) continue;
        resolvedEscalationIds.push(esc.id);
        const noticeSession = goal.chatSessionId ?? opts?.actorChatSessionId;
        if (noticeSession) {
          this.chats.appendTurn(
            noticeSession,
            "system_notice",
            `Escalation ${esc.id} [${esc.severity}/${esc.category}] on run ${esc.runId} resolved by amendment: ${resolutionText}`,
          );
        }
        try {
          await this.orchestrator.deliverEscalationResolution(updated, {
            resolvedBy: "amendment",
            resolution: resolutionText,
          });
        } catch {
          // Best-effort delivery; a delivery error must never fail a completed budget amendment.
        }
      }
    }

    let freshGoal = this.goals.getGoal(goal.id) ?? goal;
    let continuation: {
      action: "resumed" | "review_started" | "queued" | "none";
      message: string;
      queuePosition?: number;
    } = { action: "none", message: "" };

    const liftedReviewBudget =
      budgetsAfter.maxReviewCycles > budgetsBefore.maxReviewCycles &&
      goal.reviewCycle >= budgetsBefore.maxReviewCycles &&
      budgetsAfter.maxReviewCycles > goal.reviewCycle;
    const liftedNoProgressBudget =
      budgetsAfter.maxNoProgressCycles > budgetsBefore.maxNoProgressCycles &&
      goal.noProgressStreak >= budgetsBefore.maxNoProgressCycles &&
      budgetsAfter.maxNoProgressCycles > goal.noProgressStreak;
    const liftedExhaustedBudget =
      liftedReviewBudget || liftedNoProgressBudget || resolvedEscalationIds.length > 0;

    const budgetBlocked = this.reviewBudgetExhausted(freshGoal);
    const noProgressBlocked =
      freshGoal.noProgressStreak >= budgetsAfter.maxNoProgressCycles
        ? `No-progress streak (${freshGoal.noProgressStreak}/${budgetsAfter.maxNoProgressCycles}) is still at or above limit`
        : null;
    const blockingP0 = freshGoal.linkedRunId
      ? this.db
          .listEscalations(freshGoal.linkedRunId, "unresolved")
          .find((e) => e.severity === "P0" && e.blocking)
      : undefined;

    if (freshGoal.status !== "awaiting_human") {
      continuation = {
        action: "none",
        message: `Goal ${freshGoal.id} is ${freshGoal.status}; budgets updated without changing execution state.`,
      };
    } else if (!freshGoal.linkedRunId) {
      continuation = {
        action: "none",
        message: `Goal ${freshGoal.id} has no linked run to continue.`,
      };
    } else if (!liftedExhaustedBudget) {
      continuation = {
        action: "none",
        message:
          changedParts.length === 0
            ? `Budgets unchanged (${deltaText}); goal ${freshGoal.id} remains awaiting_human.`
            : `Budgets updated (${deltaText}), but no exhausted review or no-progress budget was lifted; goal ${freshGoal.id} remains awaiting_human.`,
      };
    } else if (budgetBlocked) {
      continuation = {
        action: "none",
        message: `Review budget is still exhausted (${budgetBlocked}); goal remains awaiting_human.`,
      };
    } else if (noProgressBlocked) {
      continuation = {
        action: "none",
        message: `${noProgressBlocked}; goal remains awaiting_human.`,
      };
    } else if (blockingP0) {
      continuation = {
        action: "none",
        message: `Open blocking P0 escalation ${blockingP0.id} (${blockingP0.title}) still blocks the run; goal remains awaiting_human.`,
      };
    } else {
      const reviews = this.goals.listReviews(freshGoal.id).filter((r) => r.goalVersion === freshGoal.version);
      const latest = reviews.length > 0 ? reviews[reviews.length - 1]! : undefined;
      const run = this.orchestrator.getEffectiveRun(freshGoal.linkedRunId);
      const orch = this.db.listTasks(freshGoal.linkedRunId).find((t) => t.tier === 1 && t.profileId !== "director");
      const orchRanAfterLatest = Boolean(latest && orch && orch.updatedAt > latest.createdAt);
      const needsExecution = Boolean(
        (latest && latest.verdict !== "approved" && !orchRanAfterLatest) ||
          !run ||
          run.status !== "completed",
      );
      if (needsExecution) {
        const note =
          latest && latest.verdict !== "approved"
            ? formatChangesRequestedSteer(freshGoal, latest)
            : `Goal ${freshGoal.id} review budgets updated (${deltaText}); continue work.`;
        const commitRes = await this.commitGoalDetailed(freshGoal.id, {
          continueCompleted: true,
          note,
        });
        freshGoal = commitRes.goal;
        if (commitRes.outcome === "resumed" || commitRes.outcome === "started") {
          continuation = { action: "resumed", message: commitRes.message };
        } else if (commitRes.outcome === "queued") {
          continuation = {
            action: "queued",
            message: commitRes.message,
            ...(commitRes.queuePosition !== undefined ? { queuePosition: commitRes.queuePosition } : {}),
          };
        } else {
          continuation = { action: "none", message: commitRes.message };
        }
      } else {
        const reviewLaunch = { reviewEpoch: this.getReviewInvalidationEpoch(freshGoal.id), aborted: false };
        const runIdForReview = freshGoal.linkedRunId;
        const goalSnapshot = freshGoal;
        void this.verifyAndReviewGoal(freshGoal.id, undefined, {
          autoTriggered: true,
          onInvalidatedAbort: () => {
            reviewLaunch.aborted = true;
          },
        }).catch((err) => this.notifyAutoVerifyFailure(goalSnapshot, runIdForReview, err, reviewLaunch));
        freshGoal = this.goals.getGoal(freshGoal.id) ?? freshGoal;
        continuation = {
          action: "review_started",
          message: `Started verification review cycle ${freshGoal.reviewCycle + 1} for ${freshGoal.id}.`,
        };
      }
    }

    if (freshGoal.chatSessionId) {
      this.chats.appendTurn(
        freshGoal.chatSessionId,
        "system_notice",
        `Goal ${freshGoal.id} v${freshGoal.version} budgets updated (${deltaText})${cleanRationale ? `: ${cleanRationale}` : ""}`,
      );
    }

    return { goal: freshGoal, budgetsBefore, budgetsAfter, resolvedEscalationIds, continuation };
  }

  /**
   * Tracks one amendment steer of `version`: an acknowledged (or rolled-over, hence re-hydrated) steer clears the
   * pending record; a refused or never-delivered one records it, emits `goal.amendment_undelivered` and schedules
   * recovery, which relaunches Tier 1 on the amended contract once the run settles.
   */
  private trackAmendmentDelivery(goalId: string, version: number, runId: string, orchId: string, steerMsg: string) {
    const attemptId = this.nextAmendmentAttemptId++;
    let currentSteerMsg = steerMsg;
    let reported = false;
    /** Set once this attempt wrote the pending entry; from then on only its own still-present entry may act. */
    let armed = false;
    const isActive = () => this.undeliveredAmendments.get(goalId)?.attemptId === attemptId;
    /**
     * Whether this attempt may still record or settle the amendment. An armed attempt whose entry was consumed by
     * recovery, acknowledged, or cleared by pause, cancel or a newer amendment is finished: late outcomes are ignored.
     */
    const owns = () => {
      if (armed) return isActive();
      const entry = this.undeliveredAmendments.get(goalId);
      return !entry || entry.attemptId === attemptId || entry.version !== version;
    };
    /** A settlement deferred while the steer was in flight, taken off this attempt's entry. */
    const takeDeferred = (): EventRecord | undefined => {
      const prior = this.undeliveredAmendments.get(goalId);
      return prior?.attemptId === attemptId ? prior.deferredSettlementEvent : undefined;
    };
    /** Advances Tier 1's bound goalVersion to `version` once delivery or hydration is confirmed. */
    const bindOrchVersion = () => {
      const current = this.goals.getGoal(goalId);
      if (!current || current.version !== version) return;
      const curOrch = this.db.getTask(orchId);
      if (curOrch && (curOrch.goalVersion == null || curOrch.goalVersion < version)) {
        this.db.updateTask(orchId, { goalVersion: version });
      }
    };
    const record = (reason: string, eventReason: string): boolean => {
      if (!owns()) return false;
      const current = this.goals.getGoal(goalId);
      if (!current || current.version !== version) return false;
      armed = true;
      this.undeliveredAmendments.set(goalId, { attemptId, version, steerMsg: currentSteerMsg, reason, inFlight: false });
      this.db.emitEvent(runId, orchId, "goal.amendment_undelivered", { goalId, version, reason: eventReason });
      return true;
    };
    /** The steer (or initial prompt) carried the amendment: bind Tier 1 and handle any settlement deferred meanwhile. */
    const markDelivered = () => {
      if (!owns()) return;
      const deferred = takeDeferred();
      if (isActive()) this.undeliveredAmendments.delete(goalId);
      bindOrchVersion();
      if (deferred) queueMicrotask(() => this.handleControlPlaneEvent(deferred));
    };
    return {
      /** Updates the steer payload stored for recovery once worker fanout results are known. */
      setSteerMsg: (nextMsg: string) => {
        currentSteerMsg = nextMsg;
        const prior = this.undeliveredAmendments.get(goalId);
        if (prior?.attemptId === attemptId) prior.steerMsg = nextMsg;
      },
      onOutcome: (accepted: boolean, reason: string) => {
        reported = true;
        if (!owns()) return;
        if (accepted || reason === "rolled_over") {
          markDelivered();
          return;
        }
        if (record(reason, reason)) {
          queueMicrotask(() => void this.recoverUndeliveredAmendment(goalId, version).catch(() => {}));
        }
      },
      /** A live steer is about to be awaited: settlements arriving before its answer are deferred, never verified. */
      armInFlight: () => {
        if (this.goals.getGoal(goalId)?.version !== version) return;
        armed = true;
        this.undeliveredAmendments.set(goalId, {
          attemptId,
          version,
          steerMsg: currentSteerMsg,
          reason: "amendment delivery awaiting acknowledgement",
          inFlight: true,
        });
      },
      markDelivered,
      bindOrchVersion,
      /** The live steer was refused; a settlement arriving during the fallback below is no longer deferred. */
      markAnswered: () => {
        const prior = this.undeliveredAmendments.get(goalId);
        if (prior?.attemptId === attemptId) prior.inFlight = false;
      },
      /** A steer queued for the runner handle: pending until its outcome arrives (unless it already did). */
      armQueued: () => {
        if (reported || !owns()) return;
        const deferred = takeDeferred();
        armed = true;
        this.undeliveredAmendments.set(goalId, {
          attemptId,
          version,
          steerMsg: currentSteerMsg,
          reason: "queued for runner handle; awaiting acknowledgement",
          inFlight: false,
          ...(deferred ? { deferredSettlementEvent: deferred } : {}),
        });
        if (deferred) queueMicrotask(() => void this.recoverUndeliveredAmendment(goalId, version).catch(() => {}));
      },
      /** No live steer or resume reached the run; a still-live run recovers it when it settles. */
      markUndelivered: (reason: string) => {
        const deferred = takeDeferred();
        if (record(reason, "steer_rejected") && deferred) {
          queueMicrotask(() => void this.recoverUndeliveredAmendment(goalId, version).catch(() => {}));
        }
      },
    };
  }

  /** Clears the pending amendment of a goal, only for `version` when given, so an older one never wipes a newer one. */
  private clearUndeliveredAmendment(goalId: string, version?: number): void {
    if (version === undefined || this.undeliveredAmendments.get(goalId)?.version === version) this.undeliveredAmendments.delete(goalId);
  }

  /** Relaunches a settled run's Tier 1 with an amendment it never acknowledged, or hands the goal to a human. */
  private async recoverUndeliveredAmendment(goalId: string, version: number): Promise<void> {
    const pending = this.undeliveredAmendments.get(goalId);
    if (!pending || pending.version !== version) return;
    const current = this.goals.getGoal(goalId);
    if (!current || current.version !== version || current.status !== "executing") {
      this.clearUndeliveredAmendment(goalId, version);
      return;
    }
    // Still live: its settlement runs recovery again if the amendment is still unacknowledged.
    if (this.isRunOccupyingGoalSlot(current.linkedRunId)) return;
    const orch = current.linkedRunId ? this.db.listTasks(current.linkedRunId).find((t) => t.tier === 1) : undefined;
    if (!orch) {
      this.clearUndeliveredAmendment(goalId, version);
      this.handOffStrandedGoal(current, pending.reason);
      return;
    }
    const isStillPendingExecuting = () => {
      const g = this.goals.getGoal(goalId);
      return g !== null && g.version === version && g.status === "executing";
    };
    const commitRes = await this.commitGoalDetailed(goalId, {
      resumeTaskId: orch.id,
      allowCompleted: true,
      continueCompleted: true,
      note: pending.steerMsg,
      validateBeforeActivate: isStillPendingExecuting,
    }).catch(() => null);
    if (commitRes?.outcome === "queued") {
      // Park in awaiting_human so drainGoalQueue admits this goal when a slot opens; keep pending amendment armed.
      if (isStillPendingExecuting()) {
        this.goals.setStatus(
          goalId,
          "awaiting_human",
          `Amended; queued for a goal slot (#${commitRes.queuePosition ?? "?"}); the run resumes on the amended contract when admitted`,
        );
        this.syncQueuedGoalProgress();
      }
      return;
    }
    const taskRes = commitRes?.taskResult;
    const resumed = Boolean(
      (taskRes &&
        taskRes.task.id === orch.id &&
        (taskRes.outcome === "resumed" ||
          (taskRes.noteDelivered === true &&
            taskRes.noteDelivery?.mode === "native" &&
            taskRes.noteDelivery?.live === true))) ||
        (!taskRes && commitRes?.outcome === "resumed" && (commitRes.resumedTaskIds ?? []).includes(orch.id)),
    );
    this.clearUndeliveredAmendment(goalId, version);
    if (resumed && this.goals.getGoal(goalId)?.version === version) {
      const curOrch = this.db.getTask(orch.id);
      if (curOrch && (curOrch.goalVersion == null || curOrch.goalVersion < version)) {
        this.db.updateTask(orch.id, { goalVersion: version });
      }
    }
    if (!resumed) this.handOffStrandedGoal(current, pending.reason);
  }

  /** Moves an `executing` goal whose run is not live to `awaiting_human` and releases its slot to the queue. */
  private handOffStrandedGoal(goal: GoalRecord, reason: string): GoalRecord {
    // Re-read so a concurrent pause, cancel, or amendment is never overwritten.
    const current = this.goals.getGoal(goal.id);
    if (!current || current.version !== goal.version || current.status !== "executing") return current ?? goal;
    if (this.isRunOccupyingGoalSlot(current.linkedRunId)) return current;
    const updated = this.goals.setStatus(goal.id, "awaiting_human", `Goal ${goal.id} needs attention: ${reason}; resume or review.`);
    void this.drainGoalQueue(goal.repoRoot).catch(() => {});
    return updated;
  }

  /**
   * A run resumed from a settled epoch (completed, failed or stopped) starts a fresh attempt: verification
   * claims and a blocked phase from the previous epoch no longer describe it. An already-active run or a
   * quota auto-resume keeps its claims, since Tier 1 is still live and its reports are current.
   */
  onRunResumed(runId: string, priorRunStatus: RunRecord["status"] | null | undefined, resumed: boolean): void {
    if (!resumed || !priorRunStatus || !["completed", "failed", "stopped"].includes(priorRunStatus)) return;
    // A resumed run may settle again on the same goal version even if a ready-task resume didn't emit run.status active.
    for (const key of this.notifiedSettledGoals) if (key.includes(`:${runId}:`)) this.notifiedSettledGoals.delete(key);
    this.notifiedP0Escalations.delete(runId);
    try {
      const rows = this.db.db.prepare("SELECT id FROM goals WHERE linked_run_id = ?").all(runId) as Array<{ id: string }>;
      for (const row of rows) {
        this.bumpReviewInvalidationEpoch(row.id);
        this.goals.clearStaleVerificationStatus(row.id, { clearBlockedPhase: true });
        // Abort an in-flight review (never an accept override) so the resumed run's next settlement is not dropped.
        const info = this.activeReviewInfo.get(row.id);
        if (info?.kind === "review") {
          this.activeReviews.get(row.id)?.abort(new Error("Run resumed during verification"));
        }
      }
    } catch {
      // Goals table may be absent or closing.
    }
  }

  /**
   * A current failed verification claim from the coordinator, Director or final verify task (worker claims
   * are display-only). Legacy rows without provenance count only when reported by the run's Tier 1 (or this
   * goal's chat) after the newest review and the current revision.
   */
  private detectCoordinatorFailure(goal: GoalRecord): CoordinatorFailure | null {
    const lp = goal.liveProgress;
    if (!lp || lp.verificationStatus !== "failed") return null;
    if (hasClaimProvenance(lp)) {
      if (!isCurrentClaim(goal, lp)) return null;
      if (!isAuthoritativeSource(lp.verificationSource ?? lp.source)) return null;
    } else {
      const tier1 = goal.linkedRunId
        ? this.db.listTasks(goal.linkedRunId).find((t) => t.tier === 1 && t.profileId !== "director")
        : undefined;
      const by = lp.reportedByTaskId ?? null;
      if (!by || (by !== tier1?.id && by !== goal.chatSessionId)) return null;
      const newestReview = Math.max(
        0,
        ...this.goals.listReviews(goal.id).filter((r) => r.goalVersion === goal.version).map((r) => r.createdAt),
      );
      const revisionAt = this.goals.getLatestRevisionCreatedAt(goal.id, goal.version) ?? 0;
      // Summary-only patches refresh updatedAt; claimedAt keeps when the legacy status was reported.
      const claimedAt = lp.claimedAt ?? lp.updatedAt;
      if (claimedAt <= newestReview || claimedAt <= revisionAt) return null;
    }
    return {
      source: lp.verificationSource ?? lp.source ?? "coordinator",
      summary: lp.summary,
      criteriaResults: (lp.criteriaResults ?? []).filter((c) => !c.passed),
      claimedAt: lp.claimedAt ?? lp.updatedAt,
    };
  }

  /**
   * An explicit blocker on a settled run: a current (or legacy) blocked phase, or a blocked non-director, non-read-only task.
   * A bare open escalation is not a blocker: an earlier breaker's P0 stays open across a manual resume.
   */
  private detectExplicitBlocker(goal: GoalRecord, runId: string): ExplicitBlocker | null {
    const lp = goal.liveProgress;
    const phaseBlocked = Boolean(lp && isBlockedPhase(lp.phase) && (!hasClaimProvenance(lp) || isCurrentClaim(goal, lp)));
    const tasks = this.db.listTasks(runId);
    const blockedTasks = tasks.filter((t) => t.profileId !== "director" && t.status === "blocked" && !isReadOnlyKind(t.kind));
    if (!phaseBlocked && blockedTasks.length === 0) {
      // A lead that ended its turn with a question still open is waiting on the user, not done: never verify it as finished.
      const questions = this.db.threads.listRequests({ runId, kind: "user_question", status: "open" });
      if (questions.length === 0) return null;
      const lead = tasks.find((t) => t.tier === 1 && t.profileId !== "director");
      return {
        summary: `waiting on the user: ${questions.map((q) => `${q.id} (${q.title.slice(0, 120)})`).join("; ")}`,
        remediation: [],
        escalationId: null,
        tier1Id: lead?.id ?? null,
        waitingOnUser: true,
      };
    }
    const blockedIds = new Set(blockedTasks.map((t) => t.id));
    const escalation = this.db
      .listEscalations(runId, "open")
      .find((e) => e.blocking && blockedIds.has(e.fromTaskId));
    const tier1 = tasks.find((t) => t.tier === 1 && t.profileId !== "director");
    const summary =
      (phaseBlocked ? lp?.summary?.trim() : undefined) ||
      escalation?.title ||
      blockedTasks[0]?.summary?.trim() ||
      (blockedTasks[0] ? `task ${blockedTasks[0].id} is blocked` : "blocked without a summary");
    const remediation = (lp?.criteriaResults ?? [])
      .filter((c) => !c.passed && c.remediation)
      .map((c) => `${c.criterionId}: ${c.remediation}`);
    return { summary, remediation, escalationId: escalation?.id ?? null, tier1Id: tier1?.id ?? null };
  }

  /** Hands a blocked goal to a human: no gates, awaiting_human, and one blocking escalation (reused when present). */
  private parkBlockedGoal(goal: GoalRecord, runId: string, blocker: ExplicitBlocker): void {
    this.goals.setStatus(goal.id, "awaiting_human", `Blocked: ${blocker.summary.slice(0, 240)}`);
    if (blocker.escalationId || !blocker.tier1Id || blocker.waitingOnUser) return;
    const evidenceDir = goalEvidenceDirOrNull(goal, this.storage);
    this.suppressEscalationWakeRuns.add(runId);
    try {
      this.db.createEscalation({
        runId,
        fromTaskId: blocker.tier1Id,
        toTaskId: null,
        severity: "P0",
        category: "blocked_dependency",
        title: `Goal ${goal.id} blocked: ${blocker.summary.slice(0, 160)}`,
        attempted: blocker.remediation,
        evidencePaths: [evidenceDir && existsSync(evidenceDir) ? evidenceDir : goal.repoRoot],
        blocking: true,
      });
    } finally {
      this.suppressEscalationWakeRuns.delete(runId);
    }
  }

  /**
   * Fetches a validated source-only ref from origin without writing `refs/heads/*` or touching HEAD/index.
   * Serialized per repo so a `FETCH_HEAD` fallback (for tags or refs outside the remote refmap) cannot race
   * with a concurrent review on the same repository.
   */
  private async fetchVerifyRefCommit(
    repoRoot: string,
    wanted: string,
    fetchRef: string,
    resolveCommit: (ref: string) => Promise<string | null>,
  ): Promise<{ sha: string; refName: string } | null> {
    const prev = this.repoFetchLocks.get(repoRoot) ?? Promise.resolve();
    let release!: () => void;
    const gate = new Promise<void>((r) => {
      release = r;
    });
    const tail = prev.then(() => gate);
    this.repoFetchLocks.set(repoRoot, tail);
    await prev;
    try {
      const fetched = await runGit(repoRoot, ["fetch", "--no-tags", "origin", "--", fetchRef])
        .then(() => true)
        .catch(() => false);
      if (!fetched) return null;
      const remoteTracking = await resolveCommit(`refs/remotes/origin/${fetchRef}`);
      if (remoteTracking) return { sha: remoteTracking, refName: `origin/${fetchRef}` };
      const localOrWanted = await resolveCommit(wanted);
      if (localOrWanted) return { sha: localOrWanted, refName: wanted };
      const fetchHead = await resolveCommit("FETCH_HEAD");
      if (fetchHead) return { sha: fetchHead, refName: wanted };
      return null;
    } finally {
      release();
      if (this.repoFetchLocks.get(repoRoot) === tail) {
        this.repoFetchLocks.delete(repoRoot);
      }
    }
  }

  private getLatestRunMergedSha(runId: string): string | null {
    try {
      const row = this.db.db
        .prepare(
          `SELECT payload_json FROM events
           WHERE run_id = ? AND type IN ('merge.promoted', 'merge.ref_warning')
           ORDER BY seq DESC LIMIT 1`,
        )
        .get(runId) as { payload_json?: string } | undefined;
      if (!row?.payload_json) return null;
      const payload = JSON.parse(row.payload_json) as { mergedSha?: unknown } | null;
      const sha = typeof payload?.mergedSha === "string" ? payload.mergedSha.trim() : "";
      return /^[0-9a-f]{40,64}$/i.test(sha) ? sha : null;
    } catch {
      return null;
    }
  }

  /**
   * Creates the detached `_verify` worktree for verification gates and Done-Review without switching the host
   * checkout's branch. Resolves `goal.verifyRef` when explicitly set (local ref, `origin/<ref>`, then source-only
   * `git fetch --no-tags origin -- <ref>` with `FETCH_HEAD` fallback), failing closed with `VerifyCheckoutError`
   * if invalid or unresolved. For plain-folder runs (non-Git workspaces or `baseSha === "none"` without an
   * explicit `verifyRef`), skips Git lookups and runs directly in `goal.repoRoot` (`source: "repo_root"`).
   * Otherwise resolves `run.baseBranch` strictly in branch namespaces (`refs/heads/<branch>`, then
   * `refs/remotes/origin/<branch>`), preferring this run's latest promoted merge commit from durable
   * `merge.promoted` provenance (or the run's merged ref when no provenance is recorded) when it
   * resolves and is an ancestor of the base branch tip. If `run.baseBranch` no longer exists locally or on origin,
   * falls back to the run's merged ref (source `"merged_commit"`) only when it covers the run's latest
   * promoted merge commit; if the ref is stale or missing (and HEAD is not that unborn branch), fails closed with
   * `VerifyCheckoutError` naming remedies. Without a verify ref or run base branch, verification runs in the
   * primary checkout and records that in `location`.
   */
  private async prepareVerifyCheckout(
    goal: GoalRecord,
    run: RunRecord | null,
  ): Promise<{ verifyCwd: string; verifyRef: string; isolated: boolean; location: GateLocation; cleanup: () => Promise<void> }> {
    const explicitRef = goal.verifyRef ? (validateVerifyRef(goal.verifyRef) ?? "") : "";
    const explicit = Boolean(explicitRef);
    const wanted = explicitRef || run?.baseBranch || "";
    const wtMgr = this.orchestrator.getWorktreeManager(goal.repoRoot);
    let verifyCwd = goal.repoRoot;
    let verifyRef = wanted || "HEAD";
    let refName = wanted || "HEAD";
    let source: GateLocation["source"] = explicit ? "verify_ref" : run?.baseBranch ? "run_base_branch" : "repo_root";
    let note: string | undefined;
    let verifyScratch: { path: string; remove: () => Promise<void> } | null = null;
    const cleanup = async () => {
      const scratch = verifyScratch;
      verifyScratch = null;
      await scratch?.remove();
    };

    if (!explicit && (!wtMgr.isGitRepo() || run?.baseSha === "none")) {
      const folderRef = run?.baseBranch || "workspace";
      return {
        verifyCwd: goal.repoRoot,
        verifyRef: folderRef,
        isolated: false,
        location: {
          cwd: goal.repoRoot,
          ref: folderRef,
          sha: "",
          isolated: false,
          source: "repo_root",
          note: `ran in the primary checkout (${folderRef}), not an isolated worktree`,
        },
        cleanup,
      };
    }

    const resolveCommit = (ref: string): Promise<string | null> =>
      runGit(goal.repoRoot, ["rev-parse", "--verify", `${ref}^{commit}`])
        .then((r) => r.stdout || null)
        .catch(() => null);
    const addScratch = async (targetSha: string, targetRefName: string) => {
      const scratch = await wtMgr.addScratchWorktree("_verify", `${goal.id}-${randomUUID().slice(0, 8)}`, targetSha);
      verifyScratch = scratch;
      verifyCwd = scratch.path;
      verifyRef = targetSha;
      refName = targetRefName;
      try {
        // Do NOT silently swallow bootstrap failures — fail verification cleanly if setupCommand fails
        await wtMgr.bootstrapWorktree(scratch.path);
      } catch (err) {
        verifyScratch = null;
        await scratch.remove();
        throw err;
      }
    };

    if (wanted) {
      let resolvedSha: string | null = null;
      let resolvedRefName = wanted;
      if (explicit) {
        resolvedSha = await resolveCommit(wanted);
        if (!resolvedSha && !wanted.startsWith("origin/") && !wanted.startsWith("refs/")) {
          resolvedSha = await resolveCommit(`refs/remotes/origin/${wanted}`);
          if (resolvedSha) resolvedRefName = `origin/${wanted}`;
        }
        if (!resolvedSha) {
          const fetchRef = wanted.startsWith("origin/") ? wanted.slice("origin/".length) : wanted;
          validateVerifyRef(fetchRef);
          const fetched = await this.fetchVerifyRefCommit(goal.repoRoot, wanted, fetchRef, resolveCommit);
          if (fetched) {
            resolvedSha = fetched.sha;
            resolvedRefName = fetched.refName;
          }
        }
      } else {
        // Restrict implicit recorded-branch lookup to branch namespaces so a same-name tag cannot shadow it.
        const branchName = wanted.replace(/^refs\/heads\//, "");
        resolvedRefName = branchName;
        resolvedSha = await resolveCommit(`refs/heads/${branchName}`);
        if (!resolvedSha) {
          resolvedSha = await resolveCommit(`refs/remotes/origin/${branchName}`);
          if (resolvedSha) resolvedRefName = `origin/${branchName}`;
        }
      }

      if (resolvedSha) {
        let targetSha = resolvedSha;
        if (!explicit && run) {
          const latestMergedSha = this.getLatestRunMergedSha(run.id);
          let candidateSha = latestMergedSha ? await resolveCommit(latestMergedSha) : null;
          if (!candidateSha && !latestMergedSha) {
            for (const ref of runMergedRefCandidates(this.runRef(run), this.storage.layout)) {
              const sha = await resolveCommit(ref);
              if (sha) {
                candidateSha = sha;
                break;
              }
            }
          }
          if (candidateSha) {
            const isAncestor = await runGit(goal.repoRoot, ["merge-base", "--is-ancestor", candidateSha, resolvedSha])
              .then(() => true)
              .catch(() => false);
            if (isAncestor) targetSha = candidateSha;
          }
        }
        await addScratch(targetSha, resolvedRefName);
      } else if (explicit) {
        throw new VerifyCheckoutError(
          `Cannot verify goal ${goal.id}: verify_ref '${wanted}' does not resolve locally or on origin (fetched). goal_amend verify_ref to an existing branch or SHA, then goal_trigger_review; or goal_accept with override_deterministic: true.`,
        );
      } else {
        const runRef = run ? this.runRef(run) : null;
        const candidates = runRef ? runMergedRefCandidates(runRef, this.storage.layout) : [];
        const latestMergedSha = run ? this.getLatestRunMergedSha(run.id) : null;
        const existingCandidates: Array<{ ref: string; sha: string }> = [];
        for (const ref of candidates) {
          const sha = await resolveCommit(ref);
          if (sha) existingCandidates.push({ ref, sha });
        }
        let chosen: { ref: string; sha: string } | null = null;
        for (const cand of existingCandidates) {
          const coversLatestMerge =
            !latestMergedSha ||
            cand.sha === latestMergedSha ||
            (await runGit(goal.repoRoot, ["merge-base", "--is-ancestor", latestMergedSha, cand.sha])
              .then(() => true)
              .catch(() => false));
          if (coversLatestMerge) {
            chosen = cand;
            break;
          }
        }
        if (chosen && run) {
          await addScratch(chosen.sha, chosen.ref);
          source = "merged_commit";
          note = `base branch '${run.baseBranch}' no longer exists locally or on origin; verified run ${run.id}'s last merged commit ${chosen.sha.slice(0, 7)} (${chosen.ref}). To verify another ref, goal_amend verify_ref`;
        } else if (existingCandidates.length > 0 && run) {
          const stale = existingCandidates[0]!;
          throw new VerifyCheckoutError(
            `Cannot verify goal ${goal.id}: run base branch '${run.baseBranch}' no longer exists (not local, not on origin) and ${stale.ref} (${stale.sha.slice(0, 7)}) is stale (does not contain run ${run.id}'s latest promoted commit ${latestMergedSha!.slice(0, 7)}). Set goal_amend verify_ref to a branch or SHA with the work, then goal_trigger_review; or goal_accept with override_deterministic: true.`,
          );
        } else {
          // Keep existing unborn-branch behavior when HEAD equals run.baseBranch; fail closed otherwise.
          const headBranch = await runGit(goal.repoRoot, ["rev-parse", "--abbrev-ref", "HEAD"])
            .then((r) => r.stdout)
            .catch(() => null);
          if (headBranch && headBranch === run!.baseBranch) {
            source = "repo_root";
            refName = headBranch;
          } else {
            const missingDetail = formatMissingMergedRef(runRef!, latestMergedSha, this.storage.layout);
            throw new VerifyCheckoutError(
              `Cannot verify goal ${goal.id}: run base branch '${run!.baseBranch}' no longer exists (not local, not on origin) and run ${run!.id} ${missingDetail}. Set goal_amend verify_ref to a branch or SHA with the work, then goal_trigger_review; or goal_accept with override_deterministic: true.`,
            );
          }
        }
      }
    }

    if (!verifyScratch) {
      source = "repo_root";
      if (!wanted) {
        const headBranch = await runGit(goal.repoRoot, ["rev-parse", "--abbrev-ref", "HEAD"])
          .then((r) => r.stdout)
          .catch(() => null);
        refName = headBranch || "HEAD";
      }
      note = `ran in the primary checkout (${refName}), not an isolated worktree`;
    }

    const sha = await runGit(verifyCwd, ["rev-parse", "HEAD"])
      .then((r) => r.stdout)
      .catch(() => (verifyScratch ? verifyRef : ""));

    if (!explicit && run?.baseSha && sha && sha === run.baseSha) {
      const unchangedNote = `verified commit equals the run's starting commit: no work merged into ${run.baseBranch || refName}; if the goal's work is on another branch, set verify_ref`;
      note = note ? `${note}; ${unchangedNote}` : unchangedNote;
    }

    const location: GateLocation = {
      cwd: verifyCwd,
      ref: refName,
      sha,
      isolated: Boolean(verifyScratch),
      source,
      ...(note ? { note } : {}),
    };
    return { verifyCwd, verifyRef, isolated: Boolean(verifyScratch), location, cleanup };
  }

  /**
   * Audited acceptance override (Director goal_accept or user `goal.accept`). Validates readable evidence,
   * stops an active review, re-runs required deterministic gates (a failure rejects unless overridden), then
   * records an approved `director_accept_override` review with its audit. Before the commit every failure
   * restores the goal's previous status; queue removal, run completion and wakes happen only after it.
   */
  async acceptGoalOverride(
    goalId: string,
    input: {
      reason: string;
      evidencePaths: string[];
      overrideDeterministic?: boolean;
      source: "director" | "user";
      chatSessionId?: string | null;
    },
  ): Promise<{ goal: GoalRecord; review: GoalReviewVerdict }> {
    const reason = String(input.reason ?? "").trim();
    const rawPaths = (input.evidencePaths ?? []).map((p) => String(p).trim()).filter(Boolean);
    if (!reason) throw new Error("goal_accept requires a non-empty reason");
    if (rawPaths.length === 0) throw new Error("goal_accept requires non-empty evidence_paths");
    const checkAcceptable = (g: GoalRecord | null): GoalRecord => {
      if (!g) throw new Error(`Unknown goal ${goalId}`);
      if (g.status === "draft" || g.status === "achieved" || g.status === "cancelled") {
        throw new Error(`Goal ${g.id} is ${g.status}; nothing to accept.`);
      }
      if (g.status === "paused" && input.source === "director") {
        throw new Error(`Goal ${g.id} is paused by the user; ask the user before accepting it.`);
      }
      return g;
    };
    const initial = checkAcceptable(this.goals.getGoal(goalId));
    const evidenceOwner = this.ownerRef(initial.repoRoot, input.chatSessionId ?? initial.chatSessionId);
    const evidence = rawPaths.map((p) =>
      resolveDirectorEvidencePath(initial.repoRoot, p, { storage: this.storage, owner: evidenceOwner }),
    );

    const running = this.activeReviews.get(initial.id);
    if (running) {
      running.abort(new Error(`Review superseded by goal_accept for ${initial.id}`));
      if (!(await this.waitForReviewUnwind(initial.id, 5_000))) {
        throw new Error(`Review of ${initial.id} is still stopping; retry goal_accept shortly.`);
      }
    }
    // Re-read after a stopped review: it may have moved the goal (its status is what a failure restores).
    const goal = checkAcceptable(this.goals.getGoal(initial.id));
    const slot = new AbortController();
    const acceptStartedAt = Date.now();
    const acceptEpoch = this.getReviewInvalidationEpoch(goal.id);
    this.activeReviews.set(goal.id, slot);
    this.activeReviewInfo.set(goal.id, {
      inflightId: `accept:${goal.id}:v${goal.version}:c${goal.reviewCycle + 1}:${acceptStartedAt}`,
      kind: "accept",
      goalVersion: goal.version,
      cycle: goal.reviewCycle + 1,
      phase: "gates",
      reviewerTaskId: null,
      runId: goal.linkedRunId,
      startedAt: acceptStartedAt,
      reviewEpoch: acceptEpoch,
    });
    const prevStatus = goal.status;
    let committed = false;
    try {
      const run = goal.linkedRunId ? this.db.getRun(goal.linkedRunId) : null;
      let gateResults: CriterionEvaluation[] = [];
      let diffHash = `director-accept-${Date.now()}`;
      let verifyRef: string | null = null;
      let failedDeterministic: string[] = [];
      let gatesNotRun: string | null = null;
      let gatesNotRunMsg: string | null = null;
      if (goal.criteria.some((c) => c.kind === "deterministic")) {
        let checkout: Awaited<ReturnType<DirectorRuntime["prepareVerifyCheckout"]>> | null = null;
        try {
          checkout = await this.prepareVerifyCheckout(goal, run);
        } catch (err) {
          const msg = err instanceof Error ? err.message : String(err);
          gatesNotRunMsg = msg;
          gatesNotRun = `gate checkout could not be prepared: ${msg}`;
        }
        if (checkout) {
          try {
            // A pause, amend or cancel during checkout must stop before the gates write "verifying" over it.
            if (slot.signal.aborted) {
              throw slot.signal.reason instanceof Error ? slot.signal.reason : new Error(`goal_accept for ${goal.id} was interrupted`);
            }
            const fresh = checkAcceptable(this.goals.getGoal(goal.id));
            if (fresh.version !== goal.version || (fresh.verifyRef ?? null) !== (goal.verifyRef ?? null)) {
              throw new Error(`Goal ${goal.id} changed during goal_accept`);
            }
            verifyRef = checkout.location.sha
              ? `${checkout.location.ref}@${checkout.location.sha}`
              : checkout.location.ref;
            const gate = await this.goals.runDeterministicGates(goal.id, run?.baseSha, slot.signal, {
              cwd: checkout.verifyCwd,
              targetRef: checkout.verifyRef,
              location: checkout.location,
            });
            gateResults = gate.results;
            diffHash = gate.diffHash;
          } finally {
            await checkout.cleanup();
          }
          const required = new Set(goal.criteria.filter((c) => c.required).map((c) => c.id));
          failedDeterministic = gateResults.filter((r) => !r.passed && required.has(r.criterionId)).map((r) => r.criterionId);
          if (failedDeterministic.length > 0 && !input.overrideDeterministic) {
            if (goal.linkedRunId) {
              this.db.emitEvent(goal.linkedRunId, null, "goal.accept_rejected", {
                goalId: goal.id,
                version: goal.version,
                failedCriteria: failedDeterministic,
                source: input.source,
              });
            }
            throw new Error(
              `goal_accept rejected for ${goal.id}: required deterministic gate(s) still fail (${failedDeterministic.join(", ")}). ` +
                "Fix them, or pass override_deterministic: true to accept anyway (recorded in the audit).",
            );
          }
        }
      }

      const by = input.source === "user" ? "USER" : "DIRECTOR";
      const evidenceSummary = `Evidence: ${evidence.map((e) => e.canonicalPath).join(", ")}`;
      const covered = new Set(gateResults.map((r) => r.criterionId));
      const criteriaResults: CriterionEvaluation[] = [
        ...gateResults,
        ...goal.criteria
          .filter((c) => !covered.has(c.id))
          .map((c) => ({
            criterionId: c.id,
            passed: true,
            evidence:
              c.kind === "deterministic" && gatesNotRunMsg
                ? `[${by} ACCEPTED; gates not run: ${gatesNotRunMsg}] ${reason} (${evidenceSummary})`
                : `[${by} ACCEPTED] ${reason} (${evidenceSummary})`,
          })),
      ];
      const audit: GoalAcceptOverrideAudit = {
        acceptedBy: input.source,
        chatSessionId: input.chatSessionId ?? goal.chatSessionId ?? null,
        reason,
        evidence,
        overrideDeterministic: input.overrideDeterministic === true,
        failedDeterministicCriteria: failedDeterministic,
        ...(gatesNotRun ? { gatesNotRun } : {}),
        prevStatus,
        goalVersion: goal.version,
        verifyRef,
        acceptedAt: Date.now(),
      };
      const summary =
        `[${by} ACCEPTED OVERRIDE] ${reason} (${evidenceSummary})` +
        (failedDeterministic.length ? ` [deterministic override: ${failedDeterministic.join(", ")}]` : "") +
        (gatesNotRunMsg ? ` [gates not run: ${gatesNotRunMsg.slice(0, 200)}]` : "");
      // A pause, amend, verify_ref change or cancel during the gates aborts this slot: never commit over it.
      if (slot.signal.aborted) {
        throw slot.signal.reason instanceof Error ? slot.signal.reason : new Error(`goal_accept for ${goal.id} was interrupted`);
      }
      const latestBeforeCommit = checkAcceptable(this.goals.getGoal(goal.id));
      if (latestBeforeCommit.version !== goal.version || (latestBeforeCommit.verifyRef ?? null) !== (goal.verifyRef ?? null)) {
        throw new Error(`Goal ${goal.id} changed during goal_accept`);
      }
      const outcome = this.goals.acceptGoalOverride(goal.id, {
        expectedVersion: goal.version,
        criteriaResults,
        summary,
        diffHash,
        audit,
      });
      committed = true;
      if (gatesNotRun && goal.linkedRunId) {
        try {
          this.db.emitEvent(goal.linkedRunId, null, "goal.accept_gates_skipped", {
            goalId: goal.id,
            version: goal.version,
            reason: gatesNotRun,
            source: input.source,
          });
        } catch {
          // best-effort audit event
        }
      }
      this.finishAcceptedGoal(outcome.goal, outcome.review, input.source);
      return outcome;
    } catch (err) {
      if (!committed) {
        try {
          // Undo only the gates' own "verifying" state; a newer pause, cancel or other transition stands.
          const current = this.goals.getGoal(goal.id);
          if (current && current.version === goal.version && current.status === "verifying" && prevStatus !== "verifying") {
            this.goals.setStatus(goal.id, prevStatus);
          }
        } catch {
          // DB may be closing during shutdown
        }
      }
      throw err;
    } finally {
      if (this.activeReviews.get(goal.id) === slot) {
        this.activeReviews.delete(goal.id);
        this.activeReviewInfo.delete(goal.id);
        this.notifyReviewSettled(goal.id);
      }
      if (!this.disposed && committed) {
        this.syncQueuedGoalProgress();
        void this.drainGoalQueue(goal.repoRoot).catch(() => {});
      }
    }
  }

  private notifyReviewSettled(goalId: string): void {
    const listeners = this.reviewSettledListeners.get(goalId);
    if (!listeners || listeners.size === 0) return;
    for (const fn of [...listeners]) {
      try {
        fn();
      } catch {
        // Never break review teardown
      }
    }
  }

  private async waitForReviewUnwind(goalId: string, timeoutMs = 5_000): Promise<boolean> {
    const deadline = Date.now() + timeoutMs;
    while (this.activeReviews.has(goalId) && Date.now() < deadline) {
      await new Promise((r) => setTimeout(r, 50));
    }
    return !this.activeReviews.has(goalId);
  }

  /** Returns a reason when no further review cycle may start without an amend, accept, or explicit override. */
  private reviewBudgetExhausted(goal: GoalRecord): string | null {
    const maxCycles = goal.budgets.maxReviewCycles;
    if (typeof maxCycles === "number" && Number.isFinite(maxCycles) && goal.reviewCycle >= maxCycles) {
      return `Max review cycles reached (${goal.reviewCycle}/${maxCycles})`;
    }
    if (goal.linkedRunId) {
      const openMaxEsc = this.db
        .listEscalations(goal.linkedRunId, "unresolved")
        .find((e) => e.category === "verification_failed" && e.title.startsWith("Max review cycles reached"));
      if (openMaxEsc) {
        return `Open escalation ${openMaxEsc.id}: ${openMaxEsc.title}`;
      }
    }
    return null;
  }

  /** Post-commit side effects of an accepted override; each step is best-effort (the goal is already achieved). */
  private finishAcceptedGoal(goal: GoalRecord, review: GoalReviewVerdict, source: "director" | "user"): void {
    const attempt = (fn: () => unknown) => {
      try {
        const r = fn();
        if (r instanceof Promise) r.catch(() => {});
      } catch {
        // best-effort
      }
    };
    this.undeliveredAmendments.delete(goal.id);
    attempt(() => this.db.admissionQueue.remove("goal", goal.id));
    const runId = goal.linkedRunId;
    if (runId) {
      attempt(async () => {
        const st = this.orchestrator.getEffectiveRun(runId)?.status;
        if (st === "active" || st === "paused_quota") await this.orchestrator.stopRun(runId, `Goal ${goal.id} accepted by ${source}`);
        this.db.updateRunStatus(runId, "completed");
      });
      attempt(() => this.autoResolveGoalEscalations(runId, `Auto-resolved: goal ${goal.id} accepted by ${source}`));
      attempt(() =>
        this.db.emitEvent(runId, null, "goal.reviewed", {
          goalId: goal.id,
          version: review.goalVersion,
          cycle: review.cycle,
          verdict: review.verdict,
          status: goal.status,
          summary: review.summary,
          source,
        }),
      );
    }
    if (goal.chatSessionId) {
      attempt(() => {
        for (const t of this.db.timers.list({ ownerKind: "chat", ownerId: goal.chatSessionId!, status: "pending" })) {
          if (timerMatchesGoalSettlement(t, goal)) this.db.timers.cancel(t.id, `goal_settled:${goal.id}`);
        }
      });
    }
    attempt(() => this.drainGoalQueue(goal.repoRoot));
    attempt(() => this.syncQueuedGoalProgress());
    if (goal.chatSessionId) {
      const event: ChatControlEvent = {
        kind: "goal.reviewed",
        goalId: goal.id,
        goalVersion: review.goalVersion,
        cycle: review.cycle,
        verdict: review.verdict,
        status: goal.status,
        summary: review.summary,
        source,
      };
      attempt(() => {
        // The Director's own accept never wakes it; a user accept wakes the owning Director.
        if (source === "user" && this.wakeHandler && this.config.events?.wakeDirectorOnGoalSettle !== false) {
          this.wakeHandler(goal.chatSessionId!, event);
        } else {
          this.chats.appendTurn(goal.chatSessionId!, "system_notice", formatChatEventSummary(event), undefined, event);
        }
      });
    }
  }

  /**
   * Executes the full deterministic Verification Gates -> Independent Skeptical Done-Review pipeline.
   * Never lets the generator self-approve: invokes a fresh read-only Reviewer session (or fails fast at $0 LLM cost on deterministic gates).
   */
  async verifyAndReviewGoal(
    goalId: string,
    signal?: AbortSignal,
    opts?: {
      verificationMode?: VerificationMode;
      summary?: string;
      autoTriggered?: boolean;
      settledRunStatus?: "failed";
      onInvalidatedAbort?: () => void;
      overrideReviewBudget?: boolean;
    },
  ): Promise<{
    goal: GoalRecord;
    review: GoalReviewVerdict;
    circuitBreakerTripped?: string;
  }> {
    let goal = this.goals.getGoal(goalId);
    if (!goal) throw new Error(`Unknown goal ${goalId}`);
    if (goal.status === "achieved") {
      throw new StaleReviewError(goal.id, {
        reviewedVersion: goal.version,
        currentVersion: goal.version,
        currentStatus: goal.status,
        reason: `Goal ${goal.id} is achieved (accepted); review not started`,
      });
    }
    if (goal.status === "paused" || goal.status === "cancelled") throw new Error(`Goal is ${goal.status}`);
    if (this.activeReviews.has(goal.id)) {
      const existingAbort = this.activeReviews.get(goal.id)!;
      const existingInfo = this.activeReviewInfo.get(goal.id) ?? {
        inflightId: `review:${goal.id}:v${goal.version}:c${goal.reviewCycle + 1}:${Date.now()}`,
        kind: "review" as const,
        goalVersion: goal.version,
        cycle: goal.reviewCycle + 1,
        phase: "gates" as const,
        reviewerTaskId: null,
        runId: goal.linkedRunId,
        startedAt: Date.now(),
        reviewEpoch: this.getReviewInvalidationEpoch(goal.id),
      };
      const isSuperseded = existingInfo.goalVersion < goal.version || existingAbort.signal.aborted;
      if (isSuperseded) {
        if (!existingAbort.signal.aborted) {
          existingAbort.abort(new Error(`Review for v${existingInfo.goalVersion} superseded by v${goal.version}`));
        }
        await this.waitForReviewUnwind(goal.id, 5_000);
        const refreshed = this.goals.getGoal(goal.id);
        if (!refreshed) throw new Error(`Unknown goal ${goalId}`);
        goal = refreshed;
        if (goal.status === "achieved") {
          throw new StaleReviewError(goal.id, {
            reviewedVersion: goal.version,
            currentVersion: goal.version,
            currentStatus: goal.status,
            reason: `Goal ${goal.id} is achieved (accepted); review not started`,
          });
        }
        if (goal.status === "paused" || goal.status === "cancelled") throw new Error(`Goal is ${goal.status}`);
        if (this.activeReviews.has(goal.id)) {
          const stillInfo = this.activeReviewInfo.get(goal.id) ?? existingInfo;
          throw new ReviewInProgressError(goal.id, stillInfo, stillInfo.goalVersion < goal.version);
        }
      } else {
        throw new ReviewInProgressError(goal.id, existingInfo, false);
      }
    }
    const budgetExhaustedReason = this.reviewBudgetExhausted(goal);
    if (budgetExhaustedReason && !opts?.overrideReviewBudget) {
      throw new ReviewBudgetExhaustedError(goal.id, budgetExhaustedReason);
    }
    // An unacknowledged amendment decides this settlement itself: reject without touching the goal or its recovery.
    const pendingAmend = this.undeliveredAmendments.get(goal.id);
    if (pendingAmend && pendingAmend.version === goal.version) throw new PendingAmendmentError(goal.id, goal.version, pendingAmend.reason);
    const abort = new AbortController();
    const reviewStartedAt = Date.now();
    const reviewEpoch = this.getReviewInvalidationEpoch(goal.id);
    this.activeReviews.set(goal.id, abort);
    this.activeReviewInfo.set(goal.id, {
      inflightId: `review:${goal.id}:v${goal.version}:c${goal.reviewCycle + 1}:${reviewStartedAt}`,
      kind: "review",
      goalVersion: goal.version,
      cycle: goal.reviewCycle + 1,
      phase: "gates",
      reviewerTaskId: null,
      runId: goal.linkedRunId,
      startedAt: reviewStartedAt,
      reviewEpoch,
    });
    const reviewSignal = signal ? AbortSignal.any([abort.signal, signal]) : abort.signal;
    // A stop or run settlement arriving mid-review cannot settle the goal while the review holds it;
    // it is replayed once the review has unwound.
    let deferredStopEvent = null as EventRecord | null;
    let deferredSettleEvent = null as EventRecord | null;
    const unsubscribe = this.db.onEvent(ev => {
      if (ev.runId !== goal.linkedRunId) return;
      const runStatus = ev.type === "run.status" ? (ev.payload as { status?: string } | null)?.status : undefined;
      if (runStatus === "stopped") {
        deferredStopEvent = ev;
        abort.abort(new Error("Run stopped during review"));
      }
      if (runStatus === "active") {
        deferredSettleEvent = null;
      }
      if (runStatus === "completed" || runStatus === "failed") {
        deferredSettleEvent = ev;
      }
      // Only a genuine resume aborts: the Done-Reviewer running on this run, or a snapshot deriving
      // "active" from it, must never cancel the review it belongs to.
      // A real execution activating (registered in the orchestrator, which the Done-Reviewer never is) also counts.
      const taskTo = ev.type === "task.status" ? (ev.payload as { to?: string } | null)?.to : undefined;
      if (
        opts?.settledRunStatus === "failed" &&
        (ev.type === "task.resumed" ||
          ((runStatus === "active" || taskTo === "running") && this.orchestrator.isRunActiveInMemory(ev.runId)))
      ) {
        abort.abort(new Error("Run resumed during failed-run verification"));
      }
    });
    let outcome: {
      goal: GoalRecord;
      review: GoalReviewVerdict;
      circuitBreakerTripped?: string;
    };
    let succeeded = false;
    try {
      outcome = await this.verifyAndReviewGoalInner(goal, reviewSignal, opts);
      succeeded = true;
    } catch (error) {
      if (!this.disposed) {
        if (error instanceof StaleReviewError && !error.staleEventRecorded && goal.linkedRunId) {
          try {
            this.db.emitEvent(goal.linkedRunId, null, "goal.review_stale", {
              goalId: goal.id,
              reviewedVersion: error.reviewedVersion ?? goal.version,
              currentVersion: error.currentVersion,
              currentStatus: error.currentStatus,
              reviewerTaskId: null,
              verdict: error.verdict ?? null,
            });
            error.staleEventRecorded = true;
          } catch {
            // DB may already be closing during shutdown
          }
        }
        try {
          const current = this.goals.getGoal(goal.id);
          // An invalidated review (pause, resume, stop, amend) must not touch the goal or its latest summary.
          const epochMatches = this.getReviewInvalidationEpoch(goal.id) === reviewEpoch;
          const verifyRefChanged = current ? (current.verifyRef ?? null) !== (goal.verifyRef ?? null) : false;
          if (epochMatches && current?.version === goal.version && ["executing", "verifying", "reviewing"].includes(current.status)) {
            if (
              error instanceof PendingAmendmentError ||
              error instanceof StaleReviewError ||
              deferredStopEvent ||
              abort.signal.aborted ||
              this.isRunOccupyingGoalSlot(current.linkedRunId)
            ) {
              if (current.status !== goal.status) this.goals.setStatus(goal.id, goal.status);
            } else {
              const msg = error instanceof Error ? error.message : String(error);
              this.goals.setStatus(
                goal.id,
                "awaiting_human",
                error instanceof FailedRunGatesError
                  ? error.workersCompleted
                    ? `Blocked on verification: required deterministic gate(s) ${error.failedIds.join(", ")} fail at ${formatGateRefSha(error.location)} (${error.location.isolated ? `_verify worktree ${error.location.cwd}` : `primary checkout ${error.location.cwd}`}). All ${error.completedWorkerCount} worker task(s) completed${error.location.note ? `; ${error.location.note}` : ""}. If the work is on another branch, goal_amend verify_ref then goal_trigger_review; otherwise resume ${current.linkedRunId ?? "unknown"} or review.`
                    : `Linked run ${current.linkedRunId ?? "unknown"} failed and required deterministic gate(s) still fail (${error.failedIds.join(", ")}) at ${formatGateRefSha(error.location)}; resume or review.`
                  : error instanceof ReviewerFailedError
                    ? (() => {
                        const d = error.diagnostics;
                        const diagBrief = d
                          ? ` [task=${d.reviewerTaskId}, model=${d.model}, stopReason=${d.stopReason}${d.rawOutputPaths[0] ? `, output=${d.rawOutputPaths[0]}` : ""}]`
                          : "";
                        return `Reviewer failed to return a structured verdict after ${error.attempts} ${error.attempts === 1 ? "attempt" : "attempts"}; review cycle not consumed${diagBrief}${error.detail ? `: ${error.detail.slice(0, 240)}` : ""}`;
                      })()
                    : error instanceof VerifyCheckoutError
                      ? error.message
                      : `Verification failed: ${msg.slice(0, 240)}`,
              );
            }
          } else if (
            verifyRefChanged &&
            current &&
            current.version === goal.version &&
            (current.status === "verifying" || current.status === "reviewing") &&
            goal.status !== "verifying" &&
            goal.status !== "reviewing"
          ) {
            // Metadata-only verify_ref change invalidated this review without changing status; restore pre-review status.
            this.goals.setStatus(goal.id, goal.status);
          } else if (
            !epochMatches &&
            current &&
            current.version === goal.version &&
            (current.status === "verifying" || current.status === "reviewing") &&
            this.activeReviews.get(goal.id) === abort
          ) {
            // An epoch bump (such as a run resume) invalidated this review while it still held the verifying/reviewing
            // status; settle the goal out of verifying/reviewing so subsequent run settlements are not dropped.
            if (this.isRunOccupyingGoalSlot(current.linkedRunId)) {
              this.goals.setStatus(goal.id, "executing", "Verification restarted: run resumed during verification");
            } else if (deferredSettleEvent) {
              this.goals.setStatus(goal.id, "executing");
            } else {
              this.goals.setStatus(
                goal.id,
                "awaiting_human",
                "Verification was interrupted (goal epoch changed) and the run is not active; resume or review.",
              );
            }
          }
        } catch {
          // DB may already be closing during shutdown
        }
      }
      if (abort.signal.aborted) opts?.onInvalidatedAbort?.();
      throw error;
    } finally {
      unsubscribe();
      if (this.activeReviews.get(goal.id) === abort) {
        this.activeReviews.delete(goal.id);
        this.activeReviewInfo.delete(goal.id);
        this.notifyReviewSettled(goal.id);
      }
      if (!this.disposed) {
        // Replayed while the run is still stopped, even after a pause/resume invalidated the review: a stop of
        // a resumed-then-stopped run still has to hand the goal over, and a run resumed since is not replayed.
        if (deferredStopEvent && this.db.getRun(deferredStopEvent.runId)?.status === "stopped") {
          const settled = this.goals.getGoal(goal.id);
          if (
            settled &&
            settled.version === goal.version &&
            !["achieved", "cancelled", "paused", "verifying", "reviewing"].includes(settled.status)
          ) {
            this.handleControlPlaneEvent(deferredStopEvent);
          }
        }
        if (!succeeded && deferredSettleEvent) {
          const settled = this.goals.getGoal(goal.id);
          const settleStatus = String((deferredSettleEvent.payload as { status?: string } | null)?.status ?? "");
          if (
            settled &&
            settled.linkedRunId === deferredSettleEvent.runId &&
            settled.status === "executing" &&
            this.db.getRun(deferredSettleEvent.runId)?.status === settleStatus
          ) {
            this.handleControlPlaneEvent(deferredSettleEvent);
          }
        }
        if (!succeeded) {
          this.syncQueuedGoalProgress();
          const latest = this.goals.getGoal(goal.id);
          if (latest && !this.isGoalOccupyingSlot(latest)) void this.drainGoalQueue(latest.repoRoot).catch(() => {});
        }
      }
    }

    // Run post-review transition only after _verify cleanup, unsubscribe, and activeReviews release so a fast
    // relaunched Tier 1 completion is never swallowed by the settled-goal dedupe while activeReviews is still held.
    try {
      if (!this.disposed) {
        await this.handlePostReviewTransition(outcome, {
          autoTriggered: opts?.autoTriggered,
          signal: reviewSignal,
          reviewEpoch,
        });
      }
    } finally {
      if (!this.disposed) {
        this.syncQueuedGoalProgress();
        const latest = this.goals.getGoal(goal.id);
        if (latest && !this.isGoalOccupyingSlot(latest)) void this.drainGoalQueue(latest.repoRoot).catch(() => {});
      }
    }
    return outcome;
  }

  private async verifyAndReviewGoalInner(
    goal: GoalRecord,
    signal: AbortSignal,
    opts?: { verificationMode?: VerificationMode; summary?: string; autoTriggered?: boolean; settledRunStatus?: "failed" },
  ): Promise<{
    goal: GoalRecord;
    review: GoalReviewVerdict;
    circuitBreakerTripped?: string;
  }> {
    const run = goal.linkedRunId ? this.db.getRun(goal.linkedRunId) : null;
    const expectedVerifyRef = goal.verifyRef ?? null;
    const assertCurrent = (pendingVerdict?: string) => {
      signal.throwIfAborted();
      const current = this.goals.getGoal(goal.id);
      if (current?.status === "achieved") {
        throw new StaleReviewError(goal.id, {
          reviewedVersion: goal.version,
          currentVersion: current.version,
          currentStatus: current.status,
          verdict: pendingVerdict,
        });
      }
      if (
        current?.version !== goal.version ||
        (current.verifyRef ?? null) !== expectedVerifyRef ||
        current.status === "paused" ||
        current.status === "cancelled" ||
        (run && this.db.getRun(run.id)?.status === "stopped")
      ) {
        throw new Error(`Goal ${goal.id} changed or stopped during review`);
      }
      const pendingAmend = this.undeliveredAmendments.get(goal.id);
      if (pendingAmend && pendingAmend.version === goal.version) {
        throw new PendingAmendmentError(goal.id, goal.version, pendingAmend.reason);
      }
      if (opts?.settledRunStatus === "failed" && run && this.orchestrator.isRunActiveInMemory(run.id)) {
        throw new Error("Run resumed during failed-run verification");
      }
    };
    assertCurrent();
    // Approving a failed run resolves its escalations; an outstanding P0 (possibly reopened mid-verification) needs a human.
    const assertNoOpenP0ForFailedRunApproval = () => {
      if (opts?.settledRunStatus !== "failed") return;
      // Unresolved includes a P0 reopened (acked) after an earlier resolution.
      const pendingP0 = goal.linkedRunId
        ? this.db.listEscalations(goal.linkedRunId, "unresolved").find((e) => e.severity === "P0")
        : undefined;
      if (pendingP0) {
        throw new Error(`Cannot auto-approve failed run while P0 escalation ${pendingP0.id} (${pendingP0.title}) is ${pendingP0.status}`);
      }
    };
    // A current failed claim by the coordinator blocks approval; re-read after gates and after the reviewer.
    let coordinatorFailure = this.detectCoordinatorFailure(goal);

    const committedMode: VerificationMode = goal.verificationMode ?? "auto";
    if (opts?.verificationMode === "none" && committedMode !== "none") {
      throw new Error(
        `Cannot downgrade verification_mode to 'none' on goal ${goal.id} (committed mode is '${committedMode}'). Amend the goal if criteria are no longer required.`,
      );
    }
    const effectiveMode: VerificationMode = opts?.verificationMode ?? committedMode;
    if (effectiveMode === "none") {
      if (coordinatorFailure) {
        throw new Error(
          `Goal ${goal.id}: coordinator reported verification failed for the current revision (${(coordinatorFailure.summary ?? "no summary").slice(0, 300)}). ` +
            "Resume the run, amend the goal, or use goal_accept with evidence.",
        );
      }
      const directResults: CriterionEvaluation[] = goal.criteria.map((c) => ({
        criterionId: c.id,
        passed: true,
        evidence: opts?.summary?.trim() || "Marked complete without separate verification pass (verification_mode=none).",
      }));
      const outcome = this.db.transaction(() => {
        assertCurrent("approved");
        assertNoOpenP0ForFailedRunApproval();
        return this.goals.recordReviewVerdict(goal.id, {
          verdict: "approved",
          criteriaResults: directResults,
          blockingIssues: [],
          summary: opts?.summary?.trim() || "Goal completed directly (verification_mode=none).",
          diffHash: `direct-${Date.now()}`,
          source: "none",
          expectedVersion: goal.version,
        });
      });
      return outcome;
    }

    const checkout = await this.prepareVerifyCheckout(goal, run);
    const verifyCwd = checkout.verifyCwd;
    const verifyRef = checkout.verifyRef;
    try {
      // Gates mark the goal's current revision verifying: a review made stale during checkout must stop first.
      assertCurrent();
      const gateResult = await this.goals.runDeterministicGates(goal.id, run?.baseSha, signal, {
        cwd: verifyCwd,
        targetRef: verifyRef,
        location: checkout.location,
      });
      assertCurrent();
      // The coordinator may have reported (or confirmed) while gates ran: settle on its latest claim.
      const latestGoal = this.goals.getGoal(goal.id) ?? goal;
      coordinatorFailure = this.detectCoordinatorFailure(latestGoal);

      // If deterministic gates failed, record immediately without burning LLM review tokens!
      if (!gateResult.allPassed) {
        if (opts?.settledRunStatus === "failed") {
          // A failed run is not bounced back to Tier 1: no review cycle, breaker, escalation or relaunch.
          const failed = gateResult.results.filter((r) => !r.passed);
          const requiredIds = new Set(goal.criteria.filter((c) => c.required).map((c) => c.id));
          const failedRequired = failed.filter((r) => requiredIds.has(r.criterionId));
          const reportFailed = failedRequired.length ? failedRequired : failed;
          const evidenceTail = reportFailed.map((r) => `${r.criterionId}: ${r.evidence}`).join(" | ").slice(-500);
          const workerTasks = goal.linkedRunId
            ? this.db
                .listTasks(goal.linkedRunId)
                .filter((t) => t.profileId !== "director" && t.tier === 2 && !t.readOnly && !isReadOnlyKind(t.kind))
            : [];
          const workersCompleted = workerTasks.length > 0 && workerTasks.every((t) => t.status === "completed");
          throw new FailedRunGatesError(
            reportFailed.map((r) => r.criterionId),
            evidenceTail,
            gateResult.location,
            workersCompleted,
            workersCompleted ? workerTasks.length : 0,
          );
        }
        const locSummary = `${formatGateRefSha(gateResult.location)}${gateResult.location.note ? `; ${gateResult.location.note}` : ""}`;
        const outcome = this.goals.recordReviewVerdict(goal.id, {
          verdict: "changes_requested",
          criteriaResults: gateResult.results,
          blockingIssues: gateResult.results.filter((r) => !r.passed).map((r) => r.evidence),
          summary: `Deterministic verification gates failed; bouncing back to Tier 1 before LLM review. (gates ran at ${locSummary})`,
          diffHash: gateResult.diffHash,
          spentUsd: this.sumRunCostUsd(goal.linkedRunId),
          source: "deterministic",
          expectedVersion: goal.version,
        });
        return outcome;
      }

      // Agent-chosen verification depth: when deterministic checks already cover the goal (or mode='deterministic'),
      // approve cleanly at $0 LLM cost without spawning a redundant independent reviewer session!
      if (!shouldRunIndependentReview(goal, effectiveMode)) {
        // A coordinator-reported failure, or a silent settle after one bounced, is never approved at $0.
        const lastReview = this.goals
          .listReviews(goal.id)
          .filter((r) => r.goalVersion === goal.version)
          .at(-1);
        const lp = latestGoal.liveProgress;
        const confirmedAfterBounce =
          lp != null &&
          isCurrentClaim(goal, lp) &&
          isAuthoritativeSource(lp.verificationSource ?? lp.source) &&
          (lp.verificationStatus === "passed" || lp.verificationStatus === "not_needed");
        const unconfirmedBounce = !coordinatorFailure && lastReview?.source === "coordinator_failed" && !confirmedAfterBounce;
        if (coordinatorFailure || unconfirmedBounce) {
          const coveredIds = new Set(gateResult.results.map((r) => r.criterionId));
          const reported = coordinatorFailure?.criteriaResults ?? [];
          const criteriaResults: CriterionEvaluation[] = [
            ...gateResult.results,
            ...reported.filter((c) => !coveredIds.has(c.criterionId)),
          ];
          const head = coordinatorFailure
            ? `Coordinator reported verification failed for v${goal.version} cycle ${goal.reviewCycle}: ${(coordinatorFailure.summary ?? "no summary").slice(0, 400)}`
            : `Coordinator has not confirmed verification after its failed report in cycle ${lastReview!.cycle}.`;
          const outcome = this.goals.recordReviewVerdict(goal.id, {
            verdict: "changes_requested",
            criteriaResults,
            blockingIssues: [
              head,
              ...reported.map((c) => `${c.criterionId}: ${c.evidence}${c.remediation ? ` | Fix: ${c.remediation}` : ""}`),
            ],
            summary:
              (coordinatorFailure
                ? "Deterministic checks passed but the coordinator reported verification failed; not approving."
                : "Deterministic checks passed but the coordinator has not confirmed verification after its failed report; not approving.") +
              " Re-verify, then call report_goal_progress with verification_status passed or failed, or phase blocked.",
            diffHash: gateResult.diffHash,
            spentUsd: this.sumRunCostUsd(goal.linkedRunId),
            source: "coordinator_failed",
            expectedVersion: goal.version,
          });
          return outcome;
        }
        const coveredIds = new Set(gateResult.results.map((r) => r.criterionId));
        const allResults: CriterionEvaluation[] = [
          ...gateResult.results,
          ...goal.criteria
            .filter((c) => !coveredIds.has(c.id))
            .map((c) => ({
              criterionId: c.id,
              passed: true,
              evidence: opts?.summary?.trim() || `Verified without separate LLM review (${effectiveMode}).`,
            })),
        ];
        // Re-checked in the verdict's transaction so a resume or reopened P0 cannot slip in before it is recorded.
        const outcome = this.db.transaction(() => {
          assertCurrent("approved");
          assertNoOpenP0ForFailedRunApproval();
          return this.goals.recordReviewVerdict(goal.id, {
            verdict: "approved",
            criteriaResults: allResults,
            blockingIssues: [],
            summary:
              opts?.summary?.trim() ||
              (gateResult.results.length > 0
                ? `All ${gateResult.results.length} deterministic check(s) passed; approved without redundant LLM review.`
                : "Approved cleanly without redundant LLM review."),
            diffHash: gateResult.diffHash,
            source: "deterministic",
            expectedVersion: goal.version,
          });
        });
        return outcome;
      }

      // All deterministic checks passed -> spawn fresh read-only Independent Skeptical Reviewer
      let diffStat = "";
      let diffPatch = "";
      const diffRange = run?.baseSha ? `${run.baseSha}..${verifyRef}` : undefined;
      try {
        diffStat = (
          await runGit(verifyCwd, diffRange ? ["diff", "--stat", diffRange] : ["status", "--short"])
        ).stdout;
        if (diffRange) {
          const rawPatch = (await runGit(verifyCwd, ["diff", diffRange])).stdout;
          diffPatch = rawPatch.length > 12_000 ? `${rawPatch.slice(0, 12_000)}\n... [diff truncated at 12KB]` : rawPatch;
        }
      } catch {
        diffStat = "";
        diffPatch = "";
      }

      const reviewerMaxTurns = this.config.rollover.reviewerMaxTurns;
      // Prefer an independent model family different from the authoring run's Tier 1/Tier 2 model
      const runTasks = run ? this.db.listTasks(run.id) : [];
      const authorModel =
        runTasks.find((t) => t.tier === 2 && t.model)?.model ??
        runTasks.find((t) => t.tier === 1 && t.model)?.model ??
        undefined;
      const { profile, model, wireModel, effort: reviewerEffort } = await this.resolveReviewerRoute(verifyCwd, authorModel);
      const makeRunner = () =>
        this.customRunnerFactory
          ? this.customRunnerFactory(profile)
          : profile.kind === "acp"
            ? new AcpRunner(profile)
            : new PiRunner(profile);

      type SubmittedVerdict = {
        verdict: "approved" | "changes_requested" | "escalate_human";
        criteriaResults: CriterionEvaluation[];
        blockingIssues?: string[];
        summary: string;
      };
      const verdictBox: { value: SubmittedVerdict | null } = { value: null };

      const submitTool: ToolDefinition = {
        name: "submit_review_verdict",
        description:
          "Submit the structured Independent Done-Review verdict. criteriaResults items are {criterionId, passed (boolean true only when verified), evidence, remediation?}; an invalid verdict is rejected with an error you can fix and resubmit.",
        inputSchema: {
          type: "object",
          required: ["verdict", "criteriaResults", "summary"],
          properties: {
            verdict: { type: "string", enum: ["approved", "changes_requested", "escalate_human"] },
            criteriaResults: {
              type: "array",
              items: {
                type: "object",
                required: ["criterionId", "passed", "evidence"],
                properties: {
                  criterionId: { type: "string" },
                  passed: { type: "boolean" },
                  evidence: { type: "string" },
                  remediation: { type: "string" },
                },
              },
            },
            blockingIssues: { type: "array", items: { type: "string" } },
            summary: { type: "string" },
          },
        },
      };

      // Persist the reviewer as a Tier 3 verify task under the goal's linked run so it shows up in
      // runs.trees and its transcript is replayable / watchable like any orchestrator agent.
      const cycle = goal.reviewCycle + 1;
      const reviewRun = run ?? await this.orchestrator.ensureDirectorTaskRun(goal.chatSessionId ?? goal.id, goal.repoRoot);
      assertCurrent();
      const reviewRunRef = this.runRef(reviewRun, run ? goal.id : null);
      const goalRef = this.goalRef(goal);
      const reviewerGrants = this.storage.taskGrants({
        run: reviewRunRef,
        goal: goalRef,
        writable: false,
        workspace: verifyCwd,
      });
      // A rejected (e.g. symlinked) evidence directory is never advertised or granted to the reviewer.
      const evidenceDir = reviewerGrants.extraEnv?.HARNESS_GOAL_EVIDENCE_DIR ?? null;
      const goalsDir = reviewerGrants.extraEnv?.HARNESS_GOALS_DIR ?? this.storage.goalsDir(reviewRunRef);
      const artifactsDir = reviewerGrants.extraEnv?.HARNESS_ARTIFACTS_DIR ?? this.storage.artifactsDir(reviewRunRef);
      const runArtifactsDir = run ? this.storage.runArtifactsDir(reviewRunRef) : undefined;
      let contractPath: string | undefined;
      if (evidenceDir !== null) {
        try {
          const fullContract = [
            `# Goal ${goal.id} v${goal.version}: ${goal.title}`,
            "",
            "## Description",
            goal.description,
            "",
            "## Acceptance Criteria",
            ...goal.criteria.map(
              (c) =>
                `- [${c.id}] (${c.kind}${c.required ? ", REQUIRED" : ", optional"}): ${c.description}${c.command ? ` [cmd: ${c.command}]` : ""}`,
            ),
            ...(goal.nonGoals.length > 0 ? ["", "## Non-Goals", ...goal.nonGoals.map((ng) => `- ${ng}`)] : []),
          ].join("\n");
          const targetContract = join(evidenceDir, `contract-v${goal.version}-${randomUUID().slice(0, 8)}.md`);
          const openFlags = constants.O_WRONLY | constants.O_CREAT | constants.O_EXCL | (constants.O_NOFOLLOW ?? 0);
          const fd = openSync(targetContract, openFlags, 0o600);
          try {
            writeFileSync(fd, `${fullContract}\n`, "utf8");
          } finally {
            closeSync(fd);
          }
          contractPath = targetContract;
        } catch {
          contractPath = undefined;
        }
      }
      const reviewerPrompt = this.goals.buildReviewerPrompt(goal, gateResult, diffStat, diffPatch, {
        reviewerMaxTurns,
        contractPath,
        diffRange,
        ...(evidenceDir !== null
          ? {
              evidence: {
                goalEvidenceDir: evidenceDir,
                goalsDir,
                artifactsDir,
                ...(runArtifactsDir ? { runArtifactsDir } : {}),
              },
            }
          : {}),
        ...(coordinatorFailure ? { coordinatorFailure } : {}),
      });
      this.goals.setStatus(goal.id, "reviewing");
      const reviewerTask = this.db.createTask({
        runId: reviewRun.id,
        parentId: this.db.listTasks(reviewRun.id).find((t) => t.tier === 1)?.id ?? null,
        tier: 3,
        kind: "verify",
        title: `Done-Review: ${goal.title} (cycle ${cycle})`,
        objective: reviewerPrompt,
        readOnly: true,
        profileId: profile.id,
        model,
        maxTurns: reviewerMaxTurns,
      });
      const inFlightInfo = this.activeReviewInfo.get(goal.id);
      if (inFlightInfo && inFlightInfo.goalVersion === goal.version) {
        inFlightInfo.phase = "reviewer";
        inFlightInfo.reviewerTaskId = reviewerTask.id;
        inFlightInfo.runId = reviewRun.id;
      }
      const cancelAbort = new AbortController();
      const cancelSignal = AbortSignal.any([signal, cancelAbort.signal]);
      const unsubscribe = this.db.onEvent(ev => {
        if (ev.runId !== reviewRun.id) return;
        if ((ev.taskId === reviewerTask.id && ev.type === "task.status" && (ev.payload as { to: string }).to === "cancelled") ||
            (ev.type === "run.status" && (ev.payload as { status: string }).status === "stopped")) {
          cancelAbort.abort(new Error("Reviewer cancelled"));
        }
      });
      const emit = (type: string, payload: unknown) => {
        if (!cancelSignal.aborted) this.db.emitEvent(reviewRun.id, reviewerTask.id, type, payload);
      };

      const failedSummary = "Independent reviewer failed before completing verification.";
      const failReviewer = (msg: string, result?: Record<string, unknown>) => {
        if (this.db.getTask(reviewerTask.id)?.status !== "running") return;
        if (cancelSignal.aborted) {
          this.db.updateTask(reviewerTask.id, { status: "cancelled", summary: "Reviewer cancelled" });
          return;
        }
        emit("agent.error", { error: msg });
        const summary = typeof result?.summary === "string" ? result.summary.slice(0, 2000) : failedSummary;
        this.db.updateTask(reviewerTask.id, {
          status: "failed",
          summary,
          ...(result ? { resultJson: JSON.stringify(result) } : {}),
        });
      };

      let outcome: ReturnType<GoalEngine["recordReviewVerdict"]>;
      let turnsUsed = 0;
      let lastCtxPct: number | null = null;
      const rawOutputPaths: string[] = [];
      let lastStopReason: ReviewerStopReason = "end_turn_without_verdict";
      const transcriptHint = `events for task ${reviewerTask.id} (pi-harness watch ${reviewRun.id} / runs.trees)`;
      const bridgeExt = import.meta.url.endsWith(".js") ? "mcp-bridge.js" : "mcp-bridge.ts";
      const mcpBridgeEntrypoint = join(dirname(fileURLToPath(import.meta.url)), "..", "runners", bridgeExt);
      // Each reviewer session gets its own executor; one from an ended session can never fill the verdict.
      let activeAttempt = 0;
      let currentAttempt = 0;
      let submitCallsThisAttempt = 0;
      let lastSubmitError: string | null = null;
      let lastAttemptFailure: string | null = null;
      const attemptFailures: string[] = [];
      const buildDiagnostics = (
        stopReason: ReviewerStopReason,
        extra?: { infrastructure?: boolean },
      ): ReviewerDiagnostics => ({
        reviewerTaskId: reviewerTask.id,
        runId: reviewRun.id,
        profileId: profile.id,
        model,
        attempts: Math.max(currentAttempt, 1),
        stopReason,
        contextPct: lastCtxPct,
        turnsUsed,
        attemptFailures: [...attemptFailures],
        rawOutputPaths: [...rawOutputPaths],
        transcript: transcriptHint,
        goalVersion: goal.version,
        at: Date.now(),
        ...(extra?.infrastructure ? { infrastructure: true } : {}),
      });
      const makeReviewerExecuteTool = (attempt: number) => async (name: string, args: Record<string, unknown>) => {
        if (name === "submit_review_verdict") {
          if (attempt !== activeAttempt) throw new Error("submit_review_verdict: this reviewer session has ended");
          submitCallsThisAttempt += 1;
          const v = normalizeReviewerVerdict<SubmittedVerdict>(args);
          if (!v) {
            const reason = describeReviewerVerdictError(args);
            lastSubmitError = reason;
            throw new Error(
              `submit_review_verdict: ${reason}; expected verdict (approved | changes_requested | escalate_human), criteriaResults[{criterionId, passed, evidence}], optional blockingIssues (string[]), and non-empty summary`,
            );
          }
          lastSubmitError = null;
          verdictBox.value = {
            verdict: v.verdict,
            criteriaResults: v.criteriaResults,
            blockingIssues: v.blockingIssues ?? [],
            summary: v.summary,
          };
          return { recorded: true };
        }
        throw new Error(`Unknown reviewer tool ${name}`);
      };
      // The 10-minute wall-clock limit applies independently to each reviewer attempt; timing out attempt 1
      // aborts only that attempt's signal so attempt 2 can still run with a fresh timeout.
      let reviewerTimeout: ReturnType<typeof setTimeout> | undefined;
      const missingVerdictWrapUpPrompt =
        "You ended your turn without calling `submit_review_verdict`. Call `submit_review_verdict` now with " +
        "`verdict` (`approved`, `changes_requested`, or `escalate_human`), `criteriaResults` " +
        "(`[{criterionId, passed, evidence, remediation?}]`) for every required criterion with concrete evidence, " +
        "`blockingIssues`, and `summary`. Partial evidence with `changes_requested` is fine; do not end your turn without submitting a verdict. " +
        "If `submit_review_verdict` is unavailable, end with one fenced json verdict object matching that schema.";
      try {
        if (this.db.getTask(reviewerTask.id)?.status === "cancelled") cancelAbort.abort(new Error("Reviewer cancelled"));
        this.db.updateTask(reviewerTask.id, { status: cancelSignal.aborted ? "cancelled" : "running" });
        cancelSignal.throwIfAborted();
        for (let attempt = 1; ; attempt++) {
          if (attempt > 1) {
            // A cancelled, stopped or otherwise settled reviewer task ends the review between sessions.
            cancelSignal.throwIfAborted();
            if (this.db.getTask(reviewerTask.id)?.status !== "running") throw new Error("Reviewer cancelled");
            assertCurrent();
          }
          currentAttempt = attempt;
          activeAttempt = attempt;
          verdictBox.value = null;
          turnsUsed = 0;
          lastCtxPct = null;
          submitCallsThisAttempt = 0;
          lastSubmitError = null;
          let attemptTimedOut = false;
          const attemptAbort = new AbortController();
          const attemptSignal = AbortSignal.any([cancelSignal, attemptAbort.signal]);
          // O1: the wall-clock limit fired after a valid verdict was submitted: record that verdict.
          const submittedBeforeAttemptTimeout = () => attemptTimedOut && verdictBox.value !== null && !cancelSignal.aborted;
          clearTimeout(reviewerTimeout);
          reviewerTimeout = setTimeout(() => {
            attemptTimedOut = true;
            attemptAbort.abort(new Error("Independent Done-Reviewer timed out after 10 minutes"));
          }, 600_000);
          reviewerTimeout.unref?.();
          const retryNote: string =
            `RETRY (attempt ${attempt}/${REVIEWER_VERDICT_ATTEMPTS}): attempt ${attempt - 1} for this exact review ended without a usable verdict. ` +
            `Concrete failure from attempt ${attempt - 1}: ${lastAttemptFailure ?? "unknown"}. ` +
            "Fix that issue: verify independently, then call submit_review_verdict once before ending your turn with " +
            "verdict (approved | changes_requested | escalate_human), criteriaResults[{criterionId, passed, evidence, remediation?}] " +
            "for every required criterion with concrete evidence, blockingIssues, and summary (partial evidence -> changes_requested is fine). " +
            "If submit_review_verdict is unavailable, end with one fenced json verdict object matching that schema. " +
            "Ending without a valid verdict fails this review as a reviewer failure.";
          const executeTool = makeReviewerExecuteTool(attempt);
          this.activeReviewerTools.set(reviewerTask.id, { tools: [submitTool], execute: executeTool });
          const runner = makeRunner();
          const cost = recordCostInvocation(this.db, {
            chatSessionId: goal.chatSessionId ?? undefined,
            runId: reviewRun.id,
            taskId: reviewerTask.id,
            activity: "done_review",
            profile,
            model,
            wireModel,
          });
          let res: Awaited<ReturnType<typeof runner.run>> | null = null;
          let runErr: unknown = null;
          let handle: RunnerExecutionHandle | null = null;
          const pendingSteers: string[] = [];
          let contextNudgeSent = false;
          try {
            res = await runner.run({
              runId: reviewRun.id,
              taskId: reviewerTask.id,
              tier: 3,
              kind: "verify",
              cwd: verifyCwd,
              toolPolicy: "read_only_workspace",
              allowShellInReadOnly: checkout.isolated,
              model: wireModel,
              effort: reviewerEffort,
              systemPrompt: buildReviewerSystemPrompt(),
              initialPrompt: attempt === 1 ? reviewerPrompt : `${reviewerPrompt}\n\n${retryNote}`,
              maxTurns: reviewerMaxTurns,
              tools: [submitTool],
              executeTool,
              onHandle: (h) => {
                handle = h;
              },
              drainPendingSteers: () => pendingSteers.splice(0),
              isTaskSettled: () => verdictBox.value !== null,
              missingReturnWrapUpPrompt: missingVerdictWrapUpPrompt,
              daemonSocketPath: this.config.socketPath,
              mcpBridgeEntrypoint,
              externalMcpServers: resolveExternalMcpServers(this.config.stateDir, this.config.externalMcpServers),
              extraPathDirs: nativeToolsPathDirs(this.config.stateDir),
              extraReadRoots: reviewerGrants.extraReadRoots,
              ...(reviewerGrants.extraWriteRoots !== undefined ? { extraWriteRoots: reviewerGrants.extraWriteRoots } : {}),
              extraEnv: reviewerGrants.extraEnv,
              deniedRoots: reviewerGrants.deniedRoots,
              protectedRoots: reviewerGrants.protectedRoots,
              signal: attemptSignal,
              callbacks: {
                onSessionId: (sid) => {
                  this.db.updateTask(reviewerTask.id, { sessionId: sid });
                  cost.onSessionId(sid);
                },
                onTextDelta: (text) => emit("agent.text_delta", { text }),
                onThoughtDelta: (text) => emit("agent.thought_delta", { text }),
                onToolEvent: (ev) => emit("agent.tool", ev),
                onUsage: (usage) => {
                  this.db.updateTask(reviewerTask.id, { contextUsed: usage.used, contextSize: usage.size });
                  emit("agent.usage", usage);
                  cost.onUsage(usage);
                  if (usage.size > 0) {
                    const ratio = usage.used / usage.size;
                    lastCtxPct = Math.round(ratio * 100);
                    if (!contextNudgeSent && verdictBox.value === null && ratio >= REVIEWER_CONTEXT_NUDGE_RATIO) {
                      contextNudgeSent = true;
                      const pct = lastCtxPct;
                      const msg =
                        `Context is at ${pct}%. Stop exploring. Call submit_review_verdict now with what you have verified; ` +
                        "mark unverified required criteria passed:false with remediation and use changes_requested.";
                      emit("reviewer.context_nudge", {
                        goalId: goal.id,
                        version: goal.version,
                        attempt,
                        contextPct: pct,
                        used: usage.used,
                        size: usage.size,
                        message: msg,
                      });
                      if (handle) {
                        void handle
                          .steer(msg)
                          .then((ok) => {
                            if (!ok) pendingSteers.push(msg);
                          })
                          .catch(() => {
                            pendingSteers.push(msg);
                          });
                      } else {
                        pendingSteers.push(msg);
                      }
                    }
                  }
                },
                onTurn: (n) => {
                  turnsUsed = n;
                },
                onPassiveQuota: (sig) => this.quota.ingestPassiveSignal(sig),
              },
            });
          } catch (err) {
            runErr = err;
          } finally {
            clearTimeout(reviewerTimeout);
            reviewerTimeout = undefined;
            cost.finish();
          }

          // Persist each attempt's raw final text (or error) as a dossier so callers can inspect why a reviewer stopped.
          if (!cancelSignal.aborted && !this.disposed) {
            try {
              const rawContent = runErr
                ? `${runErr instanceof Error ? runErr.stack || runErr.message : String(runErr)}${res?.text?.trim() ? `\n\n${res.text}` : ""}`
                : res?.text && res.text.trim().length > 0
                  ? res.text
                  : "(empty)";
              const attemptDossier = writeTaskDossier(
                this.db,
                reviewRunRef,
                reviewerTask.id,
                `reviewer-attempt-${attempt}.txt`,
                rawContent,
                `Done-Reviewer attempt ${attempt} raw output for ${goal.id} v${goal.version}`,
                this.storage,
              );
              rawOutputPaths.push(attemptDossier.path);
            } catch {
              // Best-effort diagnostics write
            }
          }

          // Genuine cancellation (goal/run/reviewer cancelled or invalidated) exits immediately without retry.
          cancelSignal.throwIfAborted();
          if (this.db.getTask(reviewerTask.id)?.status !== "running") throw new Error("Reviewer cancelled");
          assertCurrent((verdictBox.value as SubmittedVerdict | null)?.verdict);
          if (runErr instanceof PendingAmendmentError) throw runErr;

          const keepSubmitted = submittedBeforeAttemptTimeout();
          const completedNormally = !runErr && !attemptTimedOut && res?.stopReason === "completed";

          // Fallback JSON parse if reviewer completed normally and returned JSON text instead of calling submit_review_verdict
          if (completedNormally && !verdictBox.value && res) {
            const parsed = parseReviewerVerdictJson<SubmittedVerdict>(res.text);
            if (parsed) {
              verdictBox.value = {
                verdict: parsed.verdict,
                criteriaResults: parsed.criteriaResults,
                blockingIssues: parsed.blockingIssues ?? [],
                summary: parsed.summary,
              };
            }
          }
          if (keepSubmitted || (completedNormally && verdictBox.value)) {
            lastStopReason = "submitted";
            break;
          }

          // Any recoverable attempt failure (runner error, non-completed/empty stopReason, wall-clock timeout, or
          // completed without a valid verdict) is retried once in a fresh session with the concrete failure;
          // nothing is recorded in goal_reviews and no review cycle is consumed.
          const text = res?.text ?? "";
          const runErrMsg = runErr ? (runErr instanceof Error ? runErr.message : String(runErr)) : null;
          lastStopReason = classifyReviewerStopReason({
            submitted: false,
            timedOut: attemptTimedOut,
            aborted: cancelSignal.aborted,
            runErrMsg,
            res,
          });
          const effectiveStopReason = attemptTimedOut ? "timeout" : runErr ? "runner_error" : (res?.stopReason || "(empty)");
          const textParseError = completedNormally && text ? describeReviewerTextParseError(text) : null;
          const errorParts = [
            attemptTimedOut ? `reviewer session timed out${runErrMsg ? `: ${runErrMsg}` : ""}` : null,
            !attemptTimedOut && runErrMsg ? `runner error: ${runErrMsg}` : null,
            !attemptTimedOut && !runErr && res?.stopReason !== "completed"
              ? `non-completed stopReason=${JSON.stringify(res?.stopReason ?? "")}`
              : null,
            lastSubmitError ? `submit_review_verdict rejected: ${lastSubmitError}` : null,
            textParseError ? `final text parse failed: ${textParseError}` : null,
          ].filter((part): part is string => part !== null);
          const submitSummary =
            submitCallsThisAttempt > 0 ? `called (${submitCallsThisAttempt}x, rejected)` : "not called";
          const outputTail = text.trim().slice(-300) || "(empty)";
          const attemptDetail: string = [
            `attempt ${attempt}/${REVIEWER_VERDICT_ATTEMPTS}`,
            `stopReason=${effectiveStopReason}`,
            `submit_review_verdict=${submitSummary}`,
            errorParts.length > 0 ? errorParts.join("; ") : "no parseable JSON verdict in final text",
            `turnsUsed=${turnsUsed}`,
            `reviewerMaxTurns=${reviewerMaxTurns} advisory`,
            `outputTail=${JSON.stringify(outputTail)}`,
          ].join(", ");
          lastAttemptFailure = attemptDetail;
          attemptFailures.push(attemptDetail);
          if (attempt >= REVIEWER_VERDICT_ATTEMPTS) {
            throw new ReviewerFailedError(
              attempt,
              attemptFailures.join(" | "),
              attemptFailures,
              buildDiagnostics(lastStopReason, { infrastructure: true }),
            );
          }
          emit("agent.error", {
            error: `Reviewer attempt ${attempt}/${REVIEWER_VERDICT_ATTEMPTS} failed without a usable verdict (${attemptDetail}). Retrying in a fresh reviewer session.`,
          });
        }

        const submittedVerdict = verdictBox.value;
        if (!submittedVerdict) {
          throw new ReviewerFailedError(
            Math.max(currentAttempt, 1),
            attemptFailures.join(" | ") || "Reviewer returned no usable verdict",
            attemptFailures,
            buildDiagnostics(lastStopReason, { infrastructure: true }),
          );
        }

        // Merge deterministic gate pass results with reviewer evaluations so deterministic criteria stay evidenced
        const mergedResults: CriterionEvaluation[] = [...gateResult.results];
        for (const r of submittedVerdict.criteriaResults ?? []) {
          if (!mergedResults.some((m) => m.criterionId === r.criterionId)) {
            mergedResults.push(r);
          }
        }
        // Coordinator-failed criteria that neither the gates nor the reviewer evaluated stay failed.
        for (const c of coordinatorFailure?.criteriaResults ?? []) {
          if (!mergedResults.some((m) => m.criterionId === c.criterionId)) {
            mergedResults.push({
              criterionId: c.criterionId,
              passed: false,
              evidence: `Coordinator reported this criterion failed and the reviewer did not evaluate it: ${c.evidence}`,
              ...(c.remediation ? { remediation: c.remediation } : {}),
            });
          }
        }
        const notes = [
          coordinatorFailure && coordinatorFailure.criteriaResults.length === 0
            ? "(coordinator-reported failure was shown to the reviewer)"
            : null,
          authorModel && model === authorModel ? "(reviewer model equals author model: no independent route available)" : null,
        ].filter(Boolean);
        const baseSummary = submittedVerdict.summary;

        // A coordinator failure reported after the reviewer's prompt was built was never seen: it blocks approval.
        const postReviewGoal = this.goals.getGoal(goal.id);
        const lateFailure = postReviewGoal ? this.detectCoordinatorFailure(postReviewGoal) : null;
        const unseenFailure =
          submittedVerdict.verdict === "approved" &&
          lateFailure &&
          (!coordinatorFailure || (lateFailure.claimedAt ?? 0) > (coordinatorFailure.claimedAt ?? 0))
            ? lateFailure
            : null;
        const blockingIssues = submittedVerdict.blockingIssues ?? [];
        const reviewerDiagnostics = buildDiagnostics("submitted");
        outcome = this.db.transaction(() => {
          if (submittedVerdict?.verdict === "approved" && !unseenFailure) {
            assertCurrent("approved");
            assertNoOpenP0ForFailedRunApproval();
          }
          const recorded = this.goals.recordReviewVerdict(goal.id, {
            verdict: unseenFailure ? "changes_requested" : submittedVerdict.verdict,
            criteriaResults: mergedResults,
            blockingIssues: unseenFailure
              ? [
                  `Coordinator reported verification failed after the reviewer started: ${(unseenFailure.summary ?? "no summary").slice(0, 400)}`,
                  ...unseenFailure.criteriaResults.map(
                    (c) => `${c.criterionId}: ${c.evidence}${c.remediation ? ` | Fix: ${c.remediation}` : ""}`,
                  ),
                  ...blockingIssues,
                ]
              : blockingIssues,
            summary: unseenFailure
              ? `Reviewer approved, but the coordinator reported verification failed during review; not approving. ${baseSummary}`
              : notes.length ? `${baseSummary} ${notes.join(" ")}` : baseSummary,
            diffHash: gateResult.diffHash,
            spentUsd: this.sumRunCostUsd(goal.linkedRunId),
            source: unseenFailure ? "coordinator_failed" : "review",
            expectedVersion: goal.version,
            diagnostics: reviewerDiagnostics,
          });
          const summary = `${recorded.review.verdict}: ${recorded.review.summary}`.slice(0, 2000);
          const dossier = writeTaskDossier(
            this.db,
            reviewRunRef,
            reviewerTask.id,
            "review.json",
            JSON.stringify(recorded.review, null, 2),
            `Independent review of ${goal.id} v${goal.version}`,
            this.storage,
          );
          this.db.updateTask(reviewerTask.id, {
            status: "completed", summary,
            resultJson: JSON.stringify({
              summary, sources: [{ path: dossier.path, symbol: "criteriaResults" }], artifact_paths: [dossier.path],
            }),
          });
          return recorded;
        });
      } catch (err) {
        if (err instanceof StaleReviewError) {
          const staleDiag = buildDiagnostics("stale");
          const staleVerdict = err.verdict ?? verdictBox.value?.verdict ?? null;
          let staleDossierPath: string | null = null;
          try {
            const dossier = writeTaskDossier(
              this.db,
              reviewRunRef,
              reviewerTask.id,
              "review-stale.json",
              JSON.stringify(
                {
                  goalId: goal.id,
                  reviewedVersion: err.reviewedVersion ?? goal.version,
                  currentVersion: err.currentVersion,
                  currentStatus: err.currentStatus,
                  reason: err.message,
                  verdict: verdictBox.value ?? staleVerdict,
                  diagnostics: staleDiag,
                },
                null,
                2,
              ),
              `Stale review of ${goal.id} v${goal.version}`,
              this.storage,
            );
            staleDossierPath = dossier.path;
          } catch {
            // Best-effort stale dossier write
          }
          const staleSummary = `Stale: goal ${goal.id} was ${err.currentStatus ?? "changed"} v${err.currentVersion ?? goal.version} before verdict; ignored`;
          if (this.db.getTask(reviewerTask.id)?.status === "running") {
            this.db.updateTask(reviewerTask.id, {
              status: "completed",
              summary: staleSummary,
              resultJson: JSON.stringify({
                stale: true,
                summary: staleSummary,
                diagnostics: staleDiag,
                ...(staleDossierPath ? { artifact_paths: [staleDossierPath] } : {}),
              }),
            });
          }
          this.db.emitEvent(reviewRun.id, reviewerTask.id, "goal.review_stale", {
            goalId: goal.id,
            reviewedVersion: err.reviewedVersion ?? goal.version,
            currentVersion: err.currentVersion,
            currentStatus: err.currentStatus,
            reviewerTaskId: reviewerTask.id,
            verdict: staleVerdict,
            diagnostics: staleDiag,
          });
          err.staleEventRecorded = true;
          err.diagnostics = staleDiag;
          throw err;
        }
        if (err instanceof ReviewerFailedError) {
          const diag = err.diagnostics ?? buildDiagnostics(lastStopReason, { infrastructure: true });
          this.goals.recordReviewerFailure(goal.id, diag);
          this.db.emitEvent(reviewRun.id, reviewerTask.id, "goal.reviewer_failed", {
            goalId: goal.id,
            version: goal.version,
            diagnostics: diag,
            message: err.message,
          });
          failReviewer(err.message, {
            reviewerFailed: true,
            attempts: err.attempts,
            attemptFailures: err.attemptFailures,
            diagnostics: diag,
            summary: err.message,
          });
          throw err;
        }
        const detail = err instanceof Error ? err.message : String(err);
        failReviewer(detail, {
          reviewerFailed: true,
          attempts: Math.max(currentAttempt, 1),
          attemptFailures,
          summary: `${failedSummary} (${detail}; turns=${turnsUsed})`,
        });
        cancelSignal.throwIfAborted();
        if (err instanceof PendingAmendmentError) throw err;
        throw new Error(`${failedSummary} (${detail}; turns=${turnsUsed})`);
      } finally {
        activeAttempt = 0;
        clearTimeout(reviewerTimeout);
        this.activeReviewerTools.delete(reviewerTask.id);
        unsubscribe();
      }

      return outcome;
    } finally {
      await checkout.cleanup();
    }
  }

  /**
   * Done-Reviewer route: the fresh enabled catalog's verify recommendation (independent of the author model,
   * ACP preferred), falling back to the same model on any enabled profile, then any enabled route.
   */
  private async resolveReviewerRoute(
    verifyCwd: string,
    authorModel: string | undefined,
  ): Promise<{ profile: Awaited<ReturnType<typeof resolveLaunchRoute>>["profile"]; model: string; wireModel: string; effort: string | undefined }> {
    let models: CompiledModelEntry[] = [];
    try {
      let cat = await this.catalog.getCatalog({ cwd: verifyCwd, excludeExhausted: true });
      if (cat.models.length === 0) cat = await this.catalog.getCatalog({ cwd: verifyCwd, excludeExhausted: false });
      models = cat.models;
    } catch {
      models = this.catalog.loadCached()?.models ?? [];
    }
    const enabledProfiles = this.config.profiles.filter((p) => p.enabled !== false);
    const rec = recommendModelsByTaskKind(models, { avoidModelId: authorModel, enabledProfiles, preferAcp: true }).verify;
    const rungs: Array<{ profileId?: string; model?: string }> = [];
    if (rec?.profile && enabledProfiles.some((p) => p.id === rec.profile)) rungs.push({ profileId: rec.profile, model: rec.model });
    if (rec?.model) rungs.push({ model: rec.model });
    rungs.push({});
    let lastError: unknown;
    for (const rung of rungs) {
      try {
        const route = await resolveLaunchRoute(this.config, {
          tier: 3,
          cwd: verifyCwd,
          profileId: rung.profileId,
          model: rung.model,
          catalog: this.catalog,
          quota: this.quota,
          automatic: true,
        });
        const matchesRec = rec != null && route.profile.id === rec.profile && route.model === rec.model;
        const effort = matchesRec && rec.effort && rec.effort !== "default" ? rec.effort : undefined;
        return { ...route, effort };
      } catch (err) {
        lastError = err;
      }
    }
    throw lastError;
  }

  private async handlePostReviewTransition(
    outcome: {
      goal: GoalRecord;
      review: GoalReviewVerdict;
      circuitBreakerTripped?: string;
    },
    opts?: { autoTriggered?: boolean; signal?: AbortSignal; reviewEpoch?: number },
  ): Promise<void> {
    const { review, circuitBreakerTripped } = outcome;
    const reviewedVersion = review.goalVersion;
    let goal = outcome.goal;
    const reviewEpoch = opts?.reviewEpoch ?? this.getReviewInvalidationEpoch(goal.id);
    const isInvalidated = (g: GoalRecord) =>
      Boolean(opts?.signal?.aborted) ||
      this.getReviewInvalidationEpoch(goal.id) !== reviewEpoch ||
      (g.status === "achieved" && review.verdict !== "approved") ||
      isReviewInvalidated(g, review);
    const isStillCurrentExecuting = () => {
      const latest = this.goals.getGoal(goal.id);
      return latest !== null && !isInvalidated(latest) && latest.status === "executing";
    };
    let queuedForSlot = false;
    if (goal.status === "executing" && isStillCurrentExecuting()) {
      // Wake / steer Tier 1 Orchestrator — or relaunch in-place through goal admission if Tier 1 already settled!
      const orch = goal.linkedRunId ? this.db.listTasks(goal.linkedRunId).find((t) => t.tier === 1) : undefined;
      let delivered = false;
      if (orch) {
        const msg = formatChangesRequestedSteer(goal, review);
        delivered = await this.orchestrator.steerTask(orch.id, msg).catch(() => false);
        if (!delivered && isStillCurrentExecuting()) {
          const commitRes = await this.commitGoalDetailed(goal.id, {
            resumeTaskId: orch.id,
            allowCompleted: true,
            continueCompleted: true,
            note: msg,
            validateBeforeActivate: isStillCurrentExecuting,
          }).catch(() => null);
          if (commitRes?.outcome === "queued") {
            queuedForSlot = true;
            if (isStillCurrentExecuting()) {
              goal = this.goals.setStatus(
                goal.id,
                "awaiting_human",
                `Changes requested; queued for a goal slot (#${commitRes.queuePosition ?? "?"}); the run resumes when admitted.`,
              );
              outcome.goal = goal;
              this.syncQueuedGoalProgress();
            }
          } else {
            const taskRes = commitRes?.taskResult;
            delivered = Boolean(
              (taskRes &&
                taskRes.task.id === orch.id &&
                (taskRes.outcome === "resumed" || taskRes.noteDelivered === true)) ||
                (!taskRes &&
                  commitRes?.outcome === "resumed" &&
                  (commitRes.resumedTaskIds ?? []).includes(orch.id)),
            );
            if (delivered && commitRes) {
              goal = commitRes.goal;
              outcome.goal = goal;
            }
          }
        }
      }
      if (!delivered && !queuedForSlot && isStillCurrentExecuting()) {
        const reason = !goal.linkedRunId
          ? "no linked run to apply requested changes"
          : orch
            ? "requested changes could not be delivered to its run"
            : "linked run has no orchestrator to apply requested changes";
        goal = this.handOffStrandedGoal(goal, reason);
        outcome.goal = goal;
      }
    }

    // An amendment, pause, cancel, or later review while the verdict was being delivered invalidates it. The verdict
    // stays in goal_reviews; nothing announces it, and the run, escalations, and Director are left untouched.
    const current = this.goals.getGoal(goal.id);
    if (current && isInvalidated(current)) {
      outcome.goal = current;
      return;
    }
    if (current) {
      goal = current;
      outcome.goal = current;
    }
    // Decided before the escalation below so its P0 wake can be suppressed in favour of the single review wake.
    const willWakeDirector = Boolean(
      goal.chatSessionId &&
        opts?.autoTriggered &&
        this.config.events?.wakeDirectorOnGoalSettle !== false &&
        (goal.status === "achieved" || (goal.status === "awaiting_human" && !queuedForSlot)),
    );

    if (goal.linkedRunId) {
      this.db.emitEvent(goal.linkedRunId, null, "goal.reviewed", {
        goalId: goal.id,
        version: reviewedVersion,
        cycle: review.cycle,
        verdict: review.verdict,
        status: goal.status,
        circuitBreakerTripped,
        summary: review.summary,
      });

      if (goal.status === "achieved") {
        this.undeliveredAmendments.delete(goal.id);
        this.db.updateRunStatus(goal.linkedRunId, "completed");
        this.autoResolveGoalEscalations(goal.linkedRunId, `Auto-resolved: goal ${goal.id} achieved`);
        void this.drainGoalQueue(goal.repoRoot).catch(() => {});
      } else if (goal.status === "awaiting_human" && !queuedForSlot) {
        void this.drainGoalQueue(goal.repoRoot).catch(() => {});
        const orch = this.db.listTasks(goal.linkedRunId).find((t) => t.tier === 1);
        if (orch) {
          const failedIds = review.criteriaResults.filter((c) => !c.passed).map((c) => c.criterionId);
          const attempted = circuitBreakerTripped
            ? [
                ...review.blockingIssues.slice(0, 5),
                ...review.criteriaResults.filter((c) => !c.passed && c.remediation).map((c) => `${c.criterionId}: ${c.remediation}`),
              ]
            : undefined;
          const runId = goal.linkedRunId;
          if (willWakeDirector) this.suppressEscalationWakeRuns.add(runId);
          try {
            this.db.createEscalation({
              runId,
              fromTaskId: orch.id,
              toTaskId: null,
              severity: "P0",
              category: "verification_failed",
              title: circuitBreakerTripped
                ? `${circuitBreakerTripped}${failedIds.length ? ` (failed: ${failedIds.join(", ")})` : ""}`
                : `Goal ${goal.id} needs human review`,
              evidencePaths: [goal.repoRoot],
              ...(attempted ? { attempted } : {}),
              blocking: true,
            });
          } finally {
            if (willWakeDirector) this.suppressEscalationWakeRuns.delete(runId);
          }
        }
      }
    }

    if (goal.chatSessionId) {
      const reviewedEvent: ChatControlEvent = {
        kind: "goal.reviewed",
        goalId: goal.id,
        goalVersion: reviewedVersion,
        cycle: review.cycle,
        verdict: review.verdict,
        status: goal.status,
        summary: review.summary,
        ...(circuitBreakerTripped ? { circuitBreakerTripped } : {}),
      };
      if (willWakeDirector && this.wakeHandler) {
        // Let the wakeup turn record the single canonical `system_notice` turn so `goal.reviewed` is never delivered twice!
        this.wakeHandler(goal.chatSessionId, reviewedEvent);
      } else {
        this.chats.appendTurn(
          goal.chatSessionId,
          "system_notice",
          formatChatEventSummary(reviewedEvent),
          undefined,
          reviewedEvent,
        );
      }
    }
  }

  /** Resolves all open/acked escalations on a settled goal's run so stale escalations never linger. */
  autoResolveGoalEscalations(runId: string | null | undefined, resolution: string): number {
    if (!runId) return 0;
    return this.db.resolveOpenEscalationsForRun(runId, resolution, { resolvedBy: "goal_settled" }).length;
  }

  /**
   * Resolves one escalation with a recorded reason, independent of run state or a live Tier 1. With a chat
   * session, only escalations on runs that chat owns in its workspace are reachable. Repeats are no-ops.
   */
  async resolveEscalation(input: {
    escalationId: string;
    reason: string;
    chatSessionId?: string;
    repoRoot?: string;
    resolvedBy: "director" | "operator";
  }): Promise<{
    escalation: EscalationRecord;
    alreadyResolved: boolean;
    goalId: string | null;
    goalStatus: string | null;
    runStatus: string | null;
    remainingOpen: number;
    deliveredTo: string[];
  }> {
    const reason = typeof input.reason === "string" ? input.reason.trim().slice(0, 2000) : "";
    if (!reason) throw new Error("reason must be a non-empty string");
    const esc = this.db.getEscalation(input.escalationId);
    if (input.chatSessionId) {
      // Scoped callers get one error for missing and foreign IDs, so existence elsewhere is not revealed.
      const repoRoot = input.repoRoot ?? this.chats.getSession(input.chatSessionId)?.repoRoot;
      if (!esc || !repoRoot || !this.ownedDossierRuns(input.chatSessionId, repoRoot).some((r) => r.id === esc.runId)) {
        throw new Error("Unknown escalation in this workspace");
      }
    }
    if (!esc) throw new Error(`Unknown escalation ${input.escalationId}`);
    const row = this.db.db
      .prepare("SELECT id FROM goals WHERE linked_run_id = ? ORDER BY updated_at DESC LIMIT 1")
      .get(esc.runId) as { id: string } | undefined;
    const goal = row ? this.goals.getGoal(row.id) : null;
    const goalId = goal?.id ?? null;
    const runStatus = this.db.getRun(esc.runId)?.status ?? null;
    const remaining = () => this.db.listEscalations(esc.runId).filter((e) => e.status === "open" || e.status === "acked").length;
    if (esc.status === "resolved") {
      return {
        escalation: esc,
        alreadyResolved: true,
        goalId,
        goalStatus: goal?.status ?? null,
        runStatus,
        remainingOpen: remaining(),
        deliveredTo: [],
      };
    }
    // Guarded transition: a concurrent or repeated resolve loses the race without a second event or notice.
    const { escalation: updated, transitioned } = this.db.tryResolveEscalation(esc.id, reason, {
      resolvedBy: input.resolvedBy,
      chatSessionId: input.chatSessionId ?? null,
      goalId,
      goalVersion: goal?.version ?? null,
      runStatus,
    });
    if (!transitioned) {
      return {
        escalation: updated,
        alreadyResolved: true,
        goalId,
        goalStatus: goal?.status ?? null,
        runStatus,
        remainingOpen: remaining(),
        deliveredTo: [],
      };
    }
    const noticeSession = goal?.chatSessionId ?? input.chatSessionId;
    if (noticeSession) {
      this.chats.appendTurn(
        noticeSession,
        "system_notice",
        `Escalation ${esc.id} [${esc.severity}/${esc.category}] on run ${esc.runId} resolved by ${input.resolvedBy}: ${reason}`,
      );
    }
    let deliveredTo: string[] = [];
    try {
      deliveredTo = await this.orchestrator.deliverEscalationResolution(updated, {
        resolvedBy: input.resolvedBy,
        resolution: reason,
      });
    } catch {
      // Best-effort delivery; a delivery error must never fail a completed resolve.
    }
    return {
      escalation: updated,
      alreadyResolved: false,
      goalId,
      goalStatus: goal?.status ?? null,
      runStatus,
      remainingOpen: remaining(),
      deliveredTo,
    };
  }

  /**
   * Cancels all active Director turns, in-flight Done-Reviews, and pending chat timers that would resume a
   * goal (used by `/stop`), so nothing scheduled earlier undoes the explicit stop.
   */
  async cancelAllActive(
    reason = "Stopped by user",
    opts?: { repoRoot?: string },
  ): Promise<{ cancelledChats: number; cancelledReviews: number; cancelledTimers: number }> {
    // With repoRoot, only that repo's chats, reviews and goal-resume timers are cancelled (canonical path match).
    const root = opts?.repoRoot ? canonicalProjectPath(opts.repoRoot) : null;
    const inRepo = (repoRoot: string | null | undefined) => root === null || (repoRoot ? canonicalProjectPath(repoRoot) === root : false);
    let cancelledTimers = 0;
    for (const t of this.db.timers.list({ ownerKind: "chat", status: "pending" })) {
      if (t.resumeGoal !== true) continue;
      if (root !== null) {
        const owner = t.goalId ? this.goals.getGoal(t.goalId)?.repoRoot : this.chats.getSession(t.ownerId)?.repoRoot;
        if (!inRepo(owner)) continue;
      }
      if (this.db.timers.cancel(t.id, reason)) cancelledTimers++;
    }
    let cancelledChats = 0;
    for (const chatId of [...this.activeChats.keys()]) {
      if (!inRepo(this.chatRepoRoot(chatId))) continue;
      if (await this.cancelChat(chatId)) cancelledChats++;
    }
    let cancelledReviews = 0;
    for (const [goalId, abort] of [...this.activeReviews.entries()]) {
      if (!inRepo(this.goals.getGoal(goalId)?.repoRoot)) continue;
      abort.abort(new Error(reason));
      this.activeReviews.delete(goalId);
      this.activeReviewInfo.delete(goalId);
      this.notifyReviewSettled(goalId);
      cancelledReviews++;
    }
    return { cancelledChats, cancelledReviews, cancelledTimers };
  }

  /** The workspace a chat session currently works in (null when unknown). */
  chatRepoRoot(chatSessionId: string): string | null {
    return this.chats.getSession(chatSessionId)?.repoRoot ?? null;
  }

  /** Cancels an in-flight Tier 0 Director turn immediately (e.g. when user presses Esc). */
  async cancelChat(chatSessionId: string): Promise<boolean> {
    const active = this.activeChats.get(chatSessionId);
    if (!active) return false;
    active.abort.abort();
    await active.settled;
    return true;
  }

  async steerChat(
    chatSessionId: string,
    message: string,
    opts?: { role?: "user" | "system_notice"; event?: ChatControlEvent },
  ): Promise<boolean> {
    const active = this.activeChats.get(chatSessionId);
    if (!active || active.abort.signal.aborted) return false;
    const role = opts?.event ? "system_notice" : (opts?.role ?? "user");
    const modelText = opts?.event ? formatChatEventForModel(opts.event) : message;
    const storedText = opts?.event ? formatChatEventSummary(opts.event) : message;

    // If the Director is currently blocked waiting on subagents (`goal_wait` / `wait_tasks`),
    // unblock the wait immediately so the Director receives the user's message in milliseconds
    // while background subagents continue running uninterrupted!
    if (active.waitInterrupts.size > 0) {
      this.flushChatPartial(chatSessionId, active);
      this.chats.appendTurn(chatSessionId, role, storedText, undefined, opts?.event);
      for (const interrupt of [...active.waitInterrupts]) {
        interrupt(modelText, role);
      }
      return true;
    }

    if (!active.handle) return false;
    const accepted = await active.handle.steer(modelText);
    if (accepted && this.activeChats.get(chatSessionId) === active && !active.abort.signal.aborted) {
      this.flushChatPartial(chatSessionId, active);
      this.chats.appendTurn(chatSessionId, role, storedText, undefined, opts?.event);
      return true;
    }
    return false;
  }

  getChatPartial(chatSessionId: string): string {
    return this.activeChats.get(chatSessionId)?.partial ?? "";
  }

  private flushChatPartial(chatSessionId: string, active: ActiveChat | undefined): ChatTurnRecord | null {
    if (!active?.partial) return null;
    const turn = this.chats.appendTurn(chatSessionId, "assistant", active.partial);
    active.flushedText += active.partial;
    active.partial = "";
    return turn;
  }

  private sumRunCostUsd(runId: string | null): number {
    if (!runId) return 0;
    const snap = summarizeCost(
      this.db,
      { chatSessionId: null, runIds: [runId], snapshotScope: { kind: "run", id: runId, label: runId } },
      this.config.profiles,
    );
    return snap.totals.find((t) => t.currency === "USD")?.amount ?? 0;
  }

  private directorExecutor(
    session: { id: string; repoRoot: string },
    signal: AbortSignal,
    onToolEvent: RunnerCallbacks["onToolEvent"] | undefined,
    turn: DirectorTurnState,
  ) {
    if (session.id === SPACE_ID) {
      return spaceExecutor(this.peerBridge, this.chats, DIRECTOR_TOOLS, signal);
    }
    const presentations = new Map<string, { toolName: string; build: () => ToolDisplayPayload }>();
    // project_switch takes effect for every later inner tool call, including later calls in the same script.
    const currentRepoRoot = () => this.chats.getSession(session.id)?.repoRoot ?? session.repoRoot;
    const base = createCodeModeExecutor({
      ...this.config.codeExec,
      mode: effectiveCodeMode(this.config.codeMode),
      allowedTools: () => {
        const extraRoots = resolvedExtraWriteRoots(this.config);
        const extraSet = new Set(extraRoots);
        const owner = this.ownerRef(currentRepoRoot(), session.id);
        let noteRoots: string[] | undefined;
        try {
          noteRoots = this.storage.directorNoteRoots(owner).allowedWriteRoots.filter((r) => !extraSet.has(r));
        } catch {
          noteRoots = undefined;
        }
        return DIRECTOR_TOOLS.map((tool) =>
          tool.name === "write_note"
            ? writeNoteToolWithRoots(tool, { noteRoots, extraRoots }, this.storage.layout)
            : tool,
        );
      },
      directTools: DIRECTOR_DIRECT_TOOLS,
      execute: async (name, args, execSignal) => {
        const effectiveSignal = execSignal ?? signal;
        if (name === "present_result") {
          effectiveSignal.throwIfAborted();
          const id = String(args.presentation_id);
          const selected = presentations.get(id);
          if (!selected) throw new Error("Unknown or already presented result in this turn");
          this.emitToolDisplay(session.id, selected.toolName, selected.build());
          presentations.delete(id);
          return { presented: true };
        }
        const inScript = execSignal !== undefined;
        const repoRoot = currentRepoRoot();
        if (turn.subject.workspaceRoot !== repoRoot) {
          turn.subject = { ...turn.subject, workspaceRoot: repoRoot };
        }
        const paths =
          name === "read_file" && typeof args.path === "string" && args.path.trim()
            ? [args.path.trim()]
            : [];
        let result: unknown;
        try {
          result = await this.executeDirectorTool(session.id, repoRoot, name, args, effectiveSignal, (build) => {
            const id = randomUUID();
            presentations.set(id, { toolName: name, build });
            return id;
          });
        } catch (err) {
          this.orchestrator.advisories.observeHarness(turn.subject, {
            origin: "result",
            surface: "harness",
            tool: name,
            status: "failed",
            args,
            paths,
            inScript,
          });
          throw err;
        }
        const postRepoRoot = currentRepoRoot();
        if (turn.subject.workspaceRoot !== postRepoRoot) {
          turn.subject = { ...turn.subject, workspaceRoot: postRepoRoot };
        }
        const notices = this.orchestrator.advisories.observeHarness(turn.subject, {
          origin: "result",
          surface: "harness",
          tool: name,
          status: "completed",
          args,
          paths,
          result,
          inScript,
        });
        if (notices.length > 0) {
          this.orchestrator.advisories.requeue(turn.subject.id, notices);
        }
        return result;
      },
      artifactsDir: () => this.storage.artifactsDir(this.ownerRef(currentRepoRoot(), session.id)),
      pythonCacheDir: join(this.config.stateDir, "code-mode", "python"),
      saveOutput: async (name, json) => {
        signal.throwIfAborted();
        const run = await this.orchestrator.ensureDirectorTaskRun(session.id, currentRepoRoot());
        signal.throwIfAborted();
        const [coordinator] = this.db.listTasks(run.id, { parentId: null });
        return writeCodeOutput(this.db, this.runRef(run), coordinator!.id, name, json, this.storage);
      },
      signal,
      onToolEvent: onToolEvent && codeExecEventSink(onToolEvent),
    });
    return {
      tools: base.tools,
      execute: async (name: string, args: Record<string, unknown>): Promise<unknown> => {
        const result = await base.execute(name, args);
        const notices = this.orchestrator.advisories.take(turn.subject.id);
        if (notices.length > 0) {
          const { result: annotated, attached } = attachNotices(result, notices);
          if (attached) {
            this.orchestrator.advisories.delivered(turn.subject.id, notices, "tool_result");
            return annotated;
          }
          this.orchestrator.advisories.requeue(turn.subject.id, notices);
        }
        return result;
      },
    };
  }

  /** Reuse the active turn's executor so MCP and in-process calls share cancellation and tool events. */
  async executeDirectorMcpTool(chatSessionId: string, name: string, args: Record<string, unknown>): Promise<unknown> {
    let executor = this.activeChats.get(chatSessionId)?.executor;
    let throwawayTurn: DirectorTurnState | null = null;
    if (!executor) {
      const session = this.chats.getSession(chatSessionId);
      if (!session) throw new Error(`Unknown chat session ${chatSessionId}`);
      // Idle chats support discovery and legacy direct calls, but cannot launch a script outside a turn.
      throwawayTurn = {
        subject: buildDirectorSubject({ sessionId: session.id, repoRoot: session.repoRoot, userMessage: "" }),
      };
      executor = this.directorExecutor(session, AbortSignal.abort(), undefined, throwawayTurn);
    }
    try {
      return name === "__list_tools" ? executor.tools() : await executor.execute(name, args);
    } finally {
      if (throwawayTurn && !this.activeChats.has(chatSessionId)) {
        this.orchestrator.advisories.settle(throwawayTurn.subject.id);
      }
    }
  }

  private isStaleTaskSettlement(event: Extract<ChatControlEvent, { kind: "task.settled" }>): boolean {
    if (this.seenTaskSettlements.has(`${event.taskId}:${event.generation}`)) return true;
    const row = this.db.getTask(event.taskId);
    if (!row || row.generation !== event.generation || row.status !== event.status) return true;
    return false;
  }

  private dropStaleTaskSettlements(event: ChatControlEvent): ChatControlEvent | null {
    if (event.kind === "task.settled") {
      return this.isStaleTaskSettlement(event) ? null : event;
    }
    if (event.kind === "goal.events_batch") {
      const live = event.events.filter((e) => e.kind !== "task.settled" || !this.isStaleTaskSettlement(e));
      if (live.length === 0) return null;
      return live.length === 1 ? live[0]! : { kind: "goal.events_batch", events: live };
    }
    return event;
  }

  private recordSeenTaskSettlements(result: unknown): void {
    const children = (result as { children?: Array<{ id?: string; status?: string }> } | null)?.children;
    if (!Array.isArray(children)) return;
    for (const child of children) {
      if (
        typeof child?.id === "string" &&
        (child.status === "completed" ||
          child.status === "failed" ||
          child.status === "blocked" ||
          child.status === "returned_for_rescope")
      ) {
        const row = this.db.getTask(child.id);
        if (row && row.status === child.status) {
          this.seenTaskSettlements.add(`${row.id}:${row.generation}`);
        }
      }
    }
  }

  /** Executes a single interactive Tier 0 conversational turn and persists both user & assistant messages. */
  async sendChatMessage(
    chatSessionId: string,
    userMessage: string,
    onDelta?: (delta: string) => void,
    onToolEvent?: RunnerCallbacks["onToolEvent"],
    opts?: {
      turnRole?: "user" | "system_notice";
      event?: ChatControlEvent;
      /** Re-checks a wake event after the async model and route resolution; null means it went stale and nothing is delivered. */
      revalidateEvent?: (event: ChatControlEvent) => ChatControlEvent | null;
    },
  ): Promise<{ userTurn: ChatTurnRecord; assistantTurn: ChatTurnRecord | null }> {
    let session = this.chats.getSession(chatSessionId);
    if (!session) throw new Error(`Unknown chat session ${chatSessionId}`);

    if (this.activeChats.has(chatSessionId)) throw new Error(`Chat ${chatSessionId} already has an active turn`);
    // Reserve cancellable ActiveChat BEFORE awaiting cold catalog migration so Esc during migration cancels cleanly
    const abort = new AbortController();
    const { promise: settled, resolve: markSettled } = Promise.withResolvers<void>();
    const turn: DirectorTurnState = {
      subject: buildDirectorSubject({ sessionId: session.id, repoRoot: session.repoRoot, userMessage }),
    };
    const preExecutor = this.directorExecutor(session, abort.signal, onToolEvent, turn);
    const active: ActiveChat = {
      abort,
      executor: preExecutor,
      onToolEvent,
      settled,
      partial: "",
      flushedText: "",
      waitInterrupts: new Set(),
    };
    this.activeChats.set(chatSessionId, active);

    let userTurn!: ChatTurnRecord;
    const finishCancelled = () => ({
      userTurn,
      assistantTurn: this.flushChatPartial(chatSessionId, active),
    });
    try {
      session = await this.resolveOrMigrateSessionModel(session, { strict: true });
      let typedEvent = opts?.event ?? null;
      let resolvedRoute: Awaited<ReturnType<typeof resolveLaunchRoute>> | null = null;
      if (typedEvent) {
        // Resolve the route before the final freshness check so no await separates it from persisting and delivering the notice.
        resolvedRoute = await resolveLaunchRoute(this.config, {
          tier: 0, cwd: session.repoRoot, profileId: session.profileId, model: session.model, catalog: this.catalog, quota: this.quota,
        });
        if (opts?.revalidateEvent) {
          typedEvent = opts.revalidateEvent(typedEvent);
          if (!typedEvent) throw new StaleWakeEventError();
        }
        typedEvent = this.dropStaleTaskSettlements(typedEvent);
        if (!typedEvent) throw new StaleWakeEventError();
      } else {
        // A fresh user message naturally supersedes any pending timer subscribed to `user_message` / `any`.
        for (const t of this.db.timers.list({ ownerKind: "chat", ownerId: chatSessionId, status: "pending" })) {
          if (t.wakeOnEvent === "user_message" || t.wakeOnEvent === "any") {
            this.db.timers.cancel(t.id, "superseded_by_user_message");
          }
        }
      }
      const turnRole = typedEvent ? "system_notice" : (opts?.turnRole ?? "user");
      const storedContent = typedEvent ? formatChatEventSummary(typedEvent) : userMessage;
      userTurn = this.chats.appendTurn(chatSessionId, turnRole, storedContent, undefined, typedEvent);
      if (abort.signal.aborted) {
        return { userTurn, assistantTurn: null };
      }
      const priorHistory = this.chats.getPromptHistory(chatSessionId, {
        conversationLimit: 24,
        systemLimit: 16,
        excludeSeq: userTurn.seq,
      });
      const allSessionGoals = this.goals.listGoals({ repoRoot: session.repoRoot, chatSessionId });
      const nonArchivedGoals = allSessionGoals.filter((g) => g.status !== "achieved" && g.status !== "cancelled");
      const archivedGoals = allSessionGoals.filter((g) => g.status === "achieved" || g.status === "cancelled");
      const bannerGoals = [...nonArchivedGoals, ...archivedGoals.slice(0, 6)];
      const omittedArchived = Math.max(0, archivedGoals.length - 6);

      const contextTranscript = priorHistory
        .map((t) => {
          const speaker = t.event
            ? `Event (${t.event.kind})`
            : t.role === "user"
              ? "User"
              : t.role === "assistant"
                ? "Director"
                : t.role === "tool_output"
                  ? "Tool output"
                  : "System";
          // tool_output turns contribute only their short summary; the display JSON stays out of the model context.
          return `${speaker}: ${t.content}`;
        })
        .join("\n\n");

      const goalBanner =
        bannerGoals.length > 0
          ? `\n\nActive/Recent Goals:\n${bannerGoals
              .map((stored) => {
                const g = reconcileGoalWithLiveRun(stored);
                const queued = g.status === "draft" && g.liveProgress?.phase === "queued" ? g.liveProgress.summary : undefined;
                // Live verifying state outranks the review count from earlier cycles.
                const ver = queued ?? deriveGoalVerificationLabel(g);
                return `- ${g.id} v${g.version} [${g.status}] "${g.title}" (${ver})`;
              })
              .join("\n")}${
              omittedArchived > 0
                ? `\n- ... and ${omittedArchived} older completed/cancelled goal${omittedArchived === 1 ? "" : "s"} (use goal_list for all)`
                : ""
            }`
          : "";

      const currentTurnBlock = typedEvent
        ? `Control-plane event (${typedEvent.kind}):\n${formatChatEventForModel(typedEvent)}`
        : `User: ${userMessage}`;
      const openItemsBanner = formatDirectorOpenItemsBanner(collectDirectorOpenItems(this.db, chatSessionId, allSessionGoals));
      const prompt = `${contextTranscript ? `Prior conversation:\n${contextTranscript}\n\n` : ""}Workspace: ${session.repoRoot}${goalBanner}${openItemsBanner ? `\n\n${openItemsBanner}` : ""}\n\n${currentTurnBlock}`;

      const mode = effectiveCodeMode(this.config.codeMode);
      const executor = this.directorExecutor(session, abort.signal, onToolEvent, turn);
      active.executor = executor;
      const bridgeExt = import.meta.url.endsWith(".js") ? "mcp-bridge.js" : "mcp-bridge.ts";
      const mcpBridgeEntrypoint = join(dirname(fileURLToPath(import.meta.url)), "..", "runners", bridgeExt);

      const { profile, model, wireModel } =
        resolvedRoute ??
        (await resolveLaunchRoute(this.config, {
          tier: 0, cwd: session.repoRoot, profileId: session.profileId, model: session.model, catalog: this.catalog, quota: this.quota,
        }));
      if (abort.signal.aborted) return finishCancelled();
      this.chats.updateSession(chatSessionId, { profileId: profile.id, model });
      const runner = this.customRunnerFactory
        ? this.customRunnerFactory(profile)
        : profile.kind === "acp" ? new AcpRunner(profile) : new PiRunner(profile);
      const cost = recordCostInvocation(this.db, {
        chatSessionId,
        activity: "director",
        profile,
        model,
        wireModel,
      });
      let res;
      try {
        res = await runner.run({
          runId: chatSessionId,
          taskId: chatSessionId,
          tier: 1,
          kind: "orchestrator",
          cwd: session.repoRoot,
          toolPolicy: "control_plane_only",
          systemPrompt: session.id === SPACE_ID ? SPACE_PROMPT : buildDirectorSystemPrompt(
            mode,
            this.config.codeExec,
            resolvedExtraWriteRoots(this.config),
            this.storage.layout,
          ),
          initialPrompt: prompt,
          model: wireModel,
          effort: session.effort,
          maxTurns: 0,
          quotaRetryTimeoutMs: this.config.quotaRetry.nativeRetryTimeoutMs,
          tools: executor.tools(),
          executeTool: executor.execute,
          daemonSocketPath: this.config.socketPath,
          mcpBridgeEntrypoint,
          signal: abort.signal,
          onHandle: (handle) => { if (!(runner instanceof PiRunner)) active.handle = handle; },
          callbacks: {
            onSessionId: (sid) => cost.onSessionId(sid),
            onTextDelta: (delta) => {
              if (abort.signal.aborted) return;
              active.partial += delta;
              onDelta?.(delta);
            },
            onToolEvent,
            onUsage: (usage) => cost.onUsage(usage),
            onPassiveQuota: (sig) => this.quota.ingestPassiveSignal(sig),
          },
        });
      } finally {
        cost.finish();
      }

      // ACP returns the whole turn. Pi can return only its last provider response.
      const finalSegment = res.text.startsWith(active.flushedText) ? res.text.slice(active.flushedText.length) : res.text;
      if (abort.signal.aborted || res.stopReason === "cancelled") {
        // On abort Pi can return the previous completed provider response while the
        // current response exists only in deltas. Only recover new text consistent with those deltas.
        const alreadyFlushed = active.flushedText.endsWith(res.text);
        if (res.stopReason !== "error" && !alreadyFlushed && finalSegment.startsWith(active.partial)) {
          active.partial = finalSegment;
        }
        return finishCancelled();
      }
      if (res.stopReason === "error") throw new Error(res.text.trim() || "Director runner failed");
      let content = (res.text ? finalSegment : active.partial).trim();
      if (res.stopReason === "quota_paused") {
        const pauseLine = "Paused for quota. Retry later or switch models with /model.";
        content = content ? `${content}\n\n${pauseLine}` : pauseLine;
      } else if (!content && res.toolFailures?.length) {
        content = `Stopped after tool failure without a final response:\n${res.toolFailures.map((f) => `- ${f}`).join("\n")}`;
      } else if (!content && !active.flushedText) {
        content = "(done)";
      }

      // Whatever still waits on the user after this turn's tool calls is restated under the reply by the harness,
      // so a question is asked again on every reply to the user until it is answered.
      const stillOpen = collectDirectorOpenItems(
        this.db,
        chatSessionId,
        this.goals.listGoals({ repoRoot: this.chats.getSession(chatSessionId)?.repoRoot ?? session.repoRoot, chatSessionId }),
      );
      if (res.stopReason !== "quota_paused" && shouldAppendWaitingFooter(stillOpen, { isUserTurn: turnRole === "user" })) {
        const footer = formatWaitingOnUserFooter(stillOpen);
        content = content && content !== "(done)" ? `${content}\n\n${footer}` : footer;
        this.db.threads.markPrompted(stillOpen.questions.map((q) => q.id));
        onDelta?.(`\n\n${footer}`);
      }

      active.partial = content;
      const assistantTurn = this.flushChatPartial(chatSessionId, active);
      return { userTurn, assistantTurn };
    } catch (error) {
      if (error instanceof StaleWakeEventError) throw error;
      if (abort.signal.aborted) return finishCancelled();
      this.flushChatPartial(chatSessionId, active);
      throw error;
    } finally {
      this.orchestrator.advisories.settle(turn.subject.id);
      abort.abort();
      if (this.activeChats.get(chatSessionId) === active) {
        this.activeChats.delete(chatSessionId);
      }
      markSettled();
    }
  }

  /** Persists a tool_output turn and forwards the display to the chat's active UI sink, if any. */
  private emitToolDisplay(chatSessionId: string, toolName: string, display: ToolDisplayPayload): void {
    this.flushChatPartial(chatSessionId, this.activeChats.get(chatSessionId));
    this.chats.appendTurn(chatSessionId, "tool_output", summarizeToolDisplay(toolName, display), { toolName, display });
    this.activeChats.get(chatSessionId)?.onToolEvent?.({ id: `display-${randomUUID()}`, name: toolName, status: "completed", display });
  }

  private goalDisplayData(stored: GoalRecord) {
    // Read-only projection: a stale verification claim is hidden, never rewritten.
    const goal = reconcileGoalWithLiveRun(stored);
    const runId = goal.linkedRunId;
    return {
      goal,
      reviews: this.goals.listReviews(goal.id),
      tasks: runId ? this.db.listTasks(runId) : [],
      openEscalations: runId ? this.db.listEscalations(runId, "unresolved") : [],
      recentlyResolvedEscalations: runId
        ? this.db.listRecentlyResolvedEscalations(runId, GOAL_GET_LIMITS.recentEscalationsMax)
        : [],
      resolvedEscalationsTotal: runId
        ? this.db
            .listEscalations(runId, "resolved")
            .filter((e) => e.resolution != null && e.resolution.trim() !== "").length
        : 0,
      activity: runId ? buildRunActivitySummary(this.db, runId) : null,
    };
  }

  /**
   * Whether this chat may cancel or steer tasks of `run`: same repository and not provably another chat's (its
   * delegation bucket, or a goal owned by a different chat). Ownerless goals and runs with no goal (CLI run.create)
   * are allowed. Returns false for another repository; throws a refusal naming the owner for another chat's run.
   */
  private directorMayControlRun(chatSessionId: string, repoRoot: string, run: RunRecord, taskId: string, action: "cancel" | "steer"): boolean {
    if (canonicalProjectPath(run.repoRoot) !== canonicalProjectPath(repoRoot)) return false;
    let ownerChat: string | null = null;
    const bucketOwner = directorTaskRunOwner(run.id);
    if (bucketOwner !== null) {
      if (bucketOwner === chatSessionId) return true;
      const goal = this.goals.getGoal(bucketOwner);
      ownerChat = goal ? goal.chatSessionId : bucketOwner;
    } else {
      const row = this.db.db
        .prepare("SELECT id FROM goals WHERE linked_run_id = ? ORDER BY updated_at DESC LIMIT 1")
        .get(run.id) as { id: string } | null;
      ownerChat = row ? (this.goals.getGoal(row.id)?.chatSessionId ?? null) : null;
    }
    if (ownerChat === null || ownerChat === chatSessionId) return true;
    const operator = action === "cancel" ? `\`pi-harness stop ${run.id}\`` : `\`pi-harness steer ${taskId} "<message>"\``;
    throw new Error(
      `Task ${taskId} belongs to run ${run.id}, owned by Director chat session ${ownerChat}; this chat may not ${action} it. ` +
        `Ask from that chat session, or the operator can use ${operator}.`,
    );
  }

  /**
   * Existing runs whose indexed dossiers this chat session may read: its synthetic task runs, its goals' linked
   * runs, and session-less goals' linked and Done-Review runs in the same repository. With `ownBucketsAnywhere`,
   * also this chat's own buckets in other workspaces (after the current workspace's runs). Creates nothing.
   */
  private ownedDossierRuns(chatSessionId: string, repoRoot: string, ownBucketsAnywhere = false): RunRecord[] {
    const ownBuckets = this.orchestrator.listDirectorTaskRuns(chatSessionId);
    const ids = new Set<string>(ownBuckets.map((r) => r.id));
    for (const goal of this.goals.listGoals({ repoRoot })) {
      if (goal.chatSessionId === chatSessionId) {
        if (goal.linkedRunId) ids.add(goal.linkedRunId);
      } else if (goal.chatSessionId === null) {
        if (goal.linkedRunId) ids.add(goal.linkedRunId);
        for (const run of this.orchestrator.listDirectorTaskRuns(goal.id)) ids.add(run.id);
      }
    }
    const runs: RunRecord[] = [];
    let realRepo: string | null = null;
    try {
      realRepo = realpathSync(repoRoot);
    } catch {
      // The current workspace no longer resolves; only this chat's own buckets can still be reached.
    }
    for (const id of realRepo === null ? [] : ids) {
      const run = this.db.getRun(id);
      if (!run) continue;
      try {
        if (realpathSync(run.repoRoot) === realRepo) runs.push(run);
      } catch {
        // Run root no longer resolves; skip it.
      }
    }
    if (ownBucketsAnywhere) for (const run of ownBuckets) if (!runs.some((r) => r.id === run.id)) runs.push(run);
    return runs;
  }

  private readDirectorArtifact(chatSessionId: string, repoRoot: string, args: Record<string, unknown>, signal?: AbortSignal) {
    if (typeof args.path === "string" && args.path.trim()) {
      const path = args.path;
      const run = this.ownedDossierRuns(chatSessionId, repoRoot, true).find(
        (r) => findRunDossier(this.db, this.runRef(r), path, this.storage) !== null,
      );
      if (run) return readRunDossier(this.db, this.runRef(run), args, this.storage);
    } else if (typeof args.task_id === "string" && args.task_id.trim()) {
      const task = this.db.getTask(args.task_id.trim());
      const run = task ? this.ownedDossierRuns(chatSessionId, repoRoot, true).find((r) => r.id === task.runId) : undefined;
      if (run) return readRunDossier(this.db, this.runRef(run), args, this.storage);
    } else {
      const ownedRuns = this.ownedDossierRuns(chatSessionId, repoRoot);
      if (ownedRuns.length > 0) {
        const byId = new Map<string, ArtifactRecord>();
        for (const run of ownedRuns) {
          const runRef = this.runRef(run);
          for (const artifact of this.db.listArtifacts(run.id, undefined, 50, "dossier")) {
            byId.set(
              artifact.id,
              this.storage.layout === "data-dir"
                ? { ...artifact, path: this.storage.resolveLegacyPath(run.repoRoot, artifact.path, runRef) ?? artifact.path }
                : artifact,
            );
          }
        }
        const artifacts = [...byId.values()].sort((a, b) => b.createdAt - a.createdAt).slice(0, 50);
        return { artifacts };
      }
    }
    return this.orchestrator.executeDirectorTaskTool(chatSessionId, repoRoot, "artifact_read", args, signal);
  }

  private async executeDirectorTool(
    chatSessionId: string,
    repoRoot: string,
    name: string,
    args: Record<string, unknown>,
    signal: AbortSignal,
    offerPresentation: (build: () => ToolDisplayPayload) => string,
  ): Promise<unknown> {
    const presentGoal = (goal: GoalRecord) => offerPresentation(() => buildGoalDetailDisplay(this.goalDisplayData(goal)));
    if (args.goal_id !== undefined) {
      const goal = this.goals.getGoal(String(args.goal_id));
      if (!goal) throw new Error("Unknown goal in this workspace");
      if (canonicalProjectPath(goal.repoRoot) !== canonicalProjectPath(repoRoot)) {
        throw new Error(
          `Unknown goal in this workspace: ${goal.id} belongs to ${goal.repoRoot}. Call project_switch to that project to manage it ` +
            "(register the path first if it is no longer listed by project_list).",
        );
      }
    }
    if (name === "goal_commit" || (name === "goal_create" && args.commit_immediately)) {
      if (typeof args.model !== "string" || !args.model.trim()) throw new Error("Select a model from list_models to commit this goal");
      if (args.profile_id !== undefined && typeof args.profile_id !== "string") throw new Error("profile_id must be a string");
    }
    switch (name) {
      case "wait_children":
      case "wait_tasks": {
        const active = this.activeChats.get(chatSessionId);
        if (!active) {
          const res = this.mapWaitTasksPaths(
            await this.orchestrator.executeDirectorTaskTool(chatSessionId, repoRoot, "wait_tasks", args, signal),
          );
          this.recordSeenTaskSettlements(res);
          return res;
        }
        const waitAbort = new AbortController();
        const combinedSignal = signal ? AbortSignal.any([signal, waitAbort.signal]) : waitAbort.signal;
        let userInterruption: { message: string; role: "user" | "system_notice" } | null = null;
        const onInterrupt = (message: string, role: "user" | "system_notice") => {
          userInterruption = { message, role };
          waitAbort.abort(new Error("user_message"));
        };
        active.waitInterrupts.add(onInterrupt);
        try {
          const res = this.mapWaitTasksPaths(
            await this.orchestrator.executeDirectorTaskTool(chatSessionId, repoRoot, "wait_tasks", args, combinedSignal),
          );
          this.recordSeenTaskSettlements(res);
          return res;
        } catch (err) {
          if (userInterruption) {
            const inter = userInterruption as { message: string; role: "user" | "system_notice" };
            return {
              wakeReason: inter.role === "user" ? "user_message" : "system_event",
              userMessage: inter.message,
              backgroundStillRunning: true,
              hint: "A new message arrived while waiting on background subagent(s). Those subagents are STILL running uninterrupted. Handle the user's message directly (or ask for details / adjust work) and end your turn cleanly.",
            };
          }
          throw err;
        } finally {
          active.waitInterrupts.delete(onInterrupt);
        }
      }
      case "spawn_task": {
        const result = await this.orchestrator.executeDirectorTaskTool(chatSessionId, repoRoot, name, args, signal);
        const spawnedId = isPlainObject(result) && typeof result.spawned === "string" ? result.spawned : null;
        const spawnedTask = spawnedId ? this.db.getTask(spawnedId) : null;
        const profileId = spawnedTask?.profileId;
        const auth = profileId ? this.quota.authStatus(profileId) : null;
        if (auth && profileId && isPlainObject(result)) {
          const existingWarning = typeof result.warning === "string" ? result.warning.trim() : "";
          const hasAuthWarning =
            existingWarning.includes(profileId) &&
            /failed (?:ACP )?auth|needs login/i.test(existingWarning);
          if (!hasAuthWarning) {
            const authWarning = `Profile ${profileId} failed ACP authentication recently (needs login until ${auth.until}); this task may fail immediately. Log in first or prefer recommendedByKind.`;
            return {
              ...result,
              warning: existingWarning ? `${existingWarning} ${authWarning}` : authWarning,
            };
          }
        }
        return result;
      }
      case "artifact_read":
        return this.readDirectorArtifact(chatSessionId, repoRoot, args, signal);
      case "cancel_task": {
        const targetId = String(args.task_id ?? "").trim();
        if (!targetId) throw new Error("task_id is required");
        const targetTask = this.db.getTask(targetId);
        if (targetTask) {
          const targetRun = this.db.getRun(targetTask.runId);
          // Throws for another chat's run; false means another repository, which is never cancellable from this workspace.
          if (!targetRun || !this.directorMayControlRun(chatSessionId, repoRoot, targetRun, targetTask.id, "cancel")) {
            throw new Error(`Task ${targetId} does not belong to this workspace; this chat may not cancel it. The operator can use \`pi-harness stop ${targetTask.runId}\`.`);
          }
          // Any task of this workspace this chat may control, not just synthetic Director tasks.
          const cancelReason = typeof args.reason === "string" ? args.reason : "Cancelled by Director";
          this.invalidateQueuedResumeForTask(targetTask.id, cancelReason);
          await this.orchestrator.cancelTask(targetTask.id, cancelReason);
          return { cancelled: targetTask.id, runId: targetTask.runId };
        }
        return this.orchestrator.executeDirectorTaskTool(chatSessionId, repoRoot, name, args, signal);
      }
      case "steer_task": {
        const targetId = String(args.task_id ?? "").trim();
        const message = String(args.message ?? "").trim();
        if (!targetId || !message) throw new Error("task_id and message are required");
        const targetTask = this.db.getTask(targetId);
        if (!targetTask) throw new Error(`Unknown task ${targetId}`);
        const targetRun = this.db.getRun(targetTask.runId);
        // Throws for another chat's run; false means another repository, which is never steerable from this workspace.
        if (!targetRun || !this.directorMayControlRun(chatSessionId, repoRoot, targetRun, targetTask.id, "steer")) {
          throw new Error(`Task ${targetId} does not belong to this workspace; this chat may not steer it. The operator can use \`pi-harness steer ${targetId} "<message>"\`.`);
        }
        // Steering never undoes a stop: a refusal carries its reason and the recovery path.
        const result = await this.orchestrator.steerTaskDetailed(targetTask.id, message);
        return { ...result, run_id: targetTask.runId };
      }
      case "goal_accept": {
        const goalId = String(args.goal_id ?? "").trim();
        if (!goalId) throw new Error("goal_accept requires goal_id");
        const outcome = await this.acceptGoalOverride(goalId, {
          reason: String(args.reason ?? ""),
          evidencePaths: Array.isArray(args.evidence_paths) ? (args.evidence_paths as unknown[]).map(String) : [],
          overrideDeterministic: args.override_deterministic === true,
          source: "director",
          chatSessionId,
        });
        return { ...outcome, presentation_id: presentGoal(outcome.goal) };
      }
      case "write_note": {
        const rawPath = String(args.path ?? "").trim();
        const content = String(args.content ?? "");
        const reason = String(args.reason ?? "").trim();
        if (!rawPath || !reason) throw new Error("write_note requires path and reason");
        const owner = this.ownerRef(repoRoot, chatSessionId);
        const { root, allowedWriteRoots } = this.storage.directorNoteRoots(owner);
        const mapped = this.storage.resolveLegacyPath(repoRoot, rawPath, owner);
        const expandedTarget =
          mapped ?? (rawPath.startsWith("~/") ? resolve(homedir(), rawPath.slice(2)) : resolve(root, rawPath));
        if (this.storage.layout === "data-dir") {
          const ownGoals = this.goals.listGoals({ repoRoot, chatSessionId });
          const writePolicyOpts = { ownLegacyGoalIds: ownGoals.map((g) => g.id) };
          const rejectWriteNote = (policyReason: string) =>
            rejection(
              "director-note-root",
              `write_note cannot write ${rawPath}.`,
              `${policyReason}.`,
              storageText(this.storage.layout).directorNoteRootAlternative(),
            );
          const rootDirs = new Set<string>(allowedWriteRoots);
          for (const g of ownGoals) {
            try {
              rootDirs.add(this.storage.goalEvidenceDir(g));
            } catch {
              // Ignore goals with non-directory-safe ids; directorWritePolicy also skips them.
            }
          }
          const assertWritableFileTarget = (path: string) => {
            const verdict = this.storage.directorWritePolicy(owner, path, writePolicyOpts);
            if (!verdict.ok) {
              throw rejectWriteNote(verdict.reason);
            }
            const resolvedPath = resolve(path);
            if (rootDirs.has(resolvedPath)) {
              const parentVerdict = this.storage.directorWritePolicy(owner, dirname(resolvedPath), writePolicyOpts);
              const fallbackVerdict = parentVerdict.ok
                ? this.storage.directorWritePolicy(owner, "", writePolicyOpts)
                : parentVerdict;
              throw rejectWriteNote(
                fallbackVerdict.ok ? "Write target must be a file inside an allowed write root" : fallbackVerdict.reason,
              );
            }
          };
          assertWritableFileTarget(expandedTarget);
          let ancestor = dirname(expandedTarget);
          while (!lstatSync(ancestor, { throwIfNoEntry: false })) ancestor = dirname(ancestor);
          const realAncestor = realpathSync(ancestor);
          const target = resolve(realAncestor, relative(ancestor, expandedTarget));
          assertWritableFileTarget(target);
          const projectDir = this.storage.projectDir(repoRoot);
          const relTargetFromProject = relative(projectDir, target);
          const inProjectDir =
            relTargetFromProject !== "" &&
            relTargetFromProject !== ".." &&
            !relTargetFromProject.startsWith(`..${sep}`) &&
            !isAbsolute(relTargetFromProject);
          const existing = lstatSync(target, { throwIfNoEntry: false });
          if (existing) {
            if (existing.isSymbolicLink()) {
              const symlinkVerdict = this.storage.directorWritePolicy(owner, target, writePolicyOpts);
              throw rejectWriteNote(symlinkVerdict.ok ? "Symlink write target is protected" : symlinkVerdict.reason);
            }
            assertWritableFileTarget(realpathSync(target));
          }
          if (inProjectDir) {
            const ensuredProjectDir = this.storage.ensureProjectDir(repoRoot);
            const relExpandedParent = relative(ensuredProjectDir, dirname(expandedTarget));
            const relParent =
              relExpandedParent !== "" &&
              relExpandedParent !== ".." &&
              !relExpandedParent.startsWith(`..${sep}`) &&
              !isAbsolute(relExpandedParent)
                ? relExpandedParent
                : relative(ensuredProjectDir, dirname(target));
            if (!relParent || relParent === ".." || relParent.startsWith(`..${sep}`) || isAbsolute(relParent)) {
              const denied = this.storage.directorWritePolicy(owner, ensuredProjectDir, writePolicyOpts);
              throw rejectWriteNote(denied.ok ? "Path is outside Director allowed write roots" : denied.reason);
            }
            const parentSegments = relParent.split(sep).filter(Boolean);
            ensureDirsUnderRoot(ensuredProjectDir, parentSegments, () => {
              const denied = this.storage.directorWritePolicy(owner, ensuredProjectDir, writePolicyOpts);
              const rootsPart = !denied.ok && denied.reason.includes("; ")
                ? denied.reason.slice(denied.reason.indexOf("; "))
                : "";
              return rejectWriteNote(`Symlink or non-directory parent is protected${rootsPart}`);
            });
          } else if (!existing) {
            mkdirSync(dirname(target), { recursive: true });
          }
          assertWritableFileTarget(join(realpathSync(dirname(target)), basename(target)));
          const fd = openSync(
            target,
            constants.O_WRONLY |
              constants.O_NOFOLLOW |
              constants.O_NONBLOCK |
              (existing ? 0 : constants.O_CREAT | constants.O_EXCL),
          );
          try {
            const actual = realpathSync(target);
            assertWritableFileTarget(actual);
            const opened = fstatSync(fd);
            const current = statSync(actual);
            if (!opened.isFile() || opened.nlink !== 1 || opened.dev !== current.dev || opened.ino !== current.ino) {
              throw new Error("write_note requires a regular file with a single link");
            }
            ftruncateSync(fd, 0);
            writeFileSync(fd, content, "utf8");
          } finally {
            closeSync(fd);
          }
          this.chats.appendTurn(
            chatSessionId,
            "system_notice",
            `Director write_note: ${rawPath} (${Buffer.byteLength(content, "utf8")} bytes). Reason: ${reason}`,
          );
          return { written: true, path: expandedTarget, bytes: Buffer.byteLength(content, "utf8") };
        }
        const matchedRoot = allowedWriteRoots.find((allowed) => {
          const rel = relative(allowed, expandedTarget);
          return rel !== "" && rel !== ".." && !rel.startsWith(`..${sep}`) && !isAbsolute(rel);
        });
        if (!matchedRoot) {
          throw REJECTIONS.directorNoteRoot(rawPath);
        }
        const checkTarget = (path: string) => {
          const rel = relative(matchedRoot, path);
          if (rel === ".." || rel.startsWith(`..${sep}`) || isAbsolute(rel)) {
            throw REJECTIONS.directorNoteRoot(rawPath);
          }
          if (this.storage.isProtectedWorktreePath(path, matchedRoot)) throw REJECTIONS.directorNoteRoot(rawPath);
        };
        checkTarget(expandedTarget);
        let ancestor = dirname(expandedTarget);
        while (!lstatSync(ancestor, { throwIfNoEntry: false })) ancestor = dirname(ancestor);
        const realAncestor = realpathSync(ancestor);
        // A new note root may not exist yet. Its existing prefix must not redirect creation.
        if (lstatSync(matchedRoot, { throwIfNoEntry: false })) {
          checkTarget(realAncestor);
        } else if (realAncestor !== ancestor) {
          throw REJECTIONS.directorNoteRoot(rawPath);
        }
        const target = resolve(realAncestor, relative(ancestor, expandedTarget));
        checkTarget(target);
        const existing = lstatSync(target, { throwIfNoEntry: false });
        if (existing) checkTarget(realpathSync(target));
        else mkdirSync(dirname(target), { recursive: true });
        checkTarget(realpathSync(dirname(target)));
        const fd = openSync(target, constants.O_WRONLY | constants.O_NOFOLLOW | constants.O_NONBLOCK |
          (existing ? 0 : constants.O_CREAT | constants.O_EXCL));
        try {
          const actual = realpathSync(target);
          checkTarget(actual);
          const opened = fstatSync(fd);
          const current = statSync(actual);
          if (!opened.isFile() || opened.nlink !== 1 || opened.dev !== current.dev || opened.ino !== current.ino) {
            throw new Error("write_note requires a regular file with a single link");
          }
          ftruncateSync(fd, 0);
          writeFileSync(fd, content, "utf8");
        } finally {
          closeSync(fd);
        }
        this.chats.appendTurn(
          chatSessionId,
          "system_notice",
          `Director write_note: ${rawPath} (${Buffer.byteLength(content, "utf8")} bytes). Reason: ${reason}`,
        );
        return { written: true, path: expandedTarget, bytes: Buffer.byteLength(content, "utf8") };
      }
      case "goal_create": {
        const criteria = (Array.isArray(args.criteria) ? args.criteria : []) as Array<
          Omit<GoalCriterion, "id" | "required"> & { id?: string; required?: boolean }
        >;
        const created = this.goals.createGoal({
          repoRoot,
          chatSessionId,
          title: String(args.title),
          description: String(args.description),
          criteria,
          nonGoals: Array.isArray(args.non_goals) ? (args.non_goals as string[]) : [],
          verificationMode:
            typeof args.verification_mode === "string" &&
            ["auto", "none", "deterministic", "independent_review"].includes(args.verification_mode)
              ? (args.verification_mode as VerificationMode)
              : undefined,
          verifyRef: typeof args.verify_ref === "string" ? args.verify_ref : undefined,
          budgets:
            typeof args.max_review_cycles === "number" ? { maxReviewCycles: args.max_review_cycles } : undefined,
        });
        if (args.commit_immediately) {
          const res = await this.commitGoalDetailed(created.id, {
            model: String(args.model), profileId: args.profile_id as string | undefined,
            effort: typeof args.effort === "string" ? args.effort : undefined,
          });
          return this.goalCommitToolResult(res, presentGoal(res.goal));
        }
        return { ...created, evidenceDir: goalEvidenceDirOrNull(created, this.storage), presentation_id: presentGoal(created) };
      }

      case "goal_commit": {
        const res = await this.commitGoalDetailed(String(args.goal_id), {
          profileId: typeof args.profile_id === "string" ? args.profile_id : undefined,
          model: typeof args.model === "string" ? args.model : undefined,
          effort: typeof args.effort === "string" ? args.effort : undefined,
          position: args.position as QueuePositionInput | undefined,
          forceStart: Boolean(args.force_start),
        });
        return this.goalCommitToolResult(res, presentGoal(res.goal));
      }

      case "queue_list": {
        const lane = args.lane === "goal" || args.lane === "worker" ? (args.lane as AdmissionLane) : undefined;
        // Read-only: queue progress is kept current by admission-queue changes, not by reads.
        const entries = this.db.admissionQueue.list({ lane, repoRoot });
        return {
          repoRoot,
          activeGoals: this.countActiveGoals(repoRoot),
          limits: {
            maxConcurrentGoals: this.config.goals.maxConcurrentGoals ?? 4,
            maxConcurrentWorkers: this.config.worktree.maxConcurrentWorkers ?? 4,
          },
          entries,
        };
      }

      case "queue_reorder": {
        const targetId = String(args.target_id ?? "").trim();
        if (!targetId) throw new Error("target_id is required");
        const lane: AdmissionLane =
          args.lane === "goal" || args.lane === "worker"
            ? args.lane
            : targetId.startsWith("goal-") || this.goals.getGoal(targetId)
              ? "goal"
              : "worker";
        const updated = this.db.admissionQueue.reorder(lane, targetId, args.position as QueuePositionInput);
        return { reordered: updated, queue: this.db.admissionQueue.list({ lane, repoRoot: updated.repoRoot }) };
      }

      case "queue_force_start": {
        const targetId = String(args.target_id ?? "").trim();
        if (!targetId) throw new Error("target_id is required");
        const lane = args.lane === "goal" || args.lane === "worker" ? (args.lane as AdmissionLane) : undefined;
        return await this.forceStartQueuedItem({
          lane,
          targetId,
          bypassQuota: Boolean(args.bypass_quota),
          reason: typeof args.reason === "string" ? args.reason : undefined,
        });
      }

      case "goal_amend": {
        const goalId = String(args.goal_id);
        const hasVerifyRef = typeof args.verify_ref === "string" || args.verify_ref === null;
        const verifyRefVal = hasVerifyRef
          ? validateVerifyRef(args.verify_ref === null ? null : String(args.verify_ref))
          : null;
        const hasMaxReviewCycles = args.max_review_cycles !== undefined;
        const hasMaxNoProgressCycles = args.max_no_progress_cycles !== undefined;
        const hasBudgetPatch = hasMaxReviewCycles || hasMaxNoProgressCycles;
        const budgetPatch = {
          ...(hasMaxReviewCycles
            ? { maxReviewCycles: typeof args.max_review_cycles === "number" ? args.max_review_cycles : Number.NaN }
            : {}),
          ...(hasMaxNoProgressCycles
            ? {
                maxNoProgressCycles:
                  typeof args.max_no_progress_cycles === "number" ? args.max_no_progress_cycles : Number.NaN,
              }
            : {}),
        };
        const updateCriteria = parseGoalCriterionPatches(args.update_criteria, "update_criteria");
        const hasContractPatch =
          typeof args.title === "string" ||
          typeof args.description === "string" ||
          typeof args.append_description === "string" ||
          (Array.isArray(args.add_criteria) && args.add_criteria.length > 0) ||
          (updateCriteria !== undefined && updateCriteria.length > 0) ||
          (Array.isArray(args.remove_criteria_ids) && args.remove_criteria_ids.length > 0) ||
          Array.isArray(args.non_goals);
        if (hasBudgetPatch && !hasContractPatch) {
          this.validateGoalAmendInputs(goalId, {
            budgetPatch,
            hasVerifyRef,
            verifyRefVal,
          });
          if (hasVerifyRef) this.goals.setVerifyRef(goalId, verifyRefVal);
          const budgetRes = await this.amendGoalBudgets(goalId, budgetPatch, String(args.rationale ?? ""), {
            source: "director",
            actorChatSessionId: chatSessionId,
          });
          return {
            ...budgetRes,
            ...(hasVerifyRef ? { verifyRefUpdated: true } : {}),
            presentation_id: presentGoal(budgetRes.goal),
          };
        }
        if (hasVerifyRef && !hasContractPatch) {
          const updated = this.goals.setVerifyRef(goalId, verifyRefVal);
          const targetDesc = updated.verifyRef ?? "the run's base branch";
          return {
            goal: updated,
            metadataOnly: true,
            hint: `call goal_trigger_review to re-run gates at ${targetDesc}`,
            presentation_id: presentGoal(updated),
          };
        }
        const amended = await this.amendGoal(
          goalId,
          {
            rationale: String(args.rationale),
            title: typeof args.title === "string" ? args.title : undefined,
            description: typeof args.description === "string" ? args.description : undefined,
            appendDescription: typeof args.append_description === "string" ? args.append_description : undefined,
            confirmReplaceDescription: args.confirm_replace_description === true ? true : undefined,
            addCriteria: Array.isArray(args.add_criteria) ? (args.add_criteria as GoalCriterion[]) : undefined,
            updateCriteria,
            removeCriteriaIds: Array.isArray(args.remove_criteria_ids) ? (args.remove_criteria_ids as string[]) : undefined,
            nonGoals: Array.isArray(args.non_goals) ? (args.non_goals as string[]) : undefined,
          },
          {
            source: "director",
            actorChatSessionId: chatSessionId,
            ...(hasBudgetPatch ? { budgets: budgetPatch } : {}),
            ...(hasVerifyRef ? { hasVerifyRef: true, verifyRef: verifyRefVal } : {}),
          },
        );
        if (hasVerifyRef) {
          const targetDesc = amended.goal.verifyRef ?? "the run's base branch";
          return {
            ...amended,
            hint: `call goal_trigger_review to re-run gates at ${targetDesc}`,
            presentation_id: presentGoal(amended.goal),
          };
        }
        return {
          ...amended,
          presentation_id: presentGoal(amended.goal),
        };
      }

      case "goal_list": {
        // Read-only: queue progress is kept current by admission-queue changes, not by reads.
        const opts = parseGoalListOptions(args);
        const listFilter = opts.allProjects
          ? { ...(opts.status ? { status: opts.status } : {}) }
          : { repoRoot, chatSessionId, ...(opts.status ? { status: opts.status } : {}) };
        const goals = this.goals.listGoals(listFilter).map(reconcileGoalWithLiveRun);
        const goalsById = new Map(goals.map((g) => [g.id, g]));
        const summaries = goals.map((goal) => ({
          goal,
          openEscalations: goal.linkedRunId ? this.db.listEscalations(goal.linkedRunId, "unresolved").length : 0,
          reviews: this.goals.listReviews(goal.id),
        }));
        const result = buildGoalListResult(summaries, opts, { reserveChars: 120 });
        const pagedGoals = result.goals
          .map((item) => goalsById.get(item.id))
          .filter((goal): goal is GoalRecord => goal !== undefined);
        const presentation_id = offerPresentation(() =>
          buildGoalsTableDisplay(pagedGoals.map((goal) => this.goalDisplayData(goal))),
        );
        return { ...result, presentation_id };
      }

      case "project_list": {
        const projects = await this.db.projects.listProjects();
        const curSess = this.chats.getSession(chatSessionId);
        return { currentProjectId: curSess?.projectId ?? null, currentPath: curSess?.repoRoot ?? repoRoot, projects };
      }

      case "project_switch": {
        const ref = String(args.project ?? "").trim();
        if (!ref) throw new Error("project is required");
        const switched = this.switchChatProject(chatSessionId, ref);
        return {
          switched: true,
          project: switched.project,
          sessionId: switched.session.id,
          repoRoot: switched.session.repoRoot,
        };
      }

      case "project_remove": {
        const ref = String(args.project ?? "").trim();
        if (!ref) throw new Error("project is required");
        // Read the binding first: removeProject clears project_id on every chat bound to it.
        const currentProjectId = this.chats.getSession(chatSessionId)?.projectId ?? null;
        const { removed, project } = this.db.projects.removeProject(ref);
        const wasCurrentProject = currentProjectId === project.id;
        return {
          removed,
          project,
          wasCurrentProject,
          note:
            `Only the registry entry was removed; files, chat history, goals, runs and tasks under ${project.rootPath} are untouched. ` +
            "The project's name, description and default profile/model/effort are gone. The path is registered again (new ID) the next time a chat is opened or created there." +
            (wasCurrentProject ? " This chat keeps working in the same path." : ""),
        };
      }

      case "remote_list": {
        if (!this.peerBridge) return { remotes: [] };
        return { remotes: this.peerBridge.listRemotes() };
      }

      case "session_list": {
        if (!this.peerBridge) {
          const chats = this.chats.listSessions(25).map((c) => ({
            host: "local",
            address: `local:${c.id}`,
            id: c.id,
            title: c.title,
            projectId: c.projectId,
            repoRoot: c.repoRoot,
            updatedAt: c.updatedAt,
          }));
          return { sessions: chats };
        }
        const host = typeof args.host === "string" && args.host.trim() ? args.host.trim() : undefined;
        return { sessions: await this.peerBridge.listSessions(host) };
      }

      case "session_create": {
        if (!this.peerBridge) {
          const { session: created, projectRegistered } = await this.createChatDetailed({
            repoRoot,
            title: typeof args.title === "string" ? args.title : undefined,
          });
          return {
            host: "local",
            address: `local:${created.id}`,
            session: created,
            ...(projectRegistered ? { projectRegistered: true } : {}),
          };
        }
        return await this.peerBridge.createSession({
          localFallbackRepoRoot: repoRoot,
          host: typeof args.host === "string" && args.host.trim() ? args.host.trim() : undefined,
          project: typeof args.project === "string" && args.project.trim() ? args.project.trim() : undefined,
          title: typeof args.title === "string" && args.title.trim() ? args.title.trim() : undefined,
        });
      }

      case "session_send": {
        if (!this.peerBridge) throw new Error("Cross-session messaging is unavailable in this runtime");
        const target = String(args.target ?? "").trim();
        const body = String(args.message ?? "").trim();
        if (!target) throw new Error("target is required (e.g. 'chat-2', 'local:chat-2', or 'gpu-box:chat-4')");
        if (!body) throw new Error("message is required");
        return await this.peerBridge.sendMessage({
          fromSessionId: chatSessionId,
          target,
          body,
          expectReply: args.expect_reply === undefined ? true : Boolean(args.expect_reply),
          replyToId: typeof args.reply_to_id === "string" && args.reply_to_id.trim() ? args.reply_to_id.trim() : undefined,
        });
      }

      case "session_read": {
        if (!this.peerBridge) throw new Error("Cross-session reading is unavailable in this runtime");
        const target = String(args.target ?? "").trim();
        if (!target) throw new Error("target is required");
        return await this.peerBridge.readSession({
          target,
          limit: typeof args.limit === "number" ? args.limit : undefined,
        });
      }

      case "report_goal_progress": {
        const { goal: g, recorded, dropped, note } = this.goals.reportProgressDetailed(String(args.goal_id), {
          summary: String(args.summary ?? "").trim() || undefined,
          phase: typeof args.phase === "string" ? args.phase.trim() || undefined : undefined,
          verificationStatus:
            typeof args.verification_status === "string" &&
            ["not_needed", "in_progress", "passed", "failed"].includes(args.verification_status)
              ? (args.verification_status as "not_needed" | "in_progress" | "passed" | "failed")
              : undefined,
          criteriaResults: Array.isArray(args.criteria_results)
            ? (args.criteria_results as Array<Record<string, unknown>>)
                .filter((r) => typeof r?.criterion_id === "string")
                .map((r) => ({
                  criterionId: String(r.criterion_id),
                  passed: Boolean(r.passed),
                  evidence: String(r.evidence ?? ""),
                  ...(typeof r.remediation === "string" ? { remediation: r.remediation } : {}),
                }))
            : undefined,
          reportedByTaskId: chatSessionId,
        }, "director");
        if (recorded && g.linkedRunId) {
          this.db.emitEvent(g.linkedRunId, null, "goal.progress", { goalId: g.id, ...g.liveProgress });
        }
        return {
          goal: g,
          recorded,
          goalId: g.id,
          ...(dropped.length > 0 ? { dropped, note } : {}),
        };
      }

      case "goal_get": {
        const g = this.goals.getGoal(String(args.goal_id));
        if (!g) throw new Error(`Unknown goal ${args.goal_id}`);
        const detail = this.goalDisplayData(g);
        const opts = parseGoalGetOptions(args);
        const evidenceDir = goalEvidenceDirOrNull(g, this.storage);
        const reviewDiagnostics = new Map(
          detail.reviews
            .filter((r) => r.diagnostics !== undefined)
            .map((r) => [r.id, r.diagnostics ?? null] as const),
        );
        const result = buildGoalGetResult(detail, opts, {
          evidenceDir,
          repoRoot: g.repoRoot,
          lastReviewerFailure: detail.goal.lastReviewerFailure ?? null,
          reviewDiagnostics,
          activeVerification: this.getActiveVerification(g.id),
          storage: this.storage,
          reserveChars: 120,
        });
        return {
          ...result,
          presentation_id: offerPresentation(() => buildGoalDetailDisplay(detail)),
        };
      }

      case "goal_wait": {
        const goalId = String(args.goal_id);
        const goal = this.goals.getGoal(goalId);
        if (!goal) throw new Error(`Unknown goal ${goalId}`);
        const defaultSec = this.config.events?.fallbackWakeupIntervalSec ?? 600;
        const fallbackMs = Math.max(
          1,
          typeof args.fallback_interval_s === "number" ? args.fallback_interval_s : defaultSec,
        ) * 1000;
        return await this.waitForGoalEvent(goalId, fallbackMs, signal, chatSessionId);
      }

      case "goal_trigger_review": {
        // Decouple Done-Reviewer lifecycle from the Director chat turn's AbortSignal so ending the turn
        // or a Code Mode script timeout NEVER kills an in-flight verification review (cancel only via goal amend/stop/shutdown).
        const targetGoalId = String(args.goal_id);
        try {
          const reviewed = await this.verifyAndReviewGoal(targetGoalId, undefined, {
            verificationMode:
              typeof args.verification_mode === "string" &&
              ["auto", "none", "deterministic", "independent_review"].includes(args.verification_mode)
                ? (args.verification_mode as VerificationMode)
                : undefined,
            summary: typeof args.summary === "string" ? args.summary : undefined,
            overrideReviewBudget: args.override_review_budget === true,
          });
          return { ...reviewed, presentation_id: presentGoal(reviewed.goal) };
        } catch (err) {
          if (err instanceof StaleReviewError) {
            const latest = this.goals.getGoal(targetGoalId);
            return {
              outcome: "stale",
              goal: latest,
              reason: err.message,
              ...(err.diagnostics ? { diagnostics: err.diagnostics } : {}),
              ...(latest ? { presentation_id: presentGoal(latest) } : {}),
            };
          }
          if (err instanceof ReviewerFailedError) {
            const latest = this.goals.getGoal(targetGoalId);
            return {
              outcome: "reviewer_failed",
              goal: latest,
              reviewerFailure: err.diagnostics ?? latest?.lastReviewerFailure ?? null,
              message: err.message,
              ...(latest ? { presentation_id: presentGoal(latest) } : {}),
            };
          }
          if (err instanceof ReviewInProgressError) {
            const latest = this.goals.getGoal(targetGoalId);
            return {
              outcome: "review_in_progress",
              inFlight: err.inFlight,
              superseded: err.superseded,
              howToWait: `goal_wait({ goal_id: "${targetGoalId}" }) (blocks until the in-flight review settles) or poll goal_get({ goal_id: "${targetGoalId}" })`,
              message: err.message,
              ...(latest ? { goal: latest, presentation_id: presentGoal(latest) } : {}),
            };
          }
          if (err instanceof ReviewBudgetExhaustedError) {
            const latest = this.goals.getGoal(targetGoalId);
            return {
              outcome: "review_budget_exhausted",
              goal: latest,
              reason: err.reason,
              howToProceed: `Amend the goal (goal_amend), accept it with evidence (goal_accept), or re-trigger explicitly with goal_trigger_review({ goal_id: "${targetGoalId}", override_review_budget: true }).`,
              message: err.message,
              ...(latest ? { presentation_id: presentGoal(latest) } : {}),
            };
          }
          throw err;
        }
      }

      case "goal_pause": {
        const g = await this.pauseGoal(String(args.goal_id), "Paused by Director");
        return { ...g, presentation_id: presentGoal(g) };
      }

      case "goal_cancel": {
        const g = await this.pauseGoal(String(args.goal_id), "Cancelled by Director", "cancelled");
        return { ...g, presentation_id: presentGoal(g) };
      }

      case "resolve_escalation": {
        if (typeof args.reason !== "string" || !args.reason.trim()) throw new Error("reason must be a non-empty string");
        return await this.resolveEscalation({
          escalationId: String(args.escalation_id ?? ""),
          reason: args.reason,
          chatSessionId,
          repoRoot,
          resolvedBy: "director",
        });
      }

      case "read_file": {
        const rawPath = typeof args.path === "string" ? args.path.trim() : "";
        if (!rawPath) throw new Error("read_file requires path");
        const reason = typeof args.exception_reason === "string" ? args.exception_reason.trim() : "";
        const int = (v: unknown) => (typeof v === "number" && Number.isFinite(v) ? Math.floor(v) : undefined);
        const startLineArg = int(args.start_line);
        const endLine = int(args.end_line);
        const offsetArg = int(args.offset);
        const lineMode = startLineArg !== undefined || endLine !== undefined;
        if (lineMode && offsetArg !== undefined) throw new Error("read_file takes either offset or start_line/end_line, not both");
        const startLine = startLineArg ?? 1;
        if (startLine < 1) throw new Error("start_line must be 1 or greater");
        if (endLine !== undefined && endLine < startLine) throw new Error("end_line must not be less than start_line");

        const { target, display: path } = resolveDirectorReadablePath(repoRoot, rawPath, {
          storage: this.storage,
          owner: this.ownerRef(repoRoot, chatSessionId),
        });

        const pageBytes = Math.min(READ_FILE_MAX_PAGE_BYTES, Math.max(4, int(args.max_bytes) ?? READ_FILE_DEFAULT_PAGE_BYTES));
        let file: Awaited<ReturnType<typeof openFile>>;
        try {
          file = await openFile(target, constants.O_RDONLY | constants.O_NOFOLLOW | constants.O_NONBLOCK);
        } catch (error) {
          if ((error as NodeJS.ErrnoException).code === "ELOOP") {
            throw REJECTIONS.directorProtectedRead(rawPath);
          }
          throw error;
        }
        try {
          const fdStat = await file.stat({ bigint: true });
          if (!fdStat.isFile()) throw new Error("Expected a regular file");
          // Confirm the opened file is still the one at the verified, symlink-free target (same pinned-open pattern as dossiers.ts).
          let same = false;
          try {
            const pathStat = lstatSync(target, { bigint: true });
            same =
              !pathStat.isSymbolicLink() &&
              fdStat.dev === pathStat.dev &&
              fdStat.ino === pathStat.ino &&
              realpathSync(target) === target;
          } catch {
            same = false;
          }
          if (!same) throw REJECTIONS.directorProtectedRead(rawPath);
          const statSize = Number(fdStat.size);
          const log = (bytes: number, at: number) => {
            const event: ChatControlEvent = { kind: "director.read_file", path, bytes, ...(reason ? { reason } : {}), ...(at > 0 ? { offset: at } : {}) };
            this.chats.appendTurn(chatSessionId, "system_notice", formatChatEventSummary(event), undefined, event);
          };

          // Find the starting byte: a caller offset (negative counts back from end of file) or the start of start_line.
          let reqOffset = offsetArg === undefined ? 0 : offsetArg < 0 ? Math.max(0, statSize + offsetArg) : offsetArg;
          let totalLines: number | undefined;
          if (lineMode && startLine > 1) {
            const scan = Buffer.allocUnsafe(Math.max(1, Math.min(READ_FILE_SCAN_BYTES, statSize)));
            let line = 1;
            let pos = 0;
            let last = 0x0a;
            let found = false;
            while (!found) {
              signal?.throwIfAborted();
              const { bytesRead } = await file.read(scan, 0, scan.length, pos);
              if (bytesRead === 0) break;
              const chunk = scan.subarray(0, bytesRead);
              let i = 0;
              while (line < startLine) {
                const nl = chunk.indexOf(0x0a, i);
                if (nl === -1) break;
                line++;
                i = nl + 1;
              }
              if (line === startLine) {
                reqOffset = pos + i;
                found = true;
              }
              last = chunk[bytesRead - 1]!;
              pos += bytesRead;
            }
            if (!found) {
              totalLines = line - 1 + (pos > 0 && last !== 0x0a ? 1 : 0);
              reqOffset = pos;
            }
          }
          const firstLine = lineMode ? startLine : reqOffset === 0 ? 1 : undefined;
          const empty = (size: number) => {
            log(0, reqOffset);
            return {
              path, offset: reqOffset, nextOffset: null, totalBytes: size, truncated: false, hasMore: false, content: "",
              ...(lineMode ? { totalLines: totalLines ?? startLine - 1 } : {}),
            };
          };
          if (reqOffset >= statSize) return empty(statSize);

          const want = Math.min(pageBytes, statSize - reqOffset);
          const buf = Buffer.alloc(want);
          const { bytesRead: count } = await file.read(buf, 0, want, reqOffset);
          // A short read means the file ended (or was truncated) after stat; treat where it stopped as end of file.
          const effectiveSize = count < want ? reqOffset + count : statSize;
          if (count === 0) return empty(effectiveSize);
          // Skip continuation bytes when the caller's byte offset lands inside a multi-byte character.
          let skip = 0;
          if (!lineMode && reqOffset > 0) {
            const maxSkip = Math.min(3, count);
            while (skip < maxSkip && (buf[skip]! & 0xc0) === 0x80) skip++;
          }
          const alignedOffset = reqOffset + skip;

          // End the page at end_line if reached; otherwise, when the file continues, after the last newline,
          // or else before a multi-byte character split by the page end. At end of file decode everything so truncation fails.
          let end = count;
          let rangeDone = false;
          if (endLine !== undefined) {
            let remaining = endLine - startLine + 1;
            let i = skip;
            while (remaining > 0) {
              const nl = buf.indexOf(0x0a, i);
              if (nl === -1 || nl >= count) break;
              remaining--;
              i = nl + 1;
            }
            if (remaining === 0) {
              end = i;
              rangeDone = true;
            }
          }
          if (!rangeDone && reqOffset + count < effectiveSize && count > skip) {
            const nl = buf.lastIndexOf(0x0a, count - 1);
            if (nl >= skip) {
              end = nl + 1;
            } else {
              for (let i = count - 1; i >= Math.max(skip, count - 3); i--) {
                const b = buf[i]!;
                if ((b & 0xc0) === 0x80) continue;
                const seqLen = (b & 0xe0) === 0xc0 ? 2 : (b & 0xf0) === 0xe0 ? 3 : (b & 0xf8) === 0xf0 ? 4 : 1;
                if (count - i < seqLen) end = i;
                break;
              }
            }
          }
          const slice = buf.subarray(skip, end);
          let decoded: string;
          try {
            decoded = new TextDecoder("utf-8", { fatal: true, ignoreBOM: alignedOffset > 0 }).decode(slice);
          } catch {
            throw new Error("read_file supports UTF-8 text files only");
          }
          const hasBom = alignedOffset === 0 && slice.length >= 3 && slice[0] === 0xef && slice[1] === 0xbb && slice[2] === 0xbf;
          let content = decoded;
          let trimmed = false;
          if (typeof args.max_chars === "number" && Number.isFinite(args.max_chars)) {
            let charLimit = Math.max(1, Math.floor(args.max_chars));
            if (charLimit < decoded.length) {
              const hi = decoded.charCodeAt(charLimit - 1);
              const lo = decoded.charCodeAt(charLimit);
              if (hi >= 0xd800 && hi <= 0xdbff && lo >= 0xdc00 && lo <= 0xdfff) charLimit = charLimit > 1 ? charLimit - 1 : 2;
              content = decoded.slice(0, charLimit);
              trimmed = content.length < decoded.length;
            }
          }
          if (trimmed) rangeDone = false;
          const contentBytes = trimmed ? (hasBom ? 3 : 0) + Buffer.byteLength(content, "utf8") : end - skip;
          const next = alignedOffset + contentBytes;
          const hasMore = next < effectiveSize && next > reqOffset;
          let lines: { startLine: number; endLine: number } | undefined;
          if (firstLine !== undefined && content.length > 0) {
            let newlines = 0;
            for (let i = content.indexOf("\n"); i !== -1; i = content.indexOf("\n", i + 1)) newlines++;
            lines = { startLine: firstLine, endLine: firstLine + newlines - (content.endsWith("\n") ? 1 : 0) };
          }
          log(contentBytes, alignedOffset);
          return {
            path, offset: alignedOffset, nextOffset: hasMore ? next : null, totalBytes: effectiveSize,
            truncated: hasMore && !rangeDone, hasMore, content, ...lines,
          };
        } finally {
          await file.close();
        }
      }

      case "kb_search":
        return {
          cards: this.db.kb.search({
            query: typeof args.query === "string" ? args.query : undefined,
            repoScope: repoRoot,
            pathGlobs: Array.isArray(args.path_globs) ? (args.path_globs as string[]) : undefined,
          }),
        };

      case "list_models": {
        const session = this.chats.getSession(chatSessionId);
        const catalog = await this.catalog.getCatalogWithRoutingSkips({
          cwd: repoRoot,
          excludeExhausted: Boolean(args.exclude_exhausted),
        });
        return {
          ...catalog,
          sessionModelContext: session?.modelSelectionContext ?? null,
          recommendedByKind: recommendModelsByTaskKind(catalog.models, { avoidModelId: session?.model }),
          skippedForRouting: catalog.skippedForRouting,
        };
      }

      case "set_model_selection_context": {
        const raw = typeof args.context === "string" ? args.context.trim() : "";
        const updated = this.chats.updateSession(chatSessionId, {
          modelSelectionContext: raw || null,
        });
        return {
          chatSessionId,
          sessionModelContext: updated.modelSelectionContext,
        };
      }

      case "run_status": {
        let runId = typeof args.run_id === "string" && args.run_id.trim() ? args.run_id.trim() : "";
        if (!runId && typeof args.goal_id === "string" && args.goal_id.trim()) {
          const g = this.goals.getGoal(args.goal_id.trim());
          if (!g) throw new Error(`Unknown goal ${args.goal_id}`);
          if (!g.linkedRunId) throw new Error(`Goal ${g.id} has no linked run yet`);
          runId = g.linkedRunId;
        }
        if (!runId) throw new Error("run_status requires run_id or goal_id");
        const run = this.orchestrator.getEffectiveRun(runId);
        if (!run) throw new Error(`Unknown run ${runId}`);
        const activity = buildRunActivitySummary(this.db, runId);
        const lead = this.db.listTasks(runId).find((t) => t.tier === 1 && t.profileId !== "director");
        const plan = lead ? this.db.threads.getPlan(lead.id) : null;
        return {
          run,
          activity,
          // The lead thread's own plan: what it took on and where each step stands.
          ...(plan
            ? { leadPlan: { taskId: plan.taskId, revision: plan.revision, scope: plan.scope, delivery: plan.delivery, steps: plan.steps.slice(0, 40) } }
            : {}),
          presentation_id: offerPresentation(() => buildRunActivityDisplay(activity)),
        };
      }

      case "send_request": {
        const g = this.goals.getGoal(String(args.goal_id));
        if (!g) throw new Error(`Unknown goal ${args.goal_id}`);
        if (g.status === "achieved" || g.status === "cancelled") {
          throw new Error(`Goal ${g.id} is ${g.status}; its lead thread takes no more requests. Create a new goal for this work.`);
        }
        if (!g.linkedRunId) throw new Error(`Goal ${g.id} has no run yet. Put the requirement in the goal with goal_amend, then commit it.`);
        const lead = this.db.listTasks(g.linkedRunId).find((t) => t.tier === 1 && t.profileId !== "director");
        if (!lead) throw new Error(`Goal ${g.id} has no lead thread`);
        const message = typeof args.message === "string" ? args.message.trim() : "";
        if (!message) throw new Error("message is required");
        const request = this.db.threads.createRequest({
          kind: "user_request",
          runId: g.linkedRunId,
          taskId: lead.id,
          chatSessionId,
          goalId: g.id,
          title: typeof args.title === "string" && args.title.trim() ? args.title : message.split("\n")[0]!,
          body: message,
        });
        const delivery = await this.deliverToLead(lead.id, formatForwardedRequest(request));
        return {
          request: request.id,
          goal_id: g.id,
          lead_task_id: lead.id,
          delivery,
          next: delivery.delivered
            ? "The lead decides the request. You are woken when it answers or declines; tell the user it was forwarded and end your turn."
            : "The request is recorded and the lead sees it when it next starts a turn, but it is not running now. Resume the goal with resume_run or goal_commit so it gets triaged.",
        };
      }

      case "resolve_request": {
        const request = this.db.threads.getRequest(String(args.request_id ?? ""));
        if (!request || request.chatSessionId !== chatSessionId) throw new Error(`Unknown request ${String(args.request_id ?? "")} in this chat`);
        const outcome = String(args.outcome ?? "");
        const note = typeof args.note === "string" ? args.note.trim() : "";
        if (!note) throw new Error("note is required: the user's answer, the goal that now covers the work, or the reason it was dropped.");
        if (request.kind === "user_request") {
          throw new Error(`Request ${request.id} was forwarded to a lead thread; the lead decides it with its own triage, not you.`);
        }
        const allowed = request.kind === "user_question" ? ["user_answered", "withdrawn"] : ["rescheduled", "dropped"];
        if (!allowed.includes(outcome)) {
          throw new Error(`Request ${request.id} is a ${request.kind}; outcome must be ${allowed.join(" or ")}.`);
        }
        const resolved = this.db.threads.resolveRequest(request.id, {
          outcome: outcome as "user_answered" | "withdrawn" | "rescheduled" | "dropped",
          resolution: note,
        });
        if (outcome !== "user_answered") return { request: resolved.id, outcome };
        const delivery = await this.deliverToLead(request.taskId, formatUserAnswer(request, note));
        return {
          request: resolved.id,
          outcome,
          delivery,
          ...(delivery.delivered
            ? {}
            : { next: `The answer is recorded but did not reach the lead (${delivery.detail ?? delivery.mode}). Resume it with resume_run({ goal_id }) and pass the answer as note.` }),
        };
      }

      case "list_requests": {
        const status = args.status === "resolved" || args.status === "all" ? args.status : "open";
        const rows = this.db.threads
          .listRequests({ chatSessionId, ...(status === "all" ? {} : { status }) })
          .filter((r) => args.goal_id === undefined || r.goalId === String(args.goal_id));
        return {
          requests: rows.map((r) => ({
            id: r.id,
            kind: r.kind,
            status: r.status,
            outcome: r.outcome,
            goal_id: r.goalId,
            lead_task_id: r.taskId,
            title: r.title,
            body: r.body.slice(0, 1200),
            resolution: r.resolution,
            ...(r.originId ? { origin: r.originId } : {}),
            ...(r.kind === "user_question" ? { shown_to_user: r.promptCount } : {}),
          })),
        };
      }

      case "steer_run": {
        const g = this.goals.getGoal(String(args.goal_id));
        if (!g?.linkedRunId) throw new Error(`Goal ${args.goal_id} has no active run`);
        const orch = this.db.listTasks(g.linkedRunId).find((t) => t.tier === 1 && t.profileId !== "director");
        if (!orch) throw new Error("Orchestrator task not found");
        const result = await this.orchestrator.steerTaskDetailed(orch.id, String(args.message));
        return { ...result, goal_id: g.id, run_id: g.linkedRunId };
      }

      case "resume_task": {
        const res = await this.resumeTaskForCaller(String(args.task_id), {
          note: typeof args.note === "string" ? args.note : undefined,
          model: typeof args.model === "string" ? args.model : undefined,
          effort: typeof args.effort === "string" ? args.effort : undefined,
          profileId: typeof args.profile_id === "string" && args.profile_id.trim() ? args.profile_id.trim() : undefined,
        });
        return {
          resumed: res.outcome === "resumed",
          outcome: res.outcome,
          message: res.message,
          task: res.task,
          ...(res.queuePosition !== undefined ? { queuePosition: res.queuePosition } : {}),
          ...(res.noteDelivered !== undefined ? { noteDelivered: res.noteDelivered } : {}),
          ...(res.noteDelivery ? { noteDelivery: res.noteDelivery } : {}),
          ...(res.goalId ? { goalId: res.goalId, goalStatus: res.goalStatus } : {}),
        };
      }

      case "resume_run": {
        let runId = typeof args.run_id === "string" && args.run_id.trim() ? args.run_id.trim() : "";
        if (!runId && typeof args.goal_id === "string" && args.goal_id.trim()) {
          const g = this.goals.getGoal(args.goal_id.trim());
          if (!g) throw new Error(`Unknown goal ${args.goal_id}`);
          if (!g.linkedRunId) throw new Error(`Goal ${g.id} has no linked run yet`);
          runId = g.linkedRunId;
        }
        if (!runId) throw new Error("resume_run requires run_id or goal_id");
        const res = await this.resumeRunDetailed(runId, {
          trigger: "manual",
          note: typeof args.note === "string" ? args.note : undefined,
        });
        return {
          ...res,
          presentation_id: offerPresentation(() => buildRunActivityDisplay(buildRunActivitySummary(this.db, res.run.id))),
        };
      }

      case "schedule_timer": {
        let goalId: string | null = null;
        let runId: string | null = null;
        let pausedGoal = false;
        // Validate before the pause below so a rejected call never pauses a Goal.
        const rawWake = args.wake_on_event ?? "none";
        if (rawWake !== "none" && rawWake !== "user_message" && rawWake !== "goal_settled" && rawWake !== "any") {
          throw new Error(
            `Unknown wake_on_event "${String(args.wake_on_event)}". Allowed values: none, user_message, goal_settled, any.`,
          );
        }
        const wakeOnEvent = rawWake;
        const goalRef = args.goal_id == null ? "" : String(args.goal_id).trim();
        if (wakeOnEvent === "goal_settled" && !goalRef) {
          throw new Error(
            'wake_on_event "goal_settled" requires goal_id (the Goal whose settlement should cancel this timer). To react to a user message or to any Goal of this chat settling, use wake_on_event "any" without goal_id.',
          );
        }
        if (goalRef) {
          const g = this.goals.getGoal(goalRef);
          if (!g) throw new Error(`Unknown goal ${args.goal_id}`);
          goalId = g.id;
          runId = g.linkedRunId;
          if (args.pause_goal === true && g.status !== "paused" && g.status !== "achieved" && g.status !== "cancelled") {
            // An explicit pause wins over a launch already in flight (the timer scheduled below resumes it).
            this.goalPauseEpoch.set(g.id, (this.goalPauseEpoch.get(g.id) ?? 0) + 1);
            this.goals.setStatus(g.id, "paused", "Paused for scheduled timer");
            if (g.linkedRunId) await this.orchestrator.stopRun(g.linkedRunId, "Goal paused for timer");
            pausedGoal = true;
          }
        }
        const timer = this.db.timers.schedule({
          ownerKind: "chat",
          ownerId: chatSessionId,
          runId,
          goalId,
          delaySeconds: typeof args.delay_seconds === "number" ? args.delay_seconds : undefined,
          wakeAtIso: typeof args.wake_at === "string" ? args.wake_at : undefined,
          reason: String(args.reason ?? "Scheduled wakeup"),
          wakeOnEvent,
          resumeGoal: Boolean(args.resume_goal),
        });
        const schedEvent: ChatControlEvent = {
          kind: "timer.scheduled",
          timerId: timer.id,
          wakeAt: timer.wakeAt,
          reason: timer.reason,
          ...(goalId ? { goalId } : {}),
          ...(wakeOnEvent !== "none" ? { wakeOnEvent } : {}),
          ...(pausedGoal ? { pausedGoal: true } : {}),
        };
        this.chats.appendTurn(chatSessionId, "system_notice", formatChatEventSummary(schedEvent), undefined, schedEvent);
        return {
          timer,
          pausedGoal,
          wakeAtIso: new Date(timer.wakeAt).toISOString(),
        };
      }

      case "list_timers": {
        const status =
          args.status === "pending" || args.status === "fired" || args.status === "cancelled" ? args.status : undefined;
        return { timers: this.db.timers.list({ ownerKind: "chat", ownerId: chatSessionId, status }) };
      }

      case "cancel_timer": {
        const cancelled = this.db.timers.cancel(
          String(args.timer_id),
          typeof args.reason === "string" ? args.reason : "cancelled_by_director",
        );
        if (!cancelled) throw new Error(`Unknown timer ${args.timer_id}`);
        return { timer: cancelled };
      }

      default:
        throw new Error(`Unknown Director tool: ${name}`);
    }
  }

  /**
   * Event-driven wait for a Goal's linked run to settle (or raise a P0 escalation), with a
   * long configurable fallback watchdog interval that checks live execution health without polling.
   */
  async waitForGoalEvent(
    goalId: string,
    fallbackIntervalMs = (this.config.events?.fallbackWakeupIntervalSec ?? 600) * 1000,
    signal?: AbortSignal,
    chatSessionId?: string,
  ): Promise<{
    goal: GoalRecord;
    runStatus: string | null;
    wakeReason: "already_settled" | "event" | "fallback_interval" | "run_inactive" | "user_message" | "system_event";
    userMessage?: string;
    backgroundStillRunning?: boolean;
    hint?: string;
    openEscalations: ReturnType<ControlPlaneDb["listEscalations"]>;
  }> {
    signal?.throwIfAborted();
    const initial = this.goals.getGoal(goalId);
    if (!initial) throw new Error(`Unknown goal ${goalId}`);

    // If a review (or accept verification) is already in flight when goal_wait starts, wait until that
    // specific in-flight review settles instead of returning already_settled on a completed or null run.
    const waitedInflightId = this.activeReviews.has(goalId)
      ? (this.activeReviewInfo.get(goalId)?.inflightId ?? "__active_review__")
      : null;

    const isWaitedReviewActive = () => {
      if (waitedInflightId === null) return false;
      if (!this.activeReviews.has(goalId)) return false;
      const curId = this.activeReviewInfo.get(goalId)?.inflightId ?? "__active_review__";
      return curId === waitedInflightId;
    };

    const snapshot = () => {
      const g = this.goals.getGoal(goalId) ?? initial;
      const run = g.linkedRunId ? this.orchestrator.getEffectiveRun(g.linkedRunId) : null;
      const openEscalations = g.linkedRunId ? this.db.listEscalations(g.linkedRunId, "open") : [];
      const settledGoal = ["achieved", "awaiting_human", "paused", "cancelled"].includes(g.status);
      const settledRun = !run || ["completed", "failed", "stopped", "paused_quota"].includes(run.status);
      const hasP0 = openEscalations.some((e) => e.severity === "P0");
      const done = waitedInflightId !== null ? !isWaitedReviewActive() || hasP0 : settledGoal || settledRun || hasP0;
      return { g, run, openEscalations, done };
    };

    const first = snapshot();
    if (first.done) {
      return {
        goal: first.g,
        runStatus: first.run?.status ?? null,
        wakeReason: "already_settled",
        openEscalations: first.openEscalations,
      };
    }

    const activeChat = chatSessionId ? this.activeChats.get(chatSessionId) : undefined;
    return new Promise((resolve, reject) => {
      let done = false;
      const finish = (
        wakeReason: "event" | "fallback_interval" | "run_inactive" | "user_message" | "system_event",
        extra?: { userMessage?: string; backgroundStillRunning?: boolean; hint?: string },
      ) => {
        if (done) return;
        done = true;
        unsub();
        unsubReview();
        clearTimeout(timer);
        if (activeChat) activeChat.waitInterrupts.delete(onInterrupt);
        signal?.removeEventListener("abort", onAbort);
        if (signal?.aborted) {
          reject(signal.reason);
          return;
        }
        const cur = snapshot();
        resolve({
          goal: cur.g,
          runStatus: cur.run?.status ?? null,
          wakeReason,
          ...(extra ?? {}),
          openEscalations: cur.openEscalations,
        });
      };
      const onInterrupt = (message: string, role: "user" | "system_notice") => {
        finish(role === "user" ? "user_message" : "system_event", {
          userMessage: message,
          backgroundStillRunning: true,
          hint: "The user sent a message while you were waiting on this Goal. Its background run is STILL executing uninterrupted — respond to the user directly (or ask for details / adjust work) and end your turn cleanly; the daemon will wake you automatically when the Goal finishes.",
        });
      };
      const onAbort = () => finish("event");
      if (activeChat) activeChat.waitInterrupts.add(onInterrupt);
      const onReviewSettled = () => {
        if (snapshot().done) finish("event");
      };
      let reviewListenerSet = this.reviewSettledListeners.get(goalId);
      if (!reviewListenerSet) {
        reviewListenerSet = new Set();
        this.reviewSettledListeners.set(goalId, reviewListenerSet);
      }
      reviewListenerSet.add(onReviewSettled);
      const unsubReview = () => {
        const set = this.reviewSettledListeners.get(goalId);
        if (!set) return;
        set.delete(onReviewSettled);
        if (set.size === 0) this.reviewSettledListeners.delete(goalId);
      };
      const unsub = this.db.onEvent((ev) => {
        const cur = snapshot();
        if (ev.runId && cur.g.linkedRunId && ev.runId !== cur.g.linkedRunId) return;
        if (cur.done) finish("event");
      });
      const timer = setTimeout(() => {
        const cur = snapshot();
        if (cur.done) {
          finish("event");
          return;
        }
        if (isWaitedReviewActive()) {
          finish("fallback_interval");
          return;
        }
        const runId = cur.g.linkedRunId;
        if (runId && !this.orchestrator.isRunActiveInMemory(runId)) {
          this.orchestrator.reconcileRunStatus(runId);
          finish("run_inactive");
          return;
        }
        finish("fallback_interval");
      }, Math.max(50, fallbackIntervalMs));
      timer.unref?.();
      signal?.addEventListener("abort", onAbort, { once: true });
      if (signal?.aborted) onAbort();
      else if (snapshot().done) finish("event");
    });
  }
}

interface CoordinatorFailure {
  source: GoalProgressSource;
  summary?: string;
  criteriaResults: CriterionEvaluation[];
  claimedAt?: number;
}

interface ExplicitBlocker {
  summary: string;
  remediation: string[];
  /** An open blocking escalation already raised by a blocked task; reused instead of creating another. */
  escalationId: string | null;
  tier1Id: string | null;
  /** The lead ended its turn waiting on answers to its own questions; they are already tracked, so no escalation is raised. */
  waitingOnUser?: boolean;
}

function hasClaimProvenance(lp: GoalLiveProgress): boolean {
  return lp.goalVersion !== undefined || lp.runId !== undefined || lp.reviewCycle !== undefined;
}

/**
 * The goal's canonical evidence directory (created when possible), or null when it is not a safe segment or a
 * path component is not a real directory (e.g. a symlink). A rejected path is never advertised.
 */
function goalEvidenceDirOrNull(goal: GoalRecord, storage: StoragePaths = legacyStoragePaths): string | null {
  return storage.ensureGoalEvidenceDir({
    repoRoot: goal.repoRoot,
    id: goal.id,
    chatSessionId: goal.chatSessionId,
    linkedRunId: goal.linkedRunId,
  });
}

/** The Tier 1 assignment for a goal revision: its title line and full objective (criteria, non-goals, evidence dir). */
function goalRunObjective(g: GoalRecord, storage: StoragePaths = legacyStoragePaths): { title: string; objective: string } {
  const title = `Goal ${g.id} v${g.version}: ${g.title}`;
  const criteriaSummary = g.criteria
    .map((c) => `- [${c.id}] (${c.kind}${c.required ? "*" : ""}) ${c.description}${c.command ? ` [cmd: ${c.command}]` : ""}`)
    .join("\n");
  const objective = [
    title,
    g.description,
    "",
    "Acceptance Criteria:",
    criteriaSummary,
    ...(g.nonGoals.length ? ["", "Non-Goals:", ...g.nonGoals.map((n) => `- ${n}`)] : []),
    ...evidenceDirLines(g, storage),
  ].join("\n");
  return { title, objective };
}

function evidenceDirLines(goal: GoalRecord, storage: StoragePaths = legacyStoragePaths): string[] {
  const dir = goalEvidenceDirOrNull(goal, storage);
  return dir
    ? ["", `Goal Evidence Directory: ${dir} (env HARNESS_GOAL_EVIDENCE_DIR). Write verification evidence for this goal there.`]
    : [];
}

function blockerDetail(blocker: ExplicitBlocker): string {
  const remediation = blocker.remediation.length ? `; remediation: ${blocker.remediation.join("; ")}` : "";
  return `blocked: ${blocker.summary}${remediation}`.slice(0, 300);
}

/**
 * Resolves a Director read path (repo-relative, absolute, or ~/) to its canonical target. Maps legacy
 * harness data paths through the storage module, then enforces the storage Director read policy (refusing
 * `.git`, task worktrees, scratch checkouts, and harness-internal state).
 */
export function resolveDirectorReadablePath(
  repoRoot: string,
  rawPath: string,
  opts?: { storage?: StoragePaths; owner?: OwnerRef },
): { target: string; inRepo: boolean; display: string } {
  const storage = opts?.storage ?? legacyStoragePaths;
  const root = realpathSync(repoRoot);
  const mapped = storage.resolveLegacyPath(repoRoot, rawPath, opts?.owner);
  const candidate =
    mapped ??
    (rawPath === "~"
      ? homedir()
      : rawPath.startsWith("~/")
        ? resolve(homedir(), rawPath.slice(2))
        : resolve(root, rawPath));
  if (!storage.directorReadPolicy(root, candidate).ok) {
    throw REJECTIONS.directorProtectedRead(rawPath);
  }
  const target = realpathSync(candidate);
  if (!storage.directorReadPolicy(root, target).ok) {
    throw REJECTIONS.directorProtectedRead(rawPath);
  }
  const relToRepo = relative(root, target);
  const inRepo = relToRepo !== ".." && !relToRepo.startsWith(`..${sep}`) && !isAbsolute(relToRepo);
  const isStoragePath =
    storage.layout === "data-dir" &&
    (mapped !== null || storage.resolveLegacyPath(repoRoot, target, opts?.owner) !== null);
  return { target, inRepo, display: isStoragePath || !inRepo ? target : relToRepo };
}

/** System prompt for the independent read-only Done-Reviewer session. */
export function buildReviewerSystemPrompt(): string {
  return (
    "You are an independent read-only Done-Reviewer operating in a disposable verification checkout of the target branch. Inspect the implementation, diffs, and verification evidence for each required criterion — you may run tests, linters, git diff, rg, sg, or tmux checks freely to verify behavior, but never edit tracked repository code or delegate. Call submit_review_verdict if available, or return the requested JSON verdict with concrete sources for every required criterion. " +
    "The review has a hard 10-minute wall-clock limit. Submit as soon as every required criterion has evidence; a changes_requested verdict with partial evidence is better than none."
  );
}

/** goal_accept evidence: a readable regular file or directory under the same policy as read_file. */
export function resolveDirectorEvidencePath(
  repoRoot: string,
  rawPath: string,
  opts?: { storage?: StoragePaths; owner?: OwnerRef },
): GoalAcceptOverrideAudit["evidence"][number] {
  let target: string;
  try {
    ({ target } = resolveDirectorReadablePath(repoRoot, rawPath, opts));
  } catch (err) {
    const code = (err as NodeJS.ErrnoException).code;
    if (code === "ENOENT" || code === "ENOTDIR") throw new Error(`goal_accept evidence path does not exist: ${rawPath}`);
    throw new Error(`goal_accept evidence path refused: ${rawPath} (${err instanceof Error ? err.message : String(err)})`);
  }
  try {
    accessSync(target, constants.R_OK);
  } catch {
    throw new Error(`goal_accept evidence path is not readable: ${rawPath}`);
  }
  const st = statSync(target);
  if (!st.isFile() && !st.isDirectory()) throw new Error(`goal_accept evidence path must be a regular file or directory: ${rawPath}`);
  return {
    input: rawPath,
    canonicalPath: target,
    kind: st.isFile() ? "file" : "directory",
    ...(st.isFile() ? { sizeBytes: st.size } : {}),
    mtimeMs: st.mtimeMs,
  };
}

const REVIEWER_VERDICTS = ["approved", "changes_requested", "escalate_human"];
/** Reviewer sessions per review: a completed run without a usable verdict is retried in a fresh session. */
const REVIEWER_VERDICT_ATTEMPTS = 2;
/** Context utilization ratio at which the runtime steers the Done-Reviewer to submit its verdict. */
const REVIEWER_CONTEXT_NUDGE_RATIO = 0.70;

function classifyReviewerStopReason(input: {
  submitted: boolean;
  timedOut: boolean;
  aborted: boolean;
  runErrMsg: string | null;
  res: { stopReason?: string } | null;
}): ReviewerStopReason {
  if (input.submitted) return "submitted";
  if (input.aborted) return "cancelled";
  if (input.timedOut) return "timeout";
  if (input.runErrMsg) return "crash";
  const raw = input.res?.stopReason;
  if (raw === "cancelled") return "cancelled";
  if (raw === "quota_paused") return "quota_paused";
  if (raw === "rollover_requested" || raw === "context_limit") return "context_limit";
  if (raw === "max_turns") return "max_turns";
  if (raw === "completed") return "end_turn_without_verdict";
  if (raw === "error") return "crash";
  return "crash";
}

function isPlainObject(v: unknown): v is Record<string, unknown> {
  return v !== null && typeof v === "object" && !Array.isArray(v);
}

function validateCriterionEvaluation(raw: unknown, index: number): { value: CriterionEvaluation } | { error: string } {
  if (!isPlainObject(raw)) {
    return {
      error: `criteriaResults[${index}] must be an object (got ${raw === null ? "null" : Array.isArray(raw) ? "array" : typeof raw})`,
    };
  }
  const id = raw.criterionId !== undefined ? raw.criterionId : raw.criterion_id;
  if (typeof id !== "string" || !id.trim()) {
    return { error: `criteriaResults[${index}].criterionId must be a non-empty string` };
  }
  if (typeof raw.passed !== "boolean") {
    return {
      error: `criteriaResults[${index}].passed must be a boolean (got ${raw.passed === undefined ? "missing" : raw.passed === null ? "null" : typeof raw.passed})`,
    };
  }
  if (typeof raw.evidence !== "string") {
    return {
      error: `criteriaResults[${index}].evidence must be a string (got ${raw.evidence === undefined ? "missing" : raw.evidence === null ? "null" : typeof raw.evidence})`,
    };
  }
  if (raw.remediation !== undefined && typeof raw.remediation !== "string") {
    return {
      error: `criteriaResults[${index}].remediation must be a string when provided (got ${raw.remediation === null ? "null" : typeof raw.remediation})`,
    };
  }
  return {
    value: {
      criterionId: id.trim(),
      passed: raw.passed,
      evidence: raw.evidence,
      ...(typeof raw.remediation === "string" ? { remediation: raw.remediation } : {}),
    },
  };
}

/** Validates and normalizes one reviewer criterion result (snake_case aliases, strict boolean `passed` and string `evidence`). */
export function normalizeCriterionEvaluation(raw: unknown): CriterionEvaluation | null {
  const res = validateCriterionEvaluation(raw, 0);
  return "value" in res ? res.value : null;
}

function validateReviewerVerdict<T extends { verdict?: unknown }>(raw: unknown): { value: T } | { error: string } {
  if (!isPlainObject(raw)) {
    return {
      error: `verdict payload must be a JSON object (got ${raw === null ? "null" : Array.isArray(raw) ? "array" : typeof raw})`,
    };
  }
  let obj = raw;
  if (typeof obj.verdict !== "string") {
    const inner = isPlainObject(obj.review) ? obj.review : isPlainObject(obj.result) ? obj.result : null;
    if (!inner) {
      return { error: 'missing string field "verdict" (expected approved | changes_requested | escalate_human)' };
    }
    obj = inner;
  }
  const verdict = typeof obj.verdict === "string" ? obj.verdict.trim() : "";
  if (!REVIEWER_VERDICTS.includes(verdict)) {
    return { error: `invalid verdict ${JSON.stringify(verdict)} (expected approved | changes_requested | escalate_human)` };
  }
  const { criteria_results, blocking_issues, ...rest } = obj;
  const criteria = rest.criteriaResults !== undefined ? rest.criteriaResults : criteria_results;
  if (!Array.isArray(criteria)) {
    return {
      error: `criteriaResults must be an array (got ${criteria === undefined ? "missing" : criteria === null ? "null" : typeof criteria})`,
    };
  }
  const normalizedCriteria: CriterionEvaluation[] = [];
  for (let i = 0; i < criteria.length; i++) {
    const item = validateCriterionEvaluation(criteria[i], i);
    if ("error" in item) return { error: item.error };
    normalizedCriteria.push(item.value);
  }
  const issues = rest.blockingIssues !== undefined ? rest.blockingIssues : blocking_issues;
  let normalizedIssues: string[] | undefined;
  if (issues !== undefined) {
    if (!Array.isArray(issues)) {
      return {
        error: `blockingIssues must be an array of strings when provided (got ${issues === null ? "null" : typeof issues})`,
      };
    }
    for (let i = 0; i < issues.length; i++) {
      if (typeof issues[i] !== "string") {
        return { error: `blockingIssues[${i}] must be a string (got ${issues[i] === null ? "null" : typeof issues[i]})` };
      }
    }
    normalizedIssues = issues as string[];
  }
  if (typeof rest.summary !== "string" || !rest.summary.trim()) {
    return {
      error: `summary must be a non-empty string (got ${rest.summary === undefined ? "missing" : rest.summary === null ? "null" : typeof rest.summary === "string" ? "empty string" : typeof rest.summary})`,
    };
  }
  const out: Record<string, unknown> = {
    ...rest,
    verdict,
    criteriaResults: normalizedCriteria,
    summary: rest.summary,
  };
  if (normalizedIssues !== undefined) out.blockingIssues = normalizedIssues;
  return { value: out as T };
}

/**
 * Strictly validates and normalizes a reviewer verdict: unwraps one `{ review }` / `{ result }` level, accepts
 * snake_case aliases, requires a known verdict, a valid `criteriaResults` array (each item having non-empty string
 * `criterionId`, boolean `passed`, and string `evidence`), optional string[] `blockingIssues`, and non-empty `summary`.
 */
export function normalizeReviewerVerdict<T extends { verdict?: unknown }>(raw: unknown): T | null {
  const res = validateReviewerVerdict<T>(raw);
  return "value" in res ? res.value : null;
}

const VERDICT_SCAN_BYTES = 256 * 1024;
const VERDICT_SCAN_MAX_STARTS = 512;

/** End index of the balanced `{...}` object starting at `start` (string-aware), or -1. */
function balancedObjectEnd(text: string, start: number): number {
  let depth = 0;
  let inString = false;
  let escaped = false;
  for (let i = start; i < text.length; i++) {
    const ch = text[i]!;
    if (inString) {
      if (escaped) escaped = false;
      else if (ch === "\\") escaped = true;
      else if (ch === '"') inString = false;
      continue;
    }
    if (ch === '"') inString = true;
    else if (ch === "{") depth++;
    else if (ch === "}") {
      depth--;
      if (depth === 0) return i;
    }
  }
  return -1;
}

/** Explains why `normalizeReviewerVerdict` rejected a value, for tool errors and retry diagnostics. */
export function describeReviewerVerdictError(raw: unknown): string {
  const res = validateReviewerVerdict(raw);
  return "error" in res
    ? res.error
    : "verdict must be approved | changes_requested | escalate_human, with criteriaResults[{criterionId, passed, evidence}] and non-empty summary";
}

/** Explains why `parseReviewerVerdictJson` could not extract a valid verdict from reviewer text. */
function describeReviewerTextParseError(text: string): string | null {
  const fences = [...text.matchAll(/```(?:json)?[ \t]*\r?\n?([\s\S]*?)```/gi)];
  let lastErr: string | null = null;
  for (let i = fences.length - 1; i >= 0; i--) {
    try {
      const parsed = JSON.parse(fences[i]![1]!.trim());
      if (!normalizeReviewerVerdict(parsed)) {
        return `fenced JSON rejected: ${describeReviewerVerdictError(parsed)}`;
      }
    } catch (e) {
      lastErr ??= `fenced JSON syntax error: ${e instanceof Error ? e.message : String(e)}`;
    }
  }
  if (lastErr) return lastErr;

  const tail = text.length > VERDICT_SCAN_BYTES ? text.slice(-VERDICT_SCAN_BYTES) : text;
  const lastVerdict = tail.lastIndexOf('"verdict"');
  if (lastVerdict === -1) return null;
  const start = tail.lastIndexOf("{", lastVerdict);
  if (start < 0) return 'found "verdict" without an enclosing JSON object';
  const end = balancedObjectEnd(tail, start);
  if (end < 0) return 'unterminated JSON object containing "verdict"';
  try {
    const parsed = JSON.parse(tail.slice(start, end + 1));
    if (!normalizeReviewerVerdict(parsed)) {
      return `inline JSON rejected: ${describeReviewerVerdictError(parsed)}`;
    }
  } catch (e) {
    return `inline JSON syntax error: ${e instanceof Error ? e.message : String(e)}`;
  }
  return null;
}

/**
 * Extracts a structured verdict from reviewer prose: the last fenced block holding a valid verdict, else a
 * right-to-left scan of `{` starts in the output tail. Each start begins its own string state, so a stray
 * quote or brace in earlier prose cannot hide the verdict object.
 */
export function parseReviewerVerdictJson<T extends { verdict?: unknown }>(text: string): T | null {
  const fences = [...text.matchAll(/```(?:json)?[ \t]*\r?\n?([\s\S]*?)```/gi)];
  for (let i = fences.length - 1; i >= 0; i--) {
    try {
      const parsed = normalizeReviewerVerdict<T>(JSON.parse(fences[i]![1]!.trim()));
      if (parsed) return parsed;
    } catch {
      // keep scanning earlier fences
    }
  }

  const tail = text.length > VERDICT_SCAN_BYTES ? text.slice(-VERDICT_SCAN_BYTES) : text;
  const lastVerdict = tail.lastIndexOf('"verdict"');
  if (lastVerdict === -1) return null;
  let visited = 0;
  for (let start = tail.lastIndexOf("{", lastVerdict); start >= 0 && visited < VERDICT_SCAN_MAX_STARTS; start = start > 0 ? tail.lastIndexOf("{", start - 1) : -1) {
    visited++;
    const end = balancedObjectEnd(tail, start);
    if (end < 0) continue;
    try {
      const parsed = normalizeReviewerVerdict<T>(JSON.parse(tail.slice(start, end + 1)));
      if (parsed) return parsed;
    } catch {
      // not JSON (e.g. a code snippet); keep scanning left
    }
  }
  return null;
}
