# pi-harness

CLI-first, daemonized **multi-agent coding harness** (a Director that talks to you, and autonomous lead threads that deliver goals) built on **Bun**, **`@earendil-works/pi`**, and **ACP (Agent Client Protocol)**.

## Architecture Highlights

- **Space**: `pi-harness space` (or `/space` in the TUI) opens the operator's persistent cross-project chat. Ask “Who is working on inventory?”, “Which sessions need me?”, or “Ask that Director for a progress report.” Open a result directly with `/sessions local:chat-1`; `/space` returns to the same conversation. See [Space tools and scope](docs/agent-model.md#space).
- **Tier 0 Interactive Director & Dynamic Goal Engine (`src/director/`, `src/goals/`)**:
  - Zero-arg `pi-harness` opens a persistent conversational chat to design, steer, and launch versioned **Goal Contracts** (`v1 → v2` mid-flight amendments without discarding unaffected work).
  - Run-until-done loop combining `$0`-token deterministic shell gates, **Independent Skeptical Done-Review** with mechanical anti-sycophancy validation, and diff-hash / oscillation circuit breakers.
- **Director, Lead Threads, Workers, and Subagents (`src/control-plane/`, [docs/agent-model.md](docs/agent-model.md))**:
  - **Tier 0 Director**: the operator's project session. It answers what it can, starts a lead thread per goal, forwards mid-flight user input to the lead as tracked requests, relays what leads report, and places work a lead sent back. The harness restates every unanswered question under each Director reply until it is answered.
  - **Tier 1 Lead thread**: owns one goal. It scopes and plans it (`update_plan`), then does the work itself in its own git worktree or delegates parts of it, and merges through the merge queue. It triages forwarded requests (`triage_request`: accept, delegate, answer, or decline as out of scope), asks the user through the Director (`ask_user`), and sends out-of-scope work back (`route_to_director`). When its turn ends, the harness checks the plan, the request ledger, child tasks, git, and the reported criteria, and reopens the turn while anything is open.
  - **Tier 2 Workers**: started by a lead for slices that can run in parallel. Each owns an isolated git worktree and write scopes, may start subagents, rolls over cleanly at 78% context by default (`rollover.workerThreshold`), and integrates via a deterministic **Bors-style bisecting merge queue**.
  - **Tier 3 Subagents**: `research`, `plan`, `execute`, and `verify` tasks inside their parent's worktree. They compact context in place, return pass-by-reference artifacts and a compact summary, and are never pushed to hand back partial work because of size.
  - Lead threads perform **Clean Relay Rollovers** at 72% context utilization by default (`rollover.orchestratorThreshold`), hydrated from SQLite (task tree, plan, open requests), the Anchored Handoff, and the `query_predecessor` Seance.
- **ACP-First External CLIs + Native `pi` Lane (`src/runners/`)**:
  - Manage your own CLIs & subscription auth out of band (`claude-agent-acp`, `codex-acp`, `gemini --acp`, `opencode acp`, `amp --acp`, `agy acp`, or custom ACP CLIs configured live in `/settings`).
  - Implements verified per-adapter ACP shims (`src/runners/acp-shims.ts`), live `usage_update` rollover telemetry, passive quota harvesting, and universal Harness MCP tool bridging (`src/runners/mcp-bridge.ts`).
- **Curated Knowledge Base & Cross-Run Coordination (`src/kb/`, `src/control-plane/db.ts`)**:
  - `bun:sqlite` FTS5 BM25 2-stage discovery + `$0`-token `git diff` staleness pre-check for Maintainer GC.
  - Repo-scoped write leases, versioned single-writer shared contracts, target-branch-serialized merge queues, and DFS deadlock detection for bounded peer requests.
- **Model catalog** (`src/catalog/`)
  - The catalog combines routes from enabled profiles with models.dev, OpenRouter, and LiteLLM metadata to select current coding models. The CLI, picker, and automatic selection share one ranking from fresh Vals Terminal-Bench 4.0 results. Eligible models without a comparable measurement remain available with no rank. [Ranking evidence and offline reproduction](docs/model-catalog-ranking.md)
- **Native Quota Endpoint (`proto/quota.proto`, `src/gen/quota_pb.ts`, `src/quota/`)**:
  - Generated directly via `@bufbuild/protoc-gen-es` (`bun run proto:gen`). Models shared vs. separate multi-window quota buckets (e.g., Antigravity Gemini vs. Opus 5.5, Claude 5h ∩ 7d ∩ 7d-Opus, Copilot multipliers, API spend caps) merged with passive ACP rate-limit signals.
- **Native-Scrollback TUI Primitives & Zero-Port Remote Daemon (`src/tui/primitives/`, `src/daemon/`)**:
  - Persistent `harnessd` survives terminal close; thin `@earendil-works/pi-tui` (`TuiMainScreen`) client renders width-safe, memoized native-scrollback cards (`< 4ms` daemon handshake, `< 0.02ms`/frame memoized redraws) and attaches remotely over `ssh://host`.
  - One work view: `Ctrl+G` (or `/work`) opens the goal & agent tree, each goal with the agents working on it nested by parent. It shows active and blocked items by default; `a` shows all work. Anything that needs you is asked in the Director chat, not in a separate inbox.
  - Other overlays: `/model` (searchable tabular catalog), `/effort`, `/quota`, `/kb`, `/settings` (`Ctrl+,`), `Ctrl+C`/`Ctrl+D` clean exit, and `Ctrl+]` tmux-style detach.

## Install

```bash
sh install.sh                 # clean host: pinned Bun, locked deps, launcher; re-run to update
~/.local/bin/pi-harness --help
```

This stages a checksum-verified upstream Bun and the frozen `bun.lock` dependencies under `~/.pi-harness/install`, so no global Bun, Node or Python is needed. Prerequisites, layout, platform support (Code Mode is macOS-only), update steps and the Nix/mise/pixi comparison: [docs/runtime-install.md](docs/runtime-install.md).

## Quick Start (development checkout)

```bash
bun install
bun run proto:gen
bun test

# Launch Tier 0 Interactive Director Chat (auto-spawns detached harnessd)
bun run start

# Sync live model catalog (latest per family across enabled CLIs)
bun run src/cli.ts models sync

# Launch or attach to an autonomous run directly (local or over SSH)
bun run src/cli.ts run "Implement OAuth token refresh locking"
bun run src/cli.ts attach <run-id>
bun run src/cli.ts attach <run-id> --remote ssh://devbox

# Inspect or clean stale worktrees
bun run src/cli.ts worktrees list
bun run src/cli.ts worktrees clean

# Preview storage migration from legacy <repo>/.harness directories
bun run src/cli.ts migrate-storage --dry-run

# Inspect the daemon and its effective settings
bun run src/cli.ts daemon status

# Resume a stopped or paused run
bun run src/cli.ts resume <run-id> --message "continue with the review fixes"
```

## Configuration and Storage

`pi-harness` reads global settings from `~/.pi-harness/config.json` (or `$PI_HARNESS_HOME/config.json`) with an optional repository overlay in `.pi-harness.json`. Most edits to the global file apply live without restarting the daemon, and `pi-harness daemon status` reports effective limits, external MCP servers, and config warnings.

New harness-owned data (goal evidence, run artifacts, notes, worker worktrees, and verification scratch checkouts) is stored outside repositories under `<storage.dataDir>/projects/<basename>-<12hex>/` (default `~/.pi-harness/data`). Upgrades from the legacy in-repo `.harness` layout migrate completed units automatically at daemon start, while existing worktrees and deferred units of unfinished goals stay in place until they finish or are swept; preview the plan with `pi-harness migrate-storage --dry-run`.

See [docs/configuration.md](docs/configuration.md) for the storage layout, migration, known limits, configuration keys, defaults, extra read and write roots, live reload, CLI commands, and Director tools.

## Optional Quota Endpoint Configuration (`~/.pi-harness/config.json`)

```json
{
  "quotaEndpoint": {
    "url": "http://127.0.0.1:9090/v1/quota",
    "headers": { "Authorization": "Bearer ${QUOTA_TOKEN}" },
    "pollIntervalSec": 60,
    "format": "protojson"
  }
}
```

See [`proto/quota.proto`](./proto/quota.proto) for the complete Protobuf v3 / ProtoJSON schema. Other configuration keys are documented in [docs/configuration.md](docs/configuration.md).
