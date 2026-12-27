# FluxDAG v2.0 — Universal Dynamic DAG Swarm Engine & MCP Control Plane

[![Python 3.10+](https://img.shields.io/badge/python-3.10%2B-3776AB?logo=python&logoColor=white)](https://www.python.org/)
[![Zero Dependencies](https://img.shields.io/badge/dependencies-0%20runtime%20(stdlib)-34d399)](pyproject.toml)
[![MCP 2025-03-26](https://img.shields.io/badge/MCP-2025--03--26%20%7C%20stdio%20%2B%20HTTP-38bdf8)](fluxdag/mcp_server.py)
[![Tests](https://img.shields.io/badge/pytest-21%20passed-22c55e)](tests/)
[![License: MIT](https://img.shields.io/badge/License-MIT-slate)](LICENSE)

**FluxDAG v2.0** is a **zero-runtime-dependency** (Python 3.10+ stdlib only) **Antigravity-Swarm-grade multi-agent DAG coordinator** and **real-time visual Mission Control plane**. It plugs into **Antigravity**, **OpenAI Codex CLI**, **Claude Code**, and **Cursor** over **stdio MCP** or **Streamable HTTP `/mcp`**.

Instead of letting multi-agent loops collapse into $O(N^2)$ group-chat broadcast transcripts and static pipelines, FluxDAG coordinates agents across a **self-rewriting Directed Acyclic Graph (DAG)** with **isolated `git worktree` branches**, **TTL + file-glob leases**, **$\le 300$-token CIB handoff contracts**, **shared `@mention` messaging**, and **retry-budgeted `Diagnose → Patch → Retest` failure recovery**.

---

## Live Mission Control Screenshots

### 1. Multi-Team 8-Layer Swarm & CIB Handoff Inspector
![FluxDAG v2.0 Live Mission Control showing an 8-layer multi-team Codex swarm coordinating miniq with arched skip-edges and CIB Inspector Drawer](docs/assets/fluxdag_v2_mission_control.jpg)

*A real 8-layer multi-team Codex swarm (`miniq` fault-tolerant distributed task queue: `proto_v1` → 3 reviewers → `proto_v2` → `store` → `broker` → `worker` → `cli` → `chaos`) running live via Streamable HTTP MCP. **Solid green arrows** show delivered CIB handoffs with midpoint token pills (`32t`, `42t`, `39t`, `37t`), arched skip-edges keep intermediate cards clear, dashed amber arcs trace `@mention` board coordination, and the **Slide-Over Inspector Drawer** displays exactly what `cli` received from previous agents, its confidence bar, files changed (`client.py`), and what it passed to `chaos`.*

### 2. Live TDAG Failure Recovery (`Diagnose → Patch → Retest`)
![FluxDAG v2.0 live TDAG failure recovery splitting chaos into chaos__diagnose, chaos__patch, and pulsing chaos__retest](docs/assets/fluxdag_v2_tdag_recovery.jpg)

*When `chaos` fails, FluxDAG dynamically rewrites the DAG into `chaos__diagnose` → `chaos__patch` → `chaos__retest` with **violet dashed recovery edges**. The active **`chaos__retest`** node pulses with an animated **dashed cyan arrow + moving light packet** (`39t`) and live elapsed timer in the floating **Now Working** bar, while the Inspector Drawer captures the exact failure trace and diagnosis passed downstream.*

---

## Why FluxDAG v2.0?

| Problem in Typical Multi-Agent Loops | How FluxDAG v2.0 Solves It |
| :--- | :--- |
| **$O(N^2)$ Token Bloat** from replaying full transcripts | **CIB Handoff Contracts** cap every edge handoff at $\le 300$ tokens (`1,200` chars) with structured `summary`, `files_changed`, and `artifact_ids`. |
| **Parallel Agents Overwriting Each Other** | **Real `git worktree` Isolation** (`workspace_mode="worktree"`) gives every parallel worker its own branch and **fails closed** (`git merge --abort`) on conflicts. |
| **Silent Races on Shared Files** | **TTL + `file:` Glob Leases** (e.g., `file:src/api/*` blocks `file:src/api/auth.py`) enforced atomically inside **SQLite WAL**. |
| **Static Pipelines Breaking on First Test Failure** | **TDAG `split_node` Recovery** dynamically rewrites any failed node into `Diagnose → Patch → Retest` within its retry budget. |
| **Blind Black-Box Execution** | **Live SSE Mission Control UI** shows exactly what each agent is working on right now (`current_activity`), solid vs animated dashed flow arrows, clickable edges, and a step-by-step **Flow** trace rail. |
| **Locked to One Coding App** | **Dual-Transport MCP Server** (stdio + Streamable HTTP `/mcp`) with a universal installer for Antigravity, Codex CLI, Claude Code, and Cursor. |

---

## Core Features

- **Dynamic DAG & Sharding (`fluxdag/graph.py`):** Cycle-checked mutable DAG with topological layers, dynamic parallel sharding (`<base>-1..k` wired to upstream deps and optional downstream barriers), consensus short-circuit pruning, and retry-budgeted `split_node` recovery on **any** operator.
- **Complexity-Aware 4-Topology Router (`fluxdag/router.py`):** Routes goals to `FAST_PATH`, `PIPELINE`, `PARALLEL_DAG`, or `HYBRID_DAG` using provider-agnostic tiers (`fast` | `balanced` | `reasoning`), plus `build_custom_dag()` for arbitrary host-defined DAGs.
- **SQLite WAL Multi-Process Store (`fluxdag/store.py`):** Concurrent-safe persistence across `runs`, `artifacts`, `leases`, `messages`, `workers`, and `events` (with safe schema migrations and **JSONL trace export** via `export_trace_jsonl`).
- **Shared `@mention` Message Board:** Public coordination stream (`brief`, `update`, `handoff`, `question`, `blocker`, `decision`, `system`) with automatic `@mention` extraction and unread polling.
- **Worker Roster & Lifecycle:** Tracks `waiting`, `working`, `done`, `failed`, `stopped`, and `killed` workers with live `current_activity` heartbeats, `switch_model`, and `kill_worker`.
- **Real `git worktree` Manager (`fluxdag/worktree.py`):** Creates isolated worktrees under `.fluxdag/worktrees/` (auto-excluded via `.git/info/exclude`), diffs, commits (with fallback local git identity), lands cleanly with `git merge --no-ff`, and **aborts cleanly** on merge conflicts.
- **Pluggable Real Worker Adapters (`fluxdag/adapters.py`):**
  - `codex` — OpenAI Codex CLI (`codex exec -s workspace-write --skip-git-repo-check --json -C <ws> -`), streaming live JSONL tool/edit activity and real token counts with auto `CODEX_HOME` detection.
  - `codex_resume` — Resumes the user's latest authenticated Codex session (`codex exec resume --last --skip-git-repo-check --json -`).
  - `claude` — Anthropic Claude Code CLI (`claude -p --output-format json --permission-mode acceptEdits`).
  - `openai` — Stdlib OpenAI-compatible HTTP adapter (OpenAI, Gemini, Ollama, vLLM, OpenRouter).
  - `shell` — Real subprocess execution (ideal for `VERIFY` nodes running `unittest`/`pytest`/`ruff`).
  - `mock` — Deterministic offline adapter (clearly tagged `simulated=True`) for fast unit tests and animated UI demos.
- **Live SSE Mission Control UI (`fluxdag/board_ui.html` + `fluxdag/live_board.py`):**
  - Dynamic non-overlapping `viewBox` layout with smooth pan/zoom and arched skip-edges.
  - Distinct arrow semantics: **solid green** (coordinated/delivered), **animated dashed cyan + moving light packet** (coordinating now), **dotted slate** (queued), **animated dashed violet** (TDAG recovery), **dashed amber arcs** (`@mention` board links).
  - Hover tooltips & clickable arrows opening the **Flow Handoff Inspector Drawer**.
  - 4 right-rail tabs: **`Flow`** (step-by-step trace), **`Agents`** (working/queued/finished + `Land`/`Kill`), **`Board`** (live `@mention` chat), **`Files`** (TTL leases + collapsible SHA-256 artifacts).
  - One-click **`↻ Refresh`**, **`Reset`**, **`Connect App`** (live port-aware config generator), and **`+ New Swarm`** (3 animated presets + custom goal + Workspace Directory input).
- **Dual-Transport MCP Server (`fluxdag/mcp_server.py`):** Speaks both **stdio** (NDJSON + Content-Length) and **Streamable HTTP `POST /mcp`** (`2025-03-26` and `2024-11-05`), exposing **14 tools**, **3 resources**, and **2 prompts**.

---

## How to Activate & Connect

### 1. Start the Mission Control + Streamable HTTP MCP Server
```bash
git clone https://github.com/muvva-krishna/fluxDAG-swarm-agents.git
cd fluxDAG-swarm-agents

# Start live UI + HTTP MCP server (zero pip installs needed)
PYTHONPATH=. python3 -m fluxdag.cli serve --host 127.0.0.1 --port 5898 --db ".fluxdag/fluxdag.db"
```
- **Mission Control UI:** `http://127.0.0.1:5898`
- **Streamable HTTP MCP endpoint:** `http://127.0.0.1:5898/mcp`

*(Optional global CLI install so you can run `fluxdag serve --port 5898` from any folder:)*
```bash
uv tool install --editable .
```

### 2. Connect Your AI Coding App

While the server is running, connect any client to `http://127.0.0.1:5898/mcp` (or use `fluxdag install <target> --http http://127.0.0.1:5898/mcp --apply` to merge config files automatically):

- **OpenAI Codex CLI** (`~/.codex/config.toml`):
  ```bash
  codex mcp add fluxdag --url http://127.0.0.1:5898/mcp
  # Optional: drop FluxDAG coordination instructions into your repo
  cp integrations/AGENTS_SNIPPET.md /path/to/your-repo/AGENTS.md
  ```
- **Antigravity** (**Additional Options (`...`) → MCP Servers → Raw Config**, edits `~/.gemini/config/mcp_config.json`):
  ```json
  {
    "mcpServers": {
      "fluxdag": { "url": "http://127.0.0.1:5898/mcp" }
    }
  }
  ```
- **Claude Code:**
  ```bash
  claude mcp add --transport http fluxdag http://127.0.0.1:5898/mcp
  ```
- **Cursor** (`.cursor/mcp.json`):
  ```json
  {
    "mcpServers": {
      "fluxdag": { "url": "http://127.0.0.1:5898/mcp" }
    }
  }
  ```

*(Prefer zero-server **stdio** mode? Run `fluxdag install <antigravity|claude|codex|cursor>` without `--http` to print the stdio config.)*

### 3. Two Ways to Run a Swarm
- **Host-Driven MCP Swarm Mode (Recommended):** Open Codex, Antigravity, Claude Code, or Cursor and ask it to coordinate a task with the `fluxdag` MCP server (e.g., *"Use the `fluxdag` MCP server to design, shard into isolated worktrees, verify, and recover on failure"*). Mission Control automatically locks onto the new run and animates every agent and arrow live.
- **Autonomous Mode (from UI or CLI):** Click **`+ New Swarm`** in the UI (set **Adapter** + **Workspace Directory**), or run:
  ```bash
  python3 -m fluxdag.cli run "Build and verify a thread-safe LRU cache" --adapter codex --worktree --workspace /path/to/repo
  ```

---

## How It Was Built (Architecture)

```mermaid
flowchart LR
    HOST["Antigravity / Codex CLI / Claude Code / Cursor"] -->|"stdio MCP or HTTP /mcp"| MCP["Dual-Transport MCP Server\n(14 tools · 3 resources · 2 prompts)"]
    UI["Mission Control UI\n(fluxdag/board_ui.html)"] <-->|"SSE /api/events + REST"| HTTP["live_board.py\n(ThreadingHTTPServer)"]
    MCP --> ENG["SwarmEngine\n(fluxdag/engine.py)"]
    HTTP --> ENG
    ENG --> DB["SQLite WAL Store\n(runs · DAG · board · leases · artifacts · workers · events)"]
    ENG --> WT["WorktreeManager\n(git worktree · diff · fail-closed merge)"]
    ENG --> AD["Worker Adapters\ncodex · codex_resume · claude · openai · shell · mock"]
```

### Codebase Map

| File | Responsibility |
| :--- | :--- |
| [`fluxdag/models.py`](fluxdag/models.py) | Typed dataclasses & enums (`DAGNode`, `DAGEdge`, `HandoffContract`, `BoardMessage`, `WorkerRecord`, `LeaseRecord`, `SwarmRun`) |
| [`fluxdag/graph.py`](fluxdag/graph.py) | `DynamicDAG`: cycle detection, topological layers, `shard_node`, retry-budgeted `split_node`, pruning & short-circuiting |
| [`fluxdag/router.py`](fluxdag/router.py) | `ComplexityRouter`: 4 reachable topologies (`FAST_PATH`, `PIPELINE`, `PARALLEL_DAG`, `HYBRID_DAG`) + `build_custom_dag` |
| [`fluxdag/store.py`](fluxdag/store.py) | `SwarmStore`: multi-process SQLite WAL persistence, auto-migrations, `@mention` board, TTL/glob leases, JSONL trace export |
| [`fluxdag/blackboard.py`](fluxdag/blackboard.py) | Shared `keys_conflict()` glob/path collision matcher, `LeaseError`, and in-memory `VersionedBlackboard` |
| [`fluxdag/worktree.py`](fluxdag/worktree.py) | `WorktreeManager`: real `git worktree` create/diff/commit, fail-closed merge conflict abort, cleanup |
| [`fluxdag/adapters.py`](fluxdag/adapters.py) | `ShellAdapter`, `CodexCLIAdapter` (JSONL live stream + `codex_resume` + `CODEX_HOME` auto-detect), `ClaudeCLIAdapter`, `OpenAICompatAdapter`, `MockAdapter` |
| [`fluxdag/engine.py`](fluxdag/engine.py) | `SwarmEngine`: unified host-swarm & autonomous coordinator, SSE event pub/sub, `reset_all`, activity heartbeats |
| [`fluxdag/mcp_server.py`](fluxdag/mcp_server.py) | Stdio & Streamable HTTP JSON-RPC 2.0 MCP server (14 tools, 3 resources, 2 prompts) |
| [`fluxdag/live_board.py`](fluxdag/live_board.py) | Stdlib HTTP server serving UI (live reload), REST APIs, SSE `/api/events`, and `/mcp` |
| [`fluxdag/board_ui.html`](fluxdag/board_ui.html) | Self-contained dark-mode Mission Control UI with dynamic SVG layout, animated Bezier flows, Flow rail & drawers |
| [`fluxdag/installer.py`](fluxdag/installer.py) | Config generator & safe JSON/TOML merger for Antigravity, Claude Code, Codex CLI, and Cursor |
| [`fluxdag/benchmark.py`](fluxdag/benchmark.py) | Reproducible local temp-git-repo benchmark harness with real worktrees & `ShellAdapter` tests |
| [`fluxdag/cli.py`](fluxdag/cli.py) | Unified CLI: `init`, `serve`, `mcp`, `run`, `status`, `install`, `benchmark`, `demo` |

### MCP Tools Reference (14 Tools)

| Tool | Purpose |
| :--- | :--- |
| `fluxdag_create_swarm` | Create an auto-routed or custom DAG swarm run |
| `fluxdag_shard_task` | Dynamically fan out `<base>-1..k` parallel shard nodes |
| `fluxdag_next_ready` | Fetch ready nodes with CIB predecessor contracts & `@mentions` |
| `fluxdag_start_node` | Acquire TTL/glob leases, create git worktree, set initial `activity` |
| `fluxdag_complete_node` | Commit artifact, emit CIB contracts, optionally land worktree & prune consensus siblings |
| `fluxdag_fail_node` | Mark failed and trigger TDAG `split_node` (`Diagnose → Patch → Retest`) |
| `fluxdag_board_post` / `fluxdag_board_read` | Post & poll shared `@mention` Message Board entries |
| `fluxdag_blackboard` | Commit, read, or list versioned SHA-256 artifacts |
| `fluxdag_lease` | Acquire, release, or list TTL-bound exact & `file:` glob leases |
| `fluxdag_worktree` | `diff`, fail-closed `land`, or `cleanup` an isolated git worktree |
| `fluxdag_worker_control` | `switch_model`, live activity `heartbeat`, or `kill` a worker |
| `fluxdag_run_autonomous` | Run a DAG end-to-end via `mock`, `shell`, `codex`, `claude`, or `openai` |
| `fluxdag_swarm_status` | Full live snapshot of DAG, workers, worktrees, board, leases, metrics & events |

**MCP Resources:** `fluxdag://swarm/current` · `fluxdag://board/messages` · `fluxdag://blackboard/artifacts`  
**MCP Prompts:** `swarm-coordinator` · `swarm-worker`

### Research Foundations

Detailed notes live in [`docs/RESEARCH_AND_ARCHITECTURE_MAPPING.md`](docs/RESEARCH_AND_ARCHITECTURE_MAPPING.md) and [`docs/papers/`](docs/papers/):

- **`TDAG`** (`arXiv:2402.10178`) — Dynamic task decomposition & `split_node` failure recovery
- **`GPTSwarm`** (`arXiv:2402.16823`) & **`AFlow`** (`arXiv:2410.10762`) — Typed computational agentic DAGs & branch pruning
- **`DyLAN`** (`arXiv:2310.02170`) & **`MacNet`** (`arXiv:2406.07155`) — Contribution scoring, consensus early-stopping & frontier execution
- **`DAAO`** & **`AdaptOrch`** — Difficulty-aware topology routing & model tiering
- **`GoAgent`** (CIB) & **`Terrarium`** — $\le 300$-token information-bottleneck handoffs & lease-locked shared blackboard

---

## Reproducible Benchmark Results

Run locally with zero API keys:

```bash
python3 -m fluxdag.cli benchmark
```

```text
+-------------------------------+----------------+--------+-------+--------+-----+---------+----------+---------+----------+
| Scenario                      | Architecture   | Pass   | Nodes | Splits | WT  | CIB(B)  | Bcast(B) | Saved   | Time(ms) |
+-------------------------------+----------------+--------+-------+--------+-----+---------+----------+---------+----------+
| 1. Parallel Worktrees + Test  | FluxDAG v2.0   |  YES   |     4 |      0 |   2 |     260 |     4811 |   94.6% |    121.2 |
| 2. Real Test Fail + Recovery  | Static DAG     |   NO   |     1 |      0 |   0 |       0 |        0 |    0.0% |    129.6 |
| 2. Real Test Fail + Recovery  | FluxDAG v2.0   |  YES   |     5 |      1 |   0 |     235 |     2378 |   90.1% |    129.6 |
| 3. Simple Query Fast-Path     | FluxDAG v2.0   |  YES   |     1 |      0 |   0 |       0 |        0 |    0.0% |      4.4 |
+-------------------------------+----------------+--------+-------+--------+-----+---------+----------+---------+----------+
```

**Method & Scope Limits:** Scenarios 1–2 execute **real** `git worktree` isolation, commits, merges, and `ShellAdapter` Python test subprocesses inside temporary git repositories using deterministic edit handlers (zero API key required). `CIB(B)` vs `Bcast(B)` measures actual serialized handoff payload bytes exchanged on those runs rather than synthetic formulas. For live LLM agent quality evaluations, pass `--adapter codex|claude|openai` (or configure `FLUXDAG_BASE_URL`, `FLUXDAG_API_KEY`, and `FLUXDAG_MODEL` for `openai`).

---

## Development & Verification

```bash
# Run full test suite (21 tests: DAG/router, SQLite/leases, git worktrees, adapters, MCP/SSE/HTTP)
uv run --with pytest pytest -v

# Run reproducible local git-worktree + ShellAdapter benchmark
python3 -m fluxdag.cli benchmark

# Print client configs
python3 -m fluxdag.cli install antigravity
python3 -m fluxdag.cli install codex --http http://127.0.0.1:5898/mcp
```

## License

MIT
