# Three Setups for a Two-Model Coding Workflow

**Constraints this is built around**

- No API access for custom agents. Only the Codex free tier and a Google Plus account (Gemini CLI via Google login).
- You want the model to ask questions and get your confirmation **before** any code is written.
- You want one model to **review** the other.
- You want visibility: activity log, live status, how the agents interacted, notifications, and a harness check.
- Reliability matters more than automation.

**Core principle for all three setups:** keep *clarify and plan* interactive. A headless script cannot ask you questions, so automate only what happens after you confirm the plan.

**Role split used throughout**

| Role | Tool | Why |
|---|---|---|
| Planner / clarifier | Gemini CLI (interactive) | Runs your ask-until-confirmed skill; you stay in the loop |
| Coder | Codex CLI (`codex exec`) | Edits files, can resume its own session on retries |
| Reviewer | Gemini CLI (`gemini -p`, read-only) | A *different* model from the coder, so it catches different mistakes |
| Harness | pytest (tests written at plan time and locked) | Objective pass/fail |

---

## Setup 1: Manual-Gated, Tests-First (most reliable, near-zero tooling)

### What it is

No orchestrator. You run each step yourself, but the steps are fixed and every one is checkpointed in git. The "automation" is a few shell aliases.

### Flow

1. **Plan (interactive).** Open Gemini CLI, run your clarification skill, confirm the plan. It writes `specs/task_spec.md` and the tests in `tests/`.
2. **Checkpoint.** `git add -A && git commit -m "spec + tests"`
3. **Code.** `codex exec --sandbox workspace-write "Implement specs/task_spec.md. Do NOT modify tests/."`
4. **Harness.** `pytest -x -q`
5. **Review.** `git diff HEAD | gemini -p "Review against specs/task_spec.md. List bugs, spec deviations, missing cases. Do not edit files."`
6. **Decide.** Accept, or feed the review back with `codex exec resume --last "<review comments>"`.

### Why choose it

- Nothing can run away. You are the gate at every step.
- Cheapest on free-tier quota: no wasted retry loops.
- Nothing to maintain. If a CLI changes, you adjust one command.

### Weak points

- No live dashboard or notifications.
- You must remember to run the steps in order.

### Pick this if

You are on a deadline (for example GR1) or just starting out, and you want to learn how the two models behave before automating anything.

---

## Setup 2: Thin Python Runner + Observability Dashboard (best fit overall)

### What it is

A small Python script (about 100 to 150 lines) that automates steps 3 to 6 of Setup 1 with proper safety, and writes every event to a log that a dashboard can display.

### What the runner must do

| Concern | How |
|---|---|
| Hangs | `subprocess.run(..., timeout=...)` on every agent call |
| Quoting bugs | Pass prompts as list arguments, never through a shell string |
| Test tampering | After each coder run, `git checkout HEAD -- tests/` if tests changed |
| Rollback | Commit a checkpoint before every coder run |
| Crash recovery | Write `state.json` (current step, retry count) so a re-run resumes |
| Retry cost | Cap at 2 to 3 retries; use `codex exec resume --last` so the coder keeps context |
| Human gate | Pause after review: accept / send comments back / take over / abort |

### Activity log (JSON Lines)

Append one line per event to `agent_logs/events.jsonl`:

```json
{"ts":"2026-11-05T10:12:03","agent":"codex","step":"code","attempt":1,"status":"done","exit":0}
{"ts":"2026-11-05T10:13:40","agent":"pytest","step":"harness","status":"fail","summary":"2 failed, 14 passed"}
{"ts":"2026-11-05T10:15:02","agent":"gemini","step":"review","status":"done","verdict":"changes_requested"}
```

Watch it live with `tail -f agent_logs/events.jsonl`.

### Notifications

One line wherever a gate is reached or a step fails:

```bash
curl -d "Review ready: 2 issues found" ntfy.sh/your-private-topic
```

Install the ntfy app on your phone and subscribe to the same topic. A Telegram bot works too.

### Dashboard (do not build this)

Use an existing local-first tool that reads agent session logs:

- **agentwatch**: unified timeline across Gemini CLI, Codex and others
- **agenttrace**: failures, latency and diffs from local session logs
- **clideck**: browser view of multiple agents with live status and session resume

### Why choose it

- Keeps your exact process: confirmed plan, then code, then cross-model review, then your decision.
- Reliable: timeouts, state, rollback and test locking are all explicit.
- You own the logic, so adding a new control later is a few lines.

### Weak points

- You write and maintain the script (small, but yours).
- Dashboards parse CLI logs, so they may break when a CLI updates.

### Pick this if

You will run this workflow regularly across many tasks. **This is my recommended end state.**

---

## Setup 3: AgentFlow Pipelines (most visual, least code)

### What it is

**AgentFlow** is an open-source pipeline runner for Claude Code, Codex CLI and Gemini CLI. You define multi-step task graphs, and it provides a web dashboard with pipeline state, logs, outputs and git diffs, plus an MCP server. Start it with `npx` and open `http://localhost:3100`.

### How you would use it

1. Do the interactive planning in Gemini CLI as before and commit the spec and tests.
2. Define a pipeline: Codex implements, then a test step, then a Gemini review step.
3. Watch the dashboard for live status, logs and diffs.

### Why choose it

- You get live status, logs and diffs without writing a runner or dashboard.
- Fastest route to a visual overview.

### Weak points and things to verify before committing

- **Does a pipeline step support pausing for your approval?** If not, you lose your human gate. This is the deciding question.
- Can you lock the `tests/` directory from the coder, or roll back on failure?
- Does it work with your login-based Codex and Gemini sessions (no API key)? The README says it needs the CLIs installed, but test it with one throwaway task.
- Notifications are not mentioned in the README; you would add them yourself.
- It is a larger dependency than a 150-line script, so debugging it is harder.

### Pick this if

You value a visual overview most, and a 30-minute trial shows it supports an approval pause.

---

## Comparison

| | Setup 1: Manual-gated | Setup 2: Python runner + dashboard | Setup 3: AgentFlow |
|---|---|---|---|
| Reliability | Highest | High | Depends on tool |
| Your control | Total | Total | Limited to what it exposes |
| Live status | No | Yes (via log tools) | Yes (built in) |
| Notifications | No | Yes (ntfy / Telegram) | Add yourself |
| Cross-model review | Manual command | Automated step | Pipeline step |
| Quota cost | Lowest | Low (capped retries) | Depends on pipeline |
| Setup effort | Minutes | A few hours | About an hour |
| Maintenance | None | Small script | Third-party updates |

## Recommended order

1. **Start with Setup 1** for the first few tasks. Learn how Codex and Gemini fail and what the reviewer actually catches.
2. **Move to Setup 2** once the manual steps feel repetitive. Encode what you learned into the runner.
3. **Trial Setup 3** in parallel for 30 minutes. Adopt it only if it supports an approval gate and test locking; otherwise stay with Setup 2.

## Caveats

- I have not run any of these tools. Descriptions of AgentFlow, agentwatch, agenttrace and clideck come from their public READMEs.
- Check `codex exec --help` and `gemini --help` on your installed versions for exact flags, especially `resume`.
- Confirm what your Google Plus account's Gemini CLI quota is before using Gemini for every review.
- Free-tier quotas are the real limit on any automation. Cap retries and keep prompts small (send the last ~40 lines of a failure log, not the whole log).
