# Setup 2: Local Agent Workflow Runner

## Implementation plan

### Goal

Build a small local Python CLI that runs the repeatable portion of Setup 2 after the user has interactively planned a task with Codex and approved the plan. It runs Codex implementation, the repository's declared test command, and a read-only Antigravity CLI review. It records resumable state and a redacted JSONL activity log, supports an optional ntfy notification, and pauses for a human decision before accepting changes or sending review findings back to Codex.

The workflow uses account sign-in for Codex and Antigravity. It must not require an OpenAI or Gemini API key, custom-agent API, or remote orchestration service. Plan clarification and plan approval remain in an interactive Codex session before the runner starts.

### Product decisions and boundaries

- Keep this as a standalone local developer tool, separate from the recommender's runtime. The current repository is an unrelated course project; do not add runner code to its application package or runtime dependencies. User Challenge: confirm the eventual home for the tool before implementation; recommend a separate repository.
- Use Python 3 standard library for the runner. No web dashboard in the first release. JSONL is the event interface; developers can inspect it with `tail -f` or an existing viewer.
- Support one repository and one workflow at a time. Do not add generic provider plugins, Telegram, cloud execution, team coordination, or automatic push/deploy.
- Codex owns interactive planning and implementation. The user starts the runner only after saving and approving the plan/spec and test expectations. Antigravity (`agy`) reviews the final diff in read-only mode.
- The runner never silently assumes `pytest`. A test command must be supplied explicitly or resolved from a documented project configuration. Store it as an argv array and execute without a shell.
- Do not use `git checkout` to restore test files. Preserve any test changes and stop for human inspection if the coder modifies protected tests.
- Do not write full prompts, source diffs, agent transcripts, credentials, or notification topic tokens into event logs. Keep detailed output in per-run private files with restrictive permissions and clear retention controls.

### User workflow

1. In Codex's interactive CLI, clarify the request and draft the plan, implementation scope, and test expectations. The user explicitly approves these before code changes.
2. Start the runner with the repository, approved plan file, and test command. The runner validates the clean working tree, CLI versions/authentication, and required files before creating a run.
3. The runner creates an isolated Git worktree and run branch from the selected commit. It executes Codex in that worktree with write access limited to the workspace and explicit protected paths.
4. The runner checks protected paths, captures the diff summary, runs the declared test command, and records results. On a test failure, it shows a concise failure excerpt and asks whether to send that excerpt to the same Codex session, let the user fix it, or abort. Retries are capped at two by default.
5. Once tests pass, the runner supplies the approved plan and diff to Antigravity in a review-only invocation. The reviewer runs with a tested read-only policy and receives no write permission. Findings are saved separately from the source tree.
6. The runner presents the test result, review findings, and diff summary. The user can accept, send findings to Codex for another bounded repair cycle, take over manually, or abort. Every resumed run revalidates state and the worktree before continuing.
7. On acceptance, the runner creates a local commit on the run branch only after showing the staged diff and receiving confirmation. The user integrates that branch manually. Abort leaves the worktree and logs available for recovery or explicit cleanup.

### Architecture

```text
Codex interactive plan (outside runner)
              |
        approved plan/spec
              v
agent-workflow CLI --> preflight / run state / event journal
              |
        isolated Git worktree
              |
       Codex CLI (bounded edits)
              |
 protected-path check --> declared test command
              |
       Antigravity CLI (read-only review)
              |
       human accept / repair / manual / abort
              |
       local run-branch commit (accept only)
```

Modules should stay small and explicit:

- `cli`: commands, input validation, confirmation prompts, exit codes.
- `git_worktree`: clean-tree checks, run branch/worktree lifecycle, diff/stat and protected-path detection.
- `process`: argv-only subprocess execution, timeout, process-group termination, stdout/stderr capture, bounded excerpts.
- `state`: versioned `state.json`, atomic replace, lock ownership, interrupted-run detection and explicit resume.
- `events`: append-only JSONL with UTC timestamps, event schema version, run ID, step, attempt, status, elapsed time, exit code and safe summary.
- `workflow`: preflight, bounded coder/test/review loop, gates, and recovery transitions.
- `notify`: optional ntfy HTTP request, disabled by default; read topic URL/token from environment or OS secret store, never from checked-in config or logs.

### State and safety contracts

- A run has a stable ID, source commit, worktree path, run branch, approved-plan hash, protected-path list/hash, configured test argv, retry count, current phase, process/session IDs when available, and last completed event sequence.
- Write state atomically using a temp file in the same directory, `fsync`, and `os.replace`. Acquire an exclusive per-run lock. A stale lock is not auto-broken until the user confirms no process is alive.
- Each external process gets a timeout and process group. Timeout terminates the whole process group, records partial output, and leaves state resumable. Never treat timeout or a missing response as success.
- Preflight refuses a dirty source tree, an existing conflicting worktree/branch, missing approval/spec, unsupported CLI flags, unavailable authentication, or a test command that cannot be represented safely as argv. It does not stash, reset, checkout, or clean user changes.
- The worktree protects the main checkout. The runner does not commit automatically during retries. It commits only after a human accepts and confirms the exact staged diff.
- Protect tests and plan/spec files by hash and path checks. If they change, preserve the changed files and stop at a human gate; never restore them automatically.
- Prompt injection in repository content must not widen scope or permissions. The Codex prompt names allowed write paths and protected paths, but policy enforcement comes from worktree boundaries, sandbox settings, and post-run checks rather than prompt text alone.
- Antigravity review is read-only by both instruction and execution policy. A capability check must demonstrate that a write attempt is denied before the feature is considered ready. Do not use `--dangerously-skip-permissions`.
- Logs omit prompt and diff bodies by default. Notification bodies contain only run ID, step, and gate/failure status. Network notification is opt-in and has a short timeout.

### Milestones

#### M0: CLI and account compatibility spike

- Record supported Python/macOS versions and exact Codex CLI and Antigravity CLI versions.
- Verify documented account-based sign-in and headless invocations for `codex exec` and `agy -p` using `--help`, not an API key.
- Verify Codex can write only in a disposable worktree under the chosen sandbox mode.
- Verify Antigravity can read the spec/diff and that its configured policy denies writes and arbitrary commands. If read-only cannot be enforced, stop and use a human-run review step outside the runner.
- Confirm conversation/session resume support and stable session IDs. If either CLI cannot reliably resume, implement an explicit new-session retry that supplies only the approved plan and concise failure/review context.
- Deliverable: compatibility note with tested version/flags, auth assumptions, quota behavior, policy setup, and fallback path. No model calls in automated tests.

#### M1: Safe local runner skeleton

- Implement argparse CLI, preflight, run ID, isolated worktree, lock, atomic state, and append-only JSONL events.
- Implement dry-run mode that prints the planned argv, paths, permissions, and checks without invoking either model.
- Add `status`, `resume`, `abort`, and explicit `cleanup` commands. Cleanup requires confirmation and only removes a worktree created by this runner.
- Unit-test state transitions, malformed/corrupt state, locking, log redaction, path handling, dirty-tree refusal, and worktree failure recovery.

#### M2: Codex implementation and harness

- Add a Codex adapter that uses account-authenticated Codex CLI, passes the approved plan and protected-path rules, captures a session ID, and stores output outside the repository.
- Execute the explicitly configured project test command using argv with timeout and process-group cancellation.
- Detect changes to protected tests/spec and stop without reverting any files.
- Add bounded retries with durable attempt numbers and a human choice at each failure. Resume only when the installed CLI's tested interface supports it; otherwise create a fresh run with bounded context.
- Test with fake executable shims that cover success, nonzero exit, timeout, malformed output, quota/auth failures, test failure, protected-file edits, and process interruption.

#### M3: Antigravity review and decision gate

- Add the Google Antigravity CLI adapter using account login and a pinned, supported headless output format.
- Construct a review packet from the approved plan, diff, test results, and relevant file list. Exclude secrets and unrelated repository files.
- Enforce read-only execution policy and validate the review response schema. Nonzero exit, denied required read, invalid response, or timeout is a failed review, not a clean review.
- Present findings and a bounded set of actions: accept, send findings to Codex, manual takeover, or abort.
- Add fake CLI tests plus a manual one-task acceptance run. Do not run paid/quota-consuming model calls in unit tests.

#### M4: Recovery, notifications, and documentation

- Exercise interruption at every phase boundary and prove `resume` neither duplicates a completed call nor skips a pending human gate.
- Add opt-in ntfy notifications for gate reached, process failure, timeout, and final status. Verify disabled mode makes no network request and logs redact the topic/token.
- Document install, account login, CLI version checks, sandbox and read-only policy setup, supported project test command, retry/quota behavior, log retention, recovery, cleanup, and troubleshooting.
- Run the manual acceptance checklist on a disposable repository with fake CLIs first, then one deliberately low-risk real task after the user explicitly starts it.

### Acceptance criteria

1. A developer can go from an approved plan to a completed or recoverable run using account sign-in only, with no API key and no custom-agent API.
2. The runner refuses to start from a dirty checkout and does not alter the main checkout during plan, coder, test, review, timeout, or abort steps.
3. Codex changes occur only in the dedicated run worktree; protected plan/spec/test edits cause a visible stop and are never discarded.
4. The runner calls only the explicitly configured test command and reports its exit code and bounded output excerpt.
5. Antigravity can inspect the approved plan and patch but cannot write files or execute unapproved commands; if policy enforcement is unavailable, the runner reports review unavailable and pauses for manual review.
6. Test failures and review requests are bounded to two automatic repair attempts, each with a human gate before another model call.
7. `state.json` and JSONL events recover after process termination without duplicating a completed stage. Logs do not contain prompt bodies, full diffs, secrets, or ntfy credentials by default.
8. Accepting changes requires a final human confirmation of the staged diff before a local commit is made on the run branch. No push, merge, or deploy is automated.
9. Fake-CLI tests cover every success, failure, timeout, recovery, and gate path. One manual disposable-repository run verifies the real CLIs and account authentication; results are recorded with CLI versions and without sensitive transcripts.

### Test plan

- Unit: JSONL schema and redaction; state serialization/atomicity; run lock; state machine transitions; command construction; path containment; bounded output; retry cap; gate parsing; ntfy disabled behavior.
- Integration with fake executables: Codex success/failure/timeout/session continuation; test pass/fail/timeout; Antigravity findings/no findings/invalid output/timeout; worktree setup and cleanup; interrupted-run resume.
- Safety: dirty tree refusal; main checkout unchanged; protected tests preserved after attempted edit; symlink/path traversal refusal; malicious repository text cannot change argv or permissions; read-only review write-denial probe.
- Manual: authenticated Codex account call in disposable worktree; authenticated Antigravity review with restricted policy; ntfy opt-in notification; user accept and abort flows.

### Risks and open questions

| Risk or decision | Default | Validation / owner gate |
|---|---|---|
| Correct home for this personal tool | Separate repository, not the recommender app | User confirms repository/location before M1 |
| Codex Free usage and session resume limits | Two repair attempts, then wait/manual takeover | M0 checks current CLI docs/help and records observed limit behavior |
| Google AI Plus product integration | Use Antigravity CLI account login, not Gemini CLI | M0 validates account eligibility and quota display |
| Read-only Antigravity permissions | Deny writes and unapproved shell tools | M0 must demonstrate a denied write; otherwise manual review only |
| Tests can be altered while code is generated | Separate worktree plus hash/path guard | Fake-CLI adversarial test; never auto-restore |
| Logs may contain source or secrets | Metadata-only event journal, private per-run outputs | Redaction tests and documented retention |
| Existing dashboard tools may not support these CLIs | No dashboard dependency in MVP | Revisit only after stable event schema exists |
| Exact CLI flags change | Probe installed versions and fail closed | M0 compatibility note; pin minimum versions |

### Deferred

- Custom web dashboard, multi-repository orchestration, arbitrary provider plugins, team/remote runs, Telegram notifications, automatic merge/push/deploy, auto-stashing dirty worktrees, automatic test restoration, unlimited retry loops.
- Exact CLI flags are intentionally gated on M0 compatibility checks; do not copy speculative commands from earlier drafts into code.

## Review record

### Source constraints carried forward

- Account-based Codex Free and Google AI Plus access only; no custom-agent API key.
- Codex is the planner and coder. Antigravity CLI is the independent reviewer.
- The user must approve the plan before code edits and make the final accept/reject decision.
- Reliability and recoverability take priority over maximal automation.
- User asked for an Antigravity CLI review prompt as a handoff, not for the CLI to be invoked on their quota.

### Decisions

- Use a standard-library Python runner and local JSONL/state artifacts; defer the dashboard.
- Isolate edits in a dedicated worktree. Never auto-reset or overwrite user files.
- Make notifications opt-in and redact them from logs.
- Keep the first implementation plan separate from this recommender project's runtime code. The exact home remains a user decision.

### Review status

- CEO: completed, native Codex review only; 6 findings, including 2 user challenges. No outside review was run.
- Design: skipped; the plan has no UI deliverable.
- DX: completed, native Codex review only; 6 findings (1 Critical, 3 High, 2 Medium). No outside review was run.
- Engineering: completed, native Codex review only; 6 findings (1 Critical, 3 High, 2 Medium). No outside review was run.
- Autoplan final approval gate: pending at gate revision 1. The user has not approved the plan or resolved the two scope/packaging challenges.
- Antigravity prompt: [agent-workflow-setup2-antigravity-review-prompt.md](agent-workflow-setup2-antigravity-review-prompt.md). No Antigravity model call was made.
