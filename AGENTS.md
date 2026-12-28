# Working on Confura

## Start with the task

- Use the user's request to define the scope and success criteria. Check the branch, worktree, and `git status`. Preserve other changes.
- Start with the relevant code and tests. When resuming work, look for a handoff in `doc/handoffs/` by topic, branch, or PR. Verify its claims against Git and the actual environment.
- When a change affects a shared constraint, search `doc/decisions.md` by topic if the file exists. Read only the matching entries. Consult [architecture](doc/ARCHITECTURE.md), [RPC behavior](doc/RPC_FEATURES.md), or [deployment](doc/DEPLOY.md) as needed.

## Make the smallest clear change

1. **Think first.** State assumptions that affect the result. Explain tradeoffs and ask before changing product behavior, architecture, security boundaries, or acceptance criteria beyond the agreed scope. Resolve local, reversible details independently.
2. **Keep it simple.** Reuse existing interfaces. Prefer direct code. Avoid speculative options, abstractions for a single use, and handling impossible states.
3. **Stay focused.** Follow nearby conventions. Every changed line should serve the task. Remove only leftovers from your own changes. Report unrelated problems separately.
4. **Verify the outcome.** Define a check for each step. Reproduce bugs before fixing them. Test invalid inputs for new validation. Compare behavior before and after refactoring. Preserve existing assertions.

Review the diff. Report what passed, failed, or remains untested. Distinguish simulated results from live checks and user acceptance. Get explicit authorization for commits, pushes, remote PRs, merges, releases, and high-risk operations.

## Leave useful evidence

- When pausing or transferring work, create or update `doc/handoffs/<task>.md`. Keep each task in its own file. Include the goal, revision, verification results, blockers, and next step. Link to tests or PRs. Omit secrets.
- When a task ends, you may create or update its handoff if the outcome, limitations, or lessons will help future work. Mark completed work clearly.
- Create `doc/decisions.md` when the first confirmed decision affects future tasks. Append later decisions that affect future tasks. Include the date, scope, rationale, cost, and source. Use a stable topic heading. Link superseded decisions and explain what changed. Keep proposals in the task handoff.

## Write in English

Write all project documentation in English. Use consistent terms and preserve technical identifiers. Distinguish facts from assumptions. Choose the style that best serves the reader.

- For procedures and troubleshooting, draw on ASD-STE100 where useful. Use direct verbs, give one action per step, and state the expected result.
- For designs and decisions, explain the context, alternatives, tradeoffs, and rationale. Preserve qualifications that affect the conclusion.
- For handoffs, lead with the outcome or blocker. Include enough evidence for the next person to verify it.
