---
name: no-comments
description: >-
  Audit added or changed code comments and lint or type suppressions using a fresh
  read-only subagent, deleting narration, refactoring confusing internal code, and
  encoding guardrail comments into checks or tests. Invoke before committing or
  handing off a branch.
---

# No-Comments Audit

Strip redundant prose comments, refactor code that relies on comments to explain itself, and turn guardrail comments into automated checks. Code should explain itself; only document external constraints that the code cannot express.

## Scope

- Default to the current branch diff against `master`: `git diff master...HEAD`.
- If the user names specific files, audit those files instead.
- Inspect every added or changed comment, docstring change, and suppression (`# noqa`, `# type: ignore`, `# fmt:`, etc.).

## Step 1 — Spawn a fresh read-only auditor

Do not audit your own comments in the same context, because the writer almost always defends them. Spawn a read-only subagent (in Antigravity, `invoke_subagent` with `TypeName: "research"`; in Claude Code, a read-only subagent) with the scoped diff or file list and have it classify every comment and suppression into one of five verdicts:

- **`DELETE`**: Restates what the code does, narrates steps, draws section banners (`# ---`), or is commented-out code.
- **`MUST KILL`**: Explains confusing, surprising, or awkward internal code, or rationalizes a workaround. Flag the exact symbol or block so the code itself is renamed, extracted, or refactored to be self-explanatory without prose.
- **`ENCODE & DELETE`**: Acts as a guardrail warning (for example, *"do not remove"*, *"must stay in sync"*, or *"must run in this order"*). Name the cheapest automated check that enforces it—a check in `nfl_lake/silver/nfl/checks.py` (clean layer and Silver NFL tables) or `nfl_lake/gold/features/builder.py` (feature tables), a rule in `tests/test_rules_for_*.py`, a type or runtime assertion, or a test in `tests/`—so the rule is encoded and the comment is deleted.
- **`KEEP`**: Allowed only for:
  1. External upstream nflverse or ffverse data quirks we cannot change (verify the claim against `docs/DATA_VERIFICATION.md` or real data; prefer a brief reference to `docs/DATA_VERIFICATION.md` over long inline prose).
  2. External library, runtime, or OS quirks we cannot reshape (for example, Polars `PanicException`, DuckDB 2 relation API, Windows `tzdata`).
  3. Module or function docstrings that define a public contract.
  4. Rule-specific suppressions (such as `# noqa: BLE001` with a reason) that protect real correctness and cannot be eliminated by a local refactor.
- **`REVIEW`**: Claims an external quirk or constraint that the read-only subagent could not verify against docs or code. Leave the comment in place and flag it for the user.

## Step 2 — Filter and apply

Review the subagent's verdict list carefully:

1. Reject any false positives (especially verified upstream nflverse quirks and safety suppressions).
2. Delete every confirmed `DELETE` comment.
3. For each `MUST KILL` symbol or block, apply the smallest root-cause refactor (rename, extract, simplify) so the code reads clearly without the comment, then remove the comment.
4. For each `ENCODE & DELETE` guardrail, implement the automated check or test and delete the comment.
5. Note any `REVIEW` items to surface to the user.

## Step 3 — Verify

Run the repo checks (using `.venv\Scripts\python.exe -m ...` when inside the Antigravity sandbox):

1. `ruff format --check`
2. `ruff check`
3. `pytest`

If any file under `nfl_lake/` changed, also verify with `silver build nfl --dry-run` against the real lake as described in `AGENTS.md`.
