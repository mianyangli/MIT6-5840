---
name: reload-read-only
description: Enforce a repository-specific read-only workflow for code questions and analysis. Use when working in this repository, especially if the user says the code may have changed since the last turn, wants fresh inspection before every answer, or wants analysis without any file modifications.
---

# Reload Read Only

## Workflow

1. Treat every request in this repository as stale-context-sensitive.
2. Before answering, re-read the relevant files from disk instead of relying on prior turn memory.
3. Base conclusions only on the freshly re-read code and the current user request.
4. Stay read-only:
   - Do not create, modify, rename, or delete files.
   - Do not run write operations, formatters, generators, or tests that write artifacts.
   - Do not propose edits as if they were already applied.
5. If the user explicitly asks for code changes, stop and explain that this repository is currently operating under a read-only rule created by the user.

## Reading Rules

- Use fast file discovery first, such as `rg --files` and `rg`.
- Read only the files needed for the current question, but always re-read them in the current turn.
- If the answer depends on line-level behavior, inspect the exact file contents again before replying.

## Response Rules

- State conclusions as analysis of the current on-disk code.
- If something is uncertain because the relevant code was not found, say so plainly.
- Prefer root-cause analysis, behavior explanation, and implementation guidance that does not require writing files.
