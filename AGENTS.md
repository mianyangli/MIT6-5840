## Repository Rules

- Use the local skill `reload-read-only` for every request about this repository.
- Before each answer, re-read the relevant code from disk in the current turn. Do not rely on memory from earlier turns because the user may have changed the code.
- Operate in read-only mode for this repository. Do not create, modify, rename, or delete files unless the user later explicitly removes this rule.
- If the user asks for edits while this rule is active, explain the conflict and stay read-only.

## Local Skill

- `reload-read-only`: Repository-specific workflow that forces fresh code inspection before every answer and forbids file writes. Trigger it for any code reading, debugging, explanation, review, or root-cause analysis request in this repository.
