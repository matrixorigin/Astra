# Astra Desktop

- The desktop client communicates with the Astra CLI over stdio. Follow the
  [repository architecture](../docs/design/ARCHITECTURE.md) for runtime behavior.
- On macOS, run `pnpm typecheck`, `pnpm test`, and `pnpm build` from this directory.
- Use independent `--user-data-dir` and `ASTRA_LOCAL_STATE_ROOT` directories for
  test instances. Keep credentials, app data, and build output out of commits.
- Read Codex source data without modifying it during import.
