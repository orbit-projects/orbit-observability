# Changelog

Notable user-facing changes are recorded here.

## Unreleased

- Document local workspace installation because `orbit-observability` is not available on public
  PyPI.
- Add lifecycle coordination for explicitly configured telemetry providers, with bounded
  concurrency, per-provider deadlines, and best-effort flush and shutdown attempts.
- Aggregate failures using safe provider identifiers and generic failure categories. The
  application retains provider ownership, shutdown ordering, and responsibility for telemetry
  data minimization.
- Document the supported Python 3.11–3.14 range.
