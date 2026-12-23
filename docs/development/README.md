# Orbit Observability: development

This package declares support for `>=3.11,<3.15` in `pyproject.toml`. That declaration is distinct from evidence that hosted CI ran.

Use the checks for each language manifest present in this repository:

### Python package

```bash
python -m pip install -e '.[dev]' build
python -m pytest -q --ignore=tests/test_cloud_native_example.py
ruff check src tests
ruff format --check src tests
mypy
pip-audit --skip-editable --progress-spinner off
```

Optional SDKs and live-service tests are described by the package README. Do not run an opt-in live test against a shared or production service unless its own documentation explicitly supports that use.

The development extra includes the OpenTelemetry SDK because the cloud-native example test uses
in-memory SDK exporters. The test uses local fakes and does not connect to a cloud provider or
telemetry collector. It also imports sibling Orbit packages, so run it separately after installing
the local `orbit-core`, `orbit-testing`, `orbit-tracing`, `orbit-logging`,
`orbit-logging-opentelemetry`, `orbit-metrics`, `orbit-metrics-opentelemetry`, `orbit-secrets`, and
`orbit-secrets-aws` checkouts:

```bash
python -m pytest -q tests/test_cloud_native_example.py
```

## Contribution expectations

Add focused regression coverage for behavior changes. Update the README and relevant guide when a contract, configuration option, security property, lifecycle rule, or operational assumption changes. Report the exact versions and services exercised; local checks do not imply hosted CI or release validation.

## Release readiness

Before publication, align the unpublished alpha version and release state in `pyproject.toml`,
`CHANGELOG.md`, and release notes. Inspect the wheel and source distribution for the lifecycle API,
license, typing marker, and dependency metadata. Keep OpenTelemetry SDK/example dependencies within
their documented development or optional scope; the runtime lifecycle package must not install
signal instrumentation, vendor exporters, or backend selection.

Review provider lifecycle guarantees against the README. Confirm explicit signal ownership,
bounded provider count/concurrency, timeout range, all-provider flush/shutdown attempts, aggregated
safe failure categories, and absence of raw provider exceptions. Preserve cancellation behavior:
active flushes receive cancellation, while one-shot shutdown continues in a retained task and can
be awaited again. Providers remain responsible for idempotent shutdown and releasing their owned
workers, queues, clients, and transports. Do not mutate global SDK providers or imply Core plugin
lifecycle ownership.

Review privacy claims carefully. This package omits provider exception text but cannot make
telemetry safe to collect; each signal provider must apply data-minimization and sensitive-attribute
rules. Check the cloud-native example's local fake/in-memory instrumentation and distinguish that
from any collector or cloud service validation.

Separate local fake provider evidence and hosted CI from exporter/provider validation. A release
claim about flush, timeout, cancellation, resource release, or ordering must identify each provider
implementation and versions exercised. Record signal types, concurrency, shutdown cancellation and
retry/await behavior, and whether an external collector was used. Example coverage does not
establish live export or provider guarantees; state unverified integrations explicitly.
