# Contributing to CloudCDK

Thank you for helping make **CloudCDK** more useful across clouds, languages, and enterprise connectors!

## Adding a New Driver (e.g., Oracle OCI, Cloudflare R2, Vault, Custom Connector)

1. Review [spec/contract.md](spec/contract.md) so your driver matches the unified method signatures and error hierarchy (`NotFoundError`, `AlreadyExistsError`, `PermissionDeniedError`, `ValidationError`).
2. Implement the driver:
   - **Node.js**: add `packages/node/src/drivers/<provider>.ts` implementing `CloudDriver`, and register it in `packages/node/src/registry.ts` (or via `registerDriver()`).
   - **Python**: add `packages/python/src/cloudcdk/drivers/<provider>.py` implementing `CloudDriver`, and register it in `packages/python/src/cloudcdk/registry.py` (or via `register_driver()`).
3. Load native SDK packages lazily via `loadOptionalModule` (Node) / `load_optional_module` (Python) and add them as optional dependencies (`peerDependenciesMeta` in `packages/node/package.json`, `[project.optional-dependencies]` in `packages/python/pyproject.toml`).
4. Add unit tests using injected mock clients (no live cloud credentials required) in `packages/node/tests/` and `packages/python/tests/`.

## Running Tests Locally

### Unit Tests (Zero External Dependencies)

```bash
# Node.js (>= 22)
npm --prefix packages/node test

# Python (>= 3.10)
PYTHONPATH=packages/python/src python3 -m unittest discover -s packages/python/tests -v
```

### LocalStack Integration Tests (AWS Driver)

```bash
docker compose -f docker-compose.integration.yml up -d
# Run integration tests (requires @aws-sdk/* in packages/node and boto3 in Python)
LOCALSTACK_ENDPOINT=http://localhost:4566 node --test packages/node/integration/localstack.test.ts
LOCALSTACK_ENDPOINT=http://localhost:4566 PYTHONPATH=packages/python/src python3 -m unittest packages/python/integration/test_localstack.py -v
```
