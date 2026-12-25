# CloudCDK — Cloud-Agnostic SDK Wrapper for Node.js & Python

[![CI](https://github.com/ACTECAL/cloudcdk/actions/workflows/ci.yml/badge.svg)](https://github.com/ACTECAL/cloudcdk/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

Write your application code once and run it across **AWS**, **Google Cloud (GCP)**, **Microsoft Azure**, **Oracle Cloud (OCI)**, **on-prem/enterprise connectors** (such as banking/SBI gateways, MinIO, SFTP, HashiCorp Vault), or a zero-cloud **local** environment — simply by changing configuration (`CLOUD_PROVIDER`).

---

## Why CloudCDK?

Normally, importing `@aws-sdk/client-s3` or `boto3` locks your business logic into AWS. Moving to GCP, Azure, Oracle Cloud, or an enterprise/banking connector means rewriting storage, secrets, database, queue, and function invocation code across every service.

CloudCDK solves this with a **thin, pluggable runtime driver layer** for both **Node.js (TypeScript)** (`@cloudcdk/sdk`) and **Python** (`cloudcdk`):

```text
                ┌──────────────────────────────────────┐
                │          Your Application            │
                │  cloud.storage / .secrets / .nosql   │
                │  cloud.queue   / .compute            │
                └──────────────────┬───────────────────┘
                                   │
                    createCloudClient({ provider })
                                   │
       ┌───────────────┬───────────┼───────────┬───────────────┐
       ▼               ▼           ▼           ▼               ▼
 ┌───────────┐   ┌───────────┐ ┌───────┐ ┌───────────┐ ┌───────────────┐
 │    aws    │   │    gcp    │ │ azure │ │   local   │ │ Custom Driver │
 │ S3 / SM / │   │ GCS / SM /│ │ Blob /│ │ In-Memory │ │ OCI / MinIO / │
 │ DDB / SQS │   │ Firestore │ │ KV /  │ │ (Zero-    │ │ Enterprise /  │
 │ / Lambda  │   │ / PubSub  │ │ Cosmos│ │  Cloud)   │ │ SBI Connector │
 └───────────┘   └───────────┘ └───────┘ └───────────┘ └───────────────┘
```

### Key Benefits

1. **True Cloud Agnosticism**: Swap clouds via `CLOUD_PROVIDER=aws|gcp|azure|local|<custom>` without touching application code.
2. **Dual-Language Parity**: Identical design, error hierarchy, and service contracts in **Node.js/TypeScript** and **Python**.
3. **Zero Bloat / Lazy Loading**: Native cloud SDKs (`boto3`, `@aws-sdk/*`, `@google-cloud/*`, `@azure/*`) are loaded **only** when that provider is selected.
4. **Pluggable Custom Connectors**: Register Oracle OCI, Cloudflare R2, MinIO, HashiCorp Vault, or custom enterprise/SBI connectors with `registerDriver()` / `register_driver()`.
5. **Uniform Errors**: Provider-specific 404/403/409/400 exceptions are normalized into `NotFoundError`, `PermissionDeniedError`, `AlreadyExistsError`, and `ValidationError`.
6. **Zero-Cloud Local Driver**: Full in-memory implementation of all 5 services so developers and CI pipelines can run tests deterministically without cloud credentials.

---

## Supported Services & Provider Mapping

| Service | Interface | AWS (`aws`) | GCP (`gcp`) | Azure (`azure`) | Local (`local`) |
|---|---|---|---|---|---|
| **Object Storage** | `storage` | Amazon S3 | Google Cloud Storage | Azure Blob Storage | In-memory buckets |
| **Secrets Manager** | `secrets` | AWS Secrets Manager | GCP Secret Manager | Azure Key Vault Secrets | In-memory versioned secrets |
| **Key-Value / NoSQL** | `nosql` | Amazon DynamoDB | Cloud Firestore | Azure Cosmos DB | In-memory tables + filter queries |
| **Message Queue** | `queue` | Amazon SQS | Cloud Pub/Sub | Azure Service Bus | In-memory FIFO + ack handles |
| **Serverless Compute** | `compute` | AWS Lambda | Cloud Functions (HTTP) | Azure Functions (HTTP) | In-memory handler registry |

---

## Can This Replace Direct AWS / GCP / Azure / Oracle / Custom Connectors?

**Yes — for all runtime application data-plane operations** (reading/writing objects, fetching/rotating secrets, NoSQL CRUD & queries, publishing/consuming queue messages, and invoking functions/endpoints).

### Before vs. After (Replacing AWS SDK)

**Before (AWS-locked):**

```ts
import { S3Client, PutObjectCommand, GetObjectCommand } from '@aws-sdk/client-s3';
import { SecretsManagerClient, GetSecretValueCommand } from '@aws-sdk/client-secrets-manager';

const s3 = new S3Client({ region: 'us-east-1' });
const sm = new SecretsManagerClient({ region: 'us-east-1' });
// Coupled to AWS commands, response streams, and AWS-specific exceptions
```

**After (Cloud-Agnostic with `@cloudcdk/sdk`):**

```ts
import { createCloudClient } from '@cloudcdk/sdk';

const cloud = createCloudClient({
  provider: process.env.CLOUD_PROVIDER ?? 'local', // aws | gcp | azure | oci | custom
  aws: { region: 'us-east-1' },
  gcp: { projectId: 'my-gcp-project' },
  azure: {
    storageAccountUrl: 'https://myacct.blob.core.windows.net',
    keyVaultUrl: 'https://myvault.vault.azure.net',
  },
});

await cloud.storage.putObject({ bucket: 'uploads', key: 'doc.json', body: '{"ok":true}' });
const doc = await cloud.storage.getObject({ bucket: 'uploads', key: 'doc.json' });
const secret = await cloud.secrets.getSecretJson({ name: 'app/db-credentials' });
```

### Adding Oracle Cloud (OCI) or Custom Enterprise / Banking Connectors (e.g., SBI)

CloudCDK is intentionally **open for extension**. Any team can implement the `CloudDriver` interface (or subclass/wrap `LocalCloudDriver` for partial overrides) and register it once at startup:

- **Node.js example**: see [examples/node/custom-connector.ts](examples/node/custom-connector.ts)
- **Python example**: see [examples/python/custom_connector.py](examples/python/custom_connector.py)

```ts
import { createCloudClient, registerDriver } from '@cloudcdk/sdk';

registerDriver('oci', (config) => myOciDriver(config));
registerDriver('enterprise-sbi', (config) => mySbiGatewayDriver(config));

// Downstream business code stays 100% unchanged:
const cloud = createCloudClient({ provider: process.env.CLOUD_PROVIDER });
await cloud.secrets.getSecretJson({ name: 'partner/client-cert' });
await cloud.storage.putObject({ bucket: 'settlement-reports', key: 'batch.json', body: '...' });
await cloud.compute.invoke({ functionName: 'submit-settlement-batch', payload: { batchId: '01' } });
```

> **Scope note:** CloudCDK is a **runtime SDK wrapper** (data plane). If you also need declarative infrastructure provisioning (creating buckets/VPCs/IAM roles), pair CloudCDK with Terraform, AWS CDK, or Pulumi while keeping your application code cloud-agnostic through CloudCDK.

---

## Installation & Quickstart

### 1. Node.js / TypeScript (`@cloudcdk/sdk`, Node >= 22)

Install only the native SDKs for the clouds you deploy to:

```bash
# AWS
npm install @aws-sdk/client-s3 @aws-sdk/s3-request-presigner @aws-sdk/client-secrets-manager @aws-sdk/client-dynamodb @aws-sdk/lib-dynamodb @aws-sdk/client-sqs @aws-sdk/client-lambda

# GCP
npm install @google-cloud/storage @google-cloud/secret-manager @google-cloud/firestore @google-cloud/pubsub

# Azure
npm install @azure/identity @azure/storage-blob @azure/keyvault-secrets @azure/cosmos @azure/service-bus
```

Run the included Node example:

```bash
node examples/node/app.ts
node examples/node/custom-connector.ts
```

### 2. Python (`cloudcdk`, Python >= 3.10)

Install from `packages/python` with optional extras for your target cloud(s):

```bash
pip install -e ./packages/python                # local/custom drivers only
pip install -e "./packages/python[aws]"         # AWS (boto3)
pip install -e "./packages/python[gcp]"         # GCP
pip install -e "./packages/python[azure]"       # Azure
pip install -e "./packages/python[all]"         # All cloud SDKs
```

Run the included Python examples:

```bash
PYTHONPATH=packages/python/src python3 examples/python/app.py
PYTHONPATH=packages/python/src python3 examples/python/custom_connector.py
```

---

## How It Works Under the Hood

1. **Configuration & Registry (`registry.ts` / `registry.py`)**:
   - `createCloudClient(config)` reads `config.provider` or `CLOUD_PROVIDER` from environment variables.
   - Looks up the driver factory in the driver registry (`aws`, `gcp`, `azure`, `local`, or any custom name registered via `registerDriver` / `register_driver`).
   - Throws `ProviderNotConfiguredError` immediately if no provider is configured.
2. **Lazy Native SDK Loading (`utils.ts` / `utils.py`)**:
   - Cloud SDK modules are dynamically imported on first service call.
   - If a user targets `aws` without `boto3` or `@aws-sdk/client-s3` installed, CloudCDK raises `DriverDependencyError` with the exact `npm install` or `pip install` command.
3. **Injected Client Support (Testing & Custom Auth)**:
   - Every cloud driver accepts pre-constructed native clients via `config.aws.clients`, `config.gcp.clients`, or `config.azure.clients`. This lets teams supply custom retry/proxy/credential configurations **and** enables deterministic unit tests without network calls.
4. **Unified Error Normalization (`errors.ts` / `errors.py`)**:
   - `mapProviderError` / `map_provider_error` maps HTTP status codes (`404`, `409`, `401/403`, `400`), gRPC codes (`5`, `6`, `7`, `3`), and cloud-specific error names (`NoSuchKey`, `ResourceNotFoundException`, `BlobNotFound`) into `NotFoundError`, `AlreadyExistsError`, `PermissionDeniedError`, and `ValidationError`.

---

## API Reference Summary

### `cloud.storage`
- `putObject` / `put_object`: Upload string or binary object with optional `contentType` and `metadata`.
- `getObject` / `get_object`: Download object with `.text()` and `.json()` helpers; throws `NotFoundError` if missing.
- `deleteObject` / `delete_object`: Delete an object (idempotent).
- `exists`: Check whether an object exists (`boolean` / `bool`).
- `listObjects` / `list_objects`: List objects by `prefix` and `maxKeys`/`max_keys`.
- `getSignedUrl` / `get_signed_url`: Generate pre-signed `get` or `put` URLs.

### `cloud.secrets`
- `getSecret` / `get_secret`: Retrieve a secret (optionally pinned to a `version`).
- `getSecretJson` / `get_secret_json`: Retrieve and parse a JSON secret (throws `ValidationError` on invalid JSON).
- `setSecret` / `set_secret`: Create or update a secret with optional `tags`.
- `deleteSecret` / `delete_secret`: Delete a secret.
- `listSecrets` / `list_secrets`: List secrets filtered by `prefix`.

### `cloud.nosql`
- `putItem` / `put_item`: Upsert a document/item (default `keyField = "id"`).
- `getItem` / `get_item`: Fetch an item by string ID or key object (returns `null` / `None` if missing).
- `deleteItem` / `delete_item`: Delete an item by key.
- `query`: Filter table items with `where` conditions (`eq`, `ne`, `gt`, `gte`, `lt`, `lte`, `contains`) and `limit`.

### `cloud.queue`
- `sendMessage` / `send_message`: Enqueue a string or JSON object with optional `attributes`.
- `receiveMessages` / `receive_messages`: Poll messages (each exposes `.json()` and `receiptHandle`).
- `acknowledgeMessage` / `acknowledge_message`: Acknowledge/delete a processed message.

### `cloud.compute`
- `invoke`: Trigger a serverless function or endpoint (`sync` or `async`) with JSON payload and headers.

---

## Testing Guide

Both packages ship with full test suites covering:
- End-to-end behavioral parity on the `local` driver
- AWS, GCP, and Azure driver mapping using injected mock SDK clients
- Environment variable resolution, custom driver registration, and error normalization

Run all tests locally (no cloud credentials or external test runners required):

```bash
# Node.js (uses built-in node --test)
npm --prefix packages/node test

# Python (uses built-in unittest)
PYTHONPATH=packages/python/src python3 -m unittest discover -s packages/python/tests -v
```

---

## Repository Structure

```text
├── .github/workflows/ci.yml   # GitHub Actions CI for Node 22 & Python 3.12
├── LICENSE                    # MIT License
├── README.md
├── spec/contract.md           # Shared cross-language specification
├── examples/
│   ├── node/
│   │   ├── app.ts
│   │   └── custom-connector.ts
│   └── python/
│       ├── app.py
│       └── custom_connector.py
└── packages/
    ├── node/                  # @cloudcdk/sdk (TypeScript)
    └── python/                # cloudcdk (Python)
```

## License

MIT — see [LICENSE](LICENSE).
