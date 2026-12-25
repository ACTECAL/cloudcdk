# CloudCDK Cross-Language API Contract

This specification defines the cloud-agnostic runtime SDK contract shared by the Node.js (`@cloudcdk/sdk`) and Python (`cloudcdk`) packages.

## Design Principles

1. **Write once, switch clouds via configuration**: Application code imports `createCloudClient` (Node) or `create_cloud_client` (Python) and interacts exclusively with normalized resource interfaces (`storage`, `secrets`, `nosql`, `queue`, `compute`).
2. **Pluggable Driver Architecture**: Each provider (`aws`, `gcp`, `azure`, `local`, or custom registered drivers) implements the `CloudDriver` contract. Native provider SDKs are loaded lazily only when that provider is instantiated.
3. **Uniform Error Hierarchy**: Provider-specific errors (HTTP 404, `ResourceNotFoundException`, `NoSuchKey`, gRPC `NOT_FOUND`, Azure `ResourceNotFoundError`) are normalized into `CloudError` subclasses.
4. **Zero-Cloud Local Driver**: The `local` driver implements full in-memory parity for every service, enabling deterministic unit/integration tests and local development without cloud credentials.

## Provider Mapping

| Abstraction | AWS (`aws`) | GCP (`gcp`) | Azure (`azure`) | Local (`local`) |
|---|---|---|---|---|
| `storage` | Amazon S3 | Google Cloud Storage | Azure Blob Storage | In-memory bucket/object map |
| `secrets` | AWS Secrets Manager | GCP Secret Manager | Azure Key Vault Secrets | In-memory versioned secret store |
| `nosql` | Amazon DynamoDB | Google Cloud Firestore | Azure Cosmos DB | In-memory table/document store |
| `queue` | Amazon SQS | Google Cloud Pub/Sub | Azure Service Bus | In-memory FIFO queue w/ ack handles |
| `compute` | AWS Lambda | Cloud Functions / Cloud Run | Azure Functions (HTTP) | In-memory registered handler map |

## Error Codes

| Error Class | Code | Trigger |
|---|---|---|
| `CloudError` | `CLOUD_ERROR` (or mapped) | Base error for all SDK failures |
| `NotFoundError` | `NOT_FOUND` | Missing bucket, object, secret, queue, or function |
| `AlreadyExistsError` | `ALREADY_EXISTS` | Duplicate resource creation where unsupported |
| `PermissionDeniedError` | `PERMISSION_DENIED` | Auth/IAM/RBAC failure (401/403) |
| `ValidationError` | `VALIDATION_ERROR` | Invalid input arguments or malformed payload |
| `ProviderNotConfiguredError` | `PROVIDER_NOT_CONFIGURED` | Unknown provider or missing required provider config |
| `DriverDependencyError` | `DRIVER_DEPENDENCY_MISSING` | Optional native cloud SDK package not installed |
