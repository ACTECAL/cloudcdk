export type BuiltinProvider = 'aws' | 'gcp' | 'azure' | 'local';
export type CloudProviderName = BuiltinProvider | (string & {});

export interface AwsConfig {
  region?: string;
  endpoint?: string;
  credentials?: {
    accessKeyId: string;
    secretAccessKey: string;
    sessionToken?: string;
  };
  /** Optional pre-configured AWS SDK v3 clients (also useful for testing). */
  clients?: {
    s3?: unknown;
    s3Presigner?: (client: unknown, command: unknown, options: { expiresIn: number }) => Promise<string>;
    secretsManager?: unknown;
    dynamodbDoc?: unknown;
    sqs?: unknown;
    lambda?: unknown;
  };
}

export interface GcpConfig {
  projectId?: string;
  location?: string;
  keyFilename?: string;
  /** Optional pre-configured GCP SDK clients (also useful for testing). */
  clients?: {
    storage?: unknown;
    secretManager?: unknown;
    firestore?: unknown;
    pubsub?: unknown;
    functionsInvoker?: (
      functionName: string,
      payload: unknown,
      invocationType: 'sync' | 'async',
      headers?: Record<string, string>,
    ) => Promise<InvokeFunctionResult>;
  };
}

export interface AzureConfig {
  subscriptionId?: string;
  storageAccountUrl?: string;
  storageConnectionString?: string;
  keyVaultUrl?: string;
  cosmosEndpoint?: string;
  cosmosKey?: string;
  cosmosDatabase?: string;
  serviceBusConnectionString?: string;
  serviceBusNamespace?: string;
  functionsBaseUrl?: string;
  functionsKey?: string;
  /** Optional pre-configured Azure SDK clients (also useful for testing). */
  clients?: {
    blobService?: unknown;
    secretClient?: unknown;
    cosmosClient?: unknown;
    serviceBusClient?: unknown;
    httpFetch?: typeof fetch;
  };
}

export type LocalComputeHandler = (
  payload: unknown,
  context: { functionName: string; headers?: Record<string, string> },
) => unknown | Promise<unknown>;

export interface LocalConfig {
  /** Optional namespace so multiple clients can share or isolate in-memory state. */
  namespace?: string;
  /** Pre-registered local compute handlers keyed by functionName. */
  handlers?: Record<string, LocalComputeHandler>;
}

export interface CloudConfig {
  provider?: CloudProviderName;
  aws?: AwsConfig;
  gcp?: GcpConfig;
  azure?: AzureConfig;
  local?: LocalConfig;
  /** Custom options forwarded to custom registered drivers. */
  options?: Record<string, unknown>;
}

// ---------------------------------------------------------------------------
// Object Storage
// ---------------------------------------------------------------------------

export interface PutObjectInput {
  bucket: string;
  key: string;
  body: string | Uint8Array;
  contentType?: string;
  metadata?: Record<string, string>;
}

export interface PutObjectResult {
  bucket: string;
  key: string;
  etag?: string;
  versionId?: string;
}

export interface GetObjectInput {
  bucket: string;
  key: string;
}

export interface GetObjectResult {
  bucket: string;
  key: string;
  body: Uint8Array;
  contentType?: string;
  metadata?: Record<string, string>;
  etag?: string;
  text(): string;
  json<T = unknown>(): T;
}

export interface ObjectReferenceInput {
  bucket: string;
  key: string;
}

export interface ListObjectsInput {
  bucket: string;
  prefix?: string;
  maxKeys?: number;
}

export interface ObjectSummary {
  key: string;
  size?: number;
  lastModified?: Date;
  etag?: string;
}

export interface ListObjectsResult {
  objects: ObjectSummary[];
  isTruncated?: boolean;
}

export interface GetSignedUrlInput {
  bucket: string;
  key: string;
  operation: 'get' | 'put';
  expiresInSeconds?: number;
}

// ---------------------------------------------------------------------------
// Secrets Manager
// ---------------------------------------------------------------------------

export interface GetSecretInput {
  name: string;
  version?: string;
}

export interface GetSecretResult {
  name: string;
  value: string;
  version?: string;
  createdAt?: Date;
}

export interface SetSecretInput {
  name: string;
  value: string;
  description?: string;
  tags?: Record<string, string>;
}

export interface SetSecretResult {
  name: string;
  version?: string;
}

export interface DeleteSecretInput {
  name: string;
  force?: boolean;
}

export interface ListSecretsInput {
  prefix?: string;
  maxResults?: number;
}

export interface SecretSummary {
  name: string;
  createdAt?: Date;
  tags?: Record<string, string>;
}

export interface ListSecretsResult {
  secrets: SecretSummary[];
}

// ---------------------------------------------------------------------------
// Key-Value / NoSQL Store
// ---------------------------------------------------------------------------

export type NoSqlItem = Record<string, unknown>;

export interface PutItemInput {
  table: string;
  item: NoSqlItem;
  keyField?: string;
}

export interface PutItemResult {
  item: NoSqlItem;
}

export interface GetItemInput {
  table: string;
  key: string | Record<string, unknown>;
  keyField?: string;
}

export interface DeleteItemInput {
  table: string;
  key: string | Record<string, unknown>;
  keyField?: string;
}

export type QueryOperator = 'eq' | 'ne' | 'gt' | 'gte' | 'lt' | 'lte' | 'contains';

export interface QueryCondition {
  field: string;
  op: QueryOperator;
  value: unknown;
}

export interface QueryItemsInput {
  table: string;
  where?: QueryCondition[];
  limit?: number;
}

export interface QueryItemsResult {
  items: NoSqlItem[];
}

// ---------------------------------------------------------------------------
// Message Queue
// ---------------------------------------------------------------------------

export interface SendMessageInput {
  queue: string;
  body: string | Record<string, unknown>;
  attributes?: Record<string, string>;
  delaySeconds?: number;
}

export interface SendMessageResult {
  messageId: string;
}

export interface ReceiveMessagesInput {
  queue: string;
  maxMessages?: number;
  waitTimeSeconds?: number;
}

export interface QueueMessage {
  messageId: string;
  body: string;
  receiptHandle: string;
  attributes?: Record<string, string>;
  json<T = unknown>(): T;
}

export interface ReceiveMessagesResult {
  messages: QueueMessage[];
}

export interface AcknowledgeMessageInput {
  queue: string;
  receiptHandle: string;
}

// ---------------------------------------------------------------------------
// Serverless Compute
// ---------------------------------------------------------------------------

export interface InvokeFunctionInput {
  functionName: string;
  payload?: unknown;
  invocationType?: 'sync' | 'async';
  headers?: Record<string, string>;
}

export interface InvokeFunctionResult {
  statusCode: number;
  payload: unknown;
  executedAt?: Date;
}
