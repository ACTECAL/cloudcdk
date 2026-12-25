import { createHash, randomUUID } from 'node:crypto';
import { NotFoundError, ValidationError } from '../errors.ts';
import type {
  AcknowledgeMessageInput,
  CloudConfig,
  DeleteItemInput,
  DeleteSecretInput,
  GetItemInput,
  GetObjectInput,
  GetObjectResult,
  GetSecretInput,
  GetSecretResult,
  GetSignedUrlInput,
  InvokeFunctionInput,
  InvokeFunctionResult,
  ListObjectsInput,
  ListObjectsResult,
  ListSecretsInput,
  ListSecretsResult,
  LocalComputeHandler,
  NoSqlItem,
  ObjectReferenceInput,
  PutItemInput,
  PutItemResult,
  PutObjectInput,
  PutObjectResult,
  QueryItemsInput,
  QueryItemsResult,
  ReceiveMessagesInput,
  ReceiveMessagesResult,
  SendMessageInput,
  SendMessageResult,
  SetSecretInput,
  SetSecretResult,
} from '../types.ts';
import {
  extractItemKey,
  makeGetObjectResult,
  makeQueueMessage,
  matchesConditions,
  serializeQueueBody,
  toUint8Array,
} from '../utils.ts';
import type {
  CloudDriver,
  ComputeDriver,
  NoSqlDriver,
  QueueDriver,
  SecretDriver,
  StorageDriver,
} from './types.ts';

interface StoredObject {
  body: Uint8Array;
  contentType?: string;
  metadata?: Record<string, string>;
  etag: string;
  lastModified: Date;
}

interface StoredSecretVersion {
  version: string;
  value: string;
  createdAt: Date;
}

interface StoredSecret {
  name: string;
  description?: string;
  tags?: Record<string, string>;
  versions: StoredSecretVersion[];
}

interface StoredMessage {
  messageId: string;
  body: string;
  attributes?: Record<string, string>;
  visibleAt: number;
  inFlightReceipt?: string;
}

interface LocalState {
  buckets: Map<string, Map<string, StoredObject>>;
  secrets: Map<string, StoredSecret>;
  tables: Map<string, Map<string, NoSqlItem>>;
  queues: Map<string, StoredMessage[]>;
  handlers: Map<string, LocalComputeHandler>;
}

const sharedNamespaces = new Map<string, LocalState>();

function createEmptyState(): LocalState {
  return {
    buckets: new Map(),
    secrets: new Map(),
    tables: new Map(),
    queues: new Map(),
    handlers: new Map(),
  };
}

export function clearLocalNamespace(namespace: string): void {
  sharedNamespaces.delete(namespace);
}

/**
 * Built-in zero-cloud in-memory driver implementing full parity across all 5 services.
 */
export class LocalCloudDriver implements CloudDriver {
  readonly provider = 'local';
  readonly storage: StorageDriver;
  readonly secrets: SecretDriver;
  readonly nosql: NoSqlDriver;
  readonly queue: QueueDriver;
  readonly compute: ComputeDriver;
  private readonly state: LocalState;

  constructor(config: CloudConfig = {}) {
    const ns = config.local?.namespace;
    if (ns) {
      let existing = sharedNamespaces.get(ns);
      if (!existing) {
        existing = createEmptyState();
        sharedNamespaces.set(ns, existing);
      }
      this.state = existing;
    } else {
      this.state = createEmptyState();
    }

    if (config.local?.handlers) {
      for (const [name, fn] of Object.entries(config.local.handlers)) {
        this.state.handlers.set(name, fn);
      }
    }

    this.storage = this.createStorageDriver();
    this.secrets = this.createSecretDriver();
    this.nosql = this.createNoSqlDriver();
    this.queue = this.createQueueDriver();
    this.compute = this.createComputeDriver();
  }

  registerHandler(functionName: string, handler: LocalComputeHandler): void {
    this.state.handlers.set(functionName, handler);
  }

  private createStorageDriver(): StorageDriver {
    const { buckets } = this.state;
    return {
      async putObject(input: PutObjectInput): Promise<PutObjectResult> {
        let bucket = buckets.get(input.bucket);
        if (!bucket) {
          bucket = new Map();
          buckets.set(input.bucket, bucket);
        }
        const bytes = new Uint8Array(toUint8Array(input.body));
        const etag = createHash('md5').update(bytes).digest('hex');
        bucket.set(input.key, {
          body: bytes,
          contentType: input.contentType,
          metadata: input.metadata ? { ...input.metadata } : undefined,
          etag,
          lastModified: new Date(),
        });
        return { bucket: input.bucket, key: input.key, etag };
      },

      async getObject(input: GetObjectInput): Promise<GetObjectResult> {
        const obj = buckets.get(input.bucket)?.get(input.key);
        if (!obj) {
          throw new NotFoundError(`Object "${input.bucket}/${input.key}" not found`, {
            provider: 'local',
            operation: 'storage.getObject',
          });
        }
        return makeGetObjectResult({
          bucket: input.bucket,
          key: input.key,
          body: new Uint8Array(obj.body),
          contentType: obj.contentType,
          metadata: obj.metadata ? { ...obj.metadata } : undefined,
          etag: obj.etag,
        });
      },

      async deleteObject(input: ObjectReferenceInput): Promise<void> {
        buckets.get(input.bucket)?.delete(input.key);
      },

      async exists(input: ObjectReferenceInput): Promise<boolean> {
        return Boolean(buckets.get(input.bucket)?.has(input.key));
      },

      async listObjects(input: ListObjectsInput): Promise<ListObjectsResult> {
        const bucket = buckets.get(input.bucket);
        if (!bucket) {
          return { objects: [], isTruncated: false };
        }
        const prefix = input.prefix ?? '';
        const all = Array.from(bucket.entries())
          .filter(([key]) => key.startsWith(prefix))
          .sort(([a], [b]) => a.localeCompare(b))
          .map(([key, obj]) => ({
            key,
            size: obj.body.byteLength,
            lastModified: obj.lastModified,
            etag: obj.etag,
          }));
        const maxKeys = input.maxKeys ?? all.length;
        const sliced = all.slice(0, maxKeys);
        return {
          objects: sliced,
          isTruncated: all.length > sliced.length,
        };
      },

      async getSignedUrl(input: GetSignedUrlInput): Promise<string> {
        const expires = input.expiresInSeconds ?? 900;
        return `local://${input.bucket}/${encodeURIComponent(input.key)}?op=${input.operation}&expires=${expires}`;
      },
    };
  }

  private createSecretDriver(): SecretDriver {
    const { secrets } = this.state;
    return {
      async getSecret(input: GetSecretInput): Promise<GetSecretResult> {
        const secret = secrets.get(input.name);
        if (!secret || secret.versions.length === 0) {
          throw new NotFoundError(`Secret "${input.name}" not found`, {
            provider: 'local',
            operation: 'secrets.getSecret',
          });
        }
        const versionEntry = input.version
          ? secret.versions.find((v) => v.version === input.version)
          : secret.versions[secret.versions.length - 1];
        if (!versionEntry) {
          throw new NotFoundError(
            `Secret "${input.name}" version "${input.version}" not found`,
            { provider: 'local', operation: 'secrets.getSecret' },
          );
        }
        return {
          name: secret.name,
          value: versionEntry.value,
          version: versionEntry.version,
          createdAt: versionEntry.createdAt,
        };
      },

      async setSecret(input: SetSecretInput): Promise<SetSecretResult> {
        let secret = secrets.get(input.name);
        if (!secret) {
          secret = {
            name: input.name,
            description: input.description,
            tags: input.tags ? { ...input.tags } : undefined,
            versions: [],
          };
          secrets.set(input.name, secret);
        } else {
          if (input.description !== undefined) secret.description = input.description;
          if (input.tags !== undefined) secret.tags = { ...input.tags };
        }
        const version = `v${secret.versions.length + 1}`;
        secret.versions.push({
          version,
          value: input.value,
          createdAt: new Date(),
        });
        return { name: secret.name, version };
      },

      async deleteSecret(input: DeleteSecretInput): Promise<void> {
        if (!secrets.has(input.name)) {
          throw new NotFoundError(`Secret "${input.name}" not found`, {
            provider: 'local',
            operation: 'secrets.deleteSecret',
          });
        }
        secrets.delete(input.name);
      },

      async listSecrets(input: ListSecretsInput = {}): Promise<ListSecretsResult> {
        const prefix = input.prefix ?? '';
        const list = Array.from(secrets.values())
          .filter((s) => s.name.startsWith(prefix))
          .sort((a, b) => a.name.localeCompare(b.name))
          .map((s) => ({
            name: s.name,
            createdAt: s.versions[0]?.createdAt,
            tags: s.tags ? { ...s.tags } : undefined,
          }));
        const max = input.maxResults ?? list.length;
        return { secrets: list.slice(0, max) };
      },
    };
  }

  private createNoSqlDriver(): NoSqlDriver {
    const { tables } = this.state;
    return {
      async putItem(input: PutItemInput): Promise<PutItemResult> {
        const keyField = input.keyField ?? 'id';
        const rawKey = input.item[keyField];
        if (rawKey === undefined || rawKey === null) {
          throw new ValidationError(`Item must include key field "${keyField}"`, {
            provider: 'local',
            operation: 'nosql.putItem',
          });
        }
        let table = tables.get(input.table);
        if (!table) {
          table = new Map();
          tables.set(input.table, table);
        }
        const cloned = structuredClone(input.item);
        table.set(String(rawKey), cloned);
        return { item: structuredClone(cloned) };
      },

      async getItem(input: GetItemInput): Promise<NoSqlItem | null> {
        const { id } = extractItemKey(input.key, input.keyField);
        const found = tables.get(input.table)?.get(id);
        return found ? structuredClone(found) : null;
      },

      async deleteItem(input: DeleteItemInput): Promise<void> {
        const { id } = extractItemKey(input.key, input.keyField);
        tables.get(input.table)?.delete(id);
      },

      async query(input: QueryItemsInput): Promise<QueryItemsResult> {
        const table = tables.get(input.table);
        if (!table) {
          return { items: [] };
        }
        const matched = Array.from(table.values())
          .filter((item) => matchesConditions(item, input.where))
          .map((item) => structuredClone(item));
        const limit = input.limit ?? matched.length;
        return { items: matched.slice(0, limit) };
      },
    };
  }

  private createQueueDriver(): QueueDriver {
    const { queues } = this.state;
    return {
      async sendMessage(input: SendMessageInput): Promise<SendMessageResult> {
        let q = queues.get(input.queue);
        if (!q) {
          q = [];
          queues.set(input.queue, q);
        }
        const messageId = randomUUID();
        const visibleAt = Date.now() + (input.delaySeconds ?? 0) * 1000;
        q.push({
          messageId,
          body: serializeQueueBody(input.body),
          attributes: input.attributes ? { ...input.attributes } : undefined,
          visibleAt,
        });
        return { messageId };
      },

      async receiveMessages(input: ReceiveMessagesInput): Promise<ReceiveMessagesResult> {
        const q = queues.get(input.queue);
        if (!q) {
          return { messages: [] };
        }
        const max = input.maxMessages ?? 1;
        const now = Date.now();
        const received = [];
        for (const msg of q) {
          if (received.length >= max) break;
          if (!msg.inFlightReceipt && msg.visibleAt <= now) {
            msg.inFlightReceipt = randomUUID();
            received.push(
              makeQueueMessage({
                messageId: msg.messageId,
                body: msg.body,
                receiptHandle: msg.inFlightReceipt,
                attributes: msg.attributes ? { ...msg.attributes } : undefined,
              }),
            );
          }
        }
        return { messages: received };
      },

      async acknowledgeMessage(input: AcknowledgeMessageInput): Promise<void> {
        const q = queues.get(input.queue);
        if (!q) return;
        const idx = q.findIndex((m) => m.inFlightReceipt === input.receiptHandle);
        if (idx >= 0) {
          q.splice(idx, 1);
        }
      },
    };
  }

  private createComputeDriver(): ComputeDriver {
    const { handlers } = this.state;
    return {
      async invoke(input: InvokeFunctionInput): Promise<InvokeFunctionResult> {
        const handler = handlers.get(input.functionName);
        if (!handler) {
          throw new NotFoundError(`Function "${input.functionName}" not found`, {
            provider: 'local',
            operation: 'compute.invoke',
          });
        }
        const run = async () =>
          handler(input.payload, {
            functionName: input.functionName,
            headers: input.headers,
          });
        if (input.invocationType === 'async') {
          void Promise.resolve().then(run);
          return { statusCode: 202, payload: null, executedAt: new Date() };
        }
        const payload = await run();
        return { statusCode: 200, payload, executedAt: new Date() };
      },
    };
  }
}
