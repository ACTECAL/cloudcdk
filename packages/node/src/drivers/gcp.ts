import {
  CloudError,
  NotFoundError,
  ProviderNotConfiguredError,
  mapProviderError,
} from '../errors.ts';
import type {
  AcknowledgeMessageInput,
  CloudConfig,
  DeleteItemInput,
  DeleteSecretInput,
  GcpConfig,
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
  loadOptionalModule,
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

interface GcpFileLike {
  save(data: Uint8Array, options?: Record<string, unknown>): Promise<void>;
  download(): Promise<[Uint8Array]>;
  getMetadata(): Promise<[Record<string, unknown>]>;
  delete(): Promise<unknown>;
  exists(): Promise<[boolean]>;
  getSignedUrl(options: Record<string, unknown>): Promise<[string]>;
  name: string;
  metadata?: Record<string, unknown>;
}

interface GcpStorageLike {
  bucket(name: string): {
    file(key: string): GcpFileLike;
    getFiles(options?: Record<string, unknown>): Promise<[GcpFileLike[], unknown, unknown?]>;
  };
}

interface GcpSecretManagerLike {
  accessSecretVersion(req: { name: string }): Promise<[Record<string, unknown>]>;
  createSecret(req: Record<string, unknown>): Promise<[Record<string, unknown>]>;
  addSecretVersion(req: Record<string, unknown>): Promise<[Record<string, unknown>]>;
  deleteSecret(req: { name: string }): Promise<unknown>;
  listSecrets(req: Record<string, unknown>): Promise<[Array<Record<string, unknown>>]>;
}

interface GcpFirestoreLike {
  collection(name: string): {
    doc(id: string): {
      set(data: NoSqlItem): Promise<unknown>;
      get(): Promise<{ exists: boolean; data(): NoSqlItem | undefined }>;
      delete(): Promise<unknown>;
    };
    get(): Promise<{ docs: Array<{ data(): NoSqlItem }> }>;
  };
}

interface GcpPubSubLike {
  topic(name: string): {
    publishMessage(msg: { data: Uint8Array; attributes?: Record<string, string> }): Promise<string>;
  };
  pull?(req: { subscription: string; maxMessages: number }): Promise<Array<Record<string, unknown>>>;
  acknowledge?(req: { subscription: string; ackIds: string[] }): Promise<void>;
}

/**
 * GCP driver wrapping @google-cloud/storage, @google-cloud/secret-manager,
 * @google-cloud/firestore, @google-cloud/pubsub, and Cloud Functions HTTP invocation.
 */
export class GcpCloudDriver implements CloudDriver {
  readonly provider = 'gcp';
  readonly storage: StorageDriver;
  readonly secrets: SecretDriver;
  readonly nosql: NoSqlDriver;
  readonly queue: QueueDriver;
  readonly compute: ComputeDriver;

  private readonly gcpConfig: GcpConfig;
  private storageClient?: GcpStorageLike;
  private secretClient?: GcpSecretManagerLike;
  private firestoreClient?: GcpFirestoreLike;
  private pubsubClient?: GcpPubSubLike;

  constructor(config: CloudConfig = {}) {
    this.gcpConfig = config.gcp ?? {};
    const clients = this.gcpConfig.clients;
    if (clients?.storage) this.storageClient = clients.storage as GcpStorageLike;
    if (clients?.secretManager) this.secretClient = clients.secretManager as GcpSecretManagerLike;
    if (clients?.firestore) this.firestoreClient = clients.firestore as GcpFirestoreLike;
    if (clients?.pubsub) this.pubsubClient = clients.pubsub as GcpPubSubLike;

    this.storage = this.createStorageDriver();
    this.secrets = this.createSecretDriver();
    this.nosql = this.createNoSqlDriver();
    this.queue = this.createQueueDriver();
    this.compute = this.createComputeDriver();
  }

  private getProjectId(operation: string): string {
    const projectId =
      this.gcpConfig.projectId ??
      process.env.GCP_PROJECT_ID ??
      process.env.GOOGLE_CLOUD_PROJECT;
    if (!projectId) {
      throw new ProviderNotConfiguredError(
        'GCP projectId is required (set gcp.projectId or GCP_PROJECT_ID / GOOGLE_CLOUD_PROJECT)',
        { provider: 'gcp', operation },
      );
    }
    return projectId;
  }

  private buildGcpOptions(): Record<string, unknown> {
    const opts: Record<string, unknown> = {};
    const projectId =
      this.gcpConfig.projectId ??
      process.env.GCP_PROJECT_ID ??
      process.env.GOOGLE_CLOUD_PROJECT;
    if (projectId) opts.projectId = projectId;
    const keyFilename = this.gcpConfig.keyFilename ?? process.env.GOOGLE_APPLICATION_CREDENTIALS;
    if (keyFilename) opts.keyFilename = keyFilename;
    return opts;
  }

  private async getStorageClient(operation: string): Promise<GcpStorageLike> {
    if (this.storageClient) return this.storageClient;
    const mod = await loadOptionalModule<{ Storage: new (opts: Record<string, unknown>) => GcpStorageLike }>(
      '@google-cloud/storage',
      'gcp',
      operation,
    );
    this.storageClient = new mod.Storage(this.buildGcpOptions());
    return this.storageClient;
  }

  private async getSecretClient(operation: string): Promise<GcpSecretManagerLike> {
    if (this.secretClient) return this.secretClient;
    const mod = await loadOptionalModule<{
      SecretManagerServiceClient: new (opts: Record<string, unknown>) => GcpSecretManagerLike;
    }>('@google-cloud/secret-manager', 'gcp', operation);
    this.secretClient = new mod.SecretManagerServiceClient(this.buildGcpOptions());
    return this.secretClient;
  }

  private async getFirestoreClient(operation: string): Promise<GcpFirestoreLike> {
    if (this.firestoreClient) return this.firestoreClient;
    const mod = await loadOptionalModule<{
      Firestore: new (opts: Record<string, unknown>) => GcpFirestoreLike;
    }>('@google-cloud/firestore', 'gcp', operation);
    this.firestoreClient = new mod.Firestore(this.buildGcpOptions());
    return this.firestoreClient;
  }

  private async getPubSubClient(operation: string): Promise<GcpPubSubLike> {
    if (this.pubsubClient) return this.pubsubClient;
    const mod = await loadOptionalModule<{
      PubSub: new (opts: Record<string, unknown>) => GcpPubSubLike & {
        v1?: { SubscriberClient: new (opts: Record<string, unknown>) => unknown };
      };
    }>('@google-cloud/pubsub', 'gcp', operation);
    this.pubsubClient = new mod.PubSub(this.buildGcpOptions());
    return this.pubsubClient;
  }

  private createStorageDriver(): StorageDriver {
    return {
      putObject: async (input: PutObjectInput): Promise<PutObjectResult> => {
        try {
          const storage = await this.getStorageClient('storage.putObject');
          const file = storage.bucket(input.bucket).file(input.key);
          await file.save(toUint8Array(input.body), {
            contentType: input.contentType,
            metadata: input.metadata ? { metadata: input.metadata } : undefined,
          });
          return { bucket: input.bucket, key: input.key };
        } catch (err) {
          throw mapProviderError(err, 'gcp', 'storage.putObject');
        }
      },

      getObject: async (input: GetObjectInput): Promise<GetObjectResult> => {
        try {
          const storage = await this.getStorageClient('storage.getObject');
          const file = storage.bucket(input.bucket).file(input.key);
          const [contents] = await file.download();
          const [meta] = await file.getMetadata();
          return makeGetObjectResult({
            bucket: input.bucket,
            key: input.key,
            body: new Uint8Array(contents),
            contentType: typeof meta?.contentType === 'string' ? meta.contentType : undefined,
            metadata: (meta?.metadata as Record<string, string> | undefined) ?? undefined,
            etag: typeof meta?.etag === 'string' ? meta.etag : undefined,
          });
        } catch (err) {
          throw mapProviderError(err, 'gcp', 'storage.getObject');
        }
      },

      deleteObject: async (input: ObjectReferenceInput): Promise<void> => {
        try {
          const storage = await this.getStorageClient('storage.deleteObject');
          await storage.bucket(input.bucket).file(input.key).delete();
        } catch (err) {
          const mapped = mapProviderError(err, 'gcp', 'storage.deleteObject');
          if (mapped instanceof NotFoundError) return;
          throw mapped;
        }
      },

      exists: async (input: ObjectReferenceInput): Promise<boolean> => {
        try {
          const storage = await this.getStorageClient('storage.exists');
          const [exists] = await storage.bucket(input.bucket).file(input.key).exists();
          return exists;
        } catch (err) {
          throw mapProviderError(err, 'gcp', 'storage.exists');
        }
      },

      listObjects: async (input: ListObjectsInput): Promise<ListObjectsResult> => {
        try {
          const storage = await this.getStorageClient('storage.listObjects');
          const [files, nextQuery] = await storage.bucket(input.bucket).getFiles({
            prefix: input.prefix,
            maxResults: input.maxKeys,
          });
          return {
            objects: files.map((f) => ({
              key: f.name,
              size: f.metadata?.size !== undefined ? Number(f.metadata.size) : undefined,
              lastModified:
                typeof f.metadata?.updated === 'string'
                  ? new Date(f.metadata.updated)
                  : undefined,
              etag: typeof f.metadata?.etag === 'string' ? f.metadata.etag : undefined,
            })),
            isTruncated: Boolean(nextQuery),
          };
        } catch (err) {
          throw mapProviderError(err, 'gcp', 'storage.listObjects');
        }
      },

      getSignedUrl: async (input: GetSignedUrlInput): Promise<string> => {
        try {
          const storage = await this.getStorageClient('storage.getSignedUrl');
          const [url] = await storage
            .bucket(input.bucket)
            .file(input.key)
            .getSignedUrl({
              version: 'v4',
              action: input.operation === 'put' ? 'write' : 'read',
              expires: Date.now() + (input.expiresInSeconds ?? 900) * 1000,
            });
          return url;
        } catch (err) {
          throw mapProviderError(err, 'gcp', 'storage.getSignedUrl');
        }
      },
    };
  }

  private createSecretDriver(): SecretDriver {
    return {
      getSecret: async (input: GetSecretInput): Promise<GetSecretResult> => {
        try {
          const client = await this.getSecretClient('secrets.getSecret');
          const projectId = this.getProjectId('secrets.getSecret');
          const version = input.version ?? 'latest';
          const name = `projects/${projectId}/secrets/${input.name}/versions/${version}`;
          const [res] = await client.accessSecretVersion({ name });
          const payload = res.payload as { data?: Uint8Array | string } | undefined;
          const rawData = payload?.data;
          const value =
            rawData instanceof Uint8Array
              ? new TextDecoder().decode(rawData)
              : typeof rawData === 'string'
                ? rawData
                : '';
          const fullName = typeof res.name === 'string' ? res.name : name;
          const extractedVersion = fullName.split('/').pop();
          return {
            name: input.name,
            value,
            version: extractedVersion,
          };
        } catch (err) {
          throw mapProviderError(err, 'gcp', 'secrets.getSecret');
        }
      },

      setSecret: async (input: SetSecretInput): Promise<SetSecretResult> => {
        try {
          const client = await this.getSecretClient('secrets.setSecret');
          const projectId = this.getProjectId('secrets.setSecret');
          const parent = `projects/${projectId}`;
          const secretPath = `${parent}/secrets/${input.name}`;

          try {
            await client.createSecret({
              parent,
              secretId: input.name,
              secret: {
                replication: { automatic: {} },
                labels: input.tags,
              },
            });
          } catch (createErr) {
            const mapped = mapProviderError(createErr, 'gcp', 'secrets.setSecret');
            if (mapped.code !== 'ALREADY_EXISTS') {
              throw mapped;
            }
          }

          const [versionRes] = await client.addSecretVersion({
            parent: secretPath,
            payload: { data: toUint8Array(input.value) },
          });
          const versionName = typeof versionRes.name === 'string' ? versionRes.name : undefined;
          return {
            name: input.name,
            version: versionName?.split('/').pop(),
          };
        } catch (err) {
          throw mapProviderError(err, 'gcp', 'secrets.setSecret');
        }
      },

      deleteSecret: async (input: DeleteSecretInput): Promise<void> => {
        try {
          const client = await this.getSecretClient('secrets.deleteSecret');
          const projectId = this.getProjectId('secrets.deleteSecret');
          await client.deleteSecret({
            name: `projects/${projectId}/secrets/${input.name}`,
          });
        } catch (err) {
          throw mapProviderError(err, 'gcp', 'secrets.deleteSecret');
        }
      },

      listSecrets: async (input: ListSecretsInput = {}): Promise<ListSecretsResult> => {
        try {
          const client = await this.getSecretClient('secrets.listSecrets');
          const projectId = this.getProjectId('secrets.listSecrets');
          const [secrets] = await client.listSecrets({
            parent: `projects/${projectId}`,
            pageSize: input.maxResults,
          });
          const mapped = secrets
            .map((s) => {
              const fullName = String(s.name ?? '');
              const shortName = fullName.split('/').pop() ?? fullName;
              return {
                name: shortName,
                tags: s.labels as Record<string, string> | undefined,
              };
            })
            .filter((s) => !input.prefix || s.name.startsWith(input.prefix));
          return { secrets: mapped };
        } catch (err) {
          throw mapProviderError(err, 'gcp', 'secrets.listSecrets');
        }
      },
    };
  }

  private createNoSqlDriver(): NoSqlDriver {
    return {
      putItem: async (input: PutItemInput): Promise<PutItemResult> => {
        try {
          const db = await this.getFirestoreClient('nosql.putItem');
          const keyField = input.keyField ?? 'id';
          const { id } = extractItemKey(input.item, keyField);
          await db.collection(input.table).doc(id).set(input.item);
          return { item: structuredClone(input.item) };
        } catch (err) {
          throw mapProviderError(err, 'gcp', 'nosql.putItem');
        }
      },

      getItem: async (input: GetItemInput): Promise<NoSqlItem | null> => {
        try {
          const db = await this.getFirestoreClient('nosql.getItem');
          const { id } = extractItemKey(input.key, input.keyField);
          const snap = await db.collection(input.table).doc(id).get();
          return snap.exists ? (snap.data() ?? null) : null;
        } catch (err) {
          throw mapProviderError(err, 'gcp', 'nosql.getItem');
        }
      },

      deleteItem: async (input: DeleteItemInput): Promise<void> => {
        try {
          const db = await this.getFirestoreClient('nosql.deleteItem');
          const { id } = extractItemKey(input.key, input.keyField);
          await db.collection(input.table).doc(id).delete();
        } catch (err) {
          throw mapProviderError(err, 'gcp', 'nosql.deleteItem');
        }
      },

      query: async (input: QueryItemsInput): Promise<QueryItemsResult> => {
        try {
          const db = await this.getFirestoreClient('nosql.query');
          const snap = await db.collection(input.table).get();
          const all = snap.docs.map((d) => d.data());
          const filtered = all.filter((item) => matchesConditions(item, input.where));
          const items = input.limit !== undefined ? filtered.slice(0, input.limit) : filtered;
          return { items };
        } catch (err) {
          throw mapProviderError(err, 'gcp', 'nosql.query');
        }
      },
    };
  }

  private createQueueDriver(): QueueDriver {
    return {
      sendMessage: async (input: SendMessageInput): Promise<SendMessageResult> => {
        try {
          const pubsub = await this.getPubSubClient('queue.sendMessage');
          const messageId = await pubsub.topic(input.queue).publishMessage({
            data: toUint8Array(serializeQueueBody(input.body)),
            attributes: input.attributes,
          });
          return { messageId };
        } catch (err) {
          throw mapProviderError(err, 'gcp', 'queue.sendMessage');
        }
      },

      receiveMessages: async (input: ReceiveMessagesInput): Promise<ReceiveMessagesResult> => {
        try {
          const pubsub = await this.getPubSubClient('queue.receiveMessages');
          const projectId = this.getProjectId('queue.receiveMessages');
          const subscription = input.queue.startsWith('projects/')
            ? input.queue
            : `projects/${projectId}/subscriptions/${input.queue}`;
          if (typeof pubsub.pull === 'function') {
            const received = await pubsub.pull({
              subscription,
              maxMessages: input.maxMessages ?? 1,
            });
            return {
              messages: received.map((r) => {
                const msg = (r.message ?? r) as Record<string, unknown>;
                const rawData = msg.data;
                const body =
                  rawData instanceof Uint8Array
                    ? new TextDecoder().decode(rawData)
                    : typeof rawData === 'string'
                      ? rawData
                      : '';
                return makeQueueMessage({
                  messageId: String(msg.messageId ?? r.ackId ?? ''),
                  body,
                  receiptHandle: String(r.ackId ?? ''),
                  attributes: msg.attributes as Record<string, string> | undefined,
                });
              }),
            };
          }
          const mod = await loadOptionalModule<{
            v1: {
              SubscriberClient: new (opts: Record<string, unknown>) => {
                pull(req: Record<string, unknown>): Promise<[{ receivedMessages?: Array<Record<string, unknown>> }]>;
              };
            };
          }>('@google-cloud/pubsub', 'gcp', 'queue.receiveMessages');
          const subClient = new mod.v1.SubscriberClient(this.buildGcpOptions());
          const [resp] = await subClient.pull({
            subscription,
            maxMessages: input.maxMessages ?? 1,
          });
          const items = resp.receivedMessages ?? [];
          return {
            messages: items.map((r) => {
              const msg = (r.message ?? {}) as Record<string, unknown>;
              const rawData = msg.data;
              const body =
                rawData instanceof Uint8Array
                  ? new TextDecoder().decode(rawData)
                  : typeof rawData === 'string'
                    ? rawData
                    : '';
              return makeQueueMessage({
                messageId: String(msg.messageId ?? ''),
                body,
                receiptHandle: String(r.ackId ?? ''),
                attributes: msg.attributes as Record<string, string> | undefined,
              });
            }),
          };
        } catch (err) {
          throw mapProviderError(err, 'gcp', 'queue.receiveMessages');
        }
      },

      acknowledgeMessage: async (input: AcknowledgeMessageInput): Promise<void> => {
        try {
          const pubsub = await this.getPubSubClient('queue.acknowledgeMessage');
          const projectId = this.getProjectId('queue.acknowledgeMessage');
          const subscription = input.queue.startsWith('projects/')
            ? input.queue
            : `projects/${projectId}/subscriptions/${input.queue}`;
          if (typeof pubsub.acknowledge === 'function') {
            await pubsub.acknowledge({ subscription, ackIds: [input.receiptHandle] });
            return;
          }
          const mod = await loadOptionalModule<{
            v1: {
              SubscriberClient: new (opts: Record<string, unknown>) => {
                acknowledge(req: Record<string, unknown>): Promise<unknown>;
              };
            };
          }>('@google-cloud/pubsub', 'gcp', 'queue.acknowledgeMessage');
          const subClient = new mod.v1.SubscriberClient(this.buildGcpOptions());
          await subClient.acknowledge({ subscription, ackIds: [input.receiptHandle] });
        } catch (err) {
          throw mapProviderError(err, 'gcp', 'queue.acknowledgeMessage');
        }
      },
    };
  }

  private createComputeDriver(): ComputeDriver {
    return {
      invoke: async (input: InvokeFunctionInput): Promise<InvokeFunctionResult> => {
        try {
          if (this.gcpConfig.clients?.functionsInvoker) {
            return await this.gcpConfig.clients.functionsInvoker(
              input.functionName,
              input.payload,
              input.invocationType ?? 'sync',
              input.headers,
            );
          }
          const projectId = this.getProjectId('compute.invoke');
          const location =
            this.gcpConfig.location ?? process.env.GCP_LOCATION ?? 'us-central1';
          const url = input.functionName.startsWith('http')
            ? input.functionName
            : `https://${location}-${projectId}.cloudfunctions.net/${input.functionName}`;
          const res = await fetch(url, {
            method: 'POST',
            headers: {
              'content-type': 'application/json',
              ...(input.headers ?? {}),
            },
            body: input.payload !== undefined ? JSON.stringify(input.payload) : undefined,
          });
          if (res.status === 404) {
            throw new NotFoundError(`Cloud Function "${input.functionName}" not found`, {
              provider: 'gcp',
              operation: 'compute.invoke',
            });
          }
          if (!res.ok) {
            throw new CloudError(`Cloud Function invocation failed with HTTP ${res.status}`, {
              provider: 'gcp',
              operation: 'compute.invoke',
            });
          }
          const text = await res.text();
          let payload: unknown = null;
          if (text.length > 0) {
            try {
              payload = JSON.parse(text);
            } catch {
              payload = text;
            }
          }
          return {
            statusCode: res.status,
            payload,
            executedAt: new Date(),
          };
        } catch (err) {
          throw mapProviderError(err, 'gcp', 'compute.invoke');
        }
      },
    };
  }
}
