import {
  CloudError,
  NotFoundError,
  ProviderNotConfiguredError,
  mapProviderError,
} from '../errors.ts';
import type {
  AcknowledgeMessageInput,
  AzureConfig,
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
  streamToUint8Array,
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

interface AzureBlobClientLike {
  uploadData(data: Uint8Array, options?: Record<string, unknown>): Promise<Record<string, unknown>>;
  download(): Promise<{
    readableStreamBody?: unknown;
    contentType?: string;
    metadata?: Record<string, string>;
    etag?: string;
  }>;
  deleteIfExists(): Promise<unknown>;
  exists(): Promise<boolean>;
  generateSasUrl?(options: Record<string, unknown>): Promise<string>;
}

interface AzureBlobServiceLike {
  getContainerClient(container: string): {
    createIfNotExists?(): Promise<unknown>;
    getBlockBlobClient(blobName: string): AzureBlobClientLike;
    listBlobsFlat(options?: Record<string, unknown>): AsyncIterable<{
      name: string;
      properties?: { contentLength?: number; lastModified?: Date; etag?: string };
    }>;
  };
}

interface AzureSecretClientLike {
  getSecret(name: string, options?: { version?: string }): Promise<Record<string, unknown>>;
  setSecret(name: string, value: string, options?: Record<string, unknown>): Promise<Record<string, unknown>>;
  beginDeleteSecret(name: string): Promise<{ pollUntilDone(): Promise<unknown> }>;
  listPropertiesOfSecrets(): AsyncIterable<Record<string, unknown>>;
}

interface AzureCosmosClientLike {
  database(id: string): {
    container(id: string): {
      items: {
        upsert(item: NoSqlItem): Promise<{ resource?: NoSqlItem }>;
        query(spec: string | Record<string, unknown>): {
          fetchAll(): Promise<{ resources: NoSqlItem[] }>;
        };
      };
      item(id: string, partitionKey: string): {
        read(): Promise<{ resource?: NoSqlItem; statusCode?: number }>;
        delete(): Promise<unknown>;
      };
    };
  };
}

interface AzureServiceBusReceiverLike {
  receiveMessages(maxCount: number, options?: { maxWaitTimeInMs?: number }): Promise<Array<Record<string, unknown>>>;
  completeMessage(message: Record<string, unknown>): Promise<void>;
}

interface AzureServiceBusClientLike {
  createSender(queue: string): {
    sendMessages(message: { body: string; applicationProperties?: Record<string, string>; messageId?: string }): Promise<void>;
  };
  createReceiver(queue: string): AzureServiceBusReceiverLike;
}

/**
 * Azure driver wrapping @azure/storage-blob, @azure/keyvault-secrets,
 * @azure/cosmos, @azure/service-bus, and Azure Functions HTTP invocation.
 */
export class AzureCloudDriver implements CloudDriver {
  readonly provider = 'azure';
  readonly storage: StorageDriver;
  readonly secrets: SecretDriver;
  readonly nosql: NoSqlDriver;
  readonly queue: QueueDriver;
  readonly compute: ComputeDriver;

  private readonly azureConfig: AzureConfig;
  private blobService?: AzureBlobServiceLike;
  private secretClient?: AzureSecretClientLike;
  private cosmosClient?: AzureCosmosClientLike;
  private serviceBusClient?: AzureServiceBusClientLike;
  private readonly receivers = new Map<string, AzureServiceBusReceiverLike>();
  private readonly pendingMessages = new Map<string, Record<string, unknown>>();

  constructor(config: CloudConfig = {}) {
    this.azureConfig = config.azure ?? {};
    const clients = this.azureConfig.clients;
    if (clients?.blobService) this.blobService = clients.blobService as AzureBlobServiceLike;
    if (clients?.secretClient) this.secretClient = clients.secretClient as AzureSecretClientLike;
    if (clients?.cosmosClient) this.cosmosClient = clients.cosmosClient as AzureCosmosClientLike;
    if (clients?.serviceBusClient) {
      this.serviceBusClient = clients.serviceBusClient as AzureServiceBusClientLike;
    }

    this.storage = this.createStorageDriver();
    this.secrets = this.createSecretDriver();
    this.nosql = this.createNoSqlDriver();
    this.queue = this.createQueueDriver();
    this.compute = this.createComputeDriver();
  }

  private async getDefaultCredential(operation: string): Promise<unknown> {
    const idMod = await loadOptionalModule<{
      DefaultAzureCredential: new () => unknown;
    }>('@azure/identity', 'azure', operation);
    return new idMod.DefaultAzureCredential();
  }

  private async getBlobService(operation: string): Promise<AzureBlobServiceLike> {
    if (this.blobService) return this.blobService;
    const mod = await loadOptionalModule<{
      BlobServiceClient: {
        new (url: string, credential: unknown): AzureBlobServiceLike;
        fromConnectionString(connStr: string): AzureBlobServiceLike;
      };
    }>('@azure/storage-blob', 'azure', operation);
    const connStr =
      this.azureConfig.storageConnectionString ?? process.env.AZURE_STORAGE_CONNECTION_STRING;
    if (connStr) {
      this.blobService = mod.BlobServiceClient.fromConnectionString(connStr);
      return this.blobService;
    }
    const accountUrl =
      this.azureConfig.storageAccountUrl ?? process.env.AZURE_STORAGE_ACCOUNT_URL;
    if (!accountUrl) {
      throw new ProviderNotConfiguredError(
        'Azure storageAccountUrl or storageConnectionString is required',
        { provider: 'azure', operation },
      );
    }
    const cred = await this.getDefaultCredential(operation);
    this.blobService = new mod.BlobServiceClient(accountUrl, cred);
    return this.blobService;
  }

  private async getSecretClient(operation: string): Promise<AzureSecretClientLike> {
    if (this.secretClient) return this.secretClient;
    const vaultUrl = this.azureConfig.keyVaultUrl ?? process.env.AZURE_KEY_VAULT_URL;
    if (!vaultUrl) {
      throw new ProviderNotConfiguredError(
        'Azure keyVaultUrl is required (set azure.keyVaultUrl or AZURE_KEY_VAULT_URL)',
        { provider: 'azure', operation },
      );
    }
    const mod = await loadOptionalModule<{
      SecretClient: new (url: string, cred: unknown) => AzureSecretClientLike;
    }>('@azure/keyvault-secrets', 'azure', operation);
    const cred = await this.getDefaultCredential(operation);
    this.secretClient = new mod.SecretClient(vaultUrl, cred);
    return this.secretClient;
  }

  private async getCosmosClient(operation: string): Promise<AzureCosmosClientLike> {
    if (this.cosmosClient) return this.cosmosClient;
    const endpoint = this.azureConfig.cosmosEndpoint ?? process.env.AZURE_COSMOS_ENDPOINT;
    if (!endpoint) {
      throw new ProviderNotConfiguredError(
        'Azure cosmosEndpoint is required (set azure.cosmosEndpoint or AZURE_COSMOS_ENDPOINT)',
        { provider: 'azure', operation },
      );
    }
    const mod = await loadOptionalModule<{
      CosmosClient: new (opts: Record<string, unknown>) => AzureCosmosClientLike;
    }>('@azure/cosmos', 'azure', operation);
    const key = this.azureConfig.cosmosKey ?? process.env.AZURE_COSMOS_KEY;
    this.cosmosClient = key
      ? new mod.CosmosClient({ endpoint, key })
      : new mod.CosmosClient({ endpoint, aadCredentials: await this.getDefaultCredential(operation) });
    return this.cosmosClient;
  }

  private async getServiceBusClient(operation: string): Promise<AzureServiceBusClientLike> {
    if (this.serviceBusClient) return this.serviceBusClient;
    const mod = await loadOptionalModule<{
      ServiceBusClient: new (connOrNs: string, cred?: unknown) => AzureServiceBusClientLike;
    }>('@azure/service-bus', 'azure', operation);
    const connStr =
      this.azureConfig.serviceBusConnectionString ??
      process.env.AZURE_SERVICE_BUS_CONNECTION_STRING;
    if (connStr) {
      this.serviceBusClient = new mod.ServiceBusClient(connStr);
      return this.serviceBusClient;
    }
    const ns =
      this.azureConfig.serviceBusNamespace ?? process.env.AZURE_SERVICE_BUS_NAMESPACE;
    if (!ns) {
      throw new ProviderNotConfiguredError(
        'Azure serviceBusConnectionString or serviceBusNamespace is required',
        { provider: 'azure', operation },
      );
    }
    const cred = await this.getDefaultCredential(operation);
    this.serviceBusClient = new mod.ServiceBusClient(ns, cred);
    return this.serviceBusClient;
  }

  private createStorageDriver(): StorageDriver {
    return {
      putObject: async (input: PutObjectInput): Promise<PutObjectResult> => {
        try {
          const service = await this.getBlobService('storage.putObject');
          const container = service.getContainerClient(input.bucket);
          if (typeof container.createIfNotExists === 'function') {
            await container.createIfNotExists();
          }
          const blob = container.getBlockBlobClient(input.key);
          const res = await blob.uploadData(toUint8Array(input.body), {
            blobHTTPHeaders: input.contentType ? { blobContentType: input.contentType } : undefined,
            metadata: input.metadata,
          });
          return {
            bucket: input.bucket,
            key: input.key,
            etag: typeof res.etag === 'string' ? res.etag.replaceAll('"', '') : undefined,
            versionId: typeof res.versionId === 'string' ? res.versionId : undefined,
          };
        } catch (err) {
          throw mapProviderError(err, 'azure', 'storage.putObject');
        }
      },

      getObject: async (input: GetObjectInput): Promise<GetObjectResult> => {
        try {
          const service = await this.getBlobService('storage.getObject');
          const blob = service.getContainerClient(input.bucket).getBlockBlobClient(input.key);
          const res = await blob.download();
          const body = await streamToUint8Array(res.readableStreamBody);
          return makeGetObjectResult({
            bucket: input.bucket,
            key: input.key,
            body,
            contentType: res.contentType,
            metadata: res.metadata,
            etag: typeof res.etag === 'string' ? res.etag.replaceAll('"', '') : undefined,
          });
        } catch (err) {
          throw mapProviderError(err, 'azure', 'storage.getObject');
        }
      },

      deleteObject: async (input: ObjectReferenceInput): Promise<void> => {
        try {
          const service = await this.getBlobService('storage.deleteObject');
          await service.getContainerClient(input.bucket).getBlockBlobClient(input.key).deleteIfExists();
        } catch (err) {
          throw mapProviderError(err, 'azure', 'storage.deleteObject');
        }
      },

      exists: async (input: ObjectReferenceInput): Promise<boolean> => {
        try {
          const service = await this.getBlobService('storage.exists');
          return await service.getContainerClient(input.bucket).getBlockBlobClient(input.key).exists();
        } catch (err) {
          throw mapProviderError(err, 'azure', 'storage.exists');
        }
      },

      listObjects: async (input: ListObjectsInput): Promise<ListObjectsResult> => {
        try {
          const service = await this.getBlobService('storage.listObjects');
          const container = service.getContainerClient(input.bucket);
          const objects = [];
          for await (const item of container.listBlobsFlat({ prefix: input.prefix })) {
            objects.push({
              key: item.name,
              size: item.properties?.contentLength,
              lastModified: item.properties?.lastModified,
              etag: item.properties?.etag?.replaceAll('"', ''),
            });
            if (input.maxKeys !== undefined && objects.length >= input.maxKeys) {
              return { objects, isTruncated: true };
            }
          }
          return { objects, isTruncated: false };
        } catch (err) {
          throw mapProviderError(err, 'azure', 'storage.listObjects');
        }
      },

      getSignedUrl: async (input: GetSignedUrlInput): Promise<string> => {
        try {
          const service = await this.getBlobService('storage.getSignedUrl');
          const blob = service.getContainerClient(input.bucket).getBlockBlobClient(input.key);
          if (typeof blob.generateSasUrl !== 'function') {
            throw new CloudError(
              'Azure Blob SAS URL generation requires shared key credentials or a generateSasUrl-capable client',
              { provider: 'azure', operation: 'storage.getSignedUrl' },
            );
          }
          const expiresOn = new Date(Date.now() + (input.expiresInSeconds ?? 900) * 1000);
          return await blob.generateSasUrl({
            permissions: input.operation === 'put' ? 'cw' : 'r',
            expiresOn,
          });
        } catch (err) {
          throw mapProviderError(err, 'azure', 'storage.getSignedUrl');
        }
      },
    };
  }

  private createSecretDriver(): SecretDriver {
    return {
      getSecret: async (input: GetSecretInput): Promise<GetSecretResult> => {
        try {
          const client = await this.getSecretClient('secrets.getSecret');
          const res = await client.getSecret(
            input.name,
            input.version ? { version: input.version } : undefined,
          );
          const props = res.properties as Record<string, unknown> | undefined;
          return {
            name: typeof res.name === 'string' ? res.name : input.name,
            value: typeof res.value === 'string' ? res.value : '',
            version: typeof props?.version === 'string' ? props.version : undefined,
            createdAt: props?.createdOn instanceof Date ? props.createdOn : undefined,
          };
        } catch (err) {
          throw mapProviderError(err, 'azure', 'secrets.getSecret');
        }
      },

      setSecret: async (input: SetSecretInput): Promise<SetSecretResult> => {
        try {
          const client = await this.getSecretClient('secrets.setSecret');
          const res = await client.setSecret(input.name, input.value, {
            tags: input.tags,
          });
          const props = res.properties as Record<string, unknown> | undefined;
          return {
            name: typeof res.name === 'string' ? res.name : input.name,
            version: typeof props?.version === 'string' ? props.version : undefined,
          };
        } catch (err) {
          throw mapProviderError(err, 'azure', 'secrets.setSecret');
        }
      },

      deleteSecret: async (input: DeleteSecretInput): Promise<void> => {
        try {
          const client = await this.getSecretClient('secrets.deleteSecret');
          const poller = await client.beginDeleteSecret(input.name);
          await poller.pollUntilDone();
        } catch (err) {
          throw mapProviderError(err, 'azure', 'secrets.deleteSecret');
        }
      },

      listSecrets: async (input: ListSecretsInput = {}): Promise<ListSecretsResult> => {
        try {
          const client = await this.getSecretClient('secrets.listSecrets');
          const secrets = [];
          for await (const prop of client.listPropertiesOfSecrets()) {
            const name = String(prop.name ?? '');
            if (input.prefix && !name.startsWith(input.prefix)) continue;
            secrets.push({
              name,
              createdAt: prop.createdOn instanceof Date ? prop.createdOn : undefined,
              tags: prop.tags as Record<string, string> | undefined,
            });
            if (input.maxResults !== undefined && secrets.length >= input.maxResults) {
              break;
            }
          }
          return { secrets };
        } catch (err) {
          throw mapProviderError(err, 'azure', 'secrets.listSecrets');
        }
      },
    };
  }

  private createNoSqlDriver(): NoSqlDriver {
    const dbName = () => this.azureConfig.cosmosDatabase ?? process.env.AZURE_COSMOS_DATABASE ?? 'default';

    return {
      putItem: async (input: PutItemInput): Promise<PutItemResult> => {
        try {
          const cosmos = await this.getCosmosClient('nosql.putItem');
          const keyField = input.keyField ?? 'id';
          const { id } = extractItemKey(input.item, keyField);
          const doc = keyField === 'id' ? input.item : { ...input.item, id };
          const res = await cosmos.database(dbName()).container(input.table).items.upsert(doc);
          return { item: structuredClone(res.resource ?? doc) };
        } catch (err) {
          throw mapProviderError(err, 'azure', 'nosql.putItem');
        }
      },

      getItem: async (input: GetItemInput): Promise<NoSqlItem | null> => {
        try {
          const cosmos = await this.getCosmosClient('nosql.getItem');
          const { id } = extractItemKey(input.key, input.keyField);
          const res = await cosmos.database(dbName()).container(input.table).item(id, id).read();
          return res.resource ?? null;
        } catch (err) {
          const mapped = mapProviderError(err, 'azure', 'nosql.getItem');
          if (mapped instanceof NotFoundError) return null;
          throw mapped;
        }
      },

      deleteItem: async (input: DeleteItemInput): Promise<void> => {
        try {
          const cosmos = await this.getCosmosClient('nosql.deleteItem');
          const { id } = extractItemKey(input.key, input.keyField);
          await cosmos.database(dbName()).container(input.table).item(id, id).delete();
        } catch (err) {
          const mapped = mapProviderError(err, 'azure', 'nosql.deleteItem');
          if (mapped instanceof NotFoundError) return;
          throw mapped;
        }
      },

      query: async (input: QueryItemsInput): Promise<QueryItemsResult> => {
        try {
          const cosmos = await this.getCosmosClient('nosql.query');
          const { resources } = await cosmos
            .database(dbName())
            .container(input.table)
            .items.query('SELECT * FROM c')
            .fetchAll();
          const filtered = resources.filter((item) => matchesConditions(item, input.where));
          const items = input.limit !== undefined ? filtered.slice(0, input.limit) : filtered;
          return { items };
        } catch (err) {
          throw mapProviderError(err, 'azure', 'nosql.query');
        }
      },
    };
  }

  private createQueueDriver(): QueueDriver {
    const getReceiver = async (queue: string, operation: string): Promise<AzureServiceBusReceiverLike> => {
      let receiver = this.receivers.get(queue);
      if (!receiver) {
        const sb = await this.getServiceBusClient(operation);
        receiver = sb.createReceiver(queue);
        this.receivers.set(queue, receiver);
      }
      return receiver;
    };

    return {
      sendMessage: async (input: SendMessageInput): Promise<SendMessageResult> => {
        try {
          const sb = await this.getServiceBusClient('queue.sendMessage');
          const sender = sb.createSender(input.queue);
          const messageId = crypto.randomUUID();
          await sender.sendMessages({
            messageId,
            body: serializeQueueBody(input.body),
            applicationProperties: input.attributes,
          });
          return { messageId };
        } catch (err) {
          throw mapProviderError(err, 'azure', 'queue.sendMessage');
        }
      },

      receiveMessages: async (input: ReceiveMessagesInput): Promise<ReceiveMessagesResult> => {
        try {
          const receiver = await getReceiver(input.queue, 'queue.receiveMessages');
          const msgs = await receiver.receiveMessages(input.maxMessages ?? 1, {
            maxWaitTimeInMs: (input.waitTimeSeconds ?? 1) * 1000,
          });
          return {
            messages: msgs.map((m) => {
              const receiptHandle = String(m.lockToken ?? m.messageId ?? crypto.randomUUID());
              this.pendingMessages.set(`${input.queue}::${receiptHandle}`, m);
              const rawBody = m.body;
              const body = typeof rawBody === 'string' ? rawBody : JSON.stringify(rawBody ?? '');
              return makeQueueMessage({
                messageId: String(m.messageId ?? receiptHandle),
                body,
                receiptHandle,
                attributes: m.applicationProperties as Record<string, string> | undefined,
              });
            }),
          };
        } catch (err) {
          throw mapProviderError(err, 'azure', 'queue.receiveMessages');
        }
      },

      acknowledgeMessage: async (input: AcknowledgeMessageInput): Promise<void> => {
        try {
          const key = `${input.queue}::${input.receiptHandle}`;
          const msg = this.pendingMessages.get(key);
          if (!msg) return;
          const receiver = await getReceiver(input.queue, 'queue.acknowledgeMessage');
          await receiver.completeMessage(msg);
          this.pendingMessages.delete(key);
        } catch (err) {
          throw mapProviderError(err, 'azure', 'queue.acknowledgeMessage');
        }
      },
    };
  }

  private createComputeDriver(): ComputeDriver {
    return {
      invoke: async (input: InvokeFunctionInput): Promise<InvokeFunctionResult> => {
        try {
          const fetchFn = this.azureConfig.clients?.httpFetch ?? fetch;
          const baseUrl =
            this.azureConfig.functionsBaseUrl ?? process.env.AZURE_FUNCTIONS_BASE_URL;
          if (!baseUrl && !input.functionName.startsWith('http')) {
            throw new ProviderNotConfiguredError(
              'Azure functionsBaseUrl is required (set azure.functionsBaseUrl or AZURE_FUNCTIONS_BASE_URL)',
              { provider: 'azure', operation: 'compute.invoke' },
            );
          }
          const url = input.functionName.startsWith('http')
            ? input.functionName
            : `${baseUrl!.replace(/\/$/, '')}/api/${input.functionName}`;
          const fnKey = this.azureConfig.functionsKey ?? process.env.AZURE_FUNCTIONS_KEY;
          const headers: Record<string, string> = {
            'content-type': 'application/json',
            ...(fnKey ? { 'x-functions-key': fnKey } : {}),
            ...(input.headers ?? {}),
          };
          const res = await fetchFn(url, {
            method: 'POST',
            headers,
            body: input.payload !== undefined ? JSON.stringify(input.payload) : undefined,
          });
          if (res.status === 404) {
            throw new NotFoundError(`Azure Function "${input.functionName}" not found`, {
              provider: 'azure',
              operation: 'compute.invoke',
            });
          }
          if (!res.ok) {
            throw new CloudError(`Azure Function invocation failed with HTTP ${res.status}`, {
              provider: 'azure',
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
          throw mapProviderError(err, 'azure', 'compute.invoke');
        }
      },
    };
  }
}
