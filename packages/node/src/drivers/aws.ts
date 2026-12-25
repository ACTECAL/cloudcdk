import {
  CloudError,
  NotFoundError,
  ProviderNotConfiguredError,
  mapProviderError,
} from '../errors.ts';
import type {
  AcknowledgeMessageInput,
  AwsConfig,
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

type AnyClient = { send(command: unknown): Promise<Record<string, unknown>> };

function buildAwsClientOptions(aws: AwsConfig): Record<string, unknown> {
  const opts: Record<string, unknown> = {};
  const region = aws.region ?? process.env.AWS_REGION ?? process.env.AWS_DEFAULT_REGION;
  if (region) opts.region = region;
  const endpoint = aws.endpoint ?? process.env.AWS_ENDPOINT_URL;
  if (endpoint) opts.endpoint = endpoint;
  if (aws.credentials) opts.credentials = aws.credentials;
  return opts;
}

/**
 * AWS driver wrapping @aws-sdk/client-* (S3, Secrets Manager, DynamoDB, SQS, Lambda).
 */
export class AwsCloudDriver implements CloudDriver {
  readonly provider = 'aws';
  readonly storage: StorageDriver;
  readonly secrets: SecretDriver;
  readonly nosql: NoSqlDriver;
  readonly queue: QueueDriver;
  readonly compute: ComputeDriver;

  private readonly awsConfig: AwsConfig;
  private s3Client?: AnyClient;
  private secretsClient?: AnyClient;
  private ddbDocClient?: AnyClient;
  private sqsClient?: AnyClient;
  private lambdaClient?: AnyClient;
  private readonly queueUrlCache = new Map<string, string>();

  constructor(config: CloudConfig = {}) {
    this.awsConfig = config.aws ?? {};
    const clients = this.awsConfig.clients;
    if (clients?.s3) this.s3Client = clients.s3 as AnyClient;
    if (clients?.secretsManager) this.secretsClient = clients.secretsManager as AnyClient;
    if (clients?.dynamodbDoc) this.ddbDocClient = clients.dynamodbDoc as AnyClient;
    if (clients?.sqs) this.sqsClient = clients.sqs as AnyClient;
    if (clients?.lambda) this.lambdaClient = clients.lambda as AnyClient;

    this.storage = this.createStorageDriver();
    this.secrets = this.createSecretDriver();
    this.nosql = this.createNoSqlDriver();
    this.queue = this.createQueueDriver();
    this.compute = this.createComputeDriver();
  }

  private async tryLoadModule(
    packageName: string,
    hasInjectedClient: boolean,
    operation: string,
  ): Promise<Record<string, unknown>> {
    try {
      return await loadOptionalModule<Record<string, unknown>>(packageName, 'aws', operation);
    } catch (err) {
      if (hasInjectedClient) {
        return new Proxy(
          {},
          {
            get(_target, prop) {
              if (typeof prop === 'string' && prop.endsWith('Command')) {
                return class MockAwsCommand {
                  readonly commandName = prop;
                  readonly input: unknown;
                  constructor(input: unknown) {
                    this.input = input;
                  }
                };
              }
              return undefined;
            },
          },
        ) as Record<string, unknown>;
      }
      throw err;
    }
  }

  private async getS3Client(operation: string): Promise<{ client: AnyClient; mod: Record<string, unknown> }> {
    const mod = await this.tryLoadModule('@aws-sdk/client-s3', Boolean(this.s3Client), operation);
    if (!this.s3Client) {
      const S3Client = mod.S3Client as new (opts: Record<string, unknown>) => AnyClient;
      this.s3Client = new S3Client(buildAwsClientOptions(this.awsConfig));
    }
    return { client: this.s3Client, mod };
  }

  private async getSecretsClient(operation: string): Promise<{ client: AnyClient; mod: Record<string, unknown> }> {
    const mod = await this.tryLoadModule(
      '@aws-sdk/client-secrets-manager',
      Boolean(this.secretsClient),
      operation,
    );
    if (!this.secretsClient) {
      const SecretsManagerClient = mod.SecretsManagerClient as new (opts: Record<string, unknown>) => AnyClient;
      this.secretsClient = new SecretsManagerClient(buildAwsClientOptions(this.awsConfig));
    }
    return { client: this.secretsClient, mod };
  }

  private async getDynamoDocClient(operation: string): Promise<{ client: AnyClient; lib: Record<string, unknown> }> {
    const lib = await this.tryLoadModule(
      '@aws-sdk/lib-dynamodb',
      Boolean(this.ddbDocClient),
      operation,
    );
    if (!this.ddbDocClient) {
      const baseMod = await loadOptionalModule<Record<string, unknown>>(
        '@aws-sdk/client-dynamodb',
        'aws',
        operation,
      );
      const DynamoDBClient = baseMod.DynamoDBClient as new (opts: Record<string, unknown>) => unknown;
      const DynamoDBDocumentClient = lib.DynamoDBDocumentClient as {
        from(client: unknown): AnyClient;
      };
      this.ddbDocClient = DynamoDBDocumentClient.from(
        new DynamoDBClient(buildAwsClientOptions(this.awsConfig)),
      );
    }
    return { client: this.ddbDocClient, lib };
  }

  private async getSqsClient(operation: string): Promise<{ client: AnyClient; mod: Record<string, unknown> }> {
    const mod = await this.tryLoadModule('@aws-sdk/client-sqs', Boolean(this.sqsClient), operation);
    if (!this.sqsClient) {
      const SQSClient = mod.SQSClient as new (opts: Record<string, unknown>) => AnyClient;
      this.sqsClient = new SQSClient(buildAwsClientOptions(this.awsConfig));
    }
    return { client: this.sqsClient, mod };
  }

  private async getLambdaClient(operation: string): Promise<{ client: AnyClient; mod: Record<string, unknown> }> {
    const mod = await this.tryLoadModule('@aws-sdk/client-lambda', Boolean(this.lambdaClient), operation);
    if (!this.lambdaClient) {
      const LambdaClient = mod.LambdaClient as new (opts: Record<string, unknown>) => AnyClient;
      this.lambdaClient = new LambdaClient(buildAwsClientOptions(this.awsConfig));
    }
    return { client: this.lambdaClient, mod };
  }

  private async resolveSqsQueueUrl(
    queueNameOrUrl: string,
    client: AnyClient,
    mod: Record<string, unknown>,
  ): Promise<string> {
    if (queueNameOrUrl.startsWith('http://') || queueNameOrUrl.startsWith('https://')) {
      return queueNameOrUrl;
    }
    const cached = this.queueUrlCache.get(queueNameOrUrl);
    if (cached) return cached;
    const GetQueueUrlCommand = mod.GetQueueUrlCommand as new (args: unknown) => unknown;
    const res = await client.send(new GetQueueUrlCommand({ QueueName: queueNameOrUrl }));
    const url = res.QueueUrl as string | undefined;
    if (!url) {
      throw new NotFoundError(`SQS queue "${queueNameOrUrl}" not found`, {
        provider: 'aws',
        operation: 'queue.resolveUrl',
      });
    }
    this.queueUrlCache.set(queueNameOrUrl, url);
    return url;
  }

  private createStorageDriver(): StorageDriver {
    return {
      putObject: async (input: PutObjectInput): Promise<PutObjectResult> => {
        try {
          const { client, mod } = await this.getS3Client('storage.putObject');
          const PutObjectCommand = mod.PutObjectCommand as new (args: unknown) => unknown;
          const res = await client.send(
            new PutObjectCommand({
              Bucket: input.bucket,
              Key: input.key,
              Body: toUint8Array(input.body),
              ContentType: input.contentType,
              Metadata: input.metadata,
            }),
          );
          return {
            bucket: input.bucket,
            key: input.key,
            etag: typeof res.ETag === 'string' ? res.ETag.replaceAll('"', '') : undefined,
            versionId: typeof res.VersionId === 'string' ? res.VersionId : undefined,
          };
        } catch (err) {
          throw mapProviderError(err, 'aws', 'storage.putObject');
        }
      },

      getObject: async (input: GetObjectInput): Promise<GetObjectResult> => {
        try {
          const { client, mod } = await this.getS3Client('storage.getObject');
          const GetObjectCommand = mod.GetObjectCommand as new (args: unknown) => unknown;
          const res = await client.send(
            new GetObjectCommand({ Bucket: input.bucket, Key: input.key }),
          );
          const body = await streamToUint8Array(res.Body);
          return makeGetObjectResult({
            bucket: input.bucket,
            key: input.key,
            body,
            contentType: typeof res.ContentType === 'string' ? res.ContentType : undefined,
            metadata: res.Metadata as Record<string, string> | undefined,
            etag: typeof res.ETag === 'string' ? res.ETag.replaceAll('"', '') : undefined,
          });
        } catch (err) {
          throw mapProviderError(err, 'aws', 'storage.getObject');
        }
      },

      deleteObject: async (input: ObjectReferenceInput): Promise<void> => {
        try {
          const { client, mod } = await this.getS3Client('storage.deleteObject');
          const DeleteObjectCommand = mod.DeleteObjectCommand as new (args: unknown) => unknown;
          await client.send(new DeleteObjectCommand({ Bucket: input.bucket, Key: input.key }));
        } catch (err) {
          throw mapProviderError(err, 'aws', 'storage.deleteObject');
        }
      },

      exists: async (input: ObjectReferenceInput): Promise<boolean> => {
        try {
          const { client, mod } = await this.getS3Client('storage.exists');
          const HeadObjectCommand = mod.HeadObjectCommand as new (args: unknown) => unknown;
          await client.send(new HeadObjectCommand({ Bucket: input.bucket, Key: input.key }));
          return true;
        } catch (err) {
          const mapped = mapProviderError(err, 'aws', 'storage.exists');
          if (mapped instanceof NotFoundError) return false;
          throw mapped;
        }
      },

      listObjects: async (input: ListObjectsInput): Promise<ListObjectsResult> => {
        try {
          const { client, mod } = await this.getS3Client('storage.listObjects');
          const ListObjectsV2Command = mod.ListObjectsV2Command as new (args: unknown) => unknown;
          const res = await client.send(
            new ListObjectsV2Command({
              Bucket: input.bucket,
              Prefix: input.prefix,
              MaxKeys: input.maxKeys,
            }),
          );
          const contents = (res.Contents as Array<Record<string, unknown>> | undefined) ?? [];
          return {
            objects: contents.map((item) => ({
              key: String(item.Key ?? ''),
              size: typeof item.Size === 'number' ? item.Size : undefined,
              lastModified: item.LastModified instanceof Date ? item.LastModified : undefined,
              etag: typeof item.ETag === 'string' ? item.ETag.replaceAll('"', '') : undefined,
            })),
            isTruncated: Boolean(res.IsTruncated),
          };
        } catch (err) {
          throw mapProviderError(err, 'aws', 'storage.listObjects');
        }
      },

      getSignedUrl: async (input: GetSignedUrlInput): Promise<string> => {
        try {
          const { client, mod } = await this.getS3Client('storage.getSignedUrl');
          const Command = (input.operation === 'put'
            ? mod.PutObjectCommand
            : mod.GetObjectCommand) as new (args: unknown) => unknown;
          const command = new Command({ Bucket: input.bucket, Key: input.key });
          const expiresIn = input.expiresInSeconds ?? 900;
          if (this.awsConfig.clients?.s3Presigner) {
            return await this.awsConfig.clients.s3Presigner(client, command, { expiresIn });
          }
          const presigner = await loadOptionalModule<{
            getSignedUrl(c: unknown, cmd: unknown, opts: { expiresIn: number }): Promise<string>;
          }>('@aws-sdk/s3-request-presigner', 'aws', 'storage.getSignedUrl');
          return await presigner.getSignedUrl(client, command, { expiresIn });
        } catch (err) {
          throw mapProviderError(err, 'aws', 'storage.getSignedUrl');
        }
      },
    };
  }

  private createSecretDriver(): SecretDriver {
    return {
      getSecret: async (input: GetSecretInput): Promise<GetSecretResult> => {
        try {
          const { client, mod } = await this.getSecretsClient('secrets.getSecret');
          const GetSecretValueCommand = mod.GetSecretValueCommand as new (args: unknown) => unknown;
          const res = await client.send(
            new GetSecretValueCommand({
              SecretId: input.name,
              VersionId: input.version,
            }),
          );
          const value =
            typeof res.SecretString === 'string'
              ? res.SecretString
              : res.SecretBinary instanceof Uint8Array
                ? new TextDecoder().decode(res.SecretBinary)
                : '';
          return {
            name: typeof res.Name === 'string' ? res.Name : input.name,
            value,
            version: typeof res.VersionId === 'string' ? res.VersionId : undefined,
            createdAt: res.CreatedDate instanceof Date ? res.CreatedDate : undefined,
          };
        } catch (err) {
          throw mapProviderError(err, 'aws', 'secrets.getSecret');
        }
      },

      setSecret: async (input: SetSecretInput): Promise<SetSecretResult> => {
        try {
          const { client, mod } = await this.getSecretsClient('secrets.setSecret');
          const PutSecretValueCommand = mod.PutSecretValueCommand as new (args: unknown) => unknown;
          try {
            const res = await client.send(
              new PutSecretValueCommand({
                SecretId: input.name,
                SecretString: input.value,
              }),
            );
            return {
              name: input.name,
              version: typeof res.VersionId === 'string' ? res.VersionId : undefined,
            };
          } catch (putErr) {
            const mapped = mapProviderError(putErr, 'aws', 'secrets.setSecret');
            if (!(mapped instanceof NotFoundError)) throw mapped;
            const CreateSecretCommand = mod.CreateSecretCommand as new (args: unknown) => unknown;
            const tags = input.tags
              ? Object.entries(input.tags).map(([Key, Value]) => ({ Key, Value }))
              : undefined;
            const created = await client.send(
              new CreateSecretCommand({
                Name: input.name,
                SecretString: input.value,
                Description: input.description,
                Tags: tags,
              }),
            );
            return {
              name: input.name,
              version: typeof created.VersionId === 'string' ? created.VersionId : undefined,
            };
          }
        } catch (err) {
          throw mapProviderError(err, 'aws', 'secrets.setSecret');
        }
      },

      deleteSecret: async (input: DeleteSecretInput): Promise<void> => {
        try {
          const { client, mod } = await this.getSecretsClient('secrets.deleteSecret');
          const DeleteSecretCommand = mod.DeleteSecretCommand as new (args: unknown) => unknown;
          await client.send(
            new DeleteSecretCommand({
              SecretId: input.name,
              ForceDeleteWithoutRecovery: input.force ?? false,
            }),
          );
        } catch (err) {
          throw mapProviderError(err, 'aws', 'secrets.deleteSecret');
        }
      },

      listSecrets: async (input: ListSecretsInput = {}): Promise<ListSecretsResult> => {
        try {
          const { client, mod } = await this.getSecretsClient('secrets.listSecrets');
          const ListSecretsCommand = mod.ListSecretsCommand as new (args: unknown) => unknown;
          const Filters = input.prefix
            ? [{ Key: 'name', Values: [input.prefix] }]
            : undefined;
          const res = await client.send(
            new ListSecretsCommand({
              MaxResults: input.maxResults,
              Filters,
            }),
          );
          const list = (res.SecretList as Array<Record<string, unknown>> | undefined) ?? [];
          return {
            secrets: list.map((s) => ({
              name: String(s.Name ?? ''),
              createdAt: s.CreatedDate instanceof Date ? s.CreatedDate : undefined,
              tags: Array.isArray(s.Tags)
                ? Object.fromEntries(
                    (s.Tags as Array<{ Key: string; Value: string }>).map((t) => [t.Key, t.Value]),
                  )
                : undefined,
            })),
          };
        } catch (err) {
          throw mapProviderError(err, 'aws', 'secrets.listSecrets');
        }
      },
    };
  }

  private createNoSqlDriver(): NoSqlDriver {
    return {
      putItem: async (input: PutItemInput): Promise<PutItemResult> => {
        try {
          const { client, lib } = await this.getDynamoDocClient('nosql.putItem');
          const PutCommand = lib.PutCommand as new (args: unknown) => unknown;
          await client.send(new PutCommand({ TableName: input.table, Item: input.item }));
          return { item: structuredClone(input.item) };
        } catch (err) {
          throw mapProviderError(err, 'aws', 'nosql.putItem');
        }
      },

      getItem: async (input: GetItemInput): Promise<NoSqlItem | null> => {
        try {
          const { client, lib } = await this.getDynamoDocClient('nosql.getItem');
          const GetCommand = lib.GetCommand as new (args: unknown) => unknown;
          const { keyObj } = extractItemKey(input.key, input.keyField);
          const res = await client.send(new GetCommand({ TableName: input.table, Key: keyObj }));
          return (res.Item as NoSqlItem | undefined) ?? null;
        } catch (err) {
          throw mapProviderError(err, 'aws', 'nosql.getItem');
        }
      },

      deleteItem: async (input: DeleteItemInput): Promise<void> => {
        try {
          const { client, lib } = await this.getDynamoDocClient('nosql.deleteItem');
          const DeleteCommand = lib.DeleteCommand as new (args: unknown) => unknown;
          const { keyObj } = extractItemKey(input.key, input.keyField);
          await client.send(new DeleteCommand({ TableName: input.table, Key: keyObj }));
        } catch (err) {
          throw mapProviderError(err, 'aws', 'nosql.deleteItem');
        }
      },

      query: async (input: QueryItemsInput): Promise<QueryItemsResult> => {
        try {
          const { client, lib } = await this.getDynamoDocClient('nosql.query');
          const ScanCommand = lib.ScanCommand as new (args: unknown) => unknown;
          const res = await client.send(
            new ScanCommand({
              TableName: input.table,
            }),
          );
          const rawItems = (res.Items as NoSqlItem[] | undefined) ?? [];
          const filtered = rawItems.filter((item) => matchesConditions(item, input.where));
          const items = input.limit !== undefined ? filtered.slice(0, input.limit) : filtered;
          return { items };
        } catch (err) {
          throw mapProviderError(err, 'aws', 'nosql.query');
        }
      },
    };
  }

  private createQueueDriver(): QueueDriver {
    return {
      sendMessage: async (input: SendMessageInput): Promise<SendMessageResult> => {
        try {
          const { client, mod } = await this.getSqsClient('queue.sendMessage');
          const queueUrl = await this.resolveSqsQueueUrl(input.queue, client, mod);
          const SendMessageCommand = mod.SendMessageCommand as new (args: unknown) => unknown;
          const MessageAttributes = input.attributes
            ? Object.fromEntries(
                Object.entries(input.attributes).map(([k, v]) => [
                  k,
                  { DataType: 'String', StringValue: v },
                ]),
              )
            : undefined;
          const res = await client.send(
            new SendMessageCommand({
              QueueUrl: queueUrl,
              MessageBody: serializeQueueBody(input.body),
              DelaySeconds: input.delaySeconds,
              MessageAttributes,
            }),
          );
          return { messageId: String(res.MessageId ?? '') };
        } catch (err) {
          throw mapProviderError(err, 'aws', 'queue.sendMessage');
        }
      },

      receiveMessages: async (input: ReceiveMessagesInput): Promise<ReceiveMessagesResult> => {
        try {
          const { client, mod } = await this.getSqsClient('queue.receiveMessages');
          const queueUrl = await this.resolveSqsQueueUrl(input.queue, client, mod);
          const ReceiveMessageCommand = mod.ReceiveMessageCommand as new (args: unknown) => unknown;
          const res = await client.send(
            new ReceiveMessageCommand({
              QueueUrl: queueUrl,
              MaxNumberOfMessages: input.maxMessages ?? 1,
              WaitTimeSeconds: input.waitTimeSeconds ?? 0,
              MessageAttributeNames: ['All'],
            }),
          );
          const msgs = (res.Messages as Array<Record<string, unknown>> | undefined) ?? [];
          return {
            messages: msgs.map((m) => {
              const rawAttrs = m.MessageAttributes as
                | Record<string, { StringValue?: string }>
                | undefined;
              const attributes = rawAttrs
                ? Object.fromEntries(
                    Object.entries(rawAttrs)
                      .filter(([, val]) => typeof val?.StringValue === 'string')
                      .map(([k, val]) => [k, val.StringValue as string]),
                  )
                : undefined;
              return makeQueueMessage({
                messageId: String(m.MessageId ?? ''),
                body: String(m.Body ?? ''),
                receiptHandle: String(m.ReceiptHandle ?? ''),
                attributes,
              });
            }),
          };
        } catch (err) {
          throw mapProviderError(err, 'aws', 'queue.receiveMessages');
        }
      },

      acknowledgeMessage: async (input: AcknowledgeMessageInput): Promise<void> => {
        try {
          const { client, mod } = await this.getSqsClient('queue.acknowledgeMessage');
          const queueUrl = await this.resolveSqsQueueUrl(input.queue, client, mod);
          const DeleteMessageCommand = mod.DeleteMessageCommand as new (args: unknown) => unknown;
          await client.send(
            new DeleteMessageCommand({
              QueueUrl: queueUrl,
              ReceiptHandle: input.receiptHandle,
            }),
          );
        } catch (err) {
          throw mapProviderError(err, 'aws', 'queue.acknowledgeMessage');
        }
      },
    };
  }

  private createComputeDriver(): ComputeDriver {
    return {
      invoke: async (input: InvokeFunctionInput): Promise<InvokeFunctionResult> => {
        try {
          const { client, mod } = await this.getLambdaClient('compute.invoke');
          const InvokeCommand = mod.InvokeCommand as new (args: unknown) => unknown;
          const invocationType = input.invocationType === 'async' ? 'Event' : 'RequestResponse';
          const payloadBytes =
            input.payload !== undefined
              ? toUint8Array(
                  typeof input.payload === 'string'
                    ? input.payload
                    : JSON.stringify(input.payload),
                )
              : undefined;
          const res = await client.send(
            new InvokeCommand({
              FunctionName: input.functionName,
              InvocationType: invocationType,
              Payload: payloadBytes,
            }),
          );
          if (typeof res.FunctionError === 'string') {
            throw new CloudError(`Lambda invocation failed: ${res.FunctionError}`, {
              provider: 'aws',
              operation: 'compute.invoke',
            });
          }
          let parsed: unknown = null;
          if (res.Payload) {
            const rawText = new TextDecoder().decode(await streamToUint8Array(res.Payload));
            if (rawText.length > 0) {
              try {
                parsed = JSON.parse(rawText);
              } catch {
                parsed = rawText;
              }
            }
          }
          return {
            statusCode: typeof res.StatusCode === 'number' ? res.StatusCode : 200,
            payload: parsed,
            executedAt: new Date(),
          };
        } catch (err) {
          throw mapProviderError(err, 'aws', 'compute.invoke');
        }
      },
    };
  }
}
