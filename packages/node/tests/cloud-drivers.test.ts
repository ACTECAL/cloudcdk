import assert from 'node:assert/strict';
import { describe, it } from 'node:test';
import { NotFoundError, createCloudClient } from '../src/index.ts';

describe('Cloud drivers (AWS, GCP, Azure) with injected SDK clients', () => {
  it('AWS driver maps all 5 services and normalizes errors', async () => {
    const s3Objects = new Map<string, { body: Uint8Array; contentType?: string }>();
    const secrets = new Map<string, string>();
    const items = new Map<string, Record<string, unknown>>();
    const sqsMessages: Array<{ MessageId: string; Body: string; ReceiptHandle: string }> = [];

    const awsClient = createCloudClient({
      provider: 'aws',
      aws: {
        region: 'us-east-1',
        clients: {
          s3: {
            async send(cmd: { commandName: string; input: Record<string, unknown> }) {
              if (cmd.commandName === 'PutObjectCommand') {
                s3Objects.set(`${cmd.input.Bucket}/${cmd.input.Key}`, {
                  body: cmd.input.Body as Uint8Array,
                  contentType: cmd.input.ContentType as string | undefined,
                });
                return { ETag: '"abc123"' };
              }
              if (cmd.commandName === 'GetObjectCommand') {
                const found = s3Objects.get(`${cmd.input.Bucket}/${cmd.input.Key}`);
                if (!found) {
                  const err = new Error('NoSuchKey');
                  err.name = 'NoSuchKey';
                  throw err;
                }
                return { Body: found.body, ContentType: found.contentType, ETag: '"abc123"' };
              }
              if (cmd.commandName === 'HeadObjectCommand') {
                if (!s3Objects.has(`${cmd.input.Bucket}/${cmd.input.Key}`)) {
                  const err = new Error('NotFound');
                  err.name = 'NotFound';
                  throw err;
                }
                return {};
              }
              return {};
            },
          },
          s3Presigner: async (_c, cmd: { input: Record<string, unknown> }, opts) =>
            `https://s3.example.com/${cmd.input.Bucket}/${cmd.input.Key}?expires=${opts.expiresIn}`,
          secretsManager: {
            async send(cmd: { commandName: string; input: Record<string, unknown> }) {
              if (cmd.commandName === 'PutSecretValueCommand') {
                if (!secrets.has(String(cmd.input.SecretId))) {
                  const err = new Error('ResourceNotFoundException');
                  err.name = 'ResourceNotFoundException';
                  throw err;
                }
                secrets.set(String(cmd.input.SecretId), String(cmd.input.SecretString));
                return { VersionId: 'v2' };
              }
              if (cmd.commandName === 'CreateSecretCommand') {
                secrets.set(String(cmd.input.Name), String(cmd.input.SecretString));
                return { VersionId: 'v1' };
              }
              if (cmd.commandName === 'GetSecretValueCommand') {
                const val = secrets.get(String(cmd.input.SecretId));
                if (val === undefined) {
                  const err = new Error('ResourceNotFoundException');
                  err.name = 'ResourceNotFoundException';
                  throw err;
                }
                return { Name: cmd.input.SecretId, SecretString: val, VersionId: 'v1' };
              }
              return {};
            },
          },
          dynamodbDoc: {
            async send(cmd: { commandName: string; input: Record<string, unknown> }) {
              if (cmd.commandName === 'PutCommand') {
                const item = cmd.input.Item as Record<string, unknown>;
                items.set(String(item.id), item);
                return {};
              }
              if (cmd.commandName === 'GetCommand') {
                const key = cmd.input.Key as Record<string, unknown>;
                return { Item: items.get(String(key.id)) };
              }
              if (cmd.commandName === 'ScanCommand') {
                return { Items: Array.from(items.values()) };
              }
              return {};
            },
          },
          sqs: {
            async send(cmd: { commandName: string; input: Record<string, unknown> }) {
              if (cmd.commandName === 'GetQueueUrlCommand') {
                return { QueueUrl: `https://sqs.us-east-1.amazonaws.com/123/${cmd.input.QueueName}` };
              }
              if (cmd.commandName === 'SendMessageCommand') {
                sqsMessages.push({
                  MessageId: 'm-1',
                  Body: String(cmd.input.MessageBody),
                  ReceiptHandle: 'rh-1',
                });
                return { MessageId: 'm-1' };
              }
              if (cmd.commandName === 'ReceiveMessageCommand') {
                return { Messages: sqsMessages.splice(0, 1) };
              }
              return {};
            },
          },
          lambda: {
            async send(cmd: { commandName: string; input: Record<string, unknown> }) {
              if (cmd.commandName === 'InvokeCommand') {
                return {
                  StatusCode: 200,
                  Payload: new TextEncoder().encode(JSON.stringify({ ok: true })),
                };
              }
              return {};
            },
          },
        },
      },
    });

    await awsClient.storage.putObject({ bucket: 'b1', key: 'k1', body: 'hi-aws' });
    assert.equal((await awsClient.storage.getObject({ bucket: 'b1', key: 'k1' })).text(), 'hi-aws');
    assert.equal(await awsClient.storage.exists({ bucket: 'b1', key: 'nope' }), false);
    assert.match(
      await awsClient.storage.getSignedUrl({ bucket: 'b1', key: 'k1', operation: 'get' }),
      /s3\.example\.com\/b1\/k1/,
    );
    await assert.rejects(
      () => awsClient.storage.getObject({ bucket: 'b1', key: 'nope' }),
      NotFoundError,
    );

    const created = await awsClient.secrets.setSecret({ name: 'svc/token', value: 'tok1' });
    assert.equal(created.version, 'v1');
    assert.equal((await awsClient.secrets.getSecret({ name: 'svc/token' })).value, 'tok1');

    await awsClient.nosql.putItem({ table: 'orders', item: { id: 'o1', total: 50 } });
    assert.equal((await awsClient.nosql.getItem({ table: 'orders', key: 'o1' }))?.total, 50);

    await awsClient.queue.sendMessage({ queue: 'orders-q', body: { id: 'o1' } });
    const msgs = await awsClient.queue.receiveMessages({ queue: 'orders-q' });
    assert.deepEqual(msgs.messages[0].json(), { id: 'o1' });
    await awsClient.queue.acknowledgeMessage({
      queue: 'orders-q',
      receiptHandle: msgs.messages[0].receiptHandle,
    });

    const fnRes = await awsClient.compute.invoke({ functionName: 'fn', payload: { x: 1 } });
    assert.deepEqual(fnRes.payload, { ok: true });
  });

  it('GCP driver maps all 5 services', async () => {
    const gcs = new Map<string, Uint8Array>();
    const gcpClient = createCloudClient({
      provider: 'gcp',
      gcp: {
        projectId: 'my-proj',
        clients: {
          storage: {
            bucket: (b: string) => ({
              file: (k: string) => ({
                save: async (data: Uint8Array) => {
                  gcs.set(`${b}/${k}`, data);
                },
                download: async () => {
                  const v = gcs.get(`${b}/${k}`);
                  if (!v) throw Object.assign(new Error('Not found'), { code: 404, statusCode: 404 });
                  return [v];
                },
                getMetadata: async () => [{ contentType: 'text/plain' }],
                delete: async () => {
                  gcs.delete(`${b}/${k}`);
                },
                exists: async () => [gcs.has(`${b}/${k}`)],
                getSignedUrl: async () => [`https://storage.googleapis.com/${b}/${k}?sig=1`],
              }),
              getFiles: async () => [[{ name: 'hello.txt', metadata: { size: '2' } }], null],
            }),
          },
          secretManager: {
            accessSecretVersion: async () => [{ name: 'projects/my-proj/secrets/s1/versions/3', payload: { data: new TextEncoder().encode('val3') } }],
            createSecret: async () => [{}],
            addSecretVersion: async () => [{ name: 'projects/my-proj/secrets/s1/versions/4' }],
            deleteSecret: async () => {},
            listSecrets: async () => [[{ name: 'projects/my-proj/secrets/s1' }]],
          },
          firestore: {
            collection: () => ({
              doc: () => ({
                set: async () => {},
                get: async () => ({ exists: true, data: () => ({ id: 'd1', active: true }) }),
                delete: async () => {},
              }),
              get: async () => ({ docs: [{ data: () => ({ id: 'd1', active: true }) }] }),
            }),
          },
          pubsub: {
            topic: () => ({ publishMessage: async () => 'ps-1' }),
            pull: async () => [{ ackId: 'ack-1', message: { messageId: 'ps-1', data: new TextEncoder().encode('{"ok":true}') } }],
            acknowledge: async () => {},
          },
          functionsInvoker: async (fn, payload) => ({
            statusCode: 200,
            payload: { fn, echo: payload },
          }),
        },
      },
    });

    await gcpClient.storage.putObject({ bucket: 'gb', key: 'hello.txt', body: 'hi' });
    assert.equal((await gcpClient.storage.getObject({ bucket: 'gb', key: 'hello.txt' })).text(), 'hi');
    assert.equal((await gcpClient.secrets.getSecret({ name: 's1' })).value, 'val3');
    assert.equal((await gcpClient.nosql.getItem({ table: 't', key: 'd1' }))?.active, true);
    const pulled = await gcpClient.queue.receiveMessages({ queue: 'sub1' });
    assert.deepEqual(pulled.messages[0].json(), { ok: true });
    const inv = await gcpClient.compute.invoke({ functionName: 'worker', payload: { n: 1 } });
    assert.deepEqual(inv.payload, { fn: 'worker', echo: { n: 1 } });
  });

  it('Azure driver maps all 5 services', async () => {
    const blobs = new Map<string, Uint8Array>();
    const azureClient = createCloudClient({
      provider: 'azure',
      azure: {
        cosmosDatabase: 'appdb',
        functionsBaseUrl: 'https://myfunc.azurewebsites.net',
        clients: {
          blobService: {
            getContainerClient: (c: string) => ({
              getBlockBlobClient: (k: string) => ({
                uploadData: async (data: Uint8Array) => {
                  blobs.set(`${c}/${k}`, data);
                  return { etag: '"az1"' };
                },
                download: async () => ({
                  readableStreamBody: blobs.get(`${c}/${k}`),
                  contentType: 'text/plain',
                }),
                deleteIfExists: async () => {},
                exists: async () => blobs.has(`${c}/${k}`),
                generateSasUrl: async () => `https://acct.blob.core.windows.net/${c}/${k}?sv=1`,
              }),
              async *listBlobsFlat() {
                yield { name: 'a.txt', properties: { contentLength: 2 } };
              },
            }),
          },
          secretClient: {
            getSecret: async (name: string) => ({ name, value: 'az-secret', properties: { version: '1' } }),
            setSecret: async (name: string) => ({ name, properties: { version: '2' } }),
            beginDeleteSecret: async () => ({ pollUntilDone: async () => {} }),
            async *listPropertiesOfSecrets() {
              yield { name: 'kv-secret' };
            },
          },
          cosmosClient: {
            database: () => ({
              container: () => ({
                items: {
                  upsert: async (item: Record<string, unknown>) => ({ resource: item }),
                  query: () => ({ fetchAll: async () => ({ resources: [{ id: 'c1', tier: 'pro' }] }) }),
                },
                item: () => ({
                  read: async () => ({ resource: { id: 'c1', tier: 'pro' } }),
                  delete: async () => {},
                }),
              }),
            }),
          },
          serviceBusClient: {
            createSender: () => ({ sendMessages: async () => {} }),
            createReceiver: () => ({
              receiveMessages: async () => [{ messageId: 'sb-1', lockToken: 'lt-1', body: '{"evt":"paid"}' }],
              completeMessage: async () => {},
            }),
          },
          httpFetch: async () =>
            new Response(JSON.stringify({ status: 'accepted' }), {
              status: 200,
              headers: { 'content-type': 'application/json' },
            }),
        },
      },
    });

    await azureClient.storage.putObject({ bucket: 'c1', key: 'a.txt', body: 'hi' });
    assert.equal((await azureClient.storage.getObject({ bucket: 'c1', key: 'a.txt' })).text(), 'hi');
    assert.equal((await azureClient.secrets.getSecret({ name: 'kv-secret' })).value, 'az-secret');
    assert.equal((await azureClient.nosql.getItem({ table: 'items', key: 'c1' }))?.tier, 'pro');
    const msgs = await azureClient.queue.receiveMessages({ queue: 'q1' });
    assert.deepEqual(msgs.messages[0].json(), { evt: 'paid' });
    await azureClient.queue.acknowledgeMessage({ queue: 'q1', receiptHandle: msgs.messages[0].receiptHandle });
    const fnRes = await azureClient.compute.invoke({ functionName: 'processOrder', payload: { id: 9 } });
    assert.deepEqual(fnRes.payload, { status: 'accepted' });
  });
});
