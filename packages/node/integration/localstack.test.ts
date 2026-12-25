import assert from 'node:assert/strict';
import { before, describe, it } from 'node:test';
import { CreateTableCommand, DynamoDBClient } from '@aws-sdk/client-dynamodb';
import { CreateBucketCommand, S3Client } from '@aws-sdk/client-s3';
import { CreateQueueCommand, SQSClient } from '@aws-sdk/client-sqs';
import { createCloudClient } from '../src/index.ts';

const endpoint = process.env.LOCALSTACK_ENDPOINT ?? 'http://localhost:4566';
const region = 'us-east-1';
const credentials = { accessKeyId: 'test', secretAccessKey: 'test' };

describe('AwsCloudDriver integration (LocalStack)', () => {
  const bucket = 'cloudcdk-it-bucket';
  const table = 'cloudcdk-it-table';
  const queue = 'cloudcdk-it-queue';

  before(async () => {
    const s3 = new S3Client({ endpoint, region, credentials, forcePathStyle: true });
    await s3.send(new CreateBucketCommand({ Bucket: bucket })).catch(() => {});

    const ddb = new DynamoDBClient({ endpoint, region, credentials });
    await ddb
      .send(
        new CreateTableCommand({
          TableName: table,
          AttributeDefinitions: [{ AttributeName: 'id', AttributeType: 'S' }],
          KeySchema: [{ AttributeName: 'id', KeyType: 'HASH' }],
          BillingMode: 'PAY_PER_REQUEST',
        }),
      )
      .catch(() => {});

    const sqs = new SQSClient({ endpoint, region, credentials });
    await sqs.send(new CreateQueueCommand({ QueueName: queue })).catch(() => {});
  });

  it('exercises S3, Secrets Manager, DynamoDB, and SQS via AwsCloudDriver', async () => {
    const s3Client = new S3Client({ endpoint, region, credentials, forcePathStyle: true });
    const cloud = createCloudClient({
      provider: 'aws',
      aws: {
        region,
        endpoint,
        credentials,
        clients: { s3: s3Client },
      },
    });

    // S3
    await cloud.storage.putObject({
      bucket,
      key: 'hello/world.json',
      body: JSON.stringify({ ok: true }),
      contentType: 'application/json',
    });
    const obj = await cloud.storage.getObject({ bucket, key: 'hello/world.json' });
    assert.deepEqual(obj.json(), { ok: true });
    assert.equal(await cloud.storage.exists({ bucket, key: 'hello/world.json' }), true);

    // Secrets Manager
    await cloud.secrets.setSecret({ name: 'it/api-key', value: 'localstack-secret' });
    const sec = await cloud.secrets.getSecret({ name: 'it/api-key' });
    assert.equal(sec.value, 'localstack-secret');

    // DynamoDB
    await cloud.nosql.putItem({ table, item: { id: 'item-1', status: 'ready', count: 5 } });
    const fetched = await cloud.nosql.getItem({ table, key: 'item-1' });
    assert.equal(fetched?.status, 'ready');

    // SQS
    await cloud.queue.sendMessage({ queue, body: { event: 'it.ok' } });
    const received = await cloud.queue.receiveMessages({ queue, maxMessages: 1 });
    assert.equal(received.messages.length, 1);
    assert.deepEqual(received.messages[0].json(), { event: 'it.ok' });
    await cloud.queue.acknowledgeMessage({
      queue,
      receiptHandle: received.messages[0].receiptHandle,
    });
  });
});
