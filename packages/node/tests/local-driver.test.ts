import assert from 'node:assert/strict';
import { describe, it } from 'node:test';
import {
  NotFoundError,
  ValidationError,
  clearLocalNamespace,
  createCloudClient,
} from '../src/index.ts';

describe('LocalCloudDriver full parity', () => {
  it('handles object storage lifecycle', async () => {
    const client = createCloudClient({ provider: 'local' });

    await client.storage.putObject({
      bucket: 'docs',
      key: 'a/hello.json',
      body: JSON.stringify({ hello: 'world' }),
      contentType: 'application/json',
      metadata: { owner: 'platform' },
    });
    await client.storage.putObject({
      bucket: 'docs',
      key: 'a/notes.txt',
      body: 'plain text',
    });
    await client.storage.putObject({
      bucket: 'docs',
      key: 'b/bin.dat',
      body: new Uint8Array([1, 2, 3, 4]),
    });

    assert.equal(await client.storage.exists({ bucket: 'docs', key: 'a/hello.json' }), true);
    assert.equal(await client.storage.exists({ bucket: 'docs', key: 'missing' }), false);

    const jsonObj = await client.storage.getObject({ bucket: 'docs', key: 'a/hello.json' });
    assert.deepEqual(jsonObj.json(), { hello: 'world' });
    assert.equal(jsonObj.contentType, 'application/json');
    assert.deepEqual(jsonObj.metadata, { owner: 'platform' });

    const binObj = await client.storage.getObject({ bucket: 'docs', key: 'b/bin.dat' });
    assert.deepEqual(binObj.body, new Uint8Array([1, 2, 3, 4]));

    const listed = await client.storage.listObjects({ bucket: 'docs', prefix: 'a/', maxKeys: 1 });
    assert.equal(listed.objects.length, 1);
    assert.equal(listed.objects[0].key, 'a/hello.json');
    assert.equal(listed.isTruncated, true);

    const url = await client.storage.getSignedUrl({
      bucket: 'docs',
      key: 'a/hello.json',
      operation: 'get',
      expiresInSeconds: 60,
    });
    assert.match(url, /^local:\/\/docs\/a%2Fhello\.json\?op=get&expires=60$/);

    await client.storage.deleteObject({ bucket: 'docs', key: 'a/notes.txt' });
    assert.equal(await client.storage.exists({ bucket: 'docs', key: 'a/notes.txt' }), false);

    await assert.rejects(
      () => client.storage.getObject({ bucket: 'docs', key: 'a/notes.txt' }),
      NotFoundError,
    );
  });

  it('handles secrets manager versioning, json, and listing', async () => {
    const client = createCloudClient({ provider: 'local' });

    const v1 = await client.secrets.setSecret({
      name: 'db/creds',
      value: JSON.stringify({ user: 'app', pass: 'p1' }),
      tags: { env: 'dev' },
    });
    const v2 = await client.secrets.setSecret({
      name: 'db/creds',
      value: JSON.stringify({ user: 'app', pass: 'p2' }),
    });
    await client.secrets.setSecret({ name: 'api/key', value: 'secret-token' });

    assert.equal(v1.version, 'v1');
    assert.equal(v2.version, 'v2');

    const latest = await client.secrets.getSecret({ name: 'db/creds' });
    assert.equal(latest.version, 'v2');
    assert.deepEqual(await client.secrets.getSecretJson({ name: 'db/creds' }), {
      user: 'app',
      pass: 'p2',
    });

    const pinned = await client.secrets.getSecret({ name: 'db/creds', version: 'v1' });
    assert.deepEqual(JSON.parse(pinned.value), { user: 'app', pass: 'p1' });

    const listed = await client.secrets.listSecrets({ prefix: 'db/' });
    assert.deepEqual(
      listed.secrets.map((s) => s.name),
      ['db/creds'],
    );

    await assert.rejects(
      () => client.secrets.getSecretJson({ name: 'api/key' }),
      ValidationError,
    );

    await client.secrets.deleteSecret({ name: 'api/key' });
    await assert.rejects(() => client.secrets.getSecret({ name: 'api/key' }), NotFoundError);
  });

  it('handles nosql CRUD and query filters', async () => {
    const client = createCloudClient({ provider: 'local' });

    await client.nosql.putItem({
      table: 'users',
      item: { id: 'u1', name: 'Alice', age: 30, tags: ['admin', 'dev'] },
    });
    await client.nosql.putItem({
      table: 'users',
      item: { id: 'u2', name: 'Bob', age: 22, tags: ['viewer'] },
    });
    await client.nosql.putItem({
      table: 'users',
      item: { id: 'u3', name: 'Alicia', age: 35, tags: ['dev'] },
    });

    const u1 = await client.nosql.getItem({ table: 'users', key: 'u1' });
    assert.equal(u1?.name, 'Alice');
    assert.equal(await client.nosql.getItem({ table: 'users', key: 'missing' }), null);

    const res = await client.nosql.query({
      table: 'users',
      where: [
        { field: 'age', op: 'gte', value: 30 },
        { field: 'tags', op: 'contains', value: 'dev' },
      ],
    });
    assert.deepEqual(
      res.items.map((i) => i.id).sort(),
      ['u1', 'u3'],
    );

    await client.nosql.deleteItem({ table: 'users', key: { id: 'u2' } });
    assert.equal(await client.nosql.getItem({ table: 'users', key: 'u2' }), null);
  });

  it('handles message queue send, receive, and acknowledge', async () => {
    const client = createCloudClient({ provider: 'local' });

    const sent = await client.queue.sendMessage({
      queue: 'jobs',
      body: { jobId: 42, action: 'resize' },
      attributes: { priority: 'high' },
    });
    assert.ok(sent.messageId);

    const firstRead = await client.queue.receiveMessages({ queue: 'jobs', maxMessages: 5 });
    assert.equal(firstRead.messages.length, 1);
    assert.deepEqual(firstRead.messages[0].json(), { jobId: 42, action: 'resize' });
    assert.deepEqual(firstRead.messages[0].attributes, { priority: 'high' });

    // In-flight message is invisible until acknowledged/requeued
    const secondRead = await client.queue.receiveMessages({ queue: 'jobs', maxMessages: 5 });
    assert.equal(secondRead.messages.length, 0);

    await client.queue.acknowledgeMessage({
      queue: 'jobs',
      receiptHandle: firstRead.messages[0].receiptHandle,
    });
  });

  it('handles local compute handlers and shared namespaces', async () => {
    clearLocalNamespace('shared-ns');
    const c1 = createCloudClient({
      provider: 'local',
      local: {
        namespace: 'shared-ns',
        handlers: {
          double: (payload) => ({ doubled: (payload as { n: number }).n * 2 }),
        },
      },
    });
    const c2 = createCloudClient({
      provider: 'local',
      local: { namespace: 'shared-ns' },
    });

    await c1.storage.putObject({ bucket: 'b', key: 'k', body: 'shared' });
    const obj = await c2.storage.getObject({ bucket: 'b', key: 'k' });
    assert.equal(obj.text(), 'shared');

    const res = await c2.compute.invoke({
      functionName: 'double',
      payload: { n: 21 },
    });
    assert.equal(res.statusCode, 200);
    assert.deepEqual(res.payload, { doubled: 42 });

    await assert.rejects(
      () => c2.compute.invoke({ functionName: 'unknown' }),
      NotFoundError,
    );
    clearLocalNamespace('shared-ns');
  });
});
