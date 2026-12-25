import assert from 'node:assert/strict';
import { describe, it } from 'node:test';
import {
  AlreadyExistsError,
  DriverDependencyError,
  LocalCloudDriver,
  NotFoundError,
  PermissionDeniedError,
  ProviderNotConfiguredError,
  ValidationError,
  createCloudClient,
  listRegisteredDrivers,
  mapProviderError,
  registerDriver,
} from '../src/index.ts';

describe('Configuration, custom driver registry, and error mapping', () => {
  it('resolves provider from CLOUD_PROVIDER env var and fails cleanly when missing', () => {
    const prev = process.env.CLOUD_PROVIDER;
    try {
      delete process.env.CLOUD_PROVIDER;
      assert.throws(() => createCloudClient(), ProviderNotConfiguredError);

      process.env.CLOUD_PROVIDER = 'local';
      const client = createCloudClient();
      assert.equal(client.provider, 'local');

      assert.throws(() => createCloudClient({ provider: 'unknown-cloud' }), ProviderNotConfiguredError);
    } finally {
      if (prev === undefined) delete process.env.CLOUD_PROVIDER;
      else process.env.CLOUD_PROVIDER = prev;
    }
  });

  it('supports registering custom pluggable drivers', async () => {
    registerDriver('custom-mock', (cfg) => {
      const inner = new LocalCloudDriver(cfg);
      return {
        ...inner,
        provider: 'custom-mock',
      };
    });

    assert.ok(listRegisteredDrivers().includes('custom-mock'));
    const client = createCloudClient({ provider: 'custom-mock' });
    assert.equal(client.provider, 'custom-mock');
    await client.storage.putObject({ bucket: 'b', key: 'k', body: 'ok' });
    assert.equal((await client.storage.getObject({ bucket: 'b', key: 'k' })).text(), 'ok');
  });

  it('throws DriverDependencyError when optional cloud SDK is missing', async () => {
    const aws = createCloudClient({ provider: 'aws', aws: { region: 'us-east-1' } });
    await assert.rejects(
      () => aws.storage.putObject({ bucket: 'b', key: 'k', body: 'x' }),
      DriverDependencyError,
    );
  });

  it('maps provider error shapes consistently', () => {
    assert.ok(mapProviderError({ name: 'NoSuchKey', message: 'missing' }, 'aws', 'op') instanceof NotFoundError);
    assert.ok(mapProviderError({ code: 5, message: 'not found' }, 'gcp', 'op') instanceof NotFoundError);
    assert.ok(mapProviderError({ statusCode: 409, message: 'exists' }, 'azure', 'op') instanceof AlreadyExistsError);
    assert.ok(mapProviderError({ statusCode: 403, message: 'denied' }, 'aws', 'op') instanceof PermissionDeniedError);
    assert.ok(mapProviderError({ statusCode: 400, message: 'bad' }, 'gcp', 'op') instanceof ValidationError);
  });
});
