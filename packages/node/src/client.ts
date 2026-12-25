import { ValidationError } from './errors.ts';
import { createDriver } from './registry.ts';
import type {
  CloudDriver,
  ComputeDriver,
  NoSqlDriver,
  QueueDriver,
  SecretDriver,
  StorageDriver,
} from './drivers/types.ts';
import type {
  CloudConfig,
  GetSecretInput,
  ListSecretsInput,
  ListSecretsResult,
  SetSecretInput,
  SetSecretResult,
  DeleteSecretInput,
  GetSecretResult,
} from './types.ts';

export interface SecretClient extends SecretDriver {
  getSecretJson<T = unknown>(input: GetSecretInput): Promise<T>;
}

/**
 * Cloud-agnostic runtime client exposing unified storage, secrets, nosql, queue, and compute APIs.
 */
export class CloudClient {
  readonly provider: string;
  readonly driver: CloudDriver;
  readonly storage: StorageDriver;
  readonly secrets: SecretClient;
  readonly nosql: NoSqlDriver;
  readonly queue: QueueDriver;
  readonly compute: ComputeDriver;

  constructor(driver: CloudDriver) {
    this.driver = driver;
    this.provider = driver.provider;
    this.storage = driver.storage;
    this.nosql = driver.nosql;
    this.queue = driver.queue;
    this.compute = driver.compute;

    const baseSecrets = driver.secrets;
    this.secrets = {
      getSecret: (input: GetSecretInput): Promise<GetSecretResult> => baseSecrets.getSecret(input),
      setSecret: (input: SetSecretInput): Promise<SetSecretResult> => baseSecrets.setSecret(input),
      deleteSecret: (input: DeleteSecretInput): Promise<void> => baseSecrets.deleteSecret(input),
      listSecrets: (input?: ListSecretsInput): Promise<ListSecretsResult> =>
        baseSecrets.listSecrets(input),
      getSecretJson: async <T = unknown>(input: GetSecretInput): Promise<T> => {
        const res = await baseSecrets.getSecret(input);
        try {
          return JSON.parse(res.value) as T;
        } catch (err) {
          throw new ValidationError(`Secret "${input.name}" value is not valid JSON`, {
            provider: this.provider,
            operation: 'secrets.getSecretJson',
            cause: err,
          });
        }
      },
    };
  }

  async close(): Promise<void> {
    if (typeof this.driver.close === 'function') {
      await this.driver.close();
    }
  }
}

export function createCloudClient(config: CloudConfig = {}): CloudClient {
  return new CloudClient(createDriver(config));
}
