import {
  LocalCloudDriver,
  NotFoundError,
  createCloudClient,
  registerDriver,
} from '../../packages/node/src/index.ts';
import type { CloudConfig, CloudDriver } from '../../packages/node/src/index.ts';

/**
 * Example: Plugging in a custom connector (e.g., Oracle OCI, HashiCorp Vault,
 * or an enterprise/banking gateway such as an SBI partner API) without changing
 * any downstream application code.
 *
 * Your app continues calling `cloud.storage`, `cloud.secrets`, `cloud.nosql`,
 * `cloud.queue`, and `cloud.compute` identically across aws, gcp, azure, oci,
 * or any custom enterprise connector.
 */
function createCustomEnterpriseDriver(config: CloudConfig): CloudDriver {
  // Start from LocalCloudDriver as a base or implement each service driver
  // against your custom HTTP/gRPC/OCI/banking SDK.
  const base = new LocalCloudDriver(config);
  const gatewayUrl = String(config.options?.gatewayUrl ?? 'https://gateway.internal');

  return {
    provider: config.provider ?? 'custom-enterprise',
    // Delegate storage/nosql/queue or swap them for OCI Object Storage / SFTP / Oracle DB
    storage: base.storage,
    nosql: base.nosql,
    queue: base.queue,

    // Example: Custom SecretDriver backed by an enterprise vault / HSM / SBI token service
    secrets: {
      ...base.secrets,
      async getSecret(input) {
        try {
          return await base.secrets.getSecret(input);
        } catch (err) {
          if (err instanceof NotFoundError) {
            throw new NotFoundError(
              `Secret "${input.name}" not found in enterprise vault (${gatewayUrl})`,
              { provider: 'custom-enterprise', operation: 'secrets.getSecret' },
            );
          }
          throw err;
        }
      },
    },

    // Example: Custom ComputeDriver routing invocations to an enterprise/SBI API gateway
    compute: {
      async invoke(input) {
        return {
          statusCode: 200,
          payload: {
            routedVia: gatewayUrl,
            operation: input.functionName,
            echo: input.payload,
          },
          executedAt: new Date(),
        };
      },
    },
  };
}

async function main() {
  // 1. Register once at app startup (for Oracle OCI, SBI connector, MinIO, etc.)
  registerDriver('oci', createCustomEnterpriseDriver);
  registerDriver('enterprise-sbi', createCustomEnterpriseDriver);

  // 2. Switch providers purely via config / CLOUD_PROVIDER env var
  const cloud = createCloudClient({
    provider: process.env.CLOUD_PROVIDER ?? 'enterprise-sbi',
    options: { gatewayUrl: 'https://api-gateway.example-bank.internal' },
  });

  await cloud.secrets.setSecret({
    name: 'partner/client-cert',
    value: JSON.stringify({ clientId: 'sbi-partner-01', rotatedAt: '2026-12-25' }),
  });
  const creds = await cloud.secrets.getSecretJson<{ clientId: string }>({
    name: 'partner/client-cert',
  });

  await cloud.storage.putObject({
    bucket: 'settlement-reports',
    key: '2026/12/25/batch-01.json',
    body: JSON.stringify({ clientId: creds.clientId, totalRecords: 120 }),
  });

  const result = await cloud.compute.invoke({
    functionName: 'submit-settlement-batch',
    payload: { batchKey: '2026/12/25/batch-01.json' },
  });

  console.log({
    provider: cloud.provider,
    creds,
    computeResponse: result.payload,
  });
}

main().catch((err) => {
  console.error(err);
  process.exitCode = 1;
});
