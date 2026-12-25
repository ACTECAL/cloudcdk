import { createCloudClient } from '../../packages/node/src/index.ts';

/**
 * Cloud-agnostic application example.
 * Switch between aws | gcp | azure | local via CLOUD_PROVIDER without changing app logic.
 */
async function main() {
  const provider = process.env.CLOUD_PROVIDER ?? 'local';

  const cloud = createCloudClient({
    provider,
    aws: { region: process.env.AWS_REGION ?? 'us-east-1' },
    gcp: { projectId: process.env.GCP_PROJECT_ID ?? 'demo-project' },
    azure: {
      storageAccountUrl: process.env.AZURE_STORAGE_ACCOUNT_URL,
      keyVaultUrl: process.env.AZURE_KEY_VAULT_URL,
      cosmosEndpoint: process.env.AZURE_COSMOS_ENDPOINT,
      cosmosDatabase: process.env.AZURE_COSMOS_DATABASE ?? 'appdb',
    },
    local: {
      handlers: {
        'resize-image': async (payload) => ({ resized: true, input: payload }),
      },
    },
  });

  // 1. Secrets Manager (AWS Secrets Manager / GCP Secret Manager / Azure Key Vault)
  await cloud.secrets.setSecret({
    name: 'app/stripe-config',
    value: JSON.stringify({ apiKey: 'sk_test_123', webhookSecret: 'whsec_456' }),
  });
  const stripeConfig = await cloud.secrets.getSecretJson<{ apiKey: string }>({
    name: 'app/stripe-config',
  });

  // 2. Object Storage (S3 / GCS / Azure Blob)
  await cloud.storage.putObject({
    bucket: 'uploads',
    key: 'invoices/inv-001.json',
    body: JSON.stringify({ invoiceId: 'inv-001', stripeKeyPrefix: stripeConfig.apiKey.slice(0, 7) }),
    contentType: 'application/json',
  });
  const invoice = await cloud.storage.getObject({
    bucket: 'uploads',
    key: 'invoices/inv-001.json',
  });

  // 3. NoSQL Table (DynamoDB / Firestore / Cosmos DB)
  await cloud.nosql.putItem({
    table: 'orders',
    item: { id: 'ord-100', status: 'pending', total: 49.99 },
  });

  // 4. Message Queue (SQS / PubSub / Service Bus)
  await cloud.queue.sendMessage({
    queue: 'order-events',
    body: { event: 'order.created', orderId: 'ord-100' },
  });
  const { messages } = await cloud.queue.receiveMessages({ queue: 'order-events', maxMessages: 1 });
  for (const msg of messages) {
    console.log('Dequeued event:', msg.json());
    await cloud.queue.acknowledgeMessage({
      queue: 'order-events',
      receiptHandle: msg.receiptHandle,
    });
  }

  // 5. Serverless Function (Lambda / Cloud Functions / Azure Functions)
  const fnRes = await cloud.compute.invoke({
    functionName: 'resize-image',
    payload: { key: 'invoices/inv-001.json' },
  });

  console.log({
    provider: cloud.provider,
    invoice: invoice.json(),
    computeResult: fnRes.payload,
  });

  await cloud.close();
}

main().catch((err) => {
  console.error(err);
  process.exitCode = 1;
});
