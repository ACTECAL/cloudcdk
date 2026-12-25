export { CloudClient, createCloudClient } from './client.ts';
export type { SecretClient } from './client.ts';

export {
  CloudError,
  NotFoundError,
  AlreadyExistsError,
  PermissionDeniedError,
  ValidationError,
  ProviderNotConfiguredError,
  DriverDependencyError,
  mapProviderError,
} from './errors.ts';
export type { CloudErrorCode, CloudErrorOptions } from './errors.ts';

export {
  registerDriver,
  listRegisteredDrivers,
  resolveProviderName,
  createDriver,
} from './registry.ts';

export { AwsCloudDriver } from './drivers/aws.ts';
export { GcpCloudDriver } from './drivers/gcp.ts';
export { AzureCloudDriver } from './drivers/azure.ts';
export { LocalCloudDriver, clearLocalNamespace } from './drivers/local.ts';

export type {
  CloudDriver,
  DriverFactory,
  StorageDriver,
  SecretDriver,
  NoSqlDriver,
  QueueDriver,
  ComputeDriver,
} from './drivers/types.ts';

export type {
  BuiltinProvider,
  CloudProviderName,
  AwsConfig,
  GcpConfig,
  AzureConfig,
  LocalConfig,
  LocalComputeHandler,
  CloudConfig,
  PutObjectInput,
  PutObjectResult,
  GetObjectInput,
  GetObjectResult,
  ObjectReferenceInput,
  ListObjectsInput,
  ObjectSummary,
  ListObjectsResult,
  GetSignedUrlInput,
  GetSecretInput,
  GetSecretResult,
  SetSecretInput,
  SetSecretResult,
  DeleteSecretInput,
  ListSecretsInput,
  SecretSummary,
  ListSecretsResult,
  NoSqlItem,
  PutItemInput,
  PutItemResult,
  GetItemInput,
  DeleteItemInput,
  QueryOperator,
  QueryCondition,
  QueryItemsInput,
  QueryItemsResult,
  SendMessageInput,
  SendMessageResult,
  ReceiveMessagesInput,
  QueueMessage,
  ReceiveMessagesResult,
  AcknowledgeMessageInput,
  InvokeFunctionInput,
  InvokeFunctionResult,
} from './types.ts';
