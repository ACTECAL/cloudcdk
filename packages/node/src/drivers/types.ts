import type {
  AcknowledgeMessageInput,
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

export interface StorageDriver {
  putObject(input: PutObjectInput): Promise<PutObjectResult>;
  getObject(input: GetObjectInput): Promise<GetObjectResult>;
  deleteObject(input: ObjectReferenceInput): Promise<void>;
  exists(input: ObjectReferenceInput): Promise<boolean>;
  listObjects(input: ListObjectsInput): Promise<ListObjectsResult>;
  getSignedUrl(input: GetSignedUrlInput): Promise<string>;
}

export interface SecretDriver {
  getSecret(input: GetSecretInput): Promise<GetSecretResult>;
  setSecret(input: SetSecretInput): Promise<SetSecretResult>;
  deleteSecret(input: DeleteSecretInput): Promise<void>;
  listSecrets(input?: ListSecretsInput): Promise<ListSecretsResult>;
}

export interface NoSqlDriver {
  putItem(input: PutItemInput): Promise<PutItemResult>;
  getItem(input: GetItemInput): Promise<NoSqlItem | null>;
  deleteItem(input: DeleteItemInput): Promise<void>;
  query(input: QueryItemsInput): Promise<QueryItemsResult>;
}

export interface QueueDriver {
  sendMessage(input: SendMessageInput): Promise<SendMessageResult>;
  receiveMessages(input: ReceiveMessagesInput): Promise<ReceiveMessagesResult>;
  acknowledgeMessage(input: AcknowledgeMessageInput): Promise<void>;
}

export interface ComputeDriver {
  invoke(input: InvokeFunctionInput): Promise<InvokeFunctionResult>;
}

export interface CloudDriver {
  readonly provider: string;
  readonly storage: StorageDriver;
  readonly secrets: SecretDriver;
  readonly nosql: NoSqlDriver;
  readonly queue: QueueDriver;
  readonly compute: ComputeDriver;
  close?(): Promise<void>;
}

export type DriverFactory = (config: CloudConfig) => CloudDriver;
