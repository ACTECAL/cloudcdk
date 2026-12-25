export type CloudErrorCode =
  | 'CLOUD_ERROR'
  | 'NOT_FOUND'
  | 'ALREADY_EXISTS'
  | 'PERMISSION_DENIED'
  | 'VALIDATION_ERROR'
  | 'PROVIDER_NOT_CONFIGURED'
  | 'DRIVER_DEPENDENCY_MISSING';

export interface CloudErrorOptions {
  code?: CloudErrorCode;
  provider?: string;
  operation?: string;
  cause?: unknown;
}

export class CloudError extends Error {
  readonly code: CloudErrorCode;
  readonly provider?: string;
  readonly operation?: string;

  constructor(message: string, options: CloudErrorOptions = {}) {
    super(message, options.cause !== undefined ? { cause: options.cause } : undefined);
    this.name = new.target.name;
    this.code = options.code ?? 'CLOUD_ERROR';
    this.provider = options.provider;
    this.operation = options.operation;
  }
}

export class NotFoundError extends CloudError {
  constructor(message: string, options: Omit<CloudErrorOptions, 'code'> = {}) {
    super(message, { ...options, code: 'NOT_FOUND' });
  }
}

export class AlreadyExistsError extends CloudError {
  constructor(message: string, options: Omit<CloudErrorOptions, 'code'> = {}) {
    super(message, { ...options, code: 'ALREADY_EXISTS' });
  }
}

export class PermissionDeniedError extends CloudError {
  constructor(message: string, options: Omit<CloudErrorOptions, 'code'> = {}) {
    super(message, { ...options, code: 'PERMISSION_DENIED' });
  }
}

export class ValidationError extends CloudError {
  constructor(message: string, options: Omit<CloudErrorOptions, 'code'> = {}) {
    super(message, { ...options, code: 'VALIDATION_ERROR' });
  }
}

export class ProviderNotConfiguredError extends CloudError {
  constructor(message: string, options: Omit<CloudErrorOptions, 'code'> = {}) {
    super(message, { ...options, code: 'PROVIDER_NOT_CONFIGURED' });
  }
}

export class DriverDependencyError extends CloudError {
  readonly packageName: string;

  constructor(packageName: string, provider: string, operation?: string, cause?: unknown) {
    super(
      `Missing optional dependency "${packageName}" for provider "${provider}". Install it with: npm install ${packageName}`,
      { code: 'DRIVER_DEPENDENCY_MISSING', provider, operation, cause },
    );
    this.packageName = packageName;
  }
}

/**
 * Normalizes provider-specific errors into the unified CloudError hierarchy.
 */
export function mapProviderError(err: unknown, provider: string, operation: string): CloudError {
  if (err instanceof CloudError) {
    return err;
  }

  const record = (typeof err === 'object' && err !== null ? err : {}) as Record<string, unknown>;
  const name = typeof record.name === 'string' ? record.name : '';
  const code = record.code;
  const statusCode =
    typeof record.statusCode === 'number'
      ? record.statusCode
      : typeof (record.$metadata as Record<string, unknown> | undefined)?.httpStatusCode === 'number'
        ? ((record.$metadata as Record<string, unknown>).httpStatusCode as number)
        : undefined;
  const message =
    err instanceof Error
      ? err.message
      : typeof record.message === 'string'
        ? record.message
        : String(err);

  if (
    statusCode === 404 ||
    code === 5 || // gRPC NOT_FOUND
    code === 'ENOENT' ||
    code === 'BlobNotFound' ||
    code === 'ContainerNotFound' ||
    code === 'SecretNotFound' ||
    code === 'NotFound' ||
    name === 'NoSuchKey' ||
    name === 'NoSuchBucket' ||
    name === 'NotFound' ||
    name === 'ResourceNotFoundException' ||
    name === 'QueueDoesNotExist'
  ) {
    return new NotFoundError(message, { provider, operation, cause: err });
  }

  if (
    statusCode === 409 ||
    code === 6 || // gRPC ALREADY_EXISTS
    code === 'BlobAlreadyExists' ||
    code === 'ContainerAlreadyExists' ||
    name === 'ResourceExistsException' ||
    name === 'ConditionalCheckFailedException' ||
    name === 'QueueNameExists'
  ) {
    return new AlreadyExistsError(message, { provider, operation, cause: err });
  }

  if (
    statusCode === 401 ||
    statusCode === 403 ||
    code === 7 || // gRPC PERMISSION_DENIED
    code === 16 || // gRPC UNAUTHENTICATED
    name === 'AccessDenied' ||
    name === 'AccessDeniedException' ||
    name === 'UnauthorizedException'
  ) {
    return new PermissionDeniedError(message, { provider, operation, cause: err });
  }

  if (
    statusCode === 400 ||
    code === 3 || // gRPC INVALID_ARGUMENT
    name === 'ValidationException' ||
    name === 'InvalidParameterValue' ||
    name === 'InvalidRequestException'
  ) {
    return new ValidationError(message, { provider, operation, cause: err });
  }

  return new CloudError(message, { provider, operation, cause: err });
}
