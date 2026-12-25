from __future__ import annotations

from typing import Any, Optional


class CloudError(Exception):
    """Base error for all CloudCDK SDK operations."""

    code: str = "CLOUD_ERROR"

    def __init__(
        self,
        message: str,
        *,
        code: str = "CLOUD_ERROR",
        provider: Optional[str] = None,
        operation: Optional[str] = None,
        cause: Optional[BaseException] = None,
    ) -> None:
        super().__init__(message)
        self.code = code
        self.provider = provider
        self.operation = operation
        self.__cause__ = cause


class NotFoundError(CloudError):
    def __init__(self, message: str, *, provider: Optional[str] = None, operation: Optional[str] = None, cause: Optional[BaseException] = None) -> None:
        super().__init__(message, code="NOT_FOUND", provider=provider, operation=operation, cause=cause)


class AlreadyExistsError(CloudError):
    def __init__(self, message: str, *, provider: Optional[str] = None, operation: Optional[str] = None, cause: Optional[BaseException] = None) -> None:
        super().__init__(message, code="ALREADY_EXISTS", provider=provider, operation=operation, cause=cause)


class PermissionDeniedError(CloudError):
    def __init__(self, message: str, *, provider: Optional[str] = None, operation: Optional[str] = None, cause: Optional[BaseException] = None) -> None:
        super().__init__(message, code="PERMISSION_DENIED", provider=provider, operation=operation, cause=cause)


class ValidationError(CloudError):
    def __init__(self, message: str, *, provider: Optional[str] = None, operation: Optional[str] = None, cause: Optional[BaseException] = None) -> None:
        super().__init__(message, code="VALIDATION_ERROR", provider=provider, operation=operation, cause=cause)


class ProviderNotConfiguredError(CloudError):
    def __init__(self, message: str, *, provider: Optional[str] = None, operation: Optional[str] = None, cause: Optional[BaseException] = None) -> None:
        super().__init__(message, code="PROVIDER_NOT_CONFIGURED", provider=provider, operation=operation, cause=cause)


class DriverDependencyError(CloudError):
    def __init__(self, package_name: str, provider: str, operation: Optional[str] = None, cause: Optional[BaseException] = None) -> None:
        super().__init__(
            f'Missing optional dependency "{package_name}" for provider "{provider}". Install it with: pip install {package_name}',
            code="DRIVER_DEPENDENCY_MISSING",
            provider=provider,
            operation=operation,
            cause=cause,
        )
        self.package_name = package_name


def map_provider_error(err: BaseException, provider: str, operation: str) -> CloudError:
    """Normalizes AWS/GCP/Azure SDK exceptions into the unified CloudError hierarchy."""
    if isinstance(err, CloudError):
        return err

    message = str(err) or type(err).__name__
    err_type = type(err).__name__
    status_code: Optional[int] = getattr(err, "status_code", None)
    error_code: Any = getattr(err, "code", None)

    # AWS botocore ClientError shape: err.response["Error"]["Code"] / ResponseMetadata.HTTPStatusCode
    response = getattr(err, "response", None)
    if isinstance(response, dict):
        err_dict = response.get("Error") or {}
        if isinstance(err_dict, dict):
            error_code = err_dict.get("Code", error_code)
            message = err_dict.get("Message", message)
        meta = response.get("ResponseMetadata") or {}
        if isinstance(meta, dict) and status_code is None:
            status_code = meta.get("HTTPStatusCode")

    # GCP google.api_core.exceptions use .code or .grpc_status_code or class names
    if callable(error_code):
        try:
            error_code = error_code()
        except Exception:
            error_code = None

    err_code_str = str(error_code) if error_code is not None else ""

    if (
        status_code == 404
        or err_type in ("NotFound", "ResourceNotFoundError", "NoSuchKey", "NoSuchBucket")
        or err_code_str in ("404", "5", "NotFound", "NoSuchKey", "NoSuchBucket", "ResourceNotFoundException", "QueueDoesNotExist", "BlobNotFound", "ContainerNotFound", "SecretNotFound", "AWS.SimpleQueueService.NonExistentQueue")
    ):
        return NotFoundError(message, provider=provider, operation=operation, cause=err)

    if (
        status_code == 409
        or err_type in ("Conflict", "AlreadyExists", "ResourceExistsError")
        or err_code_str in ("409", "6", "AlreadyExists", "ResourceExistsException", "ConditionalCheckFailedException", "BlobAlreadyExists", "ContainerAlreadyExists")
    ):
        return AlreadyExistsError(message, provider=provider, operation=operation, cause=err)

    if (
        status_code in (401, 403)
        or err_type in ("Forbidden", "Unauthorized", "PermissionDenied", "ClientAuthenticationError")
        or err_code_str in ("401", "403", "7", "16", "AccessDenied", "AccessDeniedException", "UnauthorizedException", "PermissionDenied")
    ):
        return PermissionDeniedError(message, provider=provider, operation=operation, cause=err)

    if (
        status_code == 400
        or err_type in ("BadRequest", "InvalidArgument")
        or err_code_str in ("400", "3", "ValidationException", "InvalidParameterValue", "InvalidRequestException")
    ):
        return ValidationError(message, provider=provider, operation=operation, cause=err)

    return CloudError(message, provider=provider, operation=operation, cause=err)
