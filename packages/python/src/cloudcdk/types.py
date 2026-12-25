from __future__ import annotations

import json
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Callable, Dict, List, Literal, Optional, Union

from .errors import ValidationError

QueryOperator = Literal["eq", "ne", "gt", "gte", "lt", "lte", "contains"]


@dataclass
class AwsConfig:
    region: Optional[str] = None
    endpoint: Optional[str] = None
    access_key_id: Optional[str] = None
    secret_access_key: Optional[str] = None
    session_token: Optional[str] = None
    clients: Dict[str, Any] = field(default_factory=dict)


@dataclass
class GcpConfig:
    project_id: Optional[str] = None
    location: Optional[str] = None
    credentials_path: Optional[str] = None
    clients: Dict[str, Any] = field(default_factory=dict)


@dataclass
class AzureConfig:
    subscription_id: Optional[str] = None
    storage_account_url: Optional[str] = None
    storage_connection_string: Optional[str] = None
    key_vault_url: Optional[str] = None
    cosmos_endpoint: Optional[str] = None
    cosmos_key: Optional[str] = None
    cosmos_database: Optional[str] = None
    service_bus_connection_string: Optional[str] = None
    service_bus_namespace: Optional[str] = None
    functions_base_url: Optional[str] = None
    functions_key: Optional[str] = None
    clients: Dict[str, Any] = field(default_factory=dict)


LocalComputeHandler = Callable[[Any, Dict[str, Any]], Any]


@dataclass
class LocalConfig:
    namespace: Optional[str] = None
    handlers: Dict[str, LocalComputeHandler] = field(default_factory=dict)


@dataclass
class CloudConfig:
    provider: Optional[str] = None
    aws: AwsConfig = field(default_factory=AwsConfig)
    gcp: GcpConfig = field(default_factory=GcpConfig)
    azure: AzureConfig = field(default_factory=AzureConfig)
    local: LocalConfig = field(default_factory=LocalConfig)
    options: Dict[str, Any] = field(default_factory=dict)


# ---------------------------------------------------------------------------
# Object Storage
# ---------------------------------------------------------------------------


@dataclass
class PutObjectResult:
    bucket: str
    key: str
    etag: Optional[str] = None
    version_id: Optional[str] = None


@dataclass
class GetObjectResult:
    bucket: str
    key: str
    body: bytes
    content_type: Optional[str] = None
    metadata: Optional[Dict[str, str]] = None
    etag: Optional[str] = None

    def text(self, encoding: str = "utf-8") -> str:
        return self.body.decode(encoding)

    def json(self) -> Any:
        try:
            return json.loads(self.body.decode("utf-8"))
        except Exception as exc:
            raise ValidationError(
                f'Object "{self.bucket}/{self.key}" is not valid JSON',
                operation="storage.get_object.json",
                cause=exc,
            ) from exc


@dataclass
class ObjectSummary:
    key: str
    size: Optional[int] = None
    last_modified: Optional[datetime] = None
    etag: Optional[str] = None


@dataclass
class ListObjectsResult:
    objects: List[ObjectSummary]
    is_truncated: bool = False


# ---------------------------------------------------------------------------
# Secrets Manager
# ---------------------------------------------------------------------------


@dataclass
class GetSecretResult:
    name: str
    value: str
    version: Optional[str] = None
    created_at: Optional[datetime] = None


@dataclass
class SetSecretResult:
    name: str
    version: Optional[str] = None


@dataclass
class SecretSummary:
    name: str
    created_at: Optional[datetime] = None
    tags: Optional[Dict[str, str]] = None


@dataclass
class ListSecretsResult:
    secrets: List[SecretSummary]


# ---------------------------------------------------------------------------
# Key-Value / NoSQL Store
# ---------------------------------------------------------------------------

NoSqlItem = Dict[str, Any]


@dataclass
class QueryCondition:
    field: str
    op: QueryOperator
    value: Any


@dataclass
class PutItemResult:
    item: NoSqlItem


@dataclass
class QueryItemsResult:
    items: List[NoSqlItem]


# ---------------------------------------------------------------------------
# Message Queue
# ---------------------------------------------------------------------------


@dataclass
class SendMessageResult:
    message_id: str


@dataclass
class QueueMessage:
    message_id: str
    body: str
    receipt_handle: str
    attributes: Optional[Dict[str, str]] = None

    def json(self) -> Any:
        try:
            return json.loads(self.body)
        except Exception as exc:
            raise ValidationError(
                f'Queue message "{self.message_id}" body is not valid JSON',
                operation="queue.message.json",
                cause=exc,
            ) from exc


@dataclass
class ReceiveMessagesResult:
    messages: List[QueueMessage]


# ---------------------------------------------------------------------------
# Serverless Compute
# ---------------------------------------------------------------------------


@dataclass
class InvokeFunctionResult:
    status_code: int
    payload: Any
    executed_at: Optional[datetime] = None
