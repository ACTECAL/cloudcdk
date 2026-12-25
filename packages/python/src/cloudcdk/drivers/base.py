from __future__ import annotations

from typing import Any, Dict, List, Literal, Optional, Protocol, Union

from ..types import (
    GetObjectResult,
    GetSecretResult,
    InvokeFunctionResult,
    ListObjectsResult,
    ListSecretsResult,
    NoSqlItem,
    PutItemResult,
    PutObjectResult,
    QueryCondition,
    QueryItemsResult,
    ReceiveMessagesResult,
    SendMessageResult,
    SetSecretResult,
)


class StorageDriver(Protocol):
    def put_object(
        self,
        *,
        bucket: str,
        key: str,
        body: Union[str, bytes, bytearray],
        content_type: Optional[str] = None,
        metadata: Optional[Dict[str, str]] = None,
    ) -> PutObjectResult: ...

    def get_object(self, *, bucket: str, key: str) -> GetObjectResult: ...

    def delete_object(self, *, bucket: str, key: str) -> None: ...

    def exists(self, *, bucket: str, key: str) -> bool: ...

    def list_objects(
        self,
        *,
        bucket: str,
        prefix: Optional[str] = None,
        max_keys: Optional[int] = None,
    ) -> ListObjectsResult: ...

    def get_signed_url(
        self,
        *,
        bucket: str,
        key: str,
        operation: Literal["get", "put"],
        expires_in_seconds: int = 900,
    ) -> str: ...


class SecretDriver(Protocol):
    def get_secret(
        self, *, name: str, version: Optional[str] = None
    ) -> GetSecretResult: ...

    def set_secret(
        self,
        *,
        name: str,
        value: str,
        description: Optional[str] = None,
        tags: Optional[Dict[str, str]] = None,
    ) -> SetSecretResult: ...

    def delete_secret(self, *, name: str, force: bool = False) -> None: ...

    def list_secrets(
        self, *, prefix: Optional[str] = None, max_results: Optional[int] = None
    ) -> ListSecretsResult: ...


class NoSqlDriver(Protocol):
    def put_item(
        self, *, table: str, item: NoSqlItem, key_field: str = "id"
    ) -> PutItemResult: ...

    def get_item(
        self, *, table: str, key: Union[str, Dict[str, Any]], key_field: str = "id"
    ) -> Optional[NoSqlItem]: ...

    def delete_item(
        self, *, table: str, key: Union[str, Dict[str, Any]], key_field: str = "id"
    ) -> None: ...

    def query(
        self,
        *,
        table: str,
        where: Optional[List[QueryCondition]] = None,
        limit: Optional[int] = None,
    ) -> QueryItemsResult: ...


class QueueDriver(Protocol):
    def send_message(
        self,
        *,
        queue: str,
        body: Union[str, Dict[str, Any]],
        attributes: Optional[Dict[str, str]] = None,
        delay_seconds: Optional[int] = None,
    ) -> SendMessageResult: ...

    def receive_messages(
        self,
        *,
        queue: str,
        max_messages: int = 1,
        wait_time_seconds: int = 0,
    ) -> ReceiveMessagesResult: ...

    def acknowledge_message(self, *, queue: str, receipt_handle: str) -> None: ...


class ComputeDriver(Protocol):
    def invoke(
        self,
        *,
        function_name: str,
        payload: Any = None,
        invocation_type: Literal["sync", "async"] = "sync",
        headers: Optional[Dict[str, str]] = None,
    ) -> InvokeFunctionResult: ...


class CloudDriver(Protocol):
    provider: str
    storage: StorageDriver
    secrets: SecretDriver
    nosql: NoSqlDriver
    queue: QueueDriver
    compute: ComputeDriver

    def close(self) -> None: ...
