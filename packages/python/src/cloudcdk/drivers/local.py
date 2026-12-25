from __future__ import annotations

import copy
import hashlib
import threading
import time
import urllib.parse
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Dict, List, Literal, Optional, Union

from ..errors import NotFoundError, ValidationError
from ..types import (
    CloudConfig,
    GetObjectResult,
    GetSecretResult,
    InvokeFunctionResult,
    ListObjectsResult,
    ListSecretsResult,
    LocalComputeHandler,
    NoSqlItem,
    ObjectSummary,
    PutItemResult,
    PutObjectResult,
    QueryCondition,
    QueryItemsResult,
    QueueMessage,
    ReceiveMessagesResult,
    SecretSummary,
    SendMessageResult,
    SetSecretResult,
)
from ..utils import (
    extract_item_key,
    matches_conditions,
    serialize_queue_body,
    to_bytes,
)


@dataclass
class _StoredObject:
    body: bytes
    content_type: Optional[str]
    metadata: Optional[Dict[str, str]]
    etag: str
    last_modified: datetime


@dataclass
class _StoredSecretVersion:
    version: str
    value: str
    created_at: datetime


@dataclass
class _StoredSecret:
    name: str
    description: Optional[str] = None
    tags: Optional[Dict[str, str]] = None
    versions: List[_StoredSecretVersion] = field(default_factory=list)


@dataclass
class _StoredMessage:
    message_id: str
    body: str
    attributes: Optional[Dict[str, str]]
    visible_at: float
    in_flight_receipt: Optional[str] = None


@dataclass
class _LocalState:
    buckets: Dict[str, Dict[str, _StoredObject]] = field(default_factory=dict)
    secrets: Dict[str, _StoredSecret] = field(default_factory=dict)
    tables: Dict[str, Dict[str, NoSqlItem]] = field(default_factory=dict)
    queues: Dict[str, List[_StoredMessage]] = field(default_factory=dict)
    handlers: Dict[str, LocalComputeHandler] = field(default_factory=dict)


_SHARED_NAMESPACES: Dict[str, _LocalState] = {}
_LOCK = threading.Lock()


def clear_local_namespace(namespace: str) -> None:
    with _LOCK:
        _SHARED_NAMESPACES.pop(namespace, None)


class _LocalStorage:
    def __init__(self, state: _LocalState) -> None:
        self._state = state

    def put_object(
        self,
        *,
        bucket: str,
        key: str,
        body: Union[str, bytes, bytearray],
        content_type: Optional[str] = None,
        metadata: Optional[Dict[str, str]] = None,
    ) -> PutObjectResult:
        raw = to_bytes(body)
        etag = hashlib.md5(raw).hexdigest()
        b = self._state.buckets.setdefault(bucket, {})
        b[key] = _StoredObject(
            body=raw,
            content_type=content_type,
            metadata=dict(metadata) if metadata else None,
            etag=etag,
            last_modified=datetime.now(timezone.utc),
        )
        return PutObjectResult(bucket=bucket, key=key, etag=etag)

    def get_object(self, *, bucket: str, key: str) -> GetObjectResult:
        obj = self._state.buckets.get(bucket, {}).get(key)
        if obj is None:
            raise NotFoundError(
                f'Object "{bucket}/{key}" not found',
                provider="local",
                operation="storage.get_object",
            )
        return GetObjectResult(
            bucket=bucket,
            key=key,
            body=obj.body,
            content_type=obj.content_type,
            metadata=dict(obj.metadata) if obj.metadata else None,
            etag=obj.etag,
        )

    def delete_object(self, *, bucket: str, key: str) -> None:
        self._state.buckets.get(bucket, {}).pop(key, None)

    def exists(self, *, bucket: str, key: str) -> bool:
        return key in self._state.buckets.get(bucket, {})

    def list_objects(
        self,
        *,
        bucket: str,
        prefix: Optional[str] = None,
        max_keys: Optional[int] = None,
    ) -> ListObjectsResult:
        b = self._state.buckets.get(bucket, {})
        pref = prefix or ""
        items = [
            ObjectSummary(
                key=k,
                size=len(v.body),
                last_modified=v.last_modified,
                etag=v.etag,
            )
            for k, v in sorted(b.items(), key=lambda pair: pair[0])
            if k.startswith(pref)
        ]
        if max_keys is not None and len(items) > max_keys:
            return ListObjectsResult(objects=items[:max_keys], is_truncated=True)
        return ListObjectsResult(objects=items, is_truncated=False)

    def get_signed_url(
        self,
        *,
        bucket: str,
        key: str,
        operation: Literal["get", "put"],
        expires_in_seconds: int = 900,
    ) -> str:
        encoded = urllib.parse.quote(key, safe="")
        return f"local://{bucket}/{encoded}?op={operation}&expires={expires_in_seconds}"


class _LocalSecrets:
    def __init__(self, state: _LocalState) -> None:
        self._state = state

    def get_secret(
        self, *, name: str, version: Optional[str] = None
    ) -> GetSecretResult:
        secret = self._state.secrets.get(name)
        if secret is None or not secret.versions:
            raise NotFoundError(
                f'Secret "{name}" not found',
                provider="local",
                operation="secrets.get_secret",
            )
        entry: Optional[_StoredSecretVersion] = None
        if version is not None:
            for v in secret.versions:
                if v.version == version:
                    entry = v
                    break
        else:
            entry = secret.versions[-1]
        if entry is None:
            raise NotFoundError(
                f'Secret "{name}" version "{version}" not found',
                provider="local",
                operation="secrets.get_secret",
            )
        return GetSecretResult(
            name=secret.name,
            value=entry.value,
            version=entry.version,
            created_at=entry.created_at,
        )

    def set_secret(
        self,
        *,
        name: str,
        value: str,
        description: Optional[str] = None,
        tags: Optional[Dict[str, str]] = None,
    ) -> SetSecretResult:
        secret = self._state.secrets.get(name)
        if secret is None:
            secret = _StoredSecret(
                name=name,
                description=description,
                tags=dict(tags) if tags else None,
            )
            self._state.secrets[name] = secret
        else:
            if description is not None:
                secret.description = description
            if tags is not None:
                secret.tags = dict(tags)
        ver = f"v{len(secret.versions) + 1}"
        secret.versions.append(
            _StoredSecretVersion(
                version=ver,
                value=value,
                created_at=datetime.now(timezone.utc),
            )
        )
        return SetSecretResult(name=secret.name, version=ver)

    def delete_secret(self, *, name: str, force: bool = False) -> None:
        if name not in self._state.secrets:
            raise NotFoundError(
                f'Secret "{name}" not found',
                provider="local",
                operation="secrets.delete_secret",
            )
        del self._state.secrets[name]

    def list_secrets(
        self, *, prefix: Optional[str] = None, max_results: Optional[int] = None
    ) -> ListSecretsResult:
        pref = prefix or ""
        items = [
            SecretSummary(
                name=s.name,
                created_at=s.versions[0].created_at if s.versions else None,
                tags=dict(s.tags) if s.tags else None,
            )
            for s in sorted(self._state.secrets.values(), key=lambda x: x.name)
            if s.name.startswith(pref)
        ]
        if max_results is not None:
            items = items[:max_results]
        return ListSecretsResult(secrets=items)


class _LocalNoSql:
    def __init__(self, state: _LocalState) -> None:
        self._state = state

    def put_item(
        self, *, table: str, item: NoSqlItem, key_field: str = "id"
    ) -> PutItemResult:
        if key_field not in item or item[key_field] is None:
            raise ValidationError(
                f'Item must include key field "{key_field}"',
                provider="local",
                operation="nosql.put_item",
            )
        t = self._state.tables.setdefault(table, {})
        cloned = copy.deepcopy(item)
        t[str(item[key_field])] = cloned
        return PutItemResult(item=copy.deepcopy(cloned))

    def get_item(
        self, *, table: str, key: Union[str, Dict[str, Any]], key_field: str = "id"
    ) -> Optional[NoSqlItem]:
        _, item_id, _ = extract_item_key(key, key_field)
        found = self._state.tables.get(table, {}).get(item_id)
        return copy.deepcopy(found) if found is not None else None

    def delete_item(
        self, *, table: str, key: Union[str, Dict[str, Any]], key_field: str = "id"
    ) -> None:
        _, item_id, _ = extract_item_key(key, key_field)
        self._state.tables.get(table, {}).pop(item_id, None)

    def query(
        self,
        *,
        table: str,
        where: Optional[List[QueryCondition]] = None,
        limit: Optional[int] = None,
    ) -> QueryItemsResult:
        t = self._state.tables.get(table, {})
        matched = [
            copy.deepcopy(item)
            for item in t.values()
            if matches_conditions(item, where)
        ]
        if limit is not None:
            matched = matched[:limit]
        return QueryItemsResult(items=matched)


class _LocalQueue:
    def __init__(self, state: _LocalState) -> None:
        self._state = state

    def send_message(
        self,
        *,
        queue: str,
        body: Union[str, Dict[str, Any]],
        attributes: Optional[Dict[str, str]] = None,
        delay_seconds: Optional[int] = None,
    ) -> SendMessageResult:
        q = self._state.queues.setdefault(queue, [])
        msg_id = str(uuid.uuid4())
        visible_at = time.time() + (delay_seconds or 0)
        q.append(
            _StoredMessage(
                message_id=msg_id,
                body=serialize_queue_body(body),
                attributes=dict(attributes) if attributes else None,
                visible_at=visible_at,
            )
        )
        return SendMessageResult(message_id=msg_id)

    def receive_messages(
        self,
        *,
        queue: str,
        max_messages: int = 1,
        wait_time_seconds: int = 0,
    ) -> ReceiveMessagesResult:
        q = self._state.queues.get(queue, [])
        now = time.time()
        received: List[QueueMessage] = []
        for msg in q:
            if len(received) >= max_messages:
                break
            if msg.in_flight_receipt is None and msg.visible_at <= now:
                msg.in_flight_receipt = str(uuid.uuid4())
                received.append(
                    QueueMessage(
                        message_id=msg.message_id,
                        body=msg.body,
                        receipt_handle=msg.in_flight_receipt,
                        attributes=dict(msg.attributes) if msg.attributes else None,
                    )
                )
        return ReceiveMessagesResult(messages=received)

    def acknowledge_message(self, *, queue: str, receipt_handle: str) -> None:
        q = self._state.queues.get(queue)
        if not q:
            return
        for idx, msg in enumerate(q):
            if msg.in_flight_receipt == receipt_handle:
                q.pop(idx)
                return


class _LocalCompute:
    def __init__(self, state: _LocalState) -> None:
        self._state = state

    def invoke(
        self,
        *,
        function_name: str,
        payload: Any = None,
        invocation_type: Literal["sync", "async"] = "sync",
        headers: Optional[Dict[str, str]] = None,
    ) -> InvokeFunctionResult:
        handler = self._state.handlers.get(function_name)
        if handler is None:
            raise NotFoundError(
                f'Function "{function_name}" not found',
                provider="local",
                operation="compute.invoke",
            )
        ctx = {"function_name": function_name, "headers": headers or {}}
        if invocation_type == "async":
            t = threading.Thread(target=handler, args=(payload, ctx), daemon=True)
            t.start()
            return InvokeFunctionResult(
                status_code=202, payload=None, executed_at=datetime.now(timezone.utc)
            )
        result = handler(payload, ctx)
        return InvokeFunctionResult(
            status_code=200, payload=result, executed_at=datetime.now(timezone.utc)
        )


class LocalCloudDriver:
    """Built-in zero-cloud in-memory driver implementing full parity across all 5 services."""

    provider = "local"

    def __init__(self, config: Optional[CloudConfig] = None) -> None:
        cfg = config or CloudConfig()
        ns = cfg.local.namespace
        if ns:
            with _LOCK:
                if ns not in _SHARED_NAMESPACES:
                    _SHARED_NAMESPACES[ns] = _LocalState()
                self._state = _SHARED_NAMESPACES[ns]
        else:
            self._state = _LocalState()

        if cfg.local.handlers:
            self._state.handlers.update(cfg.local.handlers)

        self.storage = _LocalStorage(self._state)
        self.secrets = _LocalSecrets(self._state)
        self.nosql = _LocalNoSql(self._state)
        self.queue = _LocalQueue(self._state)
        self.compute = _LocalCompute(self._state)

    def register_handler(
        self, function_name: str, handler: LocalComputeHandler
    ) -> None:
        self._state.handlers[function_name] = handler

    def close(self) -> None:
        return None
