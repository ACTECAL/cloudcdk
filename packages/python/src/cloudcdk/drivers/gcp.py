from __future__ import annotations

import copy
import json
import os
import urllib.error
import urllib.request
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Literal, Optional, Union

from ..errors import (
    AlreadyExistsError,
    CloudError,
    NotFoundError,
    ProviderNotConfiguredError,
    map_provider_error,
)
from ..types import (
    CloudConfig,
    GcpConfig,
    GetObjectResult,
    GetSecretResult,
    InvokeFunctionResult,
    ListObjectsResult,
    ListSecretsResult,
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
    load_optional_module,
    matches_conditions,
    serialize_queue_body,
    to_bytes,
)


class GcpCloudDriver:
    """GCP driver wrapping Google Cloud Storage, Secret Manager, Firestore, Pub/Sub, and Cloud Functions."""

    provider = "gcp"

    def __init__(self, config: Optional[CloudConfig] = None) -> None:
        cfg = config or CloudConfig()
        self._gcp: GcpConfig = cfg.gcp
        self._clients: Dict[str, Any] = dict(self._gcp.clients)

        self.storage = _GcpStorage(self)
        self.secrets = _GcpSecrets(self)
        self.nosql = _GcpNoSql(self)
        self.queue = _GcpQueue(self)
        self.compute = _GcpCompute(self)

    def _project_id(self, operation: str) -> str:
        project_id = (
            self._gcp.project_id
            or os.environ.get("GCP_PROJECT_ID")
            or os.environ.get("GOOGLE_CLOUD_PROJECT")
        )
        if not project_id:
            raise ProviderNotConfiguredError(
                "GCP project_id is required (set gcp.project_id or GCP_PROJECT_ID / GOOGLE_CLOUD_PROJECT)",
                provider="gcp",
                operation=operation,
            )
        return project_id

    def _storage_client(self, operation: str) -> Any:
        if "storage" in self._clients:
            return self._clients["storage"]
        mod = load_optional_module("google.cloud.storage", "google-cloud-storage", "gcp", operation)
        project = self._gcp.project_id or os.environ.get("GCP_PROJECT_ID") or os.environ.get("GOOGLE_CLOUD_PROJECT")
        client = mod.Client(project=project) if project else mod.Client()
        self._clients["storage"] = client
        return client

    def _secret_client(self, operation: str) -> Any:
        if "secret_manager" in self._clients:
            return self._clients["secret_manager"]
        mod = load_optional_module("google.cloud.secretmanager", "google-cloud-secret-manager", "gcp", operation)
        client = mod.SecretManagerServiceClient()
        self._clients["secret_manager"] = client
        return client

    def _firestore_client(self, operation: str) -> Any:
        if "firestore" in self._clients:
            return self._clients["firestore"]
        mod = load_optional_module("google.cloud.firestore", "google-cloud-firestore", "gcp", operation)
        project = self._gcp.project_id or os.environ.get("GCP_PROJECT_ID") or os.environ.get("GOOGLE_CLOUD_PROJECT")
        client = mod.Client(project=project) if project else mod.Client()
        self._clients["firestore"] = client
        return client

    def _pubsub_publisher(self, operation: str) -> Any:
        if "pubsub_publisher" in self._clients:
            return self._clients["pubsub_publisher"]
        mod = load_optional_module("google.cloud.pubsub_v1", "google-cloud-pubsub", "gcp", operation)
        client = mod.PublisherClient()
        self._clients["pubsub_publisher"] = client
        return client

    def _pubsub_subscriber(self, operation: str) -> Any:
        if "pubsub_subscriber" in self._clients:
            return self._clients["pubsub_subscriber"]
        mod = load_optional_module("google.cloud.pubsub_v1", "google-cloud-pubsub", "gcp", operation)
        client = mod.SubscriberClient()
        self._clients["pubsub_subscriber"] = client
        return client

    def close(self) -> None:
        return None


class _GcpStorage:
    def __init__(self, driver: GcpCloudDriver) -> None:
        self._d = driver

    def put_object(
        self,
        *,
        bucket: str,
        key: str,
        body: Union[str, bytes, bytearray],
        content_type: Optional[str] = None,
        metadata: Optional[Dict[str, str]] = None,
    ) -> PutObjectResult:
        try:
            client = self._d._storage_client("storage.put_object")
            blob = client.bucket(bucket).blob(key)
            if metadata is not None:
                blob.metadata = metadata
            blob.upload_from_string(to_bytes(body), content_type=content_type)
            return PutObjectResult(
                bucket=bucket,
                key=key,
                etag=getattr(blob, "etag", None),
            )
        except Exception as exc:
            raise map_provider_error(exc, "gcp", "storage.put_object") from exc

    def get_object(self, *, bucket: str, key: str) -> GetObjectResult:
        try:
            client = self._d._storage_client("storage.get_object")
            blob = client.bucket(bucket).blob(key)
            data = blob.download_as_bytes()
            return GetObjectResult(
                bucket=bucket,
                key=key,
                body=data,
                content_type=getattr(blob, "content_type", None),
                metadata=getattr(blob, "metadata", None),
                etag=getattr(blob, "etag", None),
            )
        except Exception as exc:
            raise map_provider_error(exc, "gcp", "storage.get_object") from exc

    def delete_object(self, *, bucket: str, key: str) -> None:
        try:
            client = self._d._storage_client("storage.delete_object")
            client.bucket(bucket).blob(key).delete()
        except Exception as exc:
            mapped = map_provider_error(exc, "gcp", "storage.delete_object")
            if isinstance(mapped, NotFoundError):
                return
            raise mapped from exc

    def exists(self, *, bucket: str, key: str) -> bool:
        try:
            client = self._d._storage_client("storage.exists")
            return bool(client.bucket(bucket).blob(key).exists())
        except Exception as exc:
            raise map_provider_error(exc, "gcp", "storage.exists") from exc

    def list_objects(
        self,
        *,
        bucket: str,
        prefix: Optional[str] = None,
        max_keys: Optional[int] = None,
    ) -> ListObjectsResult:
        try:
            client = self._d._storage_client("storage.list_objects")
            blobs = list(client.list_blobs(bucket, prefix=prefix, max_results=max_keys))
            return ListObjectsResult(
                objects=[
                    ObjectSummary(
                        key=b.name,
                        size=getattr(b, "size", None),
                        last_modified=getattr(b, "updated", None),
                        etag=getattr(b, "etag", None),
                    )
                    for b in blobs
                ],
                is_truncated=False,
            )
        except Exception as exc:
            raise map_provider_error(exc, "gcp", "storage.list_objects") from exc

    def get_signed_url(
        self,
        *,
        bucket: str,
        key: str,
        operation: Literal["get", "put"],
        expires_in_seconds: int = 900,
    ) -> str:
        try:
            client = self._d._storage_client("storage.get_signed_url")
            blob = client.bucket(bucket).blob(key)
            method = "PUT" if operation == "put" else "GET"
            return blob.generate_signed_url(
                version="v4",
                expiration=timedelta(seconds=expires_in_seconds),
                method=method,
            )
        except Exception as exc:
            raise map_provider_error(exc, "gcp", "storage.get_signed_url") from exc


class _GcpSecrets:
    def __init__(self, driver: GcpCloudDriver) -> None:
        self._d = driver

    def get_secret(
        self, *, name: str, version: Optional[str] = None
    ) -> GetSecretResult:
        try:
            client = self._d._secret_client("secrets.get_secret")
            project_id = self._d._project_id("secrets.get_secret")
            ver = version or "latest"
            secret_path = f"projects/{project_id}/secrets/{name}/versions/{ver}"
            res = client.access_secret_version(request={"name": secret_path})
            raw = res.payload.data
            value = raw.decode("utf-8") if isinstance(raw, (bytes, bytearray)) else str(raw)
            full_name = getattr(res, "name", secret_path)
            return GetSecretResult(
                name=name,
                value=value,
                version=full_name.rsplit("/", 1)[-1],
            )
        except Exception as exc:
            raise map_provider_error(exc, "gcp", "secrets.get_secret") from exc

    def set_secret(
        self,
        *,
        name: str,
        value: str,
        description: Optional[str] = None,
        tags: Optional[Dict[str, str]] = None,
    ) -> SetSecretResult:
        try:
            client = self._d._secret_client("secrets.set_secret")
            project_id = self._d._project_id("secrets.set_secret")
            parent = f"projects/{project_id}"
            try:
                secret_obj: Dict[str, Any] = {"replication": {"automatic": {}}}
                if tags:
                    secret_obj["labels"] = tags
                client.create_secret(
                    request={
                        "parent": parent,
                        "secret_id": name,
                        "secret": secret_obj,
                    }
                )
            except Exception as create_exc:
                mapped = map_provider_error(create_exc, "gcp", "secrets.set_secret")
                if not isinstance(mapped, AlreadyExistsError):
                    raise
            res = client.add_secret_version(
                request={
                    "parent": f"{parent}/secrets/{name}",
                    "payload": {"data": to_bytes(value)},
                }
            )
            full_name = getattr(res, "name", "")
            return SetSecretResult(
                name=name,
                version=full_name.rsplit("/", 1)[-1] if full_name else None,
            )
        except Exception as exc:
            raise map_provider_error(exc, "gcp", "secrets.set_secret") from exc

    def delete_secret(self, *, name: str, force: bool = False) -> None:
        try:
            client = self._d._secret_client("secrets.delete_secret")
            project_id = self._d._project_id("secrets.delete_secret")
            client.delete_secret(request={"name": f"projects/{project_id}/secrets/{name}"})
        except Exception as exc:
            raise map_provider_error(exc, "gcp", "secrets.delete_secret") from exc

    def list_secrets(
        self, *, prefix: Optional[str] = None, max_results: Optional[int] = None
    ) -> ListSecretsResult:
        try:
            client = self._d._secret_client("secrets.list_secrets")
            project_id = self._d._project_id("secrets.list_secrets")
            req: Dict[str, Any] = {"parent": f"projects/{project_id}"}
            if max_results is not None:
                req["page_size"] = max_results
            items: List[SecretSummary] = []
            for s in client.list_secrets(request=req):
                short_name = str(s.name).rsplit("/", 1)[-1]
                if prefix and not short_name.startswith(prefix):
                    continue
                labels = getattr(s, "labels", None)
                items.append(
                    SecretSummary(
                        name=short_name,
                        tags=dict(labels) if labels else None,
                    )
                )
            return ListSecretsResult(secrets=items)
        except Exception as exc:
            raise map_provider_error(exc, "gcp", "secrets.list_secrets") from exc


class _GcpNoSql:
    def __init__(self, driver: GcpCloudDriver) -> None:
        self._d = driver

    def put_item(
        self, *, table: str, item: NoSqlItem, key_field: str = "id"
    ) -> PutItemResult:
        try:
            db = self._d._firestore_client("nosql.put_item")
            _, item_id, _ = extract_item_key(item, key_field)
            db.collection(table).document(item_id).set(item)
            return PutItemResult(item=copy.deepcopy(item))
        except Exception as exc:
            raise map_provider_error(exc, "gcp", "nosql.put_item") from exc

    def get_item(
        self, *, table: str, key: Union[str, Dict[str, Any]], key_field: str = "id"
    ) -> Optional[NoSqlItem]:
        try:
            db = self._d._firestore_client("nosql.get_item")
            _, item_id, _ = extract_item_key(key, key_field)
            snap = db.collection(table).document(item_id).get()
            if not getattr(snap, "exists", False):
                return None
            return snap.to_dict()
        except Exception as exc:
            raise map_provider_error(exc, "gcp", "nosql.get_item") from exc

    def delete_item(
        self, *, table: str, key: Union[str, Dict[str, Any]], key_field: str = "id"
    ) -> None:
        try:
            db = self._d._firestore_client("nosql.delete_item")
            _, item_id, _ = extract_item_key(key, key_field)
            db.collection(table).document(item_id).delete()
        except Exception as exc:
            raise map_provider_error(exc, "gcp", "nosql.delete_item") from exc

    def query(
        self,
        *,
        table: str,
        where: Optional[List[QueryCondition]] = None,
        limit: Optional[int] = None,
    ) -> QueryItemsResult:
        try:
            db = self._d._firestore_client("nosql.query")
            docs = db.collection(table).stream()
            items = [
                d.to_dict()
                for d in docs
                if matches_conditions(d.to_dict(), where)
            ]
            if limit is not None:
                items = items[:limit]
            return QueryItemsResult(items=items)
        except Exception as exc:
            raise map_provider_error(exc, "gcp", "nosql.query") from exc


class _GcpQueue:
    def __init__(self, driver: GcpCloudDriver) -> None:
        self._d = driver

    def send_message(
        self,
        *,
        queue: str,
        body: Union[str, Dict[str, Any]],
        attributes: Optional[Dict[str, str]] = None,
        delay_seconds: Optional[int] = None,
    ) -> SendMessageResult:
        try:
            pub = self._d._pubsub_publisher("queue.send_message")
            project_id = self._d._project_id("queue.send_message")
            topic_path = (
                queue
                if queue.startswith("projects/")
                else f"projects/{project_id}/topics/{queue}"
            )
            future = pub.publish(
                topic_path,
                to_bytes(serialize_queue_body(body)),
                **(attributes or {}),
            )
            msg_id = str(future.result())
            return SendMessageResult(message_id=msg_id)
        except Exception as exc:
            raise map_provider_error(exc, "gcp", "queue.send_message") from exc

    def receive_messages(
        self,
        *,
        queue: str,
        max_messages: int = 1,
        wait_time_seconds: int = 0,
    ) -> ReceiveMessagesResult:
        try:
            sub = self._d._pubsub_subscriber("queue.receive_messages")
            project_id = self._d._project_id("queue.receive_messages")
            sub_path = (
                queue
                if queue.startswith("projects/")
                else f"projects/{project_id}/subscriptions/{queue}"
            )
            res = sub.pull(
                request={"subscription": sub_path, "max_messages": max_messages}
            )
            messages: List[QueueMessage] = []
            for rm in getattr(res, "received_messages", []):
                raw = rm.message.data
                body_str = raw.decode("utf-8") if isinstance(raw, (bytes, bytearray)) else str(raw)
                attrs = getattr(rm.message, "attributes", None)
                messages.append(
                    QueueMessage(
                        message_id=str(getattr(rm.message, "message_id", rm.ack_id)),
                        body=body_str,
                        receipt_handle=str(rm.ack_id),
                        attributes=dict(attrs) if attrs else None,
                    )
                )
            return ReceiveMessagesResult(messages=messages)
        except Exception as exc:
            raise map_provider_error(exc, "gcp", "queue.receive_messages") from exc

    def acknowledge_message(self, *, queue: str, receipt_handle: str) -> None:
        try:
            sub = self._d._pubsub_subscriber("queue.acknowledge_message")
            project_id = self._d._project_id("queue.acknowledge_message")
            sub_path = (
                queue
                if queue.startswith("projects/")
                else f"projects/{project_id}/subscriptions/{queue}"
            )
            sub.acknowledge(request={"subscription": sub_path, "ack_ids": [receipt_handle]})
        except Exception as exc:
            raise map_provider_error(exc, "gcp", "queue.acknowledge_message") from exc


class _GcpCompute:
    def __init__(self, driver: GcpCloudDriver) -> None:
        self._d = driver

    def invoke(
        self,
        *,
        function_name: str,
        payload: Any = None,
        invocation_type: Literal["sync", "async"] = "sync",
        headers: Optional[Dict[str, str]] = None,
    ) -> InvokeFunctionResult:
        try:
            custom_invoker = self._d._clients.get("functions_invoker")
            if custom_invoker is not None:
                return custom_invoker(function_name, payload, invocation_type, headers)

            project_id = self._d._project_id("compute.invoke")
            location = (
                self._d._gcp.location
                or os.environ.get("GCP_LOCATION")
                or "us-central1"
            )
            url = (
                function_name
                if function_name.startswith("http")
                else f"https://{location}-{project_id}.cloudfunctions.net/{function_name}"
            )
            req_headers = {"Content-Type": "application/json", **(headers or {})}
            data = json.dumps(payload).encode("utf-8") if payload is not None else None
            req = urllib.request.Request(url, data=data, headers=req_headers, method="POST")
            with urllib.request.urlopen(req) as resp:
                raw = resp.read().decode("utf-8")
                parsed: Any = None
                if raw:
                    try:
                        parsed = json.loads(raw)
                    except Exception:
                        parsed = raw
                return InvokeFunctionResult(
                    status_code=resp.status,
                    payload=parsed,
                    executed_at=datetime.now(timezone.utc),
                )
        except urllib.error.HTTPError as http_err:
            if http_err.code == 404:
                raise NotFoundError(
                    f'Cloud Function "{function_name}" not found',
                    provider="gcp",
                    operation="compute.invoke",
                    cause=http_err,
                ) from http_err
            raise CloudError(
                f"Cloud Function invocation failed with HTTP {http_err.code}",
                provider="gcp",
                operation="compute.invoke",
                cause=http_err,
            ) from http_err
        except Exception as exc:
            raise map_provider_error(exc, "gcp", "compute.invoke") from exc
