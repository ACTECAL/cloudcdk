from __future__ import annotations

import copy
import json
import os
import urllib.error
import urllib.request
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Literal, Optional, Union

from ..errors import (
    CloudError,
    NotFoundError,
    ProviderNotConfiguredError,
    map_provider_error,
)
from ..types import (
    AzureConfig,
    CloudConfig,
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


class AzureCloudDriver:
    """Azure driver wrapping Blob Storage, Key Vault Secrets, Cosmos DB, Service Bus, and Azure Functions."""

    provider = "azure"

    def __init__(self, config: Optional[CloudConfig] = None) -> None:
        cfg = config or CloudConfig()
        self._az: AzureConfig = cfg.azure
        self._clients: Dict[str, Any] = dict(self._az.clients)
        self._receivers: Dict[str, Any] = {}
        self._pending_messages: Dict[str, Any] = {}

        self.storage = _AzureStorage(self)
        self.secrets = _AzureSecrets(self)
        self.nosql = _AzureNoSql(self)
        self.queue = _AzureQueue(self)
        self.compute = _AzureCompute(self)

    def _default_credential(self, operation: str) -> Any:
        mod = load_optional_module("azure.identity", "azure-identity", "azure", operation)
        return mod.DefaultAzureCredential()

    def _blob_service(self, operation: str) -> Any:
        if "blob_service" in self._clients:
            return self._clients["blob_service"]
        mod = load_optional_module("azure.storage.blob", "azure-storage-blob", "azure", operation)
        conn_str = self._az.storage_connection_string or os.environ.get("AZURE_STORAGE_CONNECTION_STRING")
        if conn_str:
            client = mod.BlobServiceClient.from_connection_string(conn_str)
        else:
            account_url = self._az.storage_account_url or os.environ.get("AZURE_STORAGE_ACCOUNT_URL")
            if not account_url:
                raise ProviderNotConfiguredError(
                    "Azure storage_account_url or storage_connection_string is required",
                    provider="azure",
                    operation=operation,
                )
            client = mod.BlobServiceClient(account_url=account_url, credential=self._default_credential(operation))
        self._clients["blob_service"] = client
        return client

    def _secret_client(self, operation: str) -> Any:
        if "secret_client" in self._clients:
            return self._clients["secret_client"]
        vault_url = self._az.key_vault_url or os.environ.get("AZURE_KEY_VAULT_URL")
        if not vault_url:
            raise ProviderNotConfiguredError(
                "Azure key_vault_url is required (set azure.key_vault_url or AZURE_KEY_VAULT_URL)",
                provider="azure",
                operation=operation,
            )
        mod = load_optional_module("azure.keyvault.secrets", "azure-keyvault-secrets", "azure", operation)
        client = mod.SecretClient(vault_url=vault_url, credential=self._default_credential(operation))
        self._clients["secret_client"] = client
        return client

    def _cosmos_client(self, operation: str) -> Any:
        if "cosmos_client" in self._clients:
            return self._clients["cosmos_client"]
        endpoint = self._az.cosmos_endpoint or os.environ.get("AZURE_COSMOS_ENDPOINT")
        if not endpoint:
            raise ProviderNotConfiguredError(
                "Azure cosmos_endpoint is required (set azure.cosmos_endpoint or AZURE_COSMOS_ENDPOINT)",
                provider="azure",
                operation=operation,
            )
        mod = load_optional_module("azure.cosmos", "azure-cosmos", "azure", operation)
        key = self._az.cosmos_key or os.environ.get("AZURE_COSMOS_KEY")
        cred = key if key else self._default_credential(operation)
        client = mod.CosmosClient(endpoint, credential=cred)
        self._clients["cosmos_client"] = client
        return client

    def _service_bus_client(self, operation: str) -> Any:
        if "service_bus_client" in self._clients:
            return self._clients["service_bus_client"]
        mod = load_optional_module("azure.servicebus", "azure-servicebus", "azure", operation)
        conn_str = self._az.service_bus_connection_string or os.environ.get("AZURE_SERVICE_BUS_CONNECTION_STRING")
        if conn_str:
            client = mod.ServiceBusClient.from_connection_string(conn_str)
        else:
            ns = self._az.service_bus_namespace or os.environ.get("AZURE_SERVICE_BUS_NAMESPACE")
            if not ns:
                raise ProviderNotConfiguredError(
                    "Azure service_bus_connection_string or service_bus_namespace is required",
                    provider="azure",
                    operation=operation,
                )
            client = mod.ServiceBusClient(fully_qualified_namespace=ns, credential=self._default_credential(operation))
        self._clients["service_bus_client"] = client
        return client

    def close(self) -> None:
        return None


class _AzureStorage:
    def __init__(self, driver: AzureCloudDriver) -> None:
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
            service = self._d._blob_service("storage.put_object")
            container = service.get_container_client(bucket)
            if hasattr(container, "create_container"):
                try:
                    container.create_container()
                except Exception:
                    pass
            blob = container.get_blob_client(key)
            kwargs: Dict[str, Any] = {"overwrite": True}
            if metadata is not None:
                kwargs["metadata"] = metadata
            if content_type is not None:
                kwargs["content_type"] = content_type
            res = blob.upload_blob(to_bytes(body), **kwargs)
            etag = res.get("etag") if isinstance(res, dict) else getattr(res, "etag", None)
            return PutObjectResult(
                bucket=bucket,
                key=key,
                etag=etag.replace('"', "") if isinstance(etag, str) else None,
            )
        except Exception as exc:
            raise map_provider_error(exc, "azure", "storage.put_object") from exc

    def get_object(self, *, bucket: str, key: str) -> GetObjectResult:
        try:
            service = self._d._blob_service("storage.get_object")
            blob = service.get_container_client(bucket).get_blob_client(key)
            downloader = blob.download_blob()
            data = downloader.readall()
            props = getattr(downloader, "properties", None)
            content_settings = getattr(props, "content_settings", None)
            etag = getattr(props, "etag", None)
            return GetObjectResult(
                bucket=bucket,
                key=key,
                body=data,
                content_type=getattr(content_settings, "content_type", None),
                metadata=getattr(props, "metadata", None),
                etag=etag.replace('"', "") if isinstance(etag, str) else None,
            )
        except Exception as exc:
            raise map_provider_error(exc, "azure", "storage.get_object") from exc

    def delete_object(self, *, bucket: str, key: str) -> None:
        try:
            service = self._d._blob_service("storage.delete_object")
            service.get_container_client(bucket).get_blob_client(key).delete_blob()
        except Exception as exc:
            mapped = map_provider_error(exc, "azure", "storage.delete_object")
            if isinstance(mapped, NotFoundError):
                return
            raise mapped from exc

    def exists(self, *, bucket: str, key: str) -> bool:
        try:
            service = self._d._blob_service("storage.exists")
            return bool(service.get_container_client(bucket).get_blob_client(key).exists())
        except Exception as exc:
            raise map_provider_error(exc, "azure", "storage.exists") from exc

    def list_objects(
        self,
        *,
        bucket: str,
        prefix: Optional[str] = None,
        max_keys: Optional[int] = None,
    ) -> ListObjectsResult:
        try:
            service = self._d._blob_service("storage.list_objects")
            container = service.get_container_client(bucket)
            items: List[ObjectSummary] = []
            truncated = False
            for blob in container.list_blobs(name_starts_with=prefix):
                if max_keys is not None and len(items) >= max_keys:
                    truncated = True
                    break
                etag = getattr(blob, "etag", None)
                items.append(
                    ObjectSummary(
                        key=blob.name,
                        size=getattr(blob, "size", None),
                        last_modified=getattr(blob, "last_modified", None),
                        etag=etag.replace('"', "") if isinstance(etag, str) else None,
                    )
                )
            return ListObjectsResult(objects=items, is_truncated=truncated)
        except Exception as exc:
            raise map_provider_error(exc, "azure", "storage.list_objects") from exc

    def get_signed_url(
        self,
        *,
        bucket: str,
        key: str,
        operation: Literal["get", "put"],
        expires_in_seconds: int = 900,
    ) -> str:
        try:
            service = self._d._blob_service("storage.get_signed_url")
            blob = service.get_container_client(bucket).get_blob_client(key)
            if hasattr(blob, "generate_sas_url"):
                return blob.generate_sas_url(
                    permission="cw" if operation == "put" else "r",
                    expiry=datetime.now(timezone.utc) + timedelta(seconds=expires_in_seconds),
                )
            mod = load_optional_module("azure.storage.blob", "azure-storage-blob", "azure", "storage.get_signed_url")
            account_key = getattr(getattr(service, "credential", None), "account_key", None)
            if not account_key:
                raise CloudError(
                    "Azure Blob SAS generation requires an account key credential or generate_sas_url",
                    provider="azure",
                    operation="storage.get_signed_url",
                )
            sas = mod.generate_blob_sas(
                account_name=service.account_name,
                container_name=bucket,
                blob_name=key,
                account_key=account_key,
                permission=mod.BlobSasPermissions(read=(operation == "get"), write=(operation == "put"), create=(operation == "put")),
                expiry=datetime.now(timezone.utc) + timedelta(seconds=expires_in_seconds),
            )
            return f"{blob.url}?{sas}"
        except Exception as exc:
            raise map_provider_error(exc, "azure", "storage.get_signed_url") from exc


class _AzureSecrets:
    def __init__(self, driver: AzureCloudDriver) -> None:
        self._d = driver

    def get_secret(
        self, *, name: str, version: Optional[str] = None
    ) -> GetSecretResult:
        try:
            client = self._d._secret_client("secrets.get_secret")
            res = client.get_secret(name, version=version)
            props = getattr(res, "properties", None)
            return GetSecretResult(
                name=getattr(res, "name", name),
                value=getattr(res, "value", "") or "",
                version=getattr(props, "version", None),
                created_at=getattr(props, "created_on", None),
            )
        except Exception as exc:
            raise map_provider_error(exc, "azure", "secrets.get_secret") from exc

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
            res = client.set_secret(name, value, tags=tags)
            props = getattr(res, "properties", None)
            return SetSecretResult(
                name=getattr(res, "name", name),
                version=getattr(props, "version", None),
            )
        except Exception as exc:
            raise map_provider_error(exc, "azure", "secrets.set_secret") from exc

    def delete_secret(self, *, name: str, force: bool = False) -> None:
        try:
            client = self._d._secret_client("secrets.delete_secret")
            poller = client.begin_delete_secret(name)
            poller.result()
        except Exception as exc:
            raise map_provider_error(exc, "azure", "secrets.delete_secret") from exc

    def list_secrets(
        self, *, prefix: Optional[str] = None, max_results: Optional[int] = None
    ) -> ListSecretsResult:
        try:
            client = self._d._secret_client("secrets.list_secrets")
            items: List[SecretSummary] = []
            for prop in client.list_properties_of_secrets():
                name = str(getattr(prop, "name", ""))
                if prefix and not name.startswith(prefix):
                    continue
                items.append(
                    SecretSummary(
                        name=name,
                        created_at=getattr(prop, "created_on", None),
                        tags=getattr(prop, "tags", None),
                    )
                )
                if max_results is not None and len(items) >= max_results:
                    break
            return ListSecretsResult(secrets=items)
        except Exception as exc:
            raise map_provider_error(exc, "azure", "secrets.list_secrets") from exc


class _AzureNoSql:
    def __init__(self, driver: AzureCloudDriver) -> None:
        self._d = driver

    def _db_name(self) -> str:
        return (
            self._d._az.cosmos_database
            or os.environ.get("AZURE_COSMOS_DATABASE")
            or "default"
        )

    def put_item(
        self, *, table: str, item: NoSqlItem, key_field: str = "id"
    ) -> PutItemResult:
        try:
            cosmos = self._d._cosmos_client("nosql.put_item")
            _, item_id, _ = extract_item_key(item, key_field)
            doc = dict(item) if key_field == "id" else {**item, "id": item_id}
            res = cosmos.get_database_client(self._db_name()).get_container_client(table).upsert_item(doc)
            return PutItemResult(item=copy.deepcopy(res))
        except Exception as exc:
            raise map_provider_error(exc, "azure", "nosql.put_item") from exc

    def get_item(
        self, *, table: str, key: Union[str, Dict[str, Any]], key_field: str = "id"
    ) -> Optional[NoSqlItem]:
        try:
            cosmos = self._d._cosmos_client("nosql.get_item")
            _, item_id, _ = extract_item_key(key, key_field)
            return cosmos.get_database_client(self._db_name()).get_container_client(table).read_item(
                item=item_id, partition_key=item_id
            )
        except Exception as exc:
            mapped = map_provider_error(exc, "azure", "nosql.get_item")
            if isinstance(mapped, NotFoundError):
                return None
            raise mapped from exc

    def delete_item(
        self, *, table: str, key: Union[str, Dict[str, Any]], key_field: str = "id"
    ) -> None:
        try:
            cosmos = self._d._cosmos_client("nosql.delete_item")
            _, item_id, _ = extract_item_key(key, key_field)
            cosmos.get_database_client(self._db_name()).get_container_client(table).delete_item(
                item=item_id, partition_key=item_id
            )
        except Exception as exc:
            mapped = map_provider_error(exc, "azure", "nosql.delete_item")
            if isinstance(mapped, NotFoundError):
                return
            raise mapped from exc

    def query(
        self,
        *,
        table: str,
        where: Optional[List[QueryCondition]] = None,
        limit: Optional[int] = None,
    ) -> QueryItemsResult:
        try:
            cosmos = self._d._cosmos_client("nosql.query")
            rows = list(
                cosmos.get_database_client(self._db_name())
                .get_container_client(table)
                .query_items(query="SELECT * FROM c", enable_cross_partition_query=True)
            )
            items = [r for r in rows if matches_conditions(r, where)]
            if limit is not None:
                items = items[:limit]
            return QueryItemsResult(items=items)
        except Exception as exc:
            raise map_provider_error(exc, "azure", "nosql.query") from exc


class _AzureQueue:
    def __init__(self, driver: AzureCloudDriver) -> None:
        self._d = driver

    def _receiver(self, queue: str, operation: str) -> Any:
        if queue not in self._d._receivers:
            sb = self._d._service_bus_client(operation)
            self._d._receivers[queue] = sb.get_queue_receiver(queue_name=queue)
        return self._d._receivers[queue]

    def send_message(
        self,
        *,
        queue: str,
        body: Union[str, Dict[str, Any]],
        attributes: Optional[Dict[str, str]] = None,
        delay_seconds: Optional[int] = None,
    ) -> SendMessageResult:
        try:
            sb = self._d._service_bus_client("queue.send_message")
            sender = sb.get_queue_sender(queue_name=queue)
            msg_id = str(uuid.uuid4())
            payload = serialize_queue_body(body)
            if "service_bus_client" in self._d._az.clients:
                msg_obj: Any = {
                    "message_id": msg_id,
                    "body": payload,
                    "application_properties": attributes,
                }
            else:
                mod = load_optional_module("azure.servicebus", "azure-servicebus", "azure", "queue.send_message")
                msg_obj = mod.ServiceBusMessage(
                    payload, message_id=msg_id, application_properties=attributes
                )
            sender.send_messages(msg_obj)
            return SendMessageResult(message_id=msg_id)
        except Exception as exc:
            raise map_provider_error(exc, "azure", "queue.send_message") from exc

    def receive_messages(
        self,
        *,
        queue: str,
        max_messages: int = 1,
        wait_time_seconds: int = 0,
    ) -> ReceiveMessagesResult:
        try:
            receiver = self._receiver(queue, "queue.receive_messages")
            msgs = receiver.receive_messages(
                max_message_count=max_messages,
                max_wait_time=max(wait_time_seconds, 1),
            )
            results: List[QueueMessage] = []
            for m in msgs:
                lock_token = str(getattr(m, "lock_token", None) or getattr(m, "message_id", None) or uuid.uuid4())
                self._d._pending_messages[f"{queue}::{lock_token}"] = m
                raw_body = getattr(m, "body", "")
                if not isinstance(raw_body, str):
                    raw_body = str(raw_body)
                attrs = getattr(m, "application_properties", None)
                results.append(
                    QueueMessage(
                        message_id=str(getattr(m, "message_id", lock_token)),
                        body=raw_body,
                        receipt_handle=lock_token,
                        attributes=dict(attrs) if attrs else None,
                    )
                )
            return ReceiveMessagesResult(messages=results)
        except Exception as exc:
            raise map_provider_error(exc, "azure", "queue.receive_messages") from exc

    def acknowledge_message(self, *, queue: str, receipt_handle: str) -> None:
        try:
            key = f"{queue}::{receipt_handle}"
            msg = self._d._pending_messages.pop(key, None)
            if msg is None:
                return
            receiver = self._receiver(queue, "queue.acknowledge_message")
            receiver.complete_message(msg)
        except Exception as exc:
            raise map_provider_error(exc, "azure", "queue.acknowledge_message") from exc


class _AzureCompute:
    def __init__(self, driver: AzureCloudDriver) -> None:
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

            base_url = self._d._az.functions_base_url or os.environ.get("AZURE_FUNCTIONS_BASE_URL")
            if not base_url and not function_name.startswith("http"):
                raise ProviderNotConfiguredError(
                    "Azure functions_base_url is required (set azure.functions_base_url or AZURE_FUNCTIONS_BASE_URL)",
                    provider="azure",
                    operation="compute.invoke",
                )
            url = (
                function_name
                if function_name.startswith("http")
                else f"{base_url.rstrip('/')}/api/{function_name}"
            )
            fn_key = self._d._az.functions_key or os.environ.get("AZURE_FUNCTIONS_KEY")
            req_headers = {"Content-Type": "application/json", **(headers or {})}
            if fn_key:
                req_headers["x-functions-key"] = fn_key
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
                    f'Azure Function "{function_name}" not found',
                    provider="azure",
                    operation="compute.invoke",
                    cause=http_err,
                ) from http_err
            raise CloudError(
                f"Azure Function invocation failed with HTTP {http_err.code}",
                provider="azure",
                operation="compute.invoke",
                cause=http_err,
            ) from http_err
        except Exception as exc:
            raise map_provider_error(exc, "azure", "compute.invoke") from exc
