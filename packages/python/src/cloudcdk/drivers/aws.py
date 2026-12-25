from __future__ import annotations

import copy
import json
import os
from datetime import datetime, timezone
from typing import Any, Dict, List, Literal, Optional, Union

from ..errors import CloudError, NotFoundError, map_provider_error
from ..types import (
    AwsConfig,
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


class AwsCloudDriver:
    """AWS driver wrapping boto3 (S3, Secrets Manager, DynamoDB, SQS, Lambda)."""

    provider = "aws"

    def __init__(self, config: Optional[CloudConfig] = None) -> None:
        cfg = config or CloudConfig()
        self._aws: AwsConfig = cfg.aws
        self._clients: Dict[str, Any] = dict(self._aws.clients)
        self._queue_urls: Dict[str, str] = {}

        self.storage = _AwsStorage(self)
        self.secrets = _AwsSecrets(self)
        self.nosql = _AwsNoSql(self)
        self.queue = _AwsQueue(self)
        self.compute = _AwsCompute(self)

    def _client(self, service: str, operation: str) -> Any:
        if service in self._clients:
            return self._clients[service]
        boto3 = load_optional_module("boto3", "boto3", "aws", operation)
        kwargs: Dict[str, Any] = {}
        region = self._aws.region or os.environ.get("AWS_REGION") or os.environ.get("AWS_DEFAULT_REGION")
        if region:
            kwargs["region_name"] = region
        endpoint = self._aws.endpoint or os.environ.get("AWS_ENDPOINT_URL")
        if endpoint:
            kwargs["endpoint_url"] = endpoint
        if self._aws.access_key_id and self._aws.secret_access_key:
            kwargs["aws_access_key_id"] = self._aws.access_key_id
            kwargs["aws_secret_access_key"] = self._aws.secret_access_key
            if self._aws.session_token:
                kwargs["aws_session_token"] = self._aws.session_token
        client = boto3.client(service, **kwargs)
        self._clients[service] = client
        return client

    def _table(self, table_name: str, operation: str) -> Any:
        if "dynamodb_resource" in self._clients:
            return self._clients["dynamodb_resource"].Table(table_name)
        boto3 = load_optional_module("boto3", "boto3", "aws", operation)
        kwargs: Dict[str, Any] = {}
        region = self._aws.region or os.environ.get("AWS_REGION") or os.environ.get("AWS_DEFAULT_REGION")
        if region:
            kwargs["region_name"] = region
        endpoint = self._aws.endpoint or os.environ.get("AWS_ENDPOINT_URL")
        if endpoint:
            kwargs["endpoint_url"] = endpoint
        resource = boto3.resource("dynamodb", **kwargs)
        self._clients["dynamodb_resource"] = resource
        return resource.Table(table_name)

    def close(self) -> None:
        return None


class _AwsStorage:
    def __init__(self, driver: AwsCloudDriver) -> None:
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
            s3 = self._d._client("s3", "storage.put_object")
            kwargs: Dict[str, Any] = {"Bucket": bucket, "Key": key, "Body": to_bytes(body)}
            if content_type:
                kwargs["ContentType"] = content_type
            if metadata:
                kwargs["Metadata"] = metadata
            res = s3.put_object(**kwargs)
            etag = res.get("ETag")
            return PutObjectResult(
                bucket=bucket,
                key=key,
                etag=etag.replace('"', "") if isinstance(etag, str) else None,
                version_id=res.get("VersionId"),
            )
        except Exception as exc:
            raise map_provider_error(exc, "aws", "storage.put_object") from exc

    def get_object(self, *, bucket: str, key: str) -> GetObjectResult:
        try:
            s3 = self._d._client("s3", "storage.get_object")
            res = s3.get_object(Bucket=bucket, Key=key)
            raw_body = res["Body"]
            data = raw_body.read() if hasattr(raw_body, "read") else bytes(raw_body)
            etag = res.get("ETag")
            return GetObjectResult(
                bucket=bucket,
                key=key,
                body=data,
                content_type=res.get("ContentType"),
                metadata=res.get("Metadata"),
                etag=etag.replace('"', "") if isinstance(etag, str) else None,
            )
        except Exception as exc:
            raise map_provider_error(exc, "aws", "storage.get_object") from exc

    def delete_object(self, *, bucket: str, key: str) -> None:
        try:
            s3 = self._d._client("s3", "storage.delete_object")
            s3.delete_object(Bucket=bucket, Key=key)
        except Exception as exc:
            raise map_provider_error(exc, "aws", "storage.delete_object") from exc

    def exists(self, *, bucket: str, key: str) -> bool:
        try:
            s3 = self._d._client("s3", "storage.exists")
            s3.head_object(Bucket=bucket, Key=key)
            return True
        except Exception as exc:
            mapped = map_provider_error(exc, "aws", "storage.exists")
            if isinstance(mapped, NotFoundError):
                return False
            raise mapped from exc

    def list_objects(
        self,
        *,
        bucket: str,
        prefix: Optional[str] = None,
        max_keys: Optional[int] = None,
    ) -> ListObjectsResult:
        try:
            s3 = self._d._client("s3", "storage.list_objects")
            kwargs: Dict[str, Any] = {"Bucket": bucket}
            if prefix is not None:
                kwargs["Prefix"] = prefix
            if max_keys is not None:
                kwargs["MaxKeys"] = max_keys
            res = s3.list_objects_v2(**kwargs)
            items = [
                ObjectSummary(
                    key=obj["Key"],
                    size=obj.get("Size"),
                    last_modified=obj.get("LastModified"),
                    etag=obj["ETag"].replace('"', "") if isinstance(obj.get("ETag"), str) else None,
                )
                for obj in res.get("Contents", [])
            ]
            return ListObjectsResult(
                objects=items, is_truncated=bool(res.get("IsTruncated", False))
            )
        except Exception as exc:
            raise map_provider_error(exc, "aws", "storage.list_objects") from exc

    def get_signed_url(
        self,
        *,
        bucket: str,
        key: str,
        operation: Literal["get", "put"],
        expires_in_seconds: int = 900,
    ) -> str:
        try:
            s3 = self._d._client("s3", "storage.get_signed_url")
            client_method = "put_object" if operation == "put" else "get_object"
            return s3.generate_presigned_url(
                client_method,
                Params={"Bucket": bucket, "Key": key},
                ExpiresIn=expires_in_seconds,
            )
        except Exception as exc:
            raise map_provider_error(exc, "aws", "storage.get_signed_url") from exc


class _AwsSecrets:
    def __init__(self, driver: AwsCloudDriver) -> None:
        self._d = driver

    def get_secret(
        self, *, name: str, version: Optional[str] = None
    ) -> GetSecretResult:
        try:
            sm = self._d._client("secretsmanager", "secrets.get_secret")
            kwargs: Dict[str, Any] = {"SecretId": name}
            if version is not None:
                kwargs["VersionId"] = version
            res = sm.get_secret_value(**kwargs)
            val = res.get("SecretString")
            if val is None and res.get("SecretBinary") is not None:
                val = bytes(res["SecretBinary"]).decode("utf-8")
            return GetSecretResult(
                name=res.get("Name", name),
                value=val or "",
                version=res.get("VersionId"),
                created_at=res.get("CreatedDate"),
            )
        except Exception as exc:
            raise map_provider_error(exc, "aws", "secrets.get_secret") from exc

    def set_secret(
        self,
        *,
        name: str,
        value: str,
        description: Optional[str] = None,
        tags: Optional[Dict[str, str]] = None,
    ) -> SetSecretResult:
        try:
            sm = self._d._client("secretsmanager", "secrets.set_secret")
            try:
                res = sm.put_secret_value(SecretId=name, SecretString=value)
                return SetSecretResult(name=name, version=res.get("VersionId"))
            except Exception as put_exc:
                mapped = map_provider_error(put_exc, "aws", "secrets.set_secret")
                if not isinstance(mapped, NotFoundError):
                    raise
                kwargs: Dict[str, Any] = {"Name": name, "SecretString": value}
                if description is not None:
                    kwargs["Description"] = description
                if tags:
                    kwargs["Tags"] = [{"Key": k, "Value": v} for k, v in tags.items()]
                res = sm.create_secret(**kwargs)
                return SetSecretResult(name=name, version=res.get("VersionId"))
        except Exception as exc:
            raise map_provider_error(exc, "aws", "secrets.set_secret") from exc

    def delete_secret(self, *, name: str, force: bool = False) -> None:
        try:
            sm = self._d._client("secretsmanager", "secrets.delete_secret")
            sm.delete_secret(SecretId=name, ForceDeleteWithoutRecovery=force)
        except Exception as exc:
            raise map_provider_error(exc, "aws", "secrets.delete_secret") from exc

    def list_secrets(
        self, *, prefix: Optional[str] = None, max_results: Optional[int] = None
    ) -> ListSecretsResult:
        try:
            sm = self._d._client("secretsmanager", "secrets.list_secrets")
            kwargs: Dict[str, Any] = {}
            if max_results is not None:
                kwargs["MaxResults"] = max_results
            if prefix is not None:
                kwargs["Filters"] = [{"Key": "name", "Values": [prefix]}]
            res = sm.list_secrets(**kwargs)
            items = [
                SecretSummary(
                    name=s["Name"],
                    created_at=s.get("CreatedDate"),
                    tags={t["Key"]: t["Value"] for t in s.get("Tags", [])}
                    if s.get("Tags")
                    else None,
                )
                for s in res.get("SecretList", [])
            ]
            return ListSecretsResult(secrets=items)
        except Exception as exc:
            raise map_provider_error(exc, "aws", "secrets.list_secrets") from exc


class _AwsNoSql:
    def __init__(self, driver: AwsCloudDriver) -> None:
        self._d = driver

    def put_item(
        self, *, table: str, item: NoSqlItem, key_field: str = "id"
    ) -> PutItemResult:
        try:
            tbl = self._d._table(table, "nosql.put_item")
            tbl.put_item(Item=item)
            return PutItemResult(item=copy.deepcopy(item))
        except Exception as exc:
            raise map_provider_error(exc, "aws", "nosql.put_item") from exc

    def get_item(
        self, *, table: str, key: Union[str, Dict[str, Any]], key_field: str = "id"
    ) -> Optional[NoSqlItem]:
        try:
            tbl = self._d._table(table, "nosql.get_item")
            _, _, key_obj = extract_item_key(key, key_field)
            res = tbl.get_item(Key=key_obj)
            return res.get("Item")
        except Exception as exc:
            raise map_provider_error(exc, "aws", "nosql.get_item") from exc

    def delete_item(
        self, *, table: str, key: Union[str, Dict[str, Any]], key_field: str = "id"
    ) -> None:
        try:
            tbl = self._d._table(table, "nosql.delete_item")
            _, _, key_obj = extract_item_key(key, key_field)
            tbl.delete_item(Key=key_obj)
        except Exception as exc:
            raise map_provider_error(exc, "aws", "nosql.delete_item") from exc

    def query(
        self,
        *,
        table: str,
        where: Optional[List[QueryCondition]] = None,
        limit: Optional[int] = None,
    ) -> QueryItemsResult:
        try:
            tbl = self._d._table(table, "nosql.query")
            res = tbl.scan()
            items = [
                item
                for item in res.get("Items", [])
                if matches_conditions(item, where)
            ]
            if limit is not None:
                items = items[:limit]
            return QueryItemsResult(items=items)
        except Exception as exc:
            raise map_provider_error(exc, "aws", "nosql.query") from exc


class _AwsQueue:
    def __init__(self, driver: AwsCloudDriver) -> None:
        self._d = driver

    def _queue_url(self, queue: str, operation: str) -> str:
        if queue.startswith("http://") or queue.startswith("https://"):
            return queue
        if queue in self._d._queue_urls:
            return self._d._queue_urls[queue]
        sqs = self._d._client("sqs", operation)
        res = sqs.get_queue_url(QueueName=queue)
        url = res["QueueUrl"]
        self._d._queue_urls[queue] = url
        return url

    def send_message(
        self,
        *,
        queue: str,
        body: Union[str, Dict[str, Any]],
        attributes: Optional[Dict[str, str]] = None,
        delay_seconds: Optional[int] = None,
    ) -> SendMessageResult:
        try:
            sqs = self._d._client("sqs", "queue.send_message")
            url = self._queue_url(queue, "queue.send_message")
            kwargs: Dict[str, Any] = {
                "QueueUrl": url,
                "MessageBody": serialize_queue_body(body),
            }
            if delay_seconds is not None:
                kwargs["DelaySeconds"] = delay_seconds
            if attributes:
                kwargs["MessageAttributes"] = {
                    k: {"DataType": "String", "StringValue": v}
                    for k, v in attributes.items()
                }
            res = sqs.send_message(**kwargs)
            return SendMessageResult(message_id=res["MessageId"])
        except Exception as exc:
            raise map_provider_error(exc, "aws", "queue.send_message") from exc

    def receive_messages(
        self,
        *,
        queue: str,
        max_messages: int = 1,
        wait_time_seconds: int = 0,
    ) -> ReceiveMessagesResult:
        try:
            sqs = self._d._client("sqs", "queue.receive_messages")
            url = self._queue_url(queue, "queue.receive_messages")
            res = sqs.receive_message(
                QueueUrl=url,
                MaxNumberOfMessages=max_messages,
                WaitTimeSeconds=wait_time_seconds,
                MessageAttributeNames=["All"],
            )
            messages: List[QueueMessage] = []
            for m in res.get("Messages", []):
                raw_attrs = m.get("MessageAttributes") or {}
                attrs = (
                    {
                        k: v["StringValue"]
                        for k, v in raw_attrs.items()
                        if isinstance(v, dict) and "StringValue" in v
                    }
                    if raw_attrs
                    else None
                )
                messages.append(
                    QueueMessage(
                        message_id=m["MessageId"],
                        body=m["Body"],
                        receipt_handle=m["ReceiptHandle"],
                        attributes=attrs,
                    )
                )
            return ReceiveMessagesResult(messages=messages)
        except Exception as exc:
            raise map_provider_error(exc, "aws", "queue.receive_messages") from exc

    def acknowledge_message(self, *, queue: str, receipt_handle: str) -> None:
        try:
            sqs = self._d._client("sqs", "queue.acknowledge_message")
            url = self._queue_url(queue, "queue.acknowledge_message")
            sqs.delete_message(QueueUrl=url, ReceiptHandle=receipt_handle)
        except Exception as exc:
            raise map_provider_error(exc, "aws", "queue.acknowledge_message") from exc


class _AwsCompute:
    def __init__(self, driver: AwsCloudDriver) -> None:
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
            lam = self._d._client("lambda", "compute.invoke")
            inv_type = "Event" if invocation_type == "async" else "RequestResponse"
            kwargs: Dict[str, Any] = {
                "FunctionName": function_name,
                "InvocationType": inv_type,
            }
            if payload is not None:
                raw = payload if isinstance(payload, (str, bytes)) else json.dumps(payload)
                kwargs["Payload"] = to_bytes(raw)
            res = lam.invoke(**kwargs)
            if res.get("FunctionError"):
                raise CloudError(
                    f'Lambda invocation failed: {res["FunctionError"]}',
                    provider="aws",
                    operation="compute.invoke",
                )
            parsed: Any = None
            raw_payload = res.get("Payload")
            if raw_payload is not None:
                raw_bytes = raw_payload.read() if hasattr(raw_payload, "read") else to_bytes(raw_payload)
                text = raw_bytes.decode("utf-8")
                if text:
                    try:
                        parsed = json.loads(text)
                    except Exception:
                        parsed = text
            return InvokeFunctionResult(
                status_code=int(res.get("StatusCode", 200)),
                payload=parsed,
                executed_at=datetime.now(timezone.utc),
            )
        except Exception as exc:
            raise map_provider_error(exc, "aws", "compute.invoke") from exc
