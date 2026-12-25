import io
import json
import unittest
from types import SimpleNamespace

from cloudcdk import AwsConfig, AzureConfig, GcpConfig, NotFoundError, create_cloud_client


class TestCloudDriversWithInjectedClients(unittest.TestCase):
    def test_aws_driver(self) -> None:
        s3_store = {}
        secrets_store = {}
        ddb_store = {}
        sqs_store = []

        class MockS3:
            def put_object(self, **kwargs):
                s3_store[(kwargs["Bucket"], kwargs["Key"])] = kwargs["Body"]
                return {"ETag": '"etag1"'}

            def get_object(self, **kwargs):
                key = (kwargs["Bucket"], kwargs["Key"])
                if key not in s3_store:
                    err = Exception("NoSuchKey")
                    err.response = {"Error": {"Code": "NoSuchKey", "Message": "missing"}}
                    raise err
                return {"Body": io.BytesIO(s3_store[key]), "ETag": '"etag1"'}

            def head_object(self, **kwargs):
                if (kwargs["Bucket"], kwargs["Key"]) not in s3_store:
                    err = Exception("NotFound")
                    err.response = {"ResponseMetadata": {"HTTPStatusCode": 404}}
                    raise err

            def generate_presigned_url(self, method, Params, ExpiresIn):
                return f"https://s3.example.com/{Params['Bucket']}/{Params['Key']}?exp={ExpiresIn}"

        class MockSecrets:
            def put_secret_value(self, **kwargs):
                if kwargs["SecretId"] not in secrets_store:
                    err = Exception("ResourceNotFoundException")
                    err.response = {"Error": {"Code": "ResourceNotFoundException", "Message": "missing"}}
                    raise err
                secrets_store[kwargs["SecretId"]] = kwargs["SecretString"]
                return {"VersionId": "v2"}

            def create_secret(self, **kwargs):
                secrets_store[kwargs["Name"]] = kwargs["SecretString"]
                return {"VersionId": "v1"}

            def get_secret_value(self, **kwargs):
                return {"Name": kwargs["SecretId"], "SecretString": secrets_store[kwargs["SecretId"]], "VersionId": "v1"}

        class MockTable:
            def put_item(self, Item):
                ddb_store[Item["id"]] = Item

            def get_item(self, Key):
                return {"Item": ddb_store.get(Key["id"])}

            def scan(self):
                return {"Items": list(ddb_store.values())}

        class MockDdbResource:
            def Table(self, name):
                return MockTable()

        class MockSqs:
            def get_queue_url(self, QueueName):
                return {"QueueUrl": f"https://sqs.us-east-1.amazonaws.com/123/{QueueName}"}

            def send_message(self, **kwargs):
                sqs_store.append({"MessageId": "m1", "Body": kwargs["MessageBody"], "ReceiptHandle": "rh1"})
                return {"MessageId": "m1"}

            def receive_message(self, **kwargs):
                return {"Messages": [sqs_store.pop(0)] if sqs_store else []}

            def delete_message(self, **kwargs):
                return None

        class MockLambda:
            def invoke(self, **kwargs):
                return {"StatusCode": 200, "Payload": io.BytesIO(b'{"ok":true}')}

        client = create_cloud_client(
            provider="aws",
            aws=AwsConfig(
                region="us-east-1",
                clients={
                    "s3": MockS3(),
                    "secretsmanager": MockSecrets(),
                    "dynamodb_resource": MockDdbResource(),
                    "sqs": MockSqs(),
                    "lambda": MockLambda(),
                },
            ),
        )

        client.storage.put_object(bucket="b", key="k", body="hello-aws")
        self.assertEqual(client.storage.get_object(bucket="b", key="k").text(), "hello-aws")
        self.assertFalse(client.storage.exists(bucket="b", key="missing"))
        with self.assertRaises(NotFoundError):
            client.storage.get_object(bucket="b", key="missing")

        res = client.secrets.set_secret(name="app/key", value="sec1")
        self.assertEqual(res.version, "v1")
        self.assertEqual(client.secrets.get_secret(name="app/key").value, "sec1")

        client.nosql.put_item(table="orders", item={"id": "o1", "total": 100})
        self.assertEqual(client.nosql.get_item(table="orders", key="o1")["total"], 100)

        client.queue.send_message(queue="q", body={"id": "o1"})
        msgs = client.queue.receive_messages(queue="q")
        self.assertEqual(msgs.messages[0].json(), {"id": "o1"})
        client.queue.acknowledge_message(queue="q", receipt_handle=msgs.messages[0].receipt_handle)

        inv = client.compute.invoke(function_name="fn", payload={"x": 1})
        self.assertEqual(inv.payload, {"ok": True})

    def test_gcp_driver(self) -> None:
        gcs = {}

        class MockBlob:
            def __init__(self, b, k):
                self.b, self.k = b, k
                self.name = k
                self.metadata = None

            def upload_from_string(self, data, content_type=None):
                gcs[(self.b, self.k)] = data

            def download_as_bytes(self):
                return gcs[(self.b, self.k)]

            def exists(self):
                return (self.b, self.k) in gcs

        class MockStorage:
            def bucket(self, b):
                return SimpleNamespace(blob=lambda k: MockBlob(b, k))

        class MockSecretClient:
            def access_secret_version(self, request):
                return SimpleNamespace(
                    name=request["name"],
                    payload=SimpleNamespace(data=b"gcp-secret"),
                )

        class MockFirestore:
            def collection(self, name):
                return SimpleNamespace(
                    document=lambda doc_id: SimpleNamespace(
                        set=lambda item: None,
                        get=lambda: SimpleNamespace(exists=True, to_dict=lambda: {"id": doc_id, "ok": True}),
                    )
                )

        class MockPub:
            def publish(self, topic, data, **attrs):
                return SimpleNamespace(result=lambda: "ps-1")

        class MockSub:
            def pull(self, request):
                return SimpleNamespace(
                    received_messages=[
                        SimpleNamespace(
                            ack_id="ack1",
                            message=SimpleNamespace(message_id="ps-1", data=b'{"hi":1}', attributes={}),
                        )
                    ]
                )

            def acknowledge(self, request):
                return None

        client = create_cloud_client(
            provider="gcp",
            gcp=GcpConfig(
                project_id="my-proj",
                clients={
                    "storage": MockStorage(),
                    "secret_manager": MockSecretClient(),
                    "firestore": MockFirestore(),
                    "pubsub_publisher": MockPub(),
                    "pubsub_subscriber": MockSub(),
                    "functions_invoker": lambda fn, payload, inv_type, headers: SimpleNamespace(
                        status_code=200, payload={"fn": fn, "echo": payload}, executed_at=None
                    ),
                },
            ),
        )

        client.storage.put_object(bucket="gb", key="k", body="hi-gcp")
        self.assertEqual(client.storage.get_object(bucket="gb", key="k").text(), "hi-gcp")
        self.assertEqual(client.secrets.get_secret(name="s").value, "gcp-secret")
        self.assertTrue(client.nosql.get_item(table="t", key="d1")["ok"])
        self.assertEqual(client.queue.send_message(queue="topic1", body="msg").message_id, "ps-1")
        msgs = client.queue.receive_messages(queue="sub1")
        self.assertEqual(msgs.messages[0].json(), {"hi": 1})
        self.assertEqual(client.compute.invoke(function_name="fn", payload={"a": 2}).payload["echo"], {"a": 2})

    def test_azure_driver(self) -> None:
        blobs = {}

        class MockBlobClient:
            def __init__(self, c, k):
                self.c, self.k = c, k

            def upload_blob(self, data, **kwargs):
                blobs[(self.c, self.k)] = data
                return {"etag": '"az1"'}

            def download_blob(self):
                return SimpleNamespace(readall=lambda: blobs[(self.c, self.k)], properties=None)

            def exists(self):
                return (self.c, self.k) in blobs

        class MockBlobService:
            def get_container_client(self, c):
                return SimpleNamespace(get_blob_client=lambda k: MockBlobClient(c, k))

        class MockSecretClient:
            def get_secret(self, name, version=None):
                return SimpleNamespace(name=name, value="az-val", properties=SimpleNamespace(version="1"))

        class MockCosmos:
            def get_database_client(self, db):
                return SimpleNamespace(
                    get_container_client=lambda c: SimpleNamespace(
                        upsert_item=lambda doc: doc,
                        read_item=lambda item, partition_key: {"id": item, "tier": "pro"},
                    )
                )

        class MockSb:
            def get_queue_sender(self, queue_name):
                return SimpleNamespace(send_messages=lambda msg: None)

            def get_queue_receiver(self, queue_name):
                return SimpleNamespace(
                    receive_messages=lambda max_message_count, max_wait_time: [
                        SimpleNamespace(message_id="sb1", lock_token="lt1", body=json.dumps({"evt": "ok"}))
                    ],
                    complete_message=lambda msg: None,
                )

        client = create_cloud_client(
            provider="azure",
            azure=AzureConfig(
                cosmos_database="db",
                clients={
                    "blob_service": MockBlobService(),
                    "secret_client": MockSecretClient(),
                    "cosmos_client": MockCosmos(),
                    "service_bus_client": MockSb(),
                    "functions_invoker": lambda fn, payload, inv_type, headers: SimpleNamespace(
                        status_code=200, payload={"az": True}, executed_at=None
                    ),
                },
            ),
        )

        client.storage.put_object(bucket="c", key="k", body="hi-az")
        self.assertEqual(client.storage.get_object(bucket="c", key="k").text(), "hi-az")
        self.assertEqual(client.secrets.get_secret(name="kv").value, "az-val")
        self.assertEqual(client.nosql.get_item(table="t", key="c1")["tier"], "pro")
        msgs = client.queue.receive_messages(queue="q")
        self.assertEqual(msgs.messages[0].json(), {"evt": "ok"})
        client.queue.acknowledge_message(queue="q", receipt_handle=msgs.messages[0].receipt_handle)
        self.assertEqual(client.compute.invoke(function_name="fn").payload, {"az": True})


if __name__ == "__main__":
    unittest.main()
