import json
import os
import unittest

import boto3
from cloudcdk import AwsConfig, create_cloud_client


class TestAwsLocalStackIntegration(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.endpoint = os.environ.get("LOCALSTACK_ENDPOINT", "http://localhost:4566")
        cls.region = "us-east-1"
        cls.bucket = "cloudcdk-py-it-bucket"
        cls.table = "cloudcdk-py-it-table"
        cls.queue = "cloudcdk-py-it-queue"

        common = dict(
            endpoint_url=cls.endpoint,
            region_name=cls.region,
            aws_access_key_id="test",
            aws_secret_access_key="test",
        )
        s3 = boto3.client("s3", **common)
        try:
            s3.create_bucket(Bucket=cls.bucket)
        except Exception:
            pass

        ddb = boto3.client("dynamodb", **common)
        try:
            ddb.create_table(
                TableName=cls.table,
                AttributeDefinitions=[{"AttributeName": "id", "AttributeType": "S"}],
                KeySchema=[{"AttributeName": "id", "KeyType": "HASH"}],
                BillingMode="PAY_PER_REQUEST",
            )
        except Exception:
            pass

        sqs = boto3.client("sqs", **common)
        sqs.create_queue(QueueName=cls.queue)

    def test_aws_driver_against_localstack(self) -> None:
        cloud = create_cloud_client(
            provider="aws",
            aws=AwsConfig(
                region=self.region,
                endpoint=self.endpoint,
                access_key_id="test",
                secret_access_key="test",
            ),
        )

        cloud.storage.put_object(
            bucket=self.bucket,
            key="hello/world.json",
            body=json.dumps({"ok": True}),
            content_type="application/json",
        )
        obj = cloud.storage.get_object(bucket=self.bucket, key="hello/world.json")
        self.assertEqual(obj.json(), {"ok": True})
        self.assertTrue(cloud.storage.exists(bucket=self.bucket, key="hello/world.json"))

        cloud.secrets.set_secret(name="it/py-key", value="py-localstack-secret")
        self.assertEqual(
            cloud.secrets.get_secret(name="it/py-key").value, "py-localstack-secret"
        )

        cloud.nosql.put_item(
            table=self.table, item={"id": "item-1", "status": "ready", "count": 5}
        )
        self.assertEqual(
            cloud.nosql.get_item(table=self.table, key="item-1")["status"], "ready"
        )

        cloud.queue.send_message(queue=self.queue, body={"event": "it.py.ok"})
        received = cloud.queue.receive_messages(queue=self.queue, max_messages=1)
        self.assertEqual(len(received.messages), 1)
        self.assertEqual(received.messages[0].json(), {"event": "it.py.ok"})
        cloud.queue.acknowledge_message(
            queue=self.queue, receipt_handle=received.messages[0].receipt_handle
        )


if __name__ == "__main__":
    unittest.main()
