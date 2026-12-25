import json
import unittest

from cloudcdk import (
    LocalConfig,
    NotFoundError,
    QueryCondition,
    ValidationError,
    clear_local_namespace,
    create_cloud_client,
)


class TestLocalDriver(unittest.TestCase):
    def test_storage_lifecycle(self) -> None:
        client = create_cloud_client(provider="local")
        client.storage.put_object(
            bucket="docs",
            key="a/hello.json",
            body=json.dumps({"hello": "world"}),
            content_type="application/json",
            metadata={"owner": "platform"},
        )
        client.storage.put_object(bucket="docs", key="a/notes.txt", body="plain text")
        client.storage.put_object(bucket="docs", key="b/bin.dat", body=b"\x01\x02\x03")

        self.assertTrue(client.storage.exists(bucket="docs", key="a/hello.json"))
        self.assertFalse(client.storage.exists(bucket="docs", key="missing"))

        obj = client.storage.get_object(bucket="docs", key="a/hello.json")
        self.assertEqual(obj.json(), {"hello": "world"})
        self.assertEqual(obj.content_type, "application/json")
        self.assertEqual(obj.metadata, {"owner": "platform"})

        bin_obj = client.storage.get_object(bucket="docs", key="b/bin.dat")
        self.assertEqual(bin_obj.body, b"\x01\x02\x03")

        listed = client.storage.list_objects(bucket="docs", prefix="a/", max_keys=1)
        self.assertEqual(len(listed.objects), 1)
        self.assertEqual(listed.objects[0].key, "a/hello.json")
        self.assertTrue(listed.is_truncated)

        url = client.storage.get_signed_url(
            bucket="docs", key="a/hello.json", operation="get", expires_in_seconds=60
        )
        self.assertEqual(url, "local://docs/a%2Fhello.json?op=get&expires=60")

        client.storage.delete_object(bucket="docs", key="a/notes.txt")
        self.assertFalse(client.storage.exists(bucket="docs", key="a/notes.txt"))
        with self.assertRaises(NotFoundError):
            client.storage.get_object(bucket="docs", key="a/notes.txt")

    def test_secrets_lifecycle(self) -> None:
        client = create_cloud_client(provider="local")
        v1 = client.secrets.set_secret(
            name="db/creds", value=json.dumps({"user": "app", "pass": "p1"})
        )
        v2 = client.secrets.set_secret(
            name="db/creds", value=json.dumps({"user": "app", "pass": "p2"})
        )
        client.secrets.set_secret(name="api/key", value="raw-token")

        self.assertEqual(v1.version, "v1")
        self.assertEqual(v2.version, "v2")
        self.assertEqual(
            client.secrets.get_secret_json(name="db/creds"),
            {"user": "app", "pass": "p2"},
        )
        self.assertEqual(
            json.loads(client.secrets.get_secret(name="db/creds", version="v1").value),
            {"user": "app", "pass": "p1"},
        )

        listed = client.secrets.list_secrets(prefix="db/")
        self.assertEqual([s.name for s in listed.secrets], ["db/creds"])

        with self.assertRaises(ValidationError):
            client.secrets.get_secret_json(name="api/key")

        client.secrets.delete_secret(name="api/key")
        with self.assertRaises(NotFoundError):
            client.secrets.get_secret(name="api/key")

    def test_nosql_crud_and_query(self) -> None:
        client = create_cloud_client(provider="local")
        client.nosql.put_item(
            table="users", item={"id": "u1", "name": "Alice", "age": 30, "tags": ["admin", "dev"]}
        )
        client.nosql.put_item(
            table="users", item={"id": "u2", "name": "Bob", "age": 22, "tags": ["viewer"]}
        )
        client.nosql.put_item(
            table="users", item={"id": "u3", "name": "Alicia", "age": 35, "tags": ["dev"]}
        )

        self.assertEqual(client.nosql.get_item(table="users", key="u1")["name"], "Alice")
        self.assertIsNone(client.nosql.get_item(table="users", key="missing"))

        res = client.nosql.query(
            table="users",
            where=[
                QueryCondition(field="age", op="gte", value=30),
                QueryCondition(field="tags", op="contains", value="dev"),
            ],
        )
        self.assertEqual(sorted(i["id"] for i in res.items), ["u1", "u3"])

        client.nosql.delete_item(table="users", key={"id": "u2"})
        self.assertIsNone(client.nosql.get_item(table="users", key="u2"))

    def test_queue_and_compute_and_namespace(self) -> None:
        clear_local_namespace("shared-py")
        c1 = create_cloud_client(
            provider="local",
            local=LocalConfig(
                namespace="shared-py",
                handlers={"double": lambda payload, ctx: {"doubled": payload["n"] * 2}},
            ),
        )
        with create_cloud_client(
            provider="local", local=LocalConfig(namespace="shared-py")
        ) as c2:
            sent = c1.queue.send_message(
                queue="jobs", body={"job": 99}, attributes={"priority": "high"}
            )
            self.assertTrue(sent.message_id)

            msgs = c2.queue.receive_messages(queue="jobs", max_messages=5)
            self.assertEqual(len(msgs.messages), 1)
            self.assertEqual(msgs.messages[0].json(), {"job": 99})
            self.assertEqual(msgs.messages[0].attributes, {"priority": "high"})

            # In-flight invisible
            self.assertEqual(len(c2.queue.receive_messages(queue="jobs").messages), 0)
            c2.queue.acknowledge_message(
                queue="jobs", receipt_handle=msgs.messages[0].receipt_handle
            )

            res = c2.compute.invoke(function_name="double", payload={"n": 21})
            self.assertEqual(res.status_code, 200)
            self.assertEqual(res.payload, {"doubled": 42})

            with self.assertRaises(NotFoundError):
                c2.compute.invoke(function_name="missing")
        clear_local_namespace("shared-py")


if __name__ == "__main__":
    unittest.main()
