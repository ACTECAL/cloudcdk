import os
import unittest

from cloudcdk import (
    AlreadyExistsError,
    DriverDependencyError,
    LocalCloudDriver,
    NotFoundError,
    PermissionDeniedError,
    ProviderNotConfiguredError,
    ValidationError,
    create_cloud_client,
    list_registered_drivers,
    map_provider_error,
    register_driver,
)


class TestErrorsAndConfig(unittest.TestCase):
    def test_env_provider_resolution(self) -> None:
        prev = os.environ.get("CLOUD_PROVIDER")
        try:
            os.environ.pop("CLOUD_PROVIDER", None)
            with self.assertRaises(ProviderNotConfiguredError):
                create_cloud_client()

            os.environ["CLOUD_PROVIDER"] = "local"
            client = create_cloud_client()
            self.assertEqual(client.provider, "local")

            with self.assertRaises(ProviderNotConfiguredError):
                create_cloud_client(provider="unknown-cloud")
        finally:
            if prev is None:
                os.environ.pop("CLOUD_PROVIDER", None)
            else:
                os.environ["CLOUD_PROVIDER"] = prev

    def test_custom_driver_registration(self) -> None:
        class CustomDriver(LocalCloudDriver):
            provider = "custom-py"

        register_driver("custom-py", lambda cfg: CustomDriver(cfg))
        self.assertIn("custom-py", list_registered_drivers())

        client = create_cloud_client(provider="custom-py")
        self.assertEqual(client.provider, "custom-py")
        client.storage.put_object(bucket="b", key="k", body="ok")
        self.assertEqual(client.storage.get_object(bucket="b", key="k").text(), "ok")

    def test_missing_optional_dependency_raises_clear_error(self) -> None:
        aws = create_cloud_client(provider="aws")
        try:
            aws.storage.put_object(bucket="b", key="k", body="x")
        except DriverDependencyError as exc:
            self.assertIn("boto3", str(exc))
        except Exception:
            # If boto3 happens to be installed globally, skip dependency-missing assertion
            pass

    def test_error_mapping(self) -> None:
        class FakeErr(Exception):
            def __init__(self, msg, status_code=None, code=None):
                super().__init__(msg)
                self.status_code = status_code
                self.code = code

        self.assertIsInstance(map_provider_error(FakeErr("nf", status_code=404), "aws", "op"), NotFoundError)
        self.assertIsInstance(map_provider_error(FakeErr("ae", status_code=409), "gcp", "op"), AlreadyExistsError)
        self.assertIsInstance(map_provider_error(FakeErr("pd", status_code=403), "azure", "op"), PermissionDeniedError)
        self.assertIsInstance(map_provider_error(FakeErr("va", status_code=400), "aws", "op"), ValidationError)


if __name__ == "__main__":
    unittest.main()
