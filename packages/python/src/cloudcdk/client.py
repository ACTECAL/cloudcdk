from __future__ import annotations

import json
from typing import Any, Dict, Optional

from .drivers.base import (
    CloudDriver,
    ComputeDriver,
    NoSqlDriver,
    QueueDriver,
    SecretDriver,
    StorageDriver,
)
from .errors import ValidationError
from .registry import create_driver
from .types import (
    AwsConfig,
    AzureConfig,
    CloudConfig,
    GcpConfig,
    GetSecretResult,
    ListSecretsResult,
    LocalConfig,
    SetSecretResult,
)


class SecretClient:
    """Secrets Manager facade adding get_secret_json convenience over SecretDriver."""

    def __init__(self, driver: SecretDriver, provider: str) -> None:
        self._driver = driver
        self._provider = provider

    def get_secret(self, *, name: str, version: Optional[str] = None) -> GetSecretResult:
        return self._driver.get_secret(name=name, version=version)

    def get_secret_json(self, *, name: str, version: Optional[str] = None) -> Any:
        res = self._driver.get_secret(name=name, version=version)
        try:
            return json.loads(res.value)
        except Exception as exc:
            raise ValidationError(
                f'Secret "{name}" value is not valid JSON',
                provider=self._provider,
                operation="secrets.get_secret_json",
                cause=exc,
            ) from exc

    def set_secret(
        self,
        *,
        name: str,
        value: str,
        description: Optional[str] = None,
        tags: Optional[Dict[str, str]] = None,
    ) -> SetSecretResult:
        return self._driver.set_secret(
            name=name, value=value, description=description, tags=tags
        )

    def delete_secret(self, *, name: str, force: bool = False) -> None:
        self._driver.delete_secret(name=name, force=force)

    def list_secrets(
        self, *, prefix: Optional[str] = None, max_results: Optional[int] = None
    ) -> ListSecretsResult:
        return self._driver.list_secrets(prefix=prefix, max_results=max_results)


class CloudClient:
    """Cloud-agnostic runtime client exposing unified storage, secrets, nosql, queue, and compute APIs."""

    def __init__(self, driver: CloudDriver) -> None:
        self.driver = driver
        self.provider: str = driver.provider
        self.storage: StorageDriver = driver.storage
        self.secrets: SecretClient = SecretClient(driver.secrets, driver.provider)
        self.nosql: NoSqlDriver = driver.nosql
        self.queue: QueueDriver = driver.queue
        self.compute: ComputeDriver = driver.compute

    def close(self) -> None:
        if hasattr(self.driver, "close") and callable(self.driver.close):
            self.driver.close()

    def __enter__(self) -> "CloudClient":
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()


def create_cloud_client(
    config: Optional[CloudConfig] = None,
    *,
    provider: Optional[str] = None,
    aws: Optional[AwsConfig] = None,
    gcp: Optional[GcpConfig] = None,
    azure: Optional[AzureConfig] = None,
    local: Optional[LocalConfig] = None,
    options: Optional[Dict[str, Any]] = None,
) -> CloudClient:
    cfg = config or CloudConfig(
        provider=provider,
        aws=aws or AwsConfig(),
        gcp=gcp or GcpConfig(),
        azure=azure or AzureConfig(),
        local=local or LocalConfig(),
        options=options or {},
    )
    return CloudClient(create_driver(cfg))
