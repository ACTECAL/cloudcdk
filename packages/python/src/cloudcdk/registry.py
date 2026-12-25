from __future__ import annotations

import os
from typing import Callable, Dict, List, Optional

from .drivers.aws import AwsCloudDriver
from .drivers.azure import AzureCloudDriver
from .drivers.base import CloudDriver
from .drivers.gcp import GcpCloudDriver
from .drivers.local import LocalCloudDriver
from .errors import ProviderNotConfiguredError
from .types import CloudConfig

DriverFactory = Callable[[CloudConfig], CloudDriver]

_DRIVER_REGISTRY: Dict[str, DriverFactory] = {}


def register_builtin_drivers() -> None:
    _DRIVER_REGISTRY.setdefault("local", lambda cfg: LocalCloudDriver(cfg))
    _DRIVER_REGISTRY.setdefault("aws", lambda cfg: AwsCloudDriver(cfg))
    _DRIVER_REGISTRY.setdefault("gcp", lambda cfg: GcpCloudDriver(cfg))
    _DRIVER_REGISTRY.setdefault("azure", lambda cfg: AzureCloudDriver(cfg))


register_builtin_drivers()


def register_driver(provider: str, factory: DriverFactory) -> None:
    """Registers a custom cloud driver factory under the given provider name."""
    if not provider or not provider.strip():
        raise ProviderNotConfiguredError("Provider name must be non-empty")
    _DRIVER_REGISTRY[provider.strip().lower()] = factory


def list_registered_drivers() -> List[str]:
    return sorted(_DRIVER_REGISTRY.keys())


def resolve_provider_name(config: Optional[CloudConfig] = None) -> str:
    raw = (config.provider if config else None) or os.environ.get("CLOUD_PROVIDER")
    if not raw or not raw.strip():
        raise ProviderNotConfiguredError(
            'No cloud provider configured. Pass provider="aws"|"gcp"|"azure"|"local" or set CLOUD_PROVIDER.'
        )
    return raw.strip().lower()


def create_driver(config: Optional[CloudConfig] = None) -> CloudDriver:
    cfg = config or CloudConfig()
    provider = resolve_provider_name(cfg)
    factory = _DRIVER_REGISTRY.get(provider)
    if factory is None:
        raise ProviderNotConfiguredError(
            f'Unknown cloud provider "{provider}". Registered providers: {", ".join(list_registered_drivers())}',
            provider=provider,
        )
    return factory(cfg)
