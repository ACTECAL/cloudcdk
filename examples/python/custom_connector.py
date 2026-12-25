import json
import os
from datetime import datetime, timezone
from typing import Any, Dict, Literal, Optional

from cloudcdk import (
    CloudConfig,
    InvokeFunctionResult,
    LocalCloudDriver,
    create_cloud_client,
    register_driver,
)


class CustomEnterpriseDriver(LocalCloudDriver):
    """
    Example custom driver for Oracle Cloud (OCI) or an enterprise/banking
    connector (e.g., an SBI partner API / internal HSM / SFTP gateway).

    Business code calls the exact same `cloud.storage`, `cloud.secrets`,
    `cloud.nosql`, `cloud.queue`, and `cloud.compute` interfaces.
    """

    def __init__(self, config: Optional[CloudConfig] = None) -> None:
        super().__init__(config)
        cfg = config or CloudConfig()
        self.provider = cfg.provider or "custom-enterprise"
        self.gateway_url = str(
            cfg.options.get("gateway_url", "https://gateway.internal")
        )
        self.compute = _EnterpriseCompute(self.gateway_url)


class _EnterpriseCompute:
    def __init__(self, gateway_url: str) -> None:
        self._gateway_url = gateway_url

    def invoke(
        self,
        *,
        function_name: str,
        payload: Any = None,
        invocation_type: Literal["sync", "async"] = "sync",
        headers: Optional[Dict[str, str]] = None,
    ) -> InvokeFunctionResult:
        return InvokeFunctionResult(
            status_code=200,
            payload={
                "routed_via": self._gateway_url,
                "operation": function_name,
                "echo": payload,
            },
            executed_at=datetime.now(timezone.utc),
        )


def main() -> None:
    # 1. Register custom providers once at startup (e.g., OCI, SBI gateway, MinIO)
    register_driver("oci", lambda cfg: CustomEnterpriseDriver(cfg))
    register_driver("enterprise-sbi", lambda cfg: CustomEnterpriseDriver(cfg))

    # 2. Select provider via config or CLOUD_PROVIDER env var
    with create_cloud_client(
        provider=os.environ.get("CLOUD_PROVIDER", "enterprise-sbi"),
        options={"gateway_url": "https://api-gateway.example-bank.internal"},
    ) as cloud:
        cloud.secrets.set_secret(
            name="partner/client-cert",
            value=json.dumps({"clientId": "sbi-partner-01", "rotatedAt": "2026-12-25"}),
        )
        creds = cloud.secrets.get_secret_json(name="partner/client-cert")

        cloud.storage.put_object(
            bucket="settlement-reports",
            key="2026/12/25/batch-01.json",
            body=json.dumps({"clientId": creds["clientId"], "totalRecords": 120}),
        )

        res = cloud.compute.invoke(
            function_name="submit-settlement-batch",
            payload={"batchKey": "2026/12/25/batch-01.json"},
        )

        print(
            {
                "provider": cloud.provider,
                "creds": creds,
                "compute_response": res.payload,
            }
        )


if __name__ == "__main__":
    main()
