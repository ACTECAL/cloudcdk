import json
import os

from cloudcdk import AwsConfig, AzureConfig, GcpConfig, LocalConfig, create_cloud_client


def main() -> None:
    provider = os.environ.get("CLOUD_PROVIDER", "local")

    with create_cloud_client(
        provider=provider,
        aws=AwsConfig(region=os.environ.get("AWS_REGION", "us-east-1")),
        gcp=GcpConfig(project_id=os.environ.get("GCP_PROJECT_ID", "demo-project")),
        azure=AzureConfig(
            storage_account_url=os.environ.get("AZURE_STORAGE_ACCOUNT_URL"),
            key_vault_url=os.environ.get("AZURE_KEY_VAULT_URL"),
            cosmos_endpoint=os.environ.get("AZURE_COSMOS_ENDPOINT"),
            cosmos_database=os.environ.get("AZURE_COSMOS_DATABASE", "appdb"),
        ),
        local=LocalConfig(
            handlers={
                "resize-image": lambda payload, ctx: {"resized": True, "input": payload}
            }
        ),
    ) as cloud:
        # 1. Secrets Manager
        cloud.secrets.set_secret(
            name="app/stripe-config",
            value=json.dumps({"apiKey": "sk_test_123", "webhookSecret": "whsec_456"}),
        )
        stripe_cfg = cloud.secrets.get_secret_json(name="app/stripe-config")

        # 2. Object Storage
        cloud.storage.put_object(
            bucket="uploads",
            key="invoices/inv-001.json",
            body=json.dumps(
                {"invoiceId": "inv-001", "stripeKeyPrefix": stripe_cfg["apiKey"][:7]}
            ),
            content_type="application/json",
        )
        invoice = cloud.storage.get_object(bucket="uploads", key="invoices/inv-001.json")

        # 3. NoSQL Table
        cloud.nosql.put_item(
            table="orders",
            item={"id": "ord-100", "status": "pending", "total": 49.99},
        )

        # 4. Message Queue
        cloud.queue.send_message(
            queue="order-events",
            body={"event": "order.created", "orderId": "ord-100"},
        )
        received = cloud.queue.receive_messages(queue="order-events", max_messages=1)
        for msg in received.messages:
            print("Dequeued event:", msg.json())
            cloud.queue.acknowledge_message(
                queue="order-events", receipt_handle=msg.receipt_handle
            )

        # 5. Serverless Compute
        fn_res = cloud.compute.invoke(
            function_name="resize-image",
            payload={"key": "invoices/inv-001.json"},
        )

        print(
            {
                "provider": cloud.provider,
                "invoice": invoice.json(),
                "compute_result": fn_res.payload,
            }
        )


if __name__ == "__main__":
    main()
