# bedrock-s3-sqs-to-a365

Production-grade S3 → SQS → Azure Storage Queue → Azure Function bridge
for Bedrock Agent trace files. Adds a durable buffer on the AWS side so
Azure-side outages don't lose traces.

```
S3 PutObject
   │
   ▼ S3 Event Notification (s3:ObjectCreated:*)
   │
   ▼
[ AWS SQS:  bedrock-trace-events  ]  (durable buffer; DLQ after N receives)
   │
   ▼ Lambda  bridge_function  (this project, aws/)
   │     - reads SQS in batches
   │     - copies each {bucket,key} to Azure Storage Queue
   │     - deletes from SQS only after Azure ack
   │
   ▼
[ Azure Storage Queue:  bedrock-trace-keys  ]
   │
   ▼ Azure Function  TraceShipper  (this project, azure/)
   │     - per-message queue trigger
   │     - GetObject from S3 (boto3)
   │     - POST bytes to existing /api/transform endpoint
   │     - on failure: re-throw -> queue redelivers
   │
   ▼
Existing transform Function App  /api/transform   →   Agent 365 /traces
```

Two reasons to pick this over `bedrock-s3-push-to-a365`:

1. **AWS outage is bounded** by SQS retention (default 14 days); your
   pipeline catches up automatically.
2. **Azure outage is bounded** by Azure Queue TTL (7 days default);
   visibility timeout + redelivery handles transient failures with no
   custom retry code.

If the customer is happy with Lambda's built-in 2-retry + DLQ, use the
simpler `bedrock-s3-push-to-a365` instead.

## Expected S3 key layout

```
s3://<bucket>/agent_id=<id>/version=<ver>/year=YYYY/month=MM/day=DD/<file>.json[l]
```

## Project layout

```
bedrock-s3-sqs-to-a365/
├── README.md            (this file)
├── aws/
│   ├── template.yaml    SAM: bucket + SQS + DLQ + bridge Lambda
│   ├── src/bridge_function.py
│   └── requirements.txt
└── azure/
    ├── function_app.py  Queue-trigger Azure Function
    ├── queue_shipper.py shared shipping logic
    ├── host.json
    ├── local.settings.json.example
    └── requirements.txt
```

## Deploy — AWS side

Prereqs: an Azure Storage account already exists for the queue (you can
reuse the one backing the existing transform function app).

```powershell
$AZ_RG = "rg-a365-bedrock"
$AZ_STORAGE = "stbedrocka36515031"
$AZ_QUEUE = "bedrock-trace-keys"

# Create the Azure queue
az storage queue create --name $AZ_QUEUE --account-name $AZ_STORAGE -o none

# Get a SAS for the queue (least privilege: add+process for 1 year)
$expiry = (Get-Date).ToUniversalTime().AddYears(1).ToString("yyyy-MM-ddTHH:mm:ssZ")
$key = (az storage account keys list -g $AZ_RG -n $AZ_STORAGE --query "[0].value" -o tsv)
$sas = az storage queue generate-sas `
  --name $AZ_QUEUE --account-name $AZ_STORAGE --account-key $key `
  --permissions ap --expiry $expiry -o tsv

$queueUrl = "https://$AZ_STORAGE.queue.core.windows.net/$AZ_QUEUE"

cd C:\src\Bedrock\bedrock-s3-sqs-to-a365\aws
sam build
sam deploy --guided `
  --parameter-overrides `
    BucketName=your-bedrock-agent-traces-bucket `
    AzureQueueUrl=$queueUrl `
    AzureQueueSas=$sas
```

The SAM template creates the bucket, the main SQS queue, an SQS DLQ
(`maxReceiveCount=5`), the bridge Lambda, and the S3 notification.

## Deploy — Azure side

```powershell
cd C:\src\Bedrock\bedrock-s3-sqs-to-a365\azure
copy local.settings.json.example local.settings.json
# edit local.settings.json

$AZ_APP = "func-bedrock-sqs-bridge-001"
$AZ_RG = "rg-a365-bedrock"
$AZ_LOC = "westus3"

az functionapp create -g $AZ_RG -n $AZ_APP `
  --storage-account stbedrocka36515031 `
  --consumption-plan-location $AZ_LOC `
  --runtime python --runtime-version 3.11 --functions-version 4 --os-type Linux `
  --assign-identity '[system]' -o none

az functionapp config appsettings set -g $AZ_RG -n $AZ_APP --settings `
  AzureWebJobsFeatureFlags=EnableWorkerIndexing `
  AZ_FUNCTION_BASE_URL="https://func-bedrock-a365-15031.azurewebsites.net/api" `
  AZ_FUNCTION_KEY="<host-key>" `
  A365_TENANT_ID="badf1f56-284d-4dc5-ac59-0dd53900e743" `
  AGENT_ID_MAP_JSON='{"support-bot":"a2ea8f0d-588d-41f1-889e-3c0042f73ddb"}' `
  AWS_ACCESS_KEY_ID="<aws-key>" `
  AWS_SECRET_ACCESS_KEY="<aws-secret>" `
  AWS_REGION="us-east-1" `
  QUEUE_NAME="bedrock-trace-keys" `
  -o none

func azure functionapp publish $AZ_APP
```

The same storage account that backs the queue (and is referenced via
`AzureWebJobsStorage`) is what the queue trigger reads from. Anything
the bridge posts to that queue is picked up automatically.

## Message contract

The bridge writes one base64-encoded JSON message per S3 record:

```jsonc
{
  "bucket": "your-bedrock-agent-traces-bucket",
  "key": "agent_id=support-bot/version=v2_retail/year=2026/month=06/day=07/trace_session_abc.jsonl",
  "etag": "9f3c…",
  "size": 4321,
  "event_time": "2026-06-08T11:00:00Z"
}
```

This format is forward-compatible: extra fields (e.g. `aws_region`) can
be added without breaking the Azure consumer.

## Failure handling

| Stage | Mechanism |
|---|---|
| S3 → SQS | AWS-managed, retried internally. |
| SQS → Bridge Lambda | Default 2 receives + visibility timeout; configurable in template. Messages move to DLQ after `maxReceiveCount=5`. |
| Bridge → Azure Queue | Azure Queue REST `send_message` is retried by the bridge; failure throws and SQS redelivers. |
| Azure Queue → Function | Functions runtime retries 5 times then routes to `<queue>-poison`. |
| Function → /api/transform | Function re-raises on non-2xx → queue redelivers. |
| /api/transform → A365 | Existing function's own retry / error response. |

The whole chain is **idempotent**: A365 dedupes on deterministic
`(trace_id, span_id)` so re-delivery produces the same OTLP payload.

## Auth notes

* AWS Lambda → Azure Queue: SAS token (add+process). For prod, rotate
  via the AWS Secrets Manager / Azure Key Vault → AWS sync pattern.
* Azure Function → S3: access key in app settings for PoC; swap to AWS
  OIDC federation as in the sibling poll project.
* Azure Function → /api/transform: existing function key.
