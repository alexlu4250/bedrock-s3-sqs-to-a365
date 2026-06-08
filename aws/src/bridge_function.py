"""SQS → Azure Storage Queue bridge.

Triggered by SQS in batches. Each SQS record body is an S3 event
notification envelope. We unwrap each S3 record and forward a small
JSON payload to Azure Queue Storage. The Azure-side function then
fetches the actual object from S3.

Partial-batch failures are reported back via
``batchItemFailures`` so SQS only redelivers the messages that failed.
"""

from __future__ import annotations

import base64
import json
import logging
import os
import urllib.parse
from typing import Any

from azure.storage.queue import QueueClient

log = logging.getLogger()
log.setLevel(os.environ.get("LOG_LEVEL", "INFO"))

_queue_client: QueueClient | None = None


def _get_queue_client() -> QueueClient:
    global _queue_client
    if _queue_client is None:
        queue_url = os.environ["AZURE_QUEUE_URL"].rstrip("/")
        sas = os.environ["AZURE_QUEUE_SAS"]
        # SAS may come with or without a leading '?'
        if not sas.startswith("?"):
            sas = "?" + sas
        _queue_client = QueueClient.from_queue_url(queue_url + sas)
    return _queue_client


def _unwrap_s3_records(sqs_body: str) -> list[dict[str, Any]]:
    """Pull S3 records out of an SQS message body.

    Handles both formats:
      * Raw S3 event notification: {"Records": [{ s3: {...}, ... }]}
      * SNS-wrapped: {"Type":"Notification", "Message":"<json with Records>"}
    """
    try:
        obj = json.loads(sqs_body)
    except json.JSONDecodeError:
        return []

    if obj.get("Type") == "Notification" and "Message" in obj:
        try:
            obj = json.loads(obj["Message"])
        except json.JSONDecodeError:
            return []

    return obj.get("Records") or []


def _build_payload(record: dict[str, Any]) -> dict[str, Any] | None:
    s3 = record.get("s3") or {}
    bucket = (s3.get("bucket") or {}).get("name")
    key_raw = (s3.get("object") or {}).get("key", "")
    if not bucket or not key_raw:
        return None
    return {
        "bucket": bucket,
        "key": urllib.parse.unquote_plus(key_raw),
        "etag": (s3.get("object") or {}).get("eTag", "").strip('"'),
        "size": (s3.get("object") or {}).get("size"),
        "event_time": record.get("eventTime"),
        "aws_region": record.get("awsRegion"),
    }


def _send_to_azure_queue(payload: dict[str, Any]) -> None:
    body = json.dumps(payload, ensure_ascii=False)
    # Azure Functions queue trigger expects base64-encoded text by default.
    encoded = base64.b64encode(body.encode("utf-8")).decode("ascii")
    _get_queue_client().send_message(encoded)


def lambda_handler(event: dict, _context: object | None = None) -> dict:
    item_failures: list[dict[str, str]] = []
    forwarded = 0

    for sqs_record in event.get("Records", []):
        message_id = sqs_record.get("messageId", "")
        body = sqs_record.get("body", "")
        try:
            s3_records = _unwrap_s3_records(body)
            for r in s3_records:
                payload = _build_payload(r)
                if not payload:
                    log.warning("skip record without bucket/key: %s", r)
                    continue
                _send_to_azure_queue(payload)
                forwarded += 1
        except Exception as ex:  # noqa: BLE001
            log.exception("bridge failed for messageId=%s: %s", message_id, ex)
            item_failures.append({"itemIdentifier": message_id})

    log.info("bridge done forwarded=%d failed=%d", forwarded, len(item_failures))
    # Lambda SQS event-source: anything in batchItemFailures is redelivered;
    # everything else is implicitly acked and removed from the queue.
    return {"batchItemFailures": item_failures}
