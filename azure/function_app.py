"""Azure Functions queue trigger: pulls {bucket,key} messages from the
Azure Storage Queue populated by the AWS-side bridge, then ships each
S3 object to the existing /api/transform endpoint.

Bindings:
  * QueueTrigger  — main worker, one message at a time, automatic retries.
  * HTTP /health  — sanity probe.
"""

from __future__ import annotations

import json
import logging
import os

import azure.functions as func

from queue_shipper import Config, ship_message

app = func.FunctionApp(http_auth_level=func.AuthLevel.FUNCTION)

_QUEUE_NAME = os.environ.get("QUEUE_NAME", "bedrock-trace-keys")


@app.function_name(name="TraceShipper")
@app.queue_trigger(
    arg_name="msg",
    queue_name=_QUEUE_NAME,
    connection="AzureWebJobsStorage",
)
def trace_shipper(msg: func.QueueMessage) -> None:
    try:
        payload = msg.get_json()
    except Exception:  # noqa: BLE001 — malformed payload is permanent
        logging.exception("queue message is not valid JSON (id=%s); poisoning", msg.id)
        raise

    cfg = Config.from_env()
    summary = ship_message(payload, cfg)
    logging.info("shipper ok: %s", json.dumps({
        "key": summary["key"], "status": summary["status_code"], "bytes": summary["bytes"],
    }))


@app.function_name(name="Health")
@app.route(route="health", methods=["GET"], auth_level=func.AuthLevel.ANONYMOUS)
def health(req: func.HttpRequest) -> func.HttpResponse:  # noqa: ARG001
    return func.HttpResponse(
        body=json.dumps({"status": "ok", "queue": _QUEUE_NAME}),
        mimetype="application/json",
        status_code=200,
    )
