"""Shared S3-fetch + transform-POST logic for the queue-trigger function.

Kept in its own module so unit tests can drive the pipeline without
spinning up the Azure Functions runtime.
"""

from __future__ import annotations

import json
import logging
import os
import urllib.parse
from dataclasses import dataclass

import boto3
import urllib3

log = logging.getLogger("queue_shipper")


@dataclass
class Config:
    az_function_base_url: str
    az_function_key: str
    a365_tenant_id: str
    agent_map: dict[str, str]
    default_a365_agent_id: str
    aws_region: str
    http_timeout: int

    @classmethod
    def from_env(cls) -> "Config":
        required = ("AZ_FUNCTION_BASE_URL", "AZ_FUNCTION_KEY", "A365_TENANT_ID")
        missing = [n for n in required if not os.environ.get(n)]
        if missing:
            raise RuntimeError(f"missing required env vars: {', '.join(missing)}")

        raw_map = os.environ.get("AGENT_ID_MAP_JSON", "{}")
        try:
            agent_map = json.loads(raw_map)
        except json.JSONDecodeError as ex:
            raise RuntimeError(f"AGENT_ID_MAP_JSON is not valid JSON: {ex}") from ex
        if not isinstance(agent_map, dict):
            raise RuntimeError("AGENT_ID_MAP_JSON must be a JSON object")

        return cls(
            az_function_base_url=os.environ["AZ_FUNCTION_BASE_URL"].rstrip("/"),
            az_function_key=os.environ["AZ_FUNCTION_KEY"],
            a365_tenant_id=os.environ["A365_TENANT_ID"],
            agent_map={str(k): str(v) for k, v in agent_map.items()},
            default_a365_agent_id=os.environ.get("DEFAULT_A365_AGENT_ID", ""),
            aws_region=os.environ.get("AWS_REGION", "us-east-1"),
            http_timeout=int(os.environ.get("HTTP_TIMEOUT_SECONDS", "60")),
        )


def parse_key(key: str) -> dict[str, str]:
    parts: dict[str, str] = {}
    for segment in key.split("/"):
        if "=" in segment:
            k, _, v = segment.partition("=")
            if k and v:
                parts[k] = urllib.parse.unquote_plus(v)
    return parts


def _content_type_for(key: str) -> str:
    k = key.lower()
    if k.endswith(".jsonl") or k.endswith(".ndjson"):
        return "application/x-ndjson"
    return "application/json"


_s3 = None
_http = None


def _s3_client(region: str):
    global _s3
    if _s3 is None:
        _s3 = boto3.client("s3", region_name=region)
    return _s3


def _http_pool(timeout: int) -> urllib3.PoolManager:
    global _http
    if _http is None:
        _http = urllib3.PoolManager(timeout=urllib3.Timeout(connect=10, read=timeout))
    return _http


def ship_message(payload: dict, cfg: Config | None = None) -> dict:
    """Process one queue message payload.

    Returns a summary dict on success; raises on any failure so the
    queue trigger redelivers.
    """
    cfg = cfg or Config.from_env()

    bucket = payload.get("bucket")
    key = payload.get("key")
    if not bucket or not key:
        raise ValueError(f"payload missing bucket/key: {payload!r}")

    parts = parse_key(key)
    agent_id = parts.get("agent_id", "")
    a365_agent_id = cfg.agent_map.get(agent_id) or cfg.default_a365_agent_id
    if not a365_agent_id:
        # Permanent error; raising lets the runtime poison-queue it after retries.
        raise ValueError(f"no a365AgentId mapping for agent_id={agent_id!r} (key={key})")

    obj = _s3_client(cfg.aws_region).get_object(Bucket=bucket, Key=key)
    body = obj["Body"].read()

    qs = {
        "code": cfg.az_function_key,
        "tenantId": cfg.a365_tenant_id,
        "a365AgentId": a365_agent_id,
        "agentName": agent_id,
    }
    if parts.get("version"):
        qs["blueprintId"] = parts["version"]

    url = f"{cfg.az_function_base_url}/transform?{urllib.parse.urlencode(qs)}"
    resp = _http_pool(cfg.http_timeout).request(
        "POST",
        url,
        body=body,
        headers={"Content-Type": _content_type_for(key)},
    )
    if resp.status >= 300:
        snippet = (resp.data or b"")[:500].decode("utf-8", errors="replace")
        raise RuntimeError(f"Azure Function {resp.status} for s3://{bucket}/{key}: {snippet}")

    log.info(
        "shipped s3://%s/%s (%d bytes) status=%d agent_id=%s",
        bucket, key, len(body), resp.status, agent_id,
    )
    return {
        "bucket": bucket, "key": key, "status_code": resp.status,
        "bytes": len(body), "agent_id": agent_id, "a365AgentId": a365_agent_id,
    }
