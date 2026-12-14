"""
Read-only Prometheus HTTP API client for broker load metrics.

The brokers export JMX through the Prometheus JMX exporter (javaagent on :7071) with
the cp-ansible rules in ``reference/kafka.yml.j2``:
``lowercaseOutputName``/``lowercaseOutputLabelNames``, MBean ``type`` and ``name``
joined into the metric name, and only ``Count``/``Value`` attributes exported. So a
Yammer meter such as ``BytesInPerSec`` becomes a cumulative counter
``kafka_server_brokertopicmetrics_bytesinpersec`` (use ``rate()``), with a ``topic``
label for the per-topic beans and none for the broker total.

Only instant queries (``/api/v1/query``) are used; no auth (``prometheus_url`` may
carry basic-auth credentials in the URL if that is ever needed).
"""

from __future__ import annotations

import json
import logging
import math
import urllib.error
import urllib.parse
import urllib.request
from typing import Any

from .settings import KafkaMCPSettings

log = logging.getLogger(__name__)


class PrometheusError(RuntimeError):
    """Prometheus is not configured, unreachable, or rejected a query."""


def instance_host(instance: str) -> str:
    """``"aki01.stnl.com:7071"`` → ``"aki01.stnl.com"`` (also ``[::1]:7071`` → ``::1``)."""
    if instance.startswith("["):
        return instance[1:].split("]", 1)[0]
    return instance.rsplit(":", 1)[0] if instance.count(":") == 1 else instance


class Prometheus:
    def __init__(self, settings: KafkaMCPSettings) -> None:
        self._s = settings

    @property
    def url(self) -> str:
        if not self._s.prometheus_url:
            raise PrometheusError("Prometheus is not configured (set KAFKA_MCP_PROMETHEUS_URL).")
        return self._s.prometheus_url.rstrip("/")

    def query(self, promql: str) -> list[dict[str, Any]]:
        """Instant query → ``[{"labels": {...}, "value": float}]`` (NaN/Inf samples dropped)."""
        url = f"{self.url}/api/v1/query?{urllib.parse.urlencode({'query': promql})}"
        log.debug("PromQL: %s", promql)
        try:
            with urllib.request.urlopen(url, timeout=self._s.prometheus_timeout_s) as resp:
                body = json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as exc:
            detail = exc.read().decode("utf-8", "replace")[:300]
            raise PrometheusError(f"Prometheus rejected query {promql!r}: HTTP {exc.code} {detail}") from exc
        except (urllib.error.URLError, TimeoutError, OSError) as exc:
            raise PrometheusError(f"Prometheus at {self.url} is unreachable: {exc}") from exc
        if body.get("status") != "success":
            raise PrometheusError(f"Prometheus query failed: {body.get('error', body)}")
        samples = []
        for row in body["data"]["result"]:
            value = float(row["value"][1])
            if math.isfinite(value):
                samples.append({"labels": row["metric"], "value": value})
        return samples

    def query_first(self, queries: list[str]) -> tuple[str | None, list[dict[str, Any]]]:
        """Run ``queries`` in order and return the first one that has data (exporter variants)."""
        for q in queries:
            samples = self.query(q)
            if samples:
                return q, samples
        return None, []
