# -*- coding: utf-8 -*-
"""Minimal Prometheus text exposition (no client library): process counters + gauges read from the DB at scrape."""
import threading

HELP = {
    "mem_gw_requests_total": ("counter", "HTTP requests by route and status code"),
    "mem_gw_deliveries_total": ("counter", "outbox delivery attempts by kind and result"),
    "mem_gw_mem0_errors_total": ("counter", "retryable Mem0 failures by kind"),
    "mem_gw_tool_calls_total": ("counter", "tool calls by tool and transport"),
    "mem_gw_mcp_unbound_total": ("counter", "MCP requests from verified but unbound callers by method (tools/call refused)"),
    "mem_gw_search_seconds_sum": ("counter", "total memory_search latency"),
    "mem_gw_search_seconds_count": ("counter", "memory_search calls"),
    "mem_gw_redrives_total": ("counter", "dead letters put back into the queue"),
    "mem_gw_outbox": ("gauge", "outbox rows by kind and status"),
    "mem_gw_outbox_oldest_pending_seconds": ("gauge", "age of the oldest pending outbox row"),
    "mem_gw_dead_unrecoverable": ("gauge", "dead rows that will not be re-driven any more (needs a human)"),
    "mem_gw_conflicts": ("gauge", "outbox rows stopped because the target memory changed meanwhile"),
    "mem_gw_instance_up": ("gauge", "1 when the instance's mem-gw database answered this scrape (label mem_instance)"),
    "mem_gw_up": ("gauge", "1 when every instance's mem-gw database answered this scrape"),
}


class Registry:
    def __init__(self):
        self._lock = threading.Lock()
        self._v = {}

    def inc(self, name, value=1, **labels):
        key = (name, tuple(sorted(labels.items())))
        with self._lock:
            self._v[key] = self._v.get(key, 0) + value

    def snapshot(self):
        with self._lock:
            return dict(self._v)


METRICS = Registry()


def _fmt(name, labels, value):
    if labels:
        lab = ",".join('%s="%s"' % (k, str(v).replace("\\", "\\\\").replace('"', '\\"')) for k, v in labels)
        return "%s{%s} %s" % (name, lab, value)
    return "%s %s" % (name, value)


def render(gauges):
    """gauges: list of (name, labels_tuple, value)."""
    rows = [(k[0], k[1], v) for k, v in METRICS.snapshot().items()] + list(gauges)
    out, seen = [], set()
    for name, labels, value in sorted(rows, key=lambda r: (r[0], r[1])):
        if name not in seen:
            seen.add(name)
            kind, help_ = HELP.get(name, ("untyped", name))
            out.append("# HELP %s %s" % (name, help_))
            out.append("# TYPE %s %s" % (name, kind))
        out.append(_fmt(name, labels, value))
    return "\n".join(out) + "\n"
