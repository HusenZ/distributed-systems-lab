"""Human-readable rendering of trace records (for the CLI and debugging)."""

from __future__ import annotations

from dslab.core.trace import RecordKind, TraceRecord
from dslab.core.vtime import format_vtime

_HIDDEN_FIELDS = {"msg"}


def _fmt_value(v: object) -> str:
    if isinstance(v, tuple) and len(v) > 6:
        return f"({len(v)} items)"
    return str(v)


def format_record(r: TraceRecord) -> str:
    node = r.node or "-"
    fields = r.as_dict()
    if r.kind is RecordKind.SEND:
        msg = fields.get("msg")
        body = f"#{fields['msg_id']} {fields['src']} → {fields['dst']} {msg}"
    elif r.kind is RecordKind.DELIVER:
        body = f"#{fields['msg_id']} {fields['src']} → {fields['dst']} {fields['msg_type']}"
    elif r.kind is RecordKind.DROP:
        body = (f"#{fields['msg_id']} {fields['src']} → {fields['dst']} {fields['msg_type']}"
                f"  ({fields['reason']})")
    elif r.kind is RecordKind.ANNOTATE:
        event = fields.pop("event")
        rest = " ".join(f"{k}={_fmt_value(v)}" for k, v in fields.items())
        body = f"{event} {rest}".rstrip()
    else:
        body = " ".join(
            f"{k}={_fmt_value(v)}" for k, v in fields.items() if k not in _HIDDEN_FIELDS
        )
    return f"{format_vtime(r.time):>12}  #{r.step:<7} {node:<4} {r.kind.value:<17} {body}"
