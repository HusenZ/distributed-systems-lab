"""Canonical, deterministic byte encoding for trace and state hashing.

Properties:
* Same value -> same bytes, in every process (dicts and sets are sorted by encoded key,
  never by hash order).
* Type-tagged and length-prefixed, so distinct values never collide by concatenation.
* Floats are encoded exactly via ``float.hex()``. Floats may appear in configuration
  (probabilities); they must never be used for time.
* Objects can opt in with a ``__canonical__()`` method returning an encodable value.
"""

from __future__ import annotations

import dataclasses
import hashlib
from enum import Enum
from typing import Any


def canonical(obj: object) -> bytes:
    out: list[bytes] = []
    _encode(obj, out)
    return b"".join(out)


def digest(obj: object) -> str:
    return hashlib.blake2b(canonical(obj), digest_size=16).hexdigest()


def _encode(obj: object, out: list[bytes]) -> None:
    if obj is None:
        out.append(b"N")
    elif obj is True:
        out.append(b"T")
    elif obj is False:
        out.append(b"F")
    elif isinstance(obj, Enum):
        out.append(b"e")
        _encode(type(obj).__qualname__, out)
        _encode(obj.value, out)
    elif isinstance(obj, int):
        out.append(b"i%d;" % obj)
    elif isinstance(obj, str):
        raw = obj.encode("utf-8")
        out.append(b"s%d:" % len(raw))
        out.append(raw)
    elif isinstance(obj, bytes):
        out.append(b"b%d:" % len(obj))
        out.append(obj)
    elif isinstance(obj, float):
        out.append(b"f" + obj.hex().encode() + b";")
    elif isinstance(obj, tuple):
        _encode_seq(b"(", obj, out)
    elif isinstance(obj, list):
        _encode_seq(b"[", obj, out)
    elif isinstance(obj, dict):
        items = sorted((canonical(k), canonical(v)) for k, v in obj.items())
        out.append(b"{%d:" % len(items))
        for k, v in items:
            out.append(k)
            out.append(v)
    elif isinstance(obj, (set, frozenset)):
        members = sorted(canonical(m) for m in obj)
        out.append(b"<%d:" % len(members))
        out.extend(members)
    elif hasattr(obj, "__canonical__"):
        out.append(b"C")
        _encode(type(obj).__qualname__, out)
        _encode(obj.__canonical__(), out)
    elif dataclasses.is_dataclass(obj) and not isinstance(obj, type):
        fields = dataclasses.fields(obj)
        out.append(b"D")
        _encode(type(obj).__qualname__, out)
        out.append(b"%d:" % len(fields))
        for f in fields:
            _encode(f.name, out)
            _encode(getattr(obj, f.name), out)
    else:
        raise TypeError(f"cannot canonically encode {type(obj).__qualname__}")


def _encode_seq(tag: bytes, items: tuple[Any, ...] | list[Any], out: list[bytes]) -> None:
    out.append(tag + b"%d:" % len(items))
    for item in items:
        _encode(item, out)
