"""Site-side frame progress for a job's viewable outputs.

Each viewable output (``OutputRef`` carrying a ``clio.view-descriptor.v1`` under
``metadata["view"]``) declares how its frames grow via ``follow.signal``:

- ``reader-time-steps``: time steps readable from the output's own index or
  series manifest (ADIOS2 BP5/BP4 ``md.idx``, ParaView ``.pvd``, VTK
  ``.series``, XDMF ``.xdmf``/``.xmf``); exposes ``frame_count`` and ``timesteps``.
- ``file-count``: files matching the declared glob, directory or file path;
  exposes ``frame_count`` and ``file_count``.
- ``mtime``: real rewrites measured by ``mtime_ns`` against the previous
  observation; exposes ``mtime_ns`` (when the path exists) and ``frame_count``.

Never counts byte size, ``observed_at`` or JARVIS ``revision`` ticks as frames.
When a signal cannot be measured (for example an unsupported reader format or
unreadable path), ``frame_count`` is omitted and ``frame_count_reason`` says why.
"""

from __future__ import annotations

import asyncio
import fnmatch
import json
import logging
import posixpath
import struct
import xml.etree.ElementTree as ET
from collections.abc import Mapping, Sequence
from typing import Any, cast

from clio_relay.jobs.handles import VIEW_METADATA, FileAccess, FileEntry, OutputRef
from clio_relay.jobs.records import OperationRecord
from clio_relay.jobs.refusals import Refusal, RefusalReason

logger = logging.getLogger(__name__)

FOLLOW_SIGNAL_KEY = "follow_signal"
FRAME_COUNT_KEY = "frame_count"
FRAME_COUNT_REASON_KEY = "frame_count_reason"
TIMESTEPS_KEY = "timesteps"
FILE_COUNT_KEY = "file_count"
MTIME_NS_KEY = "mtime_ns"

PROGRESS_KEYS = (
    FOLLOW_SIGNAL_KEY,
    FRAME_COUNT_KEY,
    TIMESTEPS_KEY,
    FILE_COUNT_KEY,
    MTIME_NS_KEY,
    FRAME_COUNT_REASON_KEY,
)

_MAX_INDEX_BYTES = 4 * 1024 * 1024
_MAX_MANIFEST_BYTES = 2 * 1024 * 1024
_BP_HEADER_BYTES = 64
_BP_ENDIAN_OFFSET = 36
_BP_VERSION_OFFSET = 37
_BP5_STEP_RECORD = ord("s")
_BP4_RECORD_BYTES = 64
_GLOB_CHARS = frozenset("*?[")
_SIGNALS = frozenset({"reader-time-steps", "file-count", "mtime"})


def _dict(value: object) -> dict[str, Any]:
    return cast(dict[str, Any], value) if isinstance(value, dict) else {}


def _nonneg_int(value: object) -> int | None:
    if isinstance(value, bool) or not isinstance(value, int):
        return None
    return value if value >= 0 else None


def _is_missing(exc: Exception) -> bool:
    return isinstance(exc, Refusal) and exc.reason is RefusalReason.PATH_NOT_FOUND


def _has_glob(path: str) -> bool:
    return any(ch in path for ch in _GLOB_CHARS)


def _basename(path: str) -> str:
    return posixpath.basename(path.rstrip("/"))


def follow_signal(view: Mapping[str, Any]) -> str:
    """Return the descriptor's ``follow.signal``, defaulting to ``reader-time-steps``."""
    follow = view.get("follow")
    if isinstance(follow, Mapping):
        raw = str(cast(Mapping[str, Any], follow).get("signal") or "").strip().lower()
        if raw in _SIGNALS:
            return raw
    return "reader-time-steps"


def _entry_mtime_ns(entry: FileEntry) -> int | None:
    if entry.mtime_ns is not None:
        return entry.mtime_ns
    if entry.modified is not None:
        return int(entry.modified.timestamp() * 1_000_000_000)
    return None


def _glob_matches(entries: list[FileEntry], pattern: str) -> list[FileEntry]:
    return [
        entry
        for entry in entries
        if entry.kind in ("file", "dir") and fnmatch.fnmatch(_basename(entry.path), pattern)
    ]


async def _measure_file_count(files: FileAccess, view: Mapping[str, Any]) -> dict[str, Any]:
    path = str(view.get("path") or "")
    path_kind = str(view.get("path_kind") or "file")
    try:
        if path_kind == "glob" or _has_glob(path):
            parent = posixpath.dirname(path) or "/"
            pattern = posixpath.basename(path)
            entries = await files.list(parent)
            count = len(_glob_matches(entries, pattern))
        elif path_kind == "directory":
            entries = await files.list(path)
            count = sum(
                1
                for entry in entries
                if entry.kind == "file" and not _basename(entry.path).startswith(".")
            )
        else:
            entry = await files.stat(path)
            count = 1 if entry.kind == "file" else 0
    except Exception as exc:
        if _is_missing(exc):
            return {FOLLOW_SIGNAL_KEY: "file-count", FRAME_COUNT_KEY: 0, FILE_COUNT_KEY: 0}
        logger.debug("file-count measurement failed for %s: %s", path, exc)
        return {FOLLOW_SIGNAL_KEY: "file-count", FRAME_COUNT_REASON_KEY: "unreadable"}
    return {FOLLOW_SIGNAL_KEY: "file-count", FRAME_COUNT_KEY: count, FILE_COUNT_KEY: count}


async def _measure_mtime(
    files: FileAccess,
    view: Mapping[str, Any],
    previous: OutputRef | None,
) -> dict[str, Any]:
    path = str(view.get("path") or "")
    path_kind = str(view.get("path_kind") or "file")
    mtime_ns: int | None = None
    try:
        if path_kind == "glob" or _has_glob(path):
            parent = posixpath.dirname(path) or "/"
            pattern = posixpath.basename(path)
            matches = _glob_matches(await files.list(parent), pattern)
            if not matches:
                return {FOLLOW_SIGNAL_KEY: "mtime", FRAME_COUNT_KEY: 0}
            times = [t for entry in matches if (t := _entry_mtime_ns(entry)) is not None]
            mtime_ns = max(times) if times else None
        else:
            entry = await files.stat(path)
            mtime_ns = _entry_mtime_ns(entry)
    except Exception as exc:
        if _is_missing(exc):
            return {FOLLOW_SIGNAL_KEY: "mtime", FRAME_COUNT_KEY: 0}
        logger.debug("mtime measurement failed for %s: %s", path, exc)
        return {FOLLOW_SIGNAL_KEY: "mtime", FRAME_COUNT_REASON_KEY: "unreadable"}

    if mtime_ns is None:
        return {FOLLOW_SIGNAL_KEY: "mtime", FRAME_COUNT_REASON_KEY: "mtime_unavailable"}

    prev_meta = previous.metadata if previous is not None else {}
    prev_mtime = _nonneg_int(prev_meta.get(MTIME_NS_KEY))
    prev_count = _nonneg_int(prev_meta.get(FRAME_COUNT_KEY)) or 0
    if prev_mtime is None or mtime_ns == prev_mtime:
        frame_count = max(1, prev_count)
    else:
        frame_count = prev_count + 1
    return {
        FOLLOW_SIGNAL_KEY: "mtime",
        FRAME_COUNT_KEY: frame_count,
        MTIME_NS_KEY: mtime_ns,
    }


def _parse_bp_md_idx(data: bytes, md_file_size: int | None) -> int | None:
    """Count readable steps in an ADIOS2 BP5 or BP4 ``md.idx`` buffer."""
    if len(data) < _BP_HEADER_BYTES:
        return 0
    endian = "<" if data[_BP_ENDIAN_OFFSET] == 0 else ">"
    version = data[_BP_VERSION_OFFSET]
    if version == 4:
        return (len(data) - _BP_HEADER_BYTES) // _BP4_RECORD_BYTES
    if version != 5:
        return None
    pos = _BP_HEADER_BYTES
    steps = 0
    end = len(data)
    while pos + 9 <= end:
        record_id = data[pos]
        record_len = struct.unpack_from(endian + "Q", data, pos + 1)[0]
        body = pos + 9
        if body + record_len > end:
            break
        if record_id == _BP5_STEP_RECORD and record_len >= 16:
            md_pos, md_size = struct.unpack_from(endian + "QQ", data, body)
            if md_file_size is not None and md_pos + md_size > md_file_size:
                break
            steps += 1
        pos = body + record_len
    return steps


def _parse_pvd_steps(data: bytes) -> int | None:
    try:
        root = ET.fromstring(data.decode("utf-8", errors="replace"))
    except ET.ParseError:
        return None
    datasets = [elem for elem in root.iter() if elem.tag.rsplit("}", 1)[-1] == "DataSet"]
    if not datasets:
        return 0
    timesteps = {elem.attrib["timestep"] for elem in datasets if "timestep" in elem.attrib}
    return len(timesteps) if timesteps else len(datasets)


def _parse_series_steps(data: bytes) -> int | None:
    try:
        doc: object = json.loads(data.decode("utf-8", errors="replace"))
    except ValueError:
        return None
    if not isinstance(doc, dict):
        return None
    files = cast(dict[str, Any], doc).get("files")
    return len(cast(list[object], files)) if isinstance(files, list) else None


def _parse_xdmf_steps(data: bytes) -> int | None:
    try:
        root = ET.fromstring(data.decode("utf-8", errors="replace"))
    except ET.ParseError:
        return None
    values = [
        elem.attrib["Value"]
        for elem in root.iter()
        if elem.tag.rsplit("}", 1)[-1] == "Time" and "Value" in elem.attrib
    ]
    if values:
        return len(values)
    for elem in root.iter():
        if (
            elem.tag.rsplit("}", 1)[-1] == "Grid"
            and elem.attrib.get("CollectionType", "").lower() == "temporal"
        ):
            return sum(1 for child in elem if child.tag.rsplit("}", 1)[-1] == "Grid")
    return 0


def _reader_kind(view: Mapping[str, Any]) -> str | None:
    fmt = str(view.get("format") or "").strip().lower()
    reader = str(view.get("reader") or "").strip().lower()
    path = str(view.get("path") or "").strip().lower()
    if fmt.startswith("adios2-bp") or "adios2" in reader or path.endswith((".bp", ".bp4", ".bp5")):
        return "bp"
    if "pvd" in fmt or reader == "pvdreader" or path.endswith(".pvd"):
        return "pvd"
    if "series" in fmt or path.endswith(".series"):
        return "series"
    if "xdmf" in fmt or "xdmf" in reader or path.endswith((".xdmf", ".xmf")):
        return "xdmf"
    return None


def _reader_steps_result(steps: int) -> dict[str, Any]:
    return {
        FOLLOW_SIGNAL_KEY: "reader-time-steps",
        FRAME_COUNT_KEY: steps,
        TIMESTEPS_KEY: steps,
    }


def _reader_reason(reason: str) -> dict[str, Any]:
    return {FOLLOW_SIGNAL_KEY: "reader-time-steps", FRAME_COUNT_REASON_KEY: reason}


_MANIFEST_PARSERS = {
    "pvd": _parse_pvd_steps,
    "series": _parse_series_steps,
    "xdmf": _parse_xdmf_steps,
}


async def _measure_reader_steps(files: FileAccess, view: Mapping[str, Any]) -> dict[str, Any]:
    path = str(view.get("path") or "")
    kind = _reader_kind(view)
    if kind == "bp":
        try:
            entries = await files.list(path)
        except Exception as exc:
            if _is_missing(exc):
                return _reader_steps_result(0)
            logger.debug("bp listing failed for %s: %s", path, exc)
            return _reader_reason("unreadable")
        by_name = {_basename(entry.path): entry for entry in entries if entry.kind == "file"}
        idx_entry = by_name.get("md.idx")
        if idx_entry is None:
            return _reader_steps_result(0)
        md_entry = by_name.get("md.0")
        md_size = md_entry.size if md_entry is not None else None
        try:
            raw = await files.read(posixpath.join(path, "md.idx"), offset=0, limit=_MAX_INDEX_BYTES)
        except Exception as exc:
            if _is_missing(exc):
                return _reader_steps_result(0)
            return _reader_reason("unreadable")
        steps = _parse_bp_md_idx(raw, md_size)
        return _reader_reason("parse_error") if steps is None else _reader_steps_result(steps)

    if kind in _MANIFEST_PARSERS:
        try:
            raw = await files.read(path, offset=0, limit=_MAX_MANIFEST_BYTES)
        except Exception as exc:
            if _is_missing(exc):
                return _reader_steps_result(0)
            return _reader_reason("unreadable")
        steps = _MANIFEST_PARSERS[kind](raw)
        return _reader_reason("parse_error") if steps is None else _reader_steps_result(steps)

    try:
        await files.stat(path)
    except Exception as exc:
        if _is_missing(exc):
            return _reader_steps_result(0)
    fmt = str(view.get("format") or "").strip()
    return _reader_reason(f"unsupported_format:{fmt}" if fmt else "unsupported_format")


async def _measure_one(
    files: FileAccess | None,
    output: OutputRef,
    previous: OutputRef | None,
) -> OutputRef:
    view = _dict(output.metadata.get(VIEW_METADATA))
    path = view.get("path")
    if not view or not isinstance(path, str) or not path:
        return output
    signal = follow_signal(view)
    if files is None:
        measured: dict[str, Any] = {
            FOLLOW_SIGNAL_KEY: signal,
            FRAME_COUNT_REASON_KEY: "no_file_access",
        }
    elif signal == "file-count":
        measured = await _measure_file_count(files, view)
    elif signal == "mtime":
        measured = await _measure_mtime(files, view, previous)
    else:
        measured = await _measure_reader_steps(files, view)

    metadata = {k: v for k, v in output.metadata.items() if k not in PROGRESS_KEYS}
    metadata.update(measured)
    return output.model_copy(update={"metadata": metadata})


async def measure_view_frames(
    files: FileAccess | None,
    outputs: list[OutputRef],
    *,
    previous: Sequence[OutputRef] = (),
) -> list[OutputRef]:
    """Attach site-measured frame progress to each viewable output's ``metadata``."""
    if not outputs or not any(isinstance(o.metadata.get(VIEW_METADATA), dict) for o in outputs):
        return outputs
    by_key = {(item.name, item.path): item for item in previous}
    by_name = {item.name: item for item in previous}
    measured = await asyncio.gather(
        *(
            _measure_one(
                files,
                output,
                by_key.get((output.name, output.path)) or by_name.get(output.name),
            )
            for output in outputs
        )
    )
    return list(measured)


def card_views(record: OperationRecord) -> list[dict[str, Any]]:
    """Build ``_meta["io.iowarp.clio-relay/job"]["views"]`` from ``record.outputs``."""
    found: list[dict[str, Any]] = []
    for output in record.outputs:
        view = output.metadata.get(VIEW_METADATA)
        if not isinstance(view, dict):
            continue
        progress = {key: output.metadata[key] for key in PROGRESS_KEYS if key in output.metadata}
        entry: dict[str, Any] = {
            "name": output.name,
            "path": output.path,
            "state": output.metadata.get("state"),
            "metadata": {VIEW_METADATA: view, **progress},
            **progress,
        }
        found.append(entry)
    return found
