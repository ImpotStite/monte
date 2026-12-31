"""The ``npy`` output of signal sampling: a directory of NumPy arrays."""

from __future__ import annotations

from collections.abc import Iterator, Sequence
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass
import json
import os
from pathlib import Path
import stat
from tempfile import TemporaryDirectory
from typing import Any

# Rust's NpyOutput documents each file's layout. It puts columns.json in place
# last, so that file marks a complete set.
COLUMNS_FILENAME = "columns.json"
_ALWAYS = ("ts.npy", "columns.npy")
_FOR_INTEGERS = ("integers.npy",)
_FOR_TEXT = ("text.npy", "text_offsets.npy", "text_bytes.npy")
NPY_FILENAMES = (COLUMNS_FILENAME, *_ALWAYS, *_FOR_INTEGERS, *_FOR_TEXT)
_CHUNK_CELLS = 131_072


@contextmanager
def _directory_lock(path: Path, *, exclusive: bool = False) -> Iterator[None]:
    # Rust's NpyOutput::persist locks the same directory through its last rename.
    import fcntl

    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX if exclusive else fcntl.LOCK_SH)
        yield
    finally:
        os.close(fd)


def file_stamp(path: Path) -> dict[str, int]:
    """Identify a staged file across rename, including same-size replacements."""
    info = path.lstat()
    if not stat.S_ISREG(info.st_mode) or not info.st_size:
        raise ValueError(f"missing or empty sampling file: {path}")
    return {"inode": info.st_ino, "size": info.st_size, "mtime_ns": info.st_mtime_ns}


@dataclass(frozen=True)
class NpySamples:
    """One sampling run's arrays."""

    #: ``uint64`` nanoseconds since the Unix epoch, one per row.
    ts: Any
    #: ``float64`` matrix of the number and integer columns, one row per sample,
    #: ``NaN`` where blank. Integers above 2**53 are rounded; :meth:`column` has
    #: them exact.
    values: Any
    #: The name of each column of ``values``.
    columns: list[str]
    #: Every column's ``(name, type)`` in the CSV's order. A type is
    #: ``"number"``, ``"integer"`` or ``"text"``.
    schema: list[tuple[str, str]]
    _integers: Any
    _text: Any
    _strings: tuple[Any, Any] | None

    def column(self, name: str) -> Any:
        """One column's exact values.

        A number column is ``float64`` with ``NaN`` where blank. An integer
        column is a masked ``int64`` array, masked where blank. A text column is
        an object array of ``str``, ``None`` where blank.
        """
        matches = [i for i, (other, _) in enumerate(self.schema) if other == name]
        if len(matches) != 1:
            problem = "no column is" if not matches else f"{len(matches)} columns are"
            raise KeyError(f"{problem} named {name!r}")
        return next(self._arrays(matches[0]))

    def arrays(self) -> Iterator[Any]:
        """Every column in ``schema`` order, each as :meth:`column` returns it."""
        return self._arrays(None)

    def _arrays(self, selected: int | None) -> Iterator[Any]:
        import numpy as np

        strings = None
        used = {"number": 0, "integer": 0, "text": 0}
        for i, (_, kind) in enumerate(self.schema):
            # Count earlier columns to locate the selected one without reading them.
            index = used[kind]
            used[kind] += 1
            if selected is not None and i != selected:
                continue
            if kind == "text":
                if strings is None:
                    strings = self._decode_strings()
                # Index -1, a blank, picks the None at the end.
                yield strings[self._text[:, index]]
                continue
            # The float matrix includes integers and skips text.
            values = self.values[:, i - used["text"]]
            if kind == "integer":
                yield np.ma.masked_array(self._integers[:, index], mask=np.isnan(values))
            else:
                yield values

    def _decode_strings(self) -> Any:
        import numpy as np

        if self._strings is None:
            return None
        offsets, encoded = self._strings
        data, ends = encoded.tobytes(), offsets.tolist()
        strings = np.empty(len(ends), dtype=object)
        strings[:-1] = [data[start:end].decode("utf-8") for start, end in zip(ends, ends[1:])]
        return strings


def load_npy_samples(output_path: str | Path, *, mmap: bool = False) -> NpySamples:
    """Load a run sampled with ``output_format="npy"``.

    ``mmap=True`` maps the arrays read-only instead of reading them into memory.
    """
    path = Path(output_path)
    # Once opened, mappings keep referring to the same files across renames.
    with _directory_lock(path):
        return _load_arrays(path, mmap)


def _load_arrays(path: Path, mmap: bool) -> NpySamples:
    import numpy as np

    schema = _read_schema(path)

    def load(name: str) -> Any:
        return np.load(path / name, mmap_mode="r" if mmap else None)

    names = [name for name, kind in schema if kind != "text"]
    kinds = [kind for _, kind in schema]
    ts, values = map(load, _ALWAYS)
    integers = load(*_FOR_INTEGERS) if "integer" in kinds else None
    text, strings = None, None
    if "text" in kinds:
        text, offsets, encoded = map(load, _FOR_TEXT)
        strings = (offsets, encoded)
    for array, width in (
        (values, len(names)),
        (integers, kinds.count("integer")),
        (text, kinds.count("text")),
    ):
        if array is not None and array.shape != (len(ts), width):
            raise ValueError(
                f"{path} does not hold one sampling run: {len(ts)} timestamps and "
                f"{width} columns for an array of shape {array.shape}"
            )
    return NpySamples(ts, values, names, schema, integers, text, strings)


def _read_schema(path: Path) -> list[tuple[str, str]]:
    columns = json.loads((path / COLUMNS_FILENAME).read_text(encoding="utf-8"))
    return [(column["name"], column["type"]) for column in columns]


def npy_output_stamp(path: Path) -> dict[str, dict[str, int]] | None:
    """Check every required file under the same lock, without loading arrays."""
    try:
        with _directory_lock(path):
            kinds = {kind for _, kind in _read_schema(path)}
            names = [COLUMNS_FILENAME, *_ALWAYS]
            names += _FOR_INTEGERS if "integer" in kinds else ()
            names += _FOR_TEXT if "text" in kinds else ()
            return {name: file_stamp(path / name) for name in names}
    except (OSError, ValueError, KeyError, TypeError):
        return None


def is_complete_npy_output(path: Path) -> bool:
    return npy_output_stamp(path) is not None


def publish_npy_output(staged: Path, output_path: Path) -> None:
    """Move a finished run's files into ``output_path``, replacing an older run's.

    A directory cannot replace a non-empty one, so the files move one by one,
    with columns.json gone until the arrays it describes are in place.
    """
    output_path.mkdir(exist_ok=True)
    with _directory_lock(output_path, exclusive=True):
        for name in NPY_FILENAMES:
            (output_path / name).unlink(missing_ok=True)
        for name in NPY_FILENAMES[1:]:
            if (staged / name).exists():
                (staged / name).replace(output_path / name)
        (staged / COLUMNS_FILENAME).replace(output_path / COLUMNS_FILENAME)


def concatenate_npy_shards(shards: Sequence[tuple[Path, int, int]], output_path: Path) -> int:
    """Join runs over consecutive windows into one output, returning its rows.

    Each shard is ``(directory, start_ns, end_ns)``, and contributes its rows
    with ``start_ns <= ts < end_ns``.
    """
    if not shards:
        raise ValueError("no sampling shards to join")
    output_path.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=output_path.parent) as tmp:
        staged = Path(tmp)
        with ExitStack() as stack:
            rows = _join_shards(shards, staged, stack)
        publish_npy_output(staged, output_path)
    return rows


class _JoinedArray:
    """Append one shard at a time and fill in the final row count at the end."""

    def __init__(self, file: Any, array: Any):
        import numpy as np

        self.file = file
        self.header = {
            "descr": np.lib.format.dtype_to_descr(array.dtype),
            "fortran_order": False,
            "shape": (0, *array.shape[1:]),
        }
        self.rows = 0
        np.lib.format.write_array_header_1_0(file, self.header)
        self.start = file.tell()

    def append(self, array: Any) -> None:
        array.tofile(self.file)
        self.rows += len(array)

    def finish(self) -> None:
        import numpy as np

        self.header["shape"] = (self.rows, *self.header["shape"][1:])
        self.file.seek(0)
        np.lib.format.write_array_header_1_0(self.file, self.header)
        if self.file.tell() != self.start:
            raise ValueError("joined npy header changed size")


def _window_rows(shard: NpySamples, start_ns: int, end_ns: int) -> Iterator[Any]:
    import numpy as np

    # Replay preserves file order, so a row in the lookahead padding can
    # precede a row inside the window. Bound copies even for wide tables.
    rows = max(1, _CHUNK_CELLS // max(1, len(shard.schema)))
    for start in range(0, max(1, len(shard.ts)), rows):
        block = slice(start, start + rows)
        ts = shard.ts[block]
        keep = (start_ns <= ts) & (ts < end_ns)
        yield block if keep.all() else start + np.flatnonzero(keep)


def _join_shards(shards: Sequence[tuple[Path, int, int]], staged: Path, stack: ExitStack) -> int:
    import numpy as np

    outputs: dict[str, _JoinedArray] = {}

    def append(name: str, array: Any) -> None:
        if name not in outputs:
            file = stack.enter_context((staged / name).open("wb"))
            outputs[name] = _JoinedArray(file, array)
        outputs[name].append(array)

    schema = None
    strings = byte_count = 0
    for path, start_ns, end_ns in shards:
        shard = load_npy_samples(path, mmap=True)
        if schema is None:
            schema = shard.schema
        elif shard.schema != schema:
            raise ValueError(f"sampling shard {path} columns changed")
        for kept in _window_rows(shard, start_ns, end_ns):
            append("ts.npy", shard.ts[kept])
            append("columns.npy", shard.values[kept])
            if shard._integers is not None:
                append("integers.npy", shard._integers[kept])
        if shard._text is None:
            continue

        offsets, encoded = shard._strings
        # Repeated strings can refer back to any earlier row. Find the span
        # needed by this window before shifting its indices into the joined file.
        first, last = len(offsets), 0
        for kept in _window_rows(shard, start_ns, end_ns):
            chunk = shard._text[kept]
            used = chunk[chunk >= 0]
            if used.size:
                first = min(first, int(used.min()))
                last = max(last, int(used.max()) + 1)
        if not last:
            first = 0
        begin, end = int(offsets[first]), int(offsets[last])
        if "text_offsets.npy" not in outputs:
            append("text_offsets.npy", offsets[:1])
        for kept in _window_rows(shard, start_ns, end_ns):
            chunk = shard._text[kept]
            append("text.npy", np.where(chunk < 0, -1, chunk + (strings - first)))
        for chunk in _chunks(offsets[first + 1 : last + 1]):
            append("text_offsets.npy", chunk - np.uint64(begin) + np.uint64(byte_count))
        append("text_bytes.npy", encoded[begin:end])
        strings += last - first
        byte_count += end - begin

    for output in outputs.values():
        output.finish()
    columns = [{"name": name, "type": kind} for name, kind in schema]
    (staged / COLUMNS_FILENAME).write_text(json.dumps(columns), encoding="utf-8")
    return outputs["ts.npy"].rows


def _chunks(array: Any) -> Iterator[Any]:
    # Yield even an empty slice so an entirely trimmed run gets its array files.
    width = array.shape[1] if array.ndim == 2 else 1
    rows = max(1, _CHUNK_CELLS // width)
    for start in range(0, max(1, len(array)), rows):
        yield array[start : start + rows]
