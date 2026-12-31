from __future__ import annotations

import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

import numpy as np

from monte.fitting import read_labeled_sample_table, read_sample_table
from monte.signal_sampling import load_npy_samples
from monte.signal_sampling.npy_output import concatenate_npy_shards, publish_npy_output


class ReadSampleTableTests(unittest.TestCase):
    def setUp(self) -> None:
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)

    def test_csv_numbers_keep_every_digit(self) -> None:
        # The first is a value pandas' default parser truncates.
        cells = ["-0.000000118675316066744", "0.1", "1582.26", "", "123456789.012345"]
        now = ["1792421221000000123", "", "1792421221000000125", "7", "8"]
        path = self.root / "samples.csv"
        rows = [f"{1792421221000000001 + i},{a},{b},0xab" for i, (a, b) in enumerate(zip(cells, now))]
        path.write_text("\n".join(["timestamp,ret,now,hash", *rows]) + "\n", encoding="utf-8")

        df = read_sample_table(path)
        for cell, value in zip(cells, df["ret"], strict=True):
            if cell:
                self.assertEqual(value, float(cell))
            else:
                self.assertTrue(np.isnan(value))
        self.assertEqual(df["timestamp"].tolist(), [1792421221000000001 + i for i in range(5)])
        self.assertEqual(df["now"].dropna().tolist(), [int(cell) for cell in now if cell])
        self.assertTrue(df["now"].isna()[1])
        self.assertEqual(df["hash"][0], "0xab")

        labeled = read_labeled_sample_table(path, {"ret": "return", "now": "clock"})
        self.assertEqual(labeled["return"][0], float(cells[0]))
        self.assertEqual(labeled["clock"][0], int(now[0]))

    def test_csv_integer_rounded_to_float_precision_boundary(self) -> None:
        path = self.root / "samples.csv"
        for value in (2**53 + 1, -(2**53 + 1)):
            with self.subTest(value=value):
                path.write_text(f"timestamp,v\n1,{value}\n2,\n", encoding="utf-8")
                column = read_sample_table(path)["v"]
                self.assertEqual(int(column[0]), value)
                self.assertTrue(column.isna()[1])

    def test_large_floats_with_blanks_stay_floats(self) -> None:
        path = self.root / "samples.csv"
        path.write_text("timestamp,v\n1,20000000000000000\n2,\n3,0.5\n", encoding="utf-8")
        df = read_sample_table(path)
        self.assertEqual(df["v"].dtype, "float64")
        self.assertEqual(df["v"].dropna().tolist(), [2e16, 0.5])

    def test_repeated_column_names_are_numbered_alike(self) -> None:
        now = 1792421221000000123
        path = self.root / "samples.csv"
        path.write_text(f"timestamp,p,p,now,now\n5,1.5,2.5,7,{now}\n6,,3.5,8,\n", encoding="utf-8")
        np.save(self.root / "ts.npy", np.array([5, 6], dtype="<u8"))
        np.save(self.root / "columns.npy", np.array([[1.5, 2.5, 7, now], [np.nan, 3.5, 8, np.nan]]))
        np.save(self.root / "integers.npy", np.array([[7, now], [8, 0]]))
        columns = [("p", "number"), ("p", "number"), ("now", "integer"), ("now", "integer")]
        (self.root / "columns.json").write_text(
            json.dumps([{"name": name, "type": kind} for name, kind in columns]), encoding="utf-8"
        )
        for df in (read_sample_table(path), read_sample_table(self.root)):
            self.assertEqual(list(df.columns), ["timestamp", "p", "p.1", "now", "now.1"])
            self.assertEqual(df["p.1"].tolist(), [2.5, 3.5])
            self.assertEqual(df["now"].tolist(), [7, 8])
            self.assertEqual(df["now.1"][0], now)
            self.assertTrue(df["now.1"].isna()[1])

    def test_duplicate_names_preserve_explicit_suffixes(self) -> None:
        path = self.root / "samples.csv"
        path.write_text("timestamp,p,p,p.1\n5,1.0,2.0,3.0\n", encoding="utf-8")
        np.save(self.root / "ts.npy", np.array([5], dtype="<u8"))
        np.save(self.root / "columns.npy", np.array([[1.0, 2.0, 3.0]]))
        schema = [{"name": name, "type": "number"} for name in ("p", "p", "p.1")]
        (self.root / "columns.json").write_text(json.dumps(schema), encoding="utf-8")

        csv = read_sample_table(path)
        self.assertEqual(list(csv.columns), ["timestamp", "p", "p.2", "p.1"])
        self.assertTrue(read_sample_table(self.root).equals(csv))

    def test_npy_directory_reads_like_a_csv(self) -> None:
        values = np.array([[1.0, 1582.2599999999998], [0.0, np.nan]])
        np.save(self.root / "ts.npy", np.array([5, 6], dtype="<u8"))
        np.save(self.root / "columns.npy", values)
        (self.root / "columns.json").write_text(json.dumps([{"name": name, "type": "number"} for name in ("fired", "mid")]), encoding="utf-8")
        df = read_labeled_sample_table(self.root, {"mid": "price"})
        self.assertEqual(list(df.columns), ["timestamp", "datetime_utc", "fired", "price"])
        self.assertEqual(df["timestamp"].tolist(), [5, 6])
        self.assertEqual(df["price"][0], 1582.2599999999998)
        self.assertTrue(np.isnan(df["price"][1]))

    def write_text_shard(self, name: str, ts: list[int], cells: list[str | None], column: str = "key") -> Path:
        path = self.root / name
        path.mkdir()
        strings = [cell for cell in cells if cell is not None]
        indices = [-1 if cell is None else strings.index(cell) for cell in cells]
        encoded = [string.encode() for string in strings]
        np.save(path / "ts.npy", np.array(ts, dtype="<u8"))
        np.save(path / "columns.npy", np.empty((len(ts), 0)))
        np.save(path / "text.npy", np.array(indices, dtype="<i8").reshape(-1, 1))
        np.save(path / "text_offsets.npy", np.cumsum([0, *map(len, encoded)]).astype("<u8"))
        np.save(path / "text_bytes.npy", np.frombuffer(b"".join(encoded), dtype="u1"))
        (path / "columns.json").write_text(json.dumps([{"name": column, "type": "text"}]), encoding="utf-8")
        return path

    def test_numeric_columns_skip_text_decoding(self) -> None:
        path = self.write_text_shard("mixed", [1, 2], ["abc", None])
        now = 2**53 + 1
        schema = [("key", "text"), ("count", "integer"), ("price", "number"), ("now", "integer")]
        (path / "columns.json").write_text(
            json.dumps([{"name": name, "type": kind} for name, kind in schema]), encoding="utf-8"
        )
        np.save(path / "columns.npy", np.array([[1, 1.5, now], [2, 2.5, np.nan]]))
        np.save(path / "integers.npy", np.array([[1, now], [2, 0]], dtype="<i8"))
        for mmap in (False, True):
            with self.subTest(mmap=mmap):
                samples = load_npy_samples(path, mmap=mmap)
                with patch.object(type(samples), "_decode_strings", side_effect=AssertionError):
                    self.assertEqual(samples.column("price").tolist(), [1.5, 2.5])
                    self.assertEqual(samples.column("now").tolist(), [now, None])
                self.assertEqual(samples.column("key").tolist(), ["abc", None])
                self.assertEqual(
                    [a.tolist() for a in samples.arrays()],
                    [["abc", None], [1, 2], [1.5, 2.5], [now, None]],
                )

    def test_npy_readers_and_publishers_lock_the_directory(self) -> None:
        import fcntl
        import os

        path = self.write_text_shard("current", [1], ["old"])
        staged = self.write_text_shard("next", [2], ["new"])
        fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
        load, replace = np.load, Path.replace

        def read_locked(*args, **kwargs):
            with self.assertRaises(BlockingIOError):
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            return load(*args, **kwargs)

        def write_locked(source, target):
            with self.assertRaises(BlockingIOError):
                fcntl.flock(fd, fcntl.LOCK_SH | fcntl.LOCK_NB)
            return replace(source, target)

        try:
            with patch.object(np, "load", read_locked):
                old = load_npy_samples(path, mmap=True)
            with patch.object(Path, "replace", write_locked):
                publish_npy_output(staged, path)
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        finally:
            os.close(fd)
        self.assertEqual(old.column("key").tolist(), ["old"])
        self.assertEqual(load_npy_samples(path).column("key").tolist(), ["new"])

    def test_joining_text_across_chunks(self) -> None:
        a = self.write_text_shard("a", [1, 2], ["a", "b"])
        b = self.write_text_shard("b", [3, 4, 5, 6, 7], ["skip", "c", None, "d", "c"])
        output = self.root / "out"
        with patch("monte.signal_sampling.npy_output._CHUNK_CELLS", 1):
            concatenate_npy_shards([(a, 1, 3), (b, 4, 8)], output)
        samples = load_npy_samples(output)
        self.assertEqual(samples.column("key").tolist(), ["a", "b", "c", None, "d", "c"])
        self.assertEqual(np.load(output / "text_offsets.npy").tolist(), [0, 1, 2, 3, 4])

    def test_joining_shards_filters_each_row_in_replay_order(self) -> None:
        a = self.write_text_shard("a", [120, 100, 210], ["late", "first", "later"])
        b = self.write_text_shard("b", [120, 100, 110, 120], ["second", "early", None, "second"])
        schema = [{"name": "key", "type": "text"}, {"name": "id", "type": "integer"}]
        for path, ids in ((a, [1, 2, 3]), (b, [4, 5, 6, 7])):
            (path / "columns.json").write_text(json.dumps(schema), encoding="utf-8")
            integers = np.array(ids, dtype="<i8").reshape(-1, 1) + 2**53
            np.save(path / "integers.npy", integers)
            np.save(path / "columns.npy", integers.astype("<f8"))

        output = self.root / "out"
        with patch("monte.signal_sampling.npy_output._CHUNK_CELLS", 4):
            concatenate_npy_shards([(a, 0, 110), (b, 110, 300)], output)
        samples = load_npy_samples(output)
        self.assertEqual(samples.ts.tolist(), [100, 120, 110, 120])
        self.assertEqual(samples.column("key").tolist(), ["first", "second", None, "second"])
        self.assertEqual(samples.column("id").tolist(), [2**53 + i for i in (2, 4, 6, 7)])

    def test_joining_npy_shards_trims_rows_and_renumbers_text(self) -> None:
        base = 1792421221000000001
        shards = [
            (self.write_text_shard("empty", [], []), base - 5, base),
            (self.write_text_shard("a", [base, base + 1, base + 2], ["ab", None, "trimmed"]), base, base + 2),
            (self.write_text_shard("blank", [base + 2], [None]), base + 2, base + 3),
            (self.write_text_shard("b", [base + 2, base + 3, base + 4], ["early", "\u00e9\u00e9", "c"]), base + 3, base + 9),
        ]
        output = self.root / "out"
        for _ in range(2):  # The second replaces the first.
            self.assertEqual(concatenate_npy_shards(shards, output), 5)
        for mmap in (False, True):
            samples = load_npy_samples(output, mmap=mmap)
            self.assertEqual(samples.ts.tolist(), [base + i for i in range(5)])
            self.assertEqual(samples.column("key").tolist(), ["ab", None, None, "\u00e9\u00e9", "c"])

        self.assertEqual(concatenate_npy_shards(shards[:1], output), 0)
        self.assertEqual(load_npy_samples(output).column("key").tolist(), [])
        other = self.write_text_shard("other", [base], ["x"], column="renamed")
        with self.assertRaisesRegex(ValueError, "columns changed"):
            concatenate_npy_shards([*shards, (other, base, base + 1)], output)


if __name__ == "__main__":
    unittest.main()
