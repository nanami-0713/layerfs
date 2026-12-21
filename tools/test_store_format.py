"""Unit tests for tools/store_format.py checksum, schema, and new-step helpers."""

import argparse
import contextlib
import hashlib
import io
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import store_format


class StoreFormatTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name).resolve()
        self.fixtures = self.root / "fixtures" / "store-formats"
        self.fixtures.mkdir(parents=True)
        self.sums = self.fixtures / "SHA256SUMS"

    def _patch_paths(self, sqlite_sql: Path | None = None, pg_sql: Path | None = None):
        patches = [
            patch.object(store_format, "REPO", self.root),
            patch.object(store_format, "FIXTURES", self.fixtures),
            patch.object(store_format, "SUMS", self.sums),
        ]
        if sqlite_sql is not None:
            patches.append(patch.object(store_format, "SQLITE_SQL", sqlite_sql))
        if pg_sql is not None:
            patches.append(patch.object(store_format, "PG_SQL", pg_sql))
        stack = contextlib.ExitStack()
        for item in patches:
            stack.enter_context(item)
        return stack

    def test_sha256_file_handles_empty_small_and_multichunk_files(self):
        empty = self.root / "empty.bin"
        empty.write_bytes(b"")
        self.assertEqual(store_format.sha256_file(empty), hashlib.sha256(b"").hexdigest())

        small = self.root / "small.txt"
        small.write_bytes(b"layerfs store fixture\n")
        self.assertEqual(store_format.sha256_file(small), hashlib.sha256(b"layerfs store fixture\n").hexdigest())

        large_data = b"a" * ((1 << 20) + 12345)
        large = self.root / "large.bin"
        large.write_bytes(large_data)
        self.assertEqual(store_format.sha256_file(large), hashlib.sha256(large_data).hexdigest())

    def test_fixture_files_sorts_recursively_and_excludes_sums_and_dirs(self):
        (self.fixtures / "sqlite" / "v2").mkdir(parents=True)
        (self.fixtures / "postgresql" / "v3").mkdir(parents=True)
        (self.fixtures / "empty-dir").mkdir()
        first = self.fixtures / "postgresql" / "v3" / "manifest.json"
        second = self.fixtures / "sqlite" / "v2" / "manifest.json"
        third = self.fixtures / "sqlite" / "v2" / "schema.sql"
        first.write_text("{}\n")
        second.write_text("{}\n")
        third.write_text("CREATE TABLE t(id INTEGER);\n")
        self.sums.write_text("placeholder\n")

        with self._patch_paths():
            found = store_format.fixture_files()

        self.assertEqual(found, [first, second, third])

    def test_sums_text_formats_hashes_with_posix_relative_paths(self):
        (self.fixtures / "sqlite" / "v2").mkdir(parents=True)
        a = self.fixtures / "sqlite" / "v2" / "a.txt"
        b = self.fixtures / "sqlite" / "v2" / "b.txt"
        a.write_bytes(b"alpha")
        b.write_bytes(b"beta")

        with self._patch_paths():
            text = store_format.sums_text()

        expected = (
            f"{hashlib.sha256(b'alpha').hexdigest()}  sqlite/v2/a.txt\n"
            f"{hashlib.sha256(b'beta').hexdigest()}  sqlite/v2/b.txt\n"
        )
        self.assertEqual(text, expected)

    def test_verify_hashes_passes_when_checksums_match(self):
        (self.fixtures / "sqlite" / "v2").mkdir(parents=True)
        (self.fixtures / "sqlite" / "v2" / "schema.sql").write_text("SELECT 1;\n")
        (self.fixtures / "sqlite" / "v2" / "manifest.json").write_text('{"ok": true}\n')

        with self._patch_paths():
            store_format.write_sums()
            out = io.StringIO()
            with contextlib.redirect_stdout(out):
                store_format.verify_hashes(argparse.Namespace())

        self.assertIn("ok: 2 fixture files match SHA256SUMS", out.getvalue())

    def test_verify_hashes_fails_on_tampered_file(self):
        (self.fixtures / "sqlite" / "v2").mkdir(parents=True)
        target = self.fixtures / "sqlite" / "v2" / "schema.sql"
        target.write_text("original\n")

        with self._patch_paths():
            store_format.write_sums()
            target.write_text("tampered\n")
            out = io.StringIO()
            with contextlib.redirect_stdout(out), self.assertRaises(SystemExit) as ctx:
                store_format.verify_hashes(argparse.Namespace())

        self.assertIn("differ from SHA256SUMS", str(ctx.exception))
        self.assertIn("expected ", out.getvalue())
        self.assertIn("found    ", out.getvalue())

    def test_verify_hashes_fails_on_missing_or_extra_fixture_file(self):
        (self.fixtures / "sqlite" / "v2").mkdir(parents=True)
        target = self.fixtures / "sqlite" / "v2" / "schema.sql"
        target.write_text("frozen\n")

        with self._patch_paths():
            store_format.write_sums()
            target.unlink()
            with contextlib.redirect_stdout(io.StringIO()), self.assertRaises(SystemExit) as ctx:
                store_format.verify_hashes(argparse.Namespace())
            self.assertIn("differ from SHA256SUMS", str(ctx.exception))

            target.write_text("frozen\n")
            (self.fixtures / "sqlite" / "v2" / "extra.txt").write_text("unexpected\n")
            with contextlib.redirect_stdout(io.StringIO()), self.assertRaises(SystemExit) as ctx:
                store_format.verify_hashes(argparse.Namespace())
            self.assertIn("differ from SHA256SUMS", str(ctx.exception))

    def test_verify_hashes_fails_when_sums_file_is_missing(self):
        (self.fixtures / "sqlite" / "v2").mkdir(parents=True)
        (self.fixtures / "sqlite" / "v2" / "schema.sql").write_text("frozen\n")

        with (
            self._patch_paths(),
            contextlib.redirect_stdout(io.StringIO()),
            self.assertRaises(SystemExit) as ctx,
        ):
            store_format.verify_hashes(argparse.Namespace())

        self.assertIn("differ from SHA256SUMS", str(ctx.exception))

    def test_current_schema_concatenates_scripts_in_order(self):
        sqlite_dir = self.root / "sql" / "sqlite"
        pg_dir = self.root / "sql" / "postgresql"
        for idx, rel in enumerate(store_format.SQLITE_SCRIPTS):
            path = sqlite_dir / rel
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(f"-- sqlite-{idx}:{rel}\n")
        for idx, rel in enumerate(store_format.PG_SCRIPTS):
            path = pg_dir / rel
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(f"-- pg-{idx}:{rel}\n")

        with self._patch_paths(sqlite_sql=sqlite_dir, pg_sql=pg_dir):
            sqlite_text = store_format.current_schema("sqlite")
            pg_text = store_format.current_schema("postgresql")

        self.assertEqual(
            sqlite_text,
            "".join(f"-- sqlite-{idx}:{rel}\n" for idx, rel in enumerate(store_format.SQLITE_SCRIPTS)),
        )
        self.assertEqual(
            pg_text,
            "".join(f"-- pg-{idx}:{rel}\n" for idx, rel in enumerate(store_format.PG_SCRIPTS)),
        )

    def test_new_step_freezes_schema_writes_skeleton_and_updates_sums(self):
        sqlite_dir = self.root / "sql" / "sqlite"
        for rel in store_format.SQLITE_SCRIPTS:
            path = sqlite_dir / rel
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(f"-- {rel}\n")

        args = argparse.Namespace(
            engine="sqlite",
            version=5,
            cli=None,
            step_dir="upgrade_steps",
        )
        with self._patch_paths(sqlite_sql=sqlite_dir), contextlib.redirect_stderr(io.StringIO()):
            store_format.new_step(args)
            out = io.StringIO()
            with contextlib.redirect_stdout(out):
                store_format.verify_hashes(argparse.Namespace())

        frozen = self.fixtures / "sqlite" / "v5" / "schema.sql"
        step = self.root / "upgrade_steps" / "sqlite_v5.rs"
        self.assertTrue(frozen.is_file())
        self.assertEqual(frozen.read_text(), "".join(f"-- {rel}\n" for rel in store_format.SQLITE_SCRIPTS))
        self.assertTrue(step.is_file())
        self.assertIn("sqlite v5 -> v6", step.read_text())
        self.assertIn("ok: 1 fixture files match SHA256SUMS", out.getvalue())

    def test_new_step_refuses_to_overwrite_existing_frozen_schema(self):
        pg_dir = self.root / "sql" / "postgresql"
        for rel in store_format.PG_SCRIPTS:
            path = pg_dir / rel
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(f"-- new {rel}\n")

        frozen = self.fixtures / "postgresql" / "v4" / "schema.sql"
        frozen.parent.mkdir(parents=True)
        frozen.write_text("-- already frozen\n")

        args = argparse.Namespace(
            engine="postgresql",
            version=4,
            cli=None,
            step_dir="upgrade_steps",
        )
        with (
            self._patch_paths(pg_sql=pg_dir),
            contextlib.redirect_stderr(io.StringIO()),
            self.assertRaises(SystemExit) as ctx,
        ):
            store_format.new_step(args)

        self.assertIn("exists; it is frozen", str(ctx.exception))
        self.assertEqual(frozen.read_text(), "-- already frozen\n")

    def test_new_step_preserves_existing_step_skeleton(self):
        pg_dir = self.root / "sql" / "postgresql"
        for rel in store_format.PG_SCRIPTS:
            path = pg_dir / rel
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(f"-- {rel}\n")

        step = self.root / "upgrade_steps" / "postgresql_v4.rs"
        step.parent.mkdir(parents=True)
        step.write_text("// custom existing step\n")

        args = argparse.Namespace(
            engine="postgresql",
            version=4,
            cli=None,
            step_dir="upgrade_steps",
        )
        with self._patch_paths(pg_sql=pg_dir), contextlib.redirect_stderr(io.StringIO()):
            store_format.new_step(args)

        self.assertEqual(step.read_text(), "// custom existing step\n")
        self.assertTrue((self.fixtures / "postgresql" / "v4" / "schema.sql").is_file())


if __name__ == "__main__":
    unittest.main()
