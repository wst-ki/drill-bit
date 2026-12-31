from __future__ import annotations

import json
import os
import tempfile
import unittest
from pathlib import Path

from drill_bit.manifest import StageManifest, StagedItem, write_manifest
from drill_bit.source import (
    SourceError,
    build_upstream_headers,
    is_rclone_remote_path,
    load_targets,
    validate_base_origin,
    validate_url,
)


class SourceAndManifestTests(unittest.TestCase):
    def test_url_and_origin_validation(self):
        self.assertEqual(validate_url("https://example.org/a.tif"), "https://example.org/a.tif")
        with self.assertRaises(SourceError):
            validate_url("http://example.org/a.tif")
        with self.assertRaises(SourceError):
            validate_url("https://user:pass@example.org/a.tif")
        with self.assertRaises(SourceError):
            validate_base_origin("https://example.org/subpath")

    def test_load_txt_and_json_manifest(self):
        with tempfile.TemporaryDirectory() as tmp:
            txt = Path(tmp) / "urls.txt"
            txt.write_text("# comment\n\nhttps://example.org/a.tif\n/onedrive/b.tif\n", encoding="utf-8")
            targets = load_targets(list_file=txt)
            self.assertEqual(len(targets), 2)
            self.assertEqual(targets[0].kind, "http")
            self.assertEqual(targets[1].kind, "openlist")

            manifest = StageManifest(
                relay_hint="openlist",
                remote_target="onedrive:staging",
                items=[
                    StagedItem(
                        source_url="https://example.org/a.tif",
                        staged_path="/onedrive/staging/a.tif",
                        output_name="a.tif",
                        size=1024,
                        sha256="deadbeef" * 8,
                    )
                ],
            )
            mpath = write_manifest(Path(tmp) / "staged_manifest.json", manifest)
            loaded = load_targets(list_file=mpath)
            self.assertEqual(loaded[0].kind, "openlist")
            self.assertEqual(loaded[0].source, "/onedrive/staging/a.tif")
            self.assertEqual(loaded[0].expected_size, 1024)
            self.assertEqual(loaded[0].expected_sha256, "deadbeef" * 8)

    def test_upstream_headers_from_files(self):
        with tempfile.TemporaryDirectory() as tmp:
            tok = Path(tmp) / "tok"
            tok.write_text("earthdata-secret\n", encoding="utf-8")
            hdrs = build_upstream_headers(bearer_file=tok, extra_headers=["User-Agent: drill-bit/0.1"])
            self.assertEqual(hdrs["Authorization"], "Bearer earthdata-secret")
            self.assertEqual(hdrs["User-Agent"], "drill-bit/0.1")

    def test_rclone_target_and_manifest_parsing(self):
        self.assertTrue(is_rclone_remote_path("onedrive:staging/2026/scene.tif"))
        self.assertFalse(is_rclone_remote_path("C:/data/test/a.tif"))
        self.assertFalse(is_rclone_remote_path("https://example.org/a.tif"))

        targets = load_targets(target="onedrive:staging/2026/scene.tif")
        self.assertEqual(len(targets), 1)
        self.assertEqual(targets[0].kind, "rclone")
        self.assertEqual(targets[0].source, "onedrive:staging/2026/scene.tif")
        self.assertEqual(targets[0].output_name, "scene.tif")

        with self.assertRaises(SourceError):
            load_targets(target="C:/data/test/a.tif")

        with tempfile.TemporaryDirectory() as tmp:
            manifest = StageManifest(
                relay_hint="rclone",
                remote_target="onedrive:staging",
                items=[
                    StagedItem(
                        source_url="https://example.org/a.tif",
                        staged_path="onedrive:staging/sub/a.tif",
                        output_name="a.tif",
                        size=2048,
                        sha256="abcd" * 16,
                    )
                ],
            )
            mpath = write_manifest(Path(tmp) / "staged_manifest.json", manifest)
            loaded = load_targets(list_file=mpath)
            self.assertEqual(loaded[0].kind, "rclone")
            self.assertEqual(loaded[0].source, "onedrive:staging/sub/a.tif")
            self.assertEqual(loaded[0].output_name, "a.tif")


if __name__ == "__main__":
    unittest.main()
