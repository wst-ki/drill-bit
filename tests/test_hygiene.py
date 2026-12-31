from __future__ import annotations

import subprocess
import tempfile
import unittest
from pathlib import Path

from scripts.check_public_hygiene import check_git_identity, is_forbidden_path, scan_repo, scan_text


class PublicHygieneTests(unittest.TestCase):
    def test_forbidden_paths_and_text(self):
        self.assertIsNotNone(is_forbidden_path("plan/0-总控.md"))
        self.assertIsNotNone(is_forbidden_path("docs/讨论/讨论.md"))
        self.assertIsNotNone(is_forbidden_path(".env"))
        for path in ("sub/.scene.tif.drill-parts/state.json", "sub/failed_manifest.1.json",
                     "stage_plan.json", "rclone.conf", "local/access.token",
                     "local/openlist.pass", "config.json", "pull.json"):
            self.assertIsNotNone(is_forbidden_path(path))
        self.assertIsNone(is_forbidden_path(".env.example"))
        fake_home = "/Users/" + "someone/secret"
        fake_tok = "ghp_" + "1" * 24
        self.assertTrue(scan_text(fake_home, context="doc"))
        self.assertTrue(scan_text(fake_tok, context="doc"))

    def test_scans_utf8_paths_and_actual_index_contents(self):
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp)
            subprocess.run(["git", "init", "-q"], cwd=repo, check=True)
            file = repo / "示例 文件.md"
            file.write_text("test-only-blocked-text", encoding="utf-8")
            self.assertTrue(scan_repo(repo, blocklist=["test-only-blocked-text"]))
            subprocess.run(["git", "add", "--", file.name], cwd=repo, check=True)
            file.write_text("clean", encoding="utf-8")
            self.assertEqual(scan_repo(repo, blocklist=["test-only-blocked-text"]), [])
            self.assertTrue(scan_repo(repo, staged_only=True, blocklist=["test-only-blocked-text"]))

    def test_check_git_identity_on_temp_repo(self):
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp)
            subprocess.run(["git", "init", "-q"], cwd=repo, check=True)
            subprocess.run(["git", "config", "--local", "user.email", "user@example.com"], cwd=repo, check=True)
            self.assertIsNotNone(check_git_identity(repo))
            subprocess.run(
                ["git", "config", "--local", "user.email", "12345+dev@users.noreply.github.com"],
                cwd=repo,
                check=True,
            )
            self.assertIsNone(check_git_identity(repo))

    def test_repo_itself_is_clean(self):
        repo = Path(__file__).resolve().parents[1]
        self.assertEqual(scan_repo(repo), [])


if __name__ == "__main__":
    unittest.main()
