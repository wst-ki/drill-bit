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
        self.assertIsNone(is_forbidden_path(".env.example"))
        fake_home = "/Users/" + "someone/secret"
        fake_tok = "ghp_" + "1" * 24
        self.assertTrue(scan_text(fake_home, context="doc"))
        self.assertTrue(scan_text(fake_tok, context="doc"))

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
