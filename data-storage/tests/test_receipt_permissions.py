"""Migration receipts must stay private to the account that ran the tool.

`scan` writes `manifest.json` through `save`, and `cleanup` appends
`cleanup-journal.jsonl` with a normal text create. Neither sets a private
mode, and `save` creates the run directory with the default mkdir mode.
Under a usual user umask of 0o022 those files are mode 0644 and the run
directory is mode 0755, so another local account that can traverse the data
volume can read absolute paths of credential-like files the migration refused
to copy, plus the path, size, and hash of every migrated document, and the
original path of every file cleanup deletes.

These tests fail until receipt files are created mode 0600, a run directory
the tool creates is mode 0700, and the cleanup journal is created mode 0600.
"""

import importlib.util
import json
import os
import stat
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

SPEC = importlib.util.spec_from_file_location(
    "consolidate", Path(__file__).parents[1] / "consolidate.py"
)
m = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(m)

CREDENTIAL_MARKER = "credentials.txt"
DOCUMENT_MARKER = "notes.txt"


class ReceiptPermissionTests(unittest.TestCase):
    def setUp(self):
        self._umask = os.umask(0o022)
        self.identity = patch.object(m, "VOLUME_UUID", "TEST-VOLUME-UUID")
        self.identity.start()
        self.mount = patch.object(m, "validate_volume", return_value={})
        self.mount.start()
        self.tmp = tempfile.TemporaryDirectory()
        self.base = Path(self.tmp.name)
        # tempfile.mkdtemp is mode 0700. The data volume is a separate tree the
        # operator can traverse, so loosen only this scratch parent and the
        # stand-in volume. The private home below stays mode 0700.
        os.chmod(self.base, 0o755)
        self.volume = self.base / "datalake"
        self.volume.mkdir()
        os.chmod(self.volume, 0o755)
        self.run = self.volume / "migration" / "run-2020-01-01"
        self._can_drop = (
            subprocess.run(
                ["sudo", "-n", "-u", "nobody", "true"],
                capture_output=True,
                check=False,
            ).returncode
            == 0
        )

    def tearDown(self):
        self.mount.stop()
        self.identity.stop()
        self.tmp.cleanup()
        os.umask(self._umask)

    def _make_private_home(self):
        self.home = self.base / "home-alex"
        documents = self.home / "Documents"
        documents.mkdir(parents=True)
        self.notes = documents / DOCUMENT_MARKER
        self.notes.write_bytes(b"synthetic-document-2020-01-01")
        self.credential = self.home / CREDENTIAL_MARKER
        self.credential.write_bytes(b"placeholder\n")
        self.env_file = self.home / ".env"
        self.env_file.write_bytes(b"placeholder\n")
        os.chmod(self.home, 0o700)
        os.chmod(documents, 0o700)
        for path in (self.notes, self.credential, self.env_file):
            os.chmod(path, 0o600)

    def _spec(self):
        return {
            "sources": [
                {
                    "path": str(self.home),
                    "destination": "raw/example",
                    "origin": "example",
                }
            ]
        }

    def _inventory(self):
        m.scan(self._spec(), self.volume, self.run)

    def _other_account_access(self, path, marker):
        if not self._can_drop:
            return "UNAVAILABLE"
        script = (
            "import pathlib, sys\n"
            "target = pathlib.Path(sys.argv[1])\n"
            "marker = sys.argv[2]\n"
            "try:\n"
            "    body = target.read_text()\n"
            "except PermissionError:\n"
            "    print('DENIED')\n"
            "else:\n"
            "    print('READABLE' if marker in body else 'READABLE_OTHER')\n"
        )
        completed = subprocess.run(
            [
                "sudo",
                "-n",
                "-u",
                "nobody",
                sys.executable,
                "-c",
                script,
                str(path),
                marker,
            ],
            capture_output=True,
            text=True,
            check=False,
        )
        if completed.returncode != 0:
            return "UNAVAILABLE"
        return completed.stdout.strip()

    def _assert_other_account_denied(self, path, marker):
        access = self._other_account_access(path, marker)
        if access == "UNAVAILABLE":
            return
        self.assertEqual(
            access,
            "DENIED",
            f"another local account read {path.name}",
        )

    def _assert_private_file(self, path):
        mode = stat.S_IMODE(path.stat().st_mode)
        self.assertEqual(mode, 0o600, f"{path.name} mode is {mode:04o}")

    def _assert_private_dir(self, path):
        mode = stat.S_IMODE(path.stat().st_mode)
        self.assertEqual(mode, 0o700, f"{path} mode is {mode:04o}")

    def _assert_inventory_records_private_paths(self):
        manifest = json.loads((self.run / "manifest.json").read_text())
        reasons = {item["source"]: item["reason"] for item in manifest["review"]}
        self.assertIn(str(self.credential), reasons)
        self.assertIn("credential", reasons[str(self.credential)])
        self.assertIn(str(self.env_file), reasons)
        self.assertEqual(len(manifest["entries"]), 1)
        entry = manifest["entries"][0]
        self.assertEqual(entry["source"], str(self.notes))
        self.assertEqual(entry["size"], self.notes.stat().st_size)
        self.assertEqual(entry["sha256"], m.digest(self.notes))
        self.assertEqual(manifest["spec"]["sources"][0]["path"], str(self.home))
        self.assertFalse((self.volume / "raw" / "example" / CREDENTIAL_MARKER).exists())
        return manifest

    def test_new_run_directory_and_inventory_receipt_are_private(self):
        self._make_private_home()
        self._inventory()
        manifest_path = self.run / "manifest.json"
        with self.subTest("inventory records credential and document paths"):
            self._assert_inventory_records_private_paths()
        with self.subTest("credential file itself is not readable by another account"):
            self._assert_other_account_denied(self.credential, "placeholder")
        with self.subTest("run directory is mode 0700"):
            self._assert_private_dir(self.run)
        with self.subTest("manifest is mode 0600"):
            self._assert_private_file(manifest_path)
        with self.subTest("another account cannot read the manifest"):
            self._assert_other_account_denied(manifest_path, CREDENTIAL_MARKER)

    def test_inventory_receipt_is_private_when_run_directory_is_already_traversable(self):
        self._make_private_home()
        self.run.mkdir(parents=True)
        os.chmod(self.volume / "migration", 0o755)
        os.chmod(self.run, 0o755)
        self._inventory()
        manifest_path = self.run / "manifest.json"
        with self.subTest("inventory records credential and document paths"):
            self._assert_inventory_records_private_paths()
        with self.subTest("manifest is mode 0600 inside a traversable run directory"):
            self._assert_private_file(manifest_path)
        with self.subTest("another account cannot read the manifest"):
            self._assert_other_account_denied(manifest_path, CREDENTIAL_MARKER)

    def test_inventory_receipt_is_private_under_permissive_umask(self):
        os.umask(0)
        self._make_private_home()
        # Recreate the private home modes after the permissive umask, then
        # inventory with umask 0 so a fix cannot depend on the caller's umask.
        os.chmod(self.home, 0o700)
        os.chmod(self.home / "Documents", 0o700)
        for path in (self.notes, self.credential, self.env_file):
            os.chmod(path, 0o600)
        self._inventory()
        with self.subTest("run directory is mode 0700"):
            self._assert_private_dir(self.run)
        with self.subTest("manifest is mode 0600"):
            self._assert_private_file(self.run / "manifest.json")

    def test_copy_verify_cleanup_receipts_and_journal_are_private(self):
        self._make_private_home()
        self.run.mkdir(parents=True)
        os.chmod(self.volume / "migration", 0o755)
        os.chmod(self.run, 0o755)
        self._inventory()
        m.copy_entries(self.run)
        self.assertTrue(m.verify(self.run)["passed"])
        archive = self.base / "backup-blob"
        archive.write_bytes(b"verified-backup")
        m.save(
            self.run / "backup.json",
            {
                "archive": str(archive),
                "sha256": m.digest(archive),
                "restore_verified": True,
                "manifest_sha256": m.digest(self.run / "manifest.json"),
            },
        )
        for name in ("copy.json", "verification.json", "backup.json", "manifest.json"):
            with self.subTest(f"{name} is mode 0600"):
                self._assert_private_file(self.run / name)
        expected_sha = json.loads((self.run / "manifest.json").read_text())["entries"][0][
            "sha256"
        ]
        m.cleanup(self.run)
        journal = self.run / "cleanup-journal.jsonl"
        cleanup_receipt = self.run / "cleanup.json"
        self.assertFalse(self.notes.exists())
        journal_record = json.loads(journal.read_text().splitlines()[0])
        self.assertEqual(journal_record["source"], str(self.notes))
        self.assertEqual(journal_record["sha256"], expected_sha)
        deleted = json.loads(cleanup_receipt.read_text())["deleted"]
        self.assertEqual(deleted[0]["source"], str(self.notes))
        with self.subTest("cleanup journal is mode 0600"):
            self._assert_private_file(journal)
        with self.subTest("cleanup receipt is mode 0600"):
            self._assert_private_file(cleanup_receipt)
        with self.subTest("another account cannot read the cleanup journal"):
            self._assert_other_account_denied(journal, DOCUMENT_MARKER)
        with self.subTest("another account cannot read the cleanup receipt"):
            self._assert_other_account_denied(cleanup_receipt, DOCUMENT_MARKER)

    def test_backup_and_restore_receipt_written_by_save_is_private(self):
        # backup() and restore_test() both publish backup.json only through save().
        self.run.mkdir(parents=True)
        os.chmod(self.run, 0o755)
        m.save(
            self.run / "backup.json",
            {
                "archive": "backup-volume/run-2020-01-01.tar.gz.aesgcm",
                "sha256": "0" * 64,
                "keychain_service": "org.example.datalake.backup.run-2020-01-01",
                "encryption": "AES-256-GCM",
                "restore_verified": False,
            },
        )
        self._assert_private_file(self.run / "backup.json")
        self._assert_other_account_denied(self.run / "backup.json", "keychain_service")


if __name__ == "__main__":
    unittest.main()
