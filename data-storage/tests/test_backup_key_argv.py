"""The backup key must not be recoverable from a process argument vector.

`backup` asks macOS `security add-generic-password` to store a new AES-256-GCM
key the first time a run's keychain item is missing. The real tool copies the
`-w` argument into the keychain item (`keychain_add_generic_password` in
SecurityTool `keychain_add.c`). Desktop `/bin/ps` is installed setuid-root and
prints every argument of that process (`adv_cmds` `install-ps.sh` mode 4755,
`print.c` `getproclline` via `KERN_PROCARGS2`). These tests run `backup` and
read the child argument vector from the kernel (`/proc/<pid>/cmdline`, the
same argv strings `ps` prints) while that process is alive.

A passing run still produces an archive that decrypts with the stored key.
It fails while any observed argument is that key.
"""

import importlib.util
import io
import json
import os
import stat
import sys
import tarfile
import tempfile
import threading
import unittest
from pathlib import Path
from unittest.mock import patch

from cryptography.hazmat.primitives.ciphers import Cipher, algorithms, modes

SPEC = importlib.util.spec_from_file_location(
    "consolidate_backup_argv", Path(__file__).parents[1] / "consolidate.py"
)
m = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(m)

BACKUP_MOUNT = Path("/Volumes/edicot300")
PAYLOAD = b"synthetic-backup-payload"
# Hold the child long enough for an observer to read its kernel argument vector.
OBSERVE_SECONDS = "0.4"

# Implements the password placement read from SecurityTool keychain_add.c:
# `-w`/`-p` optarg is the stored password. Also accepts the password on stdin
# when those options are absent, which is the non-argv write the fix can use.
SECURITY_STUB = r"""#!/usr/bin/env python3
import json, os, sys, time
from pathlib import Path

store = Path(os.environ["BACKUP_KEY_ARGV_STORE"])
argv = [part.decode("utf-8", "surrogateescape") for part in Path("/proc/self/cmdline").read_bytes().split(b"\0") if part]
log = Path(os.environ["BACKUP_KEY_ARGV_LOG"])
with log.open("a") as handle:
    handle.write(json.dumps(argv) + "\n")
    handle.flush()
    os.fsync(handle.fileno())
time.sleep(float(os.environ.get("BACKUP_KEY_ARGV_OBSERVE_SECONDS", "0")))

def take(flag):
    if flag in argv:
        index = argv.index(flag)
        if index + 1 < len(argv):
            return argv[index + 1]
    prefix = flag
    for arg in argv:
        if arg.startswith(prefix) and len(arg) > len(prefix):
            return arg[len(prefix):]
    return None

command = ""
for arg in argv:
    if arg in ("find-generic-password", "add-generic-password"):
        command = arg
        break
account = take("-a")
service = take("-s")
if command == "find-generic-password":
    items = json.loads(store.read_text()) if store.exists() else {}
    if not service or service not in items:
        sys.exit(44)
    if "-w" in argv or "-g" in argv:
        sys.stdout.write(items[service] + "\n")
    sys.exit(0)
if command == "add-generic-password":
    password = take("-w")
    if password is None:
        password = take("-p")
    if password is None:
        password = sys.stdin.read()
        if password.endswith("\n"):
            password = password[:-1]
    if not service or password is None:
        sys.exit(2)
    items = json.loads(store.read_text()) if store.exists() else {}
    items[service] = password
    store.write_text(json.dumps(items))
    sys.exit(0)
sys.exit(2)
"""


def _decrypt(archive, key):
    data = Path(archive).read_bytes()
    if not data.startswith(m.MAGIC) or len(key) != 32:
        return None
    nonce = data[len(m.MAGIC) : len(m.MAGIC) + 12]
    tag = data[-16:]
    ciphertext = data[len(m.MAGIC) + 12 : -16]
    if len(nonce) != 12 or len(tag) != 16:
        return None
    try:
        decryptor = Cipher(algorithms.AES(key), modes.GCM(nonce, tag)).decryptor()
        decryptor.authenticate_additional_data(m.MAGIC)
        return decryptor.update(ciphertext) + decryptor.finalize()
    except Exception:
        return None


def _candidate_keys(token):
    raw = token.encode("utf-8", "surrogateescape")
    yield raw
    hexdigits = set("0123456789abcdefABCDEF")
    if len(token) == 64 and all(char in hexdigits for char in token):
        yield bytes.fromhex(token)
    for flag in ("-w", "-p", "-X"):
        if token.startswith(flag) and len(token) > len(flag):
            yield from _candidate_keys(token[len(flag) :])


def _argument_decrypts(archive, command_lines):
    for cmdline in command_lines:
        parts = [
            part.decode("utf-8", "surrogateescape")
            for part in cmdline.split(b"\0")
            if part
        ]
        # ps getproclline joins those argument strings with spaces.
        tokens = list(parts)
        tokens.extend(" ".join(parts).split(" "))
        seen = set()
        for token in tokens:
            if token in seen:
                continue
            seen.add(token)
            for key in _candidate_keys(token):
                plain = _decrypt(archive, key)
                if plain is None:
                    continue
                try:
                    with tarfile.open(fileobj=io.BytesIO(plain), mode="r:gz") as bundle:
                        member = bundle.extractfile("raw/test/one")
                        if member is not None and member.read() == PAYLOAD:
                            return True
                except Exception:
                    continue
    return False


class BackupKeyArgumentTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.base = Path(self.tmp.name)
        self.root = self.base / "target"
        self.root.mkdir()
        self.run = self.root / "migration" / "example-run"
        self.src = self.base / "source"
        self.src.mkdir()
        (self.src / "one").write_bytes(PAYLOAD)
        self.store = self.base / "keychain.json"
        self.argv_log = self.base / "argv.jsonl"
        bindir = self.base / "bin"
        bindir.mkdir()
        security = bindir / "security"
        security.write_text(SECURITY_STUB)
        security.chmod(security.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)
        self._old_path = os.environ.get("PATH", "")
        self._old_env = {
            name: os.environ.get(name)
            for name in (
                "BACKUP_KEY_ARGV_STORE",
                "BACKUP_KEY_ARGV_LOG",
                "BACKUP_KEY_ARGV_OBSERVE_SECONDS",
            )
        }
        os.environ["PATH"] = str(bindir) + os.pathsep + self._old_path
        os.environ["BACKUP_KEY_ARGV_STORE"] = str(self.store)
        os.environ["BACKUP_KEY_ARGV_LOG"] = str(self.argv_log)
        os.environ["BACKUP_KEY_ARGV_OBSERVE_SECONDS"] = OBSERVE_SECONDS
        self.identity = patch.object(m, "VOLUME_UUID", "TEST-VOLUME-UUID")
        self.mount = patch.object(m, "validate_volume", return_value={})
        self.volume = patch.object(
            m,
            "volume_info",
            return_value={
                "MountPoint": str(BACKUP_MOUNT),
                "VolumeUUID": "TEST-BACKUP-VOLUME",
            },
        )
        self.identity.start()
        self.mount.start()
        self.volume.start()
        self.archives = []
        self.observed = []
        self._seen = set()
        self._stop = threading.Event()
        self._watcher = threading.Thread(target=self._watch_proc, daemon=True)
        self._watcher.start()

    def tearDown(self):
        self._stop.set()
        self._watcher.join(timeout=2)
        self.volume.stop()
        self.mount.stop()
        self.identity.stop()
        os.environ["PATH"] = self._old_path
        for name, value in self._old_env.items():
            if value is None:
                os.environ.pop(name, None)
            else:
                os.environ[name] = value
        for archive in self.archives:
            archive.unlink(missing_ok=True)
            partial = archive.with_suffix(archive.suffix + ".part")
            partial.unlink(missing_ok=True)
        self.tmp.cleanup()

    def _watch_proc(self):
        while not self._stop.is_set():
            proc = Path("/proc")
            try:
                entries = list(proc.iterdir())
            except OSError:
                entries = []
            for entry in entries:
                if not entry.name.isdigit():
                    continue
                try:
                    raw = (entry / "cmdline").read_bytes()
                except OSError:
                    continue
                if b"generic-password" not in raw or raw in self._seen:
                    continue
                self._seen.add(raw)
                self.observed.append(raw)
            self._stop.wait(0.01)

    def _prepare_run(self):
        m.scan(
            {
                "sources": [
                    {
                        "path": str(self.src),
                        "destination": "raw/test",
                        "origin": "example",
                    }
                ]
            },
            self.root,
            self.run,
        )
        m.copy_entries(self.run)
        receipt = m.verify(self.run)
        self.assertTrue(receipt["passed"])

    def _command_lines(self):
        lines = list(self.observed)
        if self.argv_log.exists():
            for row in self.argv_log.read_text().splitlines():
                argv = json.loads(row)
                raw = b"\0".join(part.encode("utf-8", "surrogateescape") for part in argv) + b"\0"
                if raw not in lines:
                    lines.append(raw)
        return lines

    def _run_backup(self, name):
        destination = BACKUP_MOUNT / "Backups" / "Datalake" / f"{self.base.name}-{name}"
        self.archives.append(destination)
        with patch.object(
            sys,
            "argv",
            ["consolidate.py", "backup", "--run", str(self.run), "--backup", str(destination)],
        ):
            m.main()
        self.assertTrue(destination.is_file())
        return destination

    def _stored_password(self):
        service = "org.moer.datalake.backup." + self.run.name
        items = json.loads(self.store.read_text())
        self.assertIn(service, items)
        return items[service]

    def _assert_archive_opens_with_stored_key_only(self, archive):
        self._stop.set()
        self._watcher.join(timeout=2)
        stored = self._stored_password()
        self.assertEqual(len(stored), 64)
        plain = _decrypt(archive, bytes.fromhex(stored))
        self.assertIsNotNone(plain, "stored key did not decrypt the backup")
        # Only argument vectors read from /proc while the child was running count.
        # The child also appends that same vector to a log; require the external read.
        self.assertTrue(
            self.observed,
            "kernel argument vector of the security process was not observed",
        )
        self.assertFalse(
            _argument_decrypts(archive, self.observed),
            "a process argument decrypted the backup archive",
        )

    def test_new_keychain_item_keeps_backup_key_out_of_process_arguments(self):
        self._prepare_run()
        archive = self._run_backup("example-run.tar.gz.aesgcm")
        self._assert_archive_opens_with_stored_key_only(archive)
        receipt = json.loads((self.run / "backup.json").read_text())
        self.assertTrue(receipt["restore_verified"])
        self.assertEqual(receipt["encryption"], "AES-256-GCM")

    def test_existing_keychain_item_is_not_passed_in_process_arguments(self):
        self._prepare_run()
        service = "org.moer.datalake.backup." + self.run.name
        placeholder = "11" * 32
        self.store.write_text(json.dumps({service: placeholder}))
        archive = self._run_backup("example-run-existing.tar.gz.aesgcm")
        self.assertEqual(self._stored_password(), placeholder)
        self._assert_archive_opens_with_stored_key_only(archive)
        add_lines = [
            line for line in self._command_lines() if b"add-generic-password" in line
        ]
        self.assertEqual(add_lines, [])


if __name__ == "__main__":
    unittest.main()
