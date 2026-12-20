"""Release packaging preserves hosts and pins all platforms to one source."""

import importlib.util
import io
import json
import tarfile
import tempfile
import unittest
from pathlib import Path

SPEC = importlib.util.spec_from_file_location(
    "journaling_release", Path(__file__).parents[1] / "journaling-release.py"
)
assert SPEC is not None and SPEC.loader is not None
release = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(release)


def read_member(bundle, name):
    stream = bundle.extractfile(name)
    assert stream is not None
    with stream:
        return stream.read()


class ReleaseTests(unittest.TestCase):
    def test_python_project_matches_release_config(self):
        release.check_python_project(
            json.loads((release.ROOT / "journaling-release.json").read_text())
        )

    def test_python_project_rejects_stale_version(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "pyproject.toml").write_text(
                '[project]\nversion = "3.281.0.post1"\n'
                'dependencies = ["pulumi==3.281.0"]\n'
            )
            with self.assertRaises(ValueError):
                release.check_python_project(
                    {"pythonVersion": "3.282.0.post1", "upstreamVersion": "3.282.0"},
                    root,
                )

    def test_asset_name_has_no_plus(self):
        self.assertEqual(
            release.asset_name("3.274.1+journaling.1", "linux-arm64"),
            "pulumi-journaling-v3.274.1-journaling.1-linux-arm64.tar.gz",
        )

    def test_repack_replaces_only_cli_and_adds_provenance(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source = root / "upstream.tar.gz"
            with tarfile.open(source, "w:gz") as bundle:
                for name, data in {
                    "pulumi/pulumi": b"stock",
                    "pulumi/pulumi-language-python": b"matching-host",
                }.items():
                    entry = tarfile.TarInfo(name)
                    entry.mode = 0o755
                    entry.size = len(data)
                    bundle.addfile(entry, io.BytesIO(data))
            binary = root / "pulumi"
            binary.write_bytes(b"fork")
            target = root / "fork.tar.gz"
            release.repack(source, binary, target, {"sourceCommit": "a" * 40})
            with tarfile.open(target) as bundle:
                self.assertEqual(read_member(bundle, "pulumi/pulumi"), b"fork")
                self.assertEqual(
                    read_member(bundle, "pulumi/pulumi-language-python"),
                    b"matching-host",
                )
                self.assertEqual(
                    json.loads(
                        read_member(bundle, "pulumi/journaling-provenance.json")
                    )["sourceCommit"],
                    "a" * 40,
                )
            second = root / "second.tar.gz"
            release.repack(source, binary, second, {"sourceCommit": "a" * 40})
            self.assertEqual(release.digest(target), release.digest(second))

    def test_merge_requires_every_platform_and_identical_source(self):
        platforms = json.loads((release.ROOT / "journaling-release.json").read_text())[
            "upstreamArchives"
        ]
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            for platform in platforms:
                document = {
                    "schemaVersion": 1,
                    "repository": "ebrake/pulumi-journaling",
                    "version": "test",
                    "upstreamVersion": "base",
                    "sourceCommit": "a" * 40,
                    "artifacts": {platform: {"sha256": "b" * 64}},
                }
                (root / f"manifest-{platform}.json").write_text(json.dumps(document))
            release.merge(root)
            self.assertEqual(
                set(json.loads((root / "pulumi-cli.json").read_text())["artifacts"]),
                set(platforms),
            )
            bad = root / f"manifest-{next(iter(platforms))}.json"
            document = json.loads(bad.read_text())
            document["sourceCommit"] = "different"
            bad.write_text(json.dumps(document))
            with self.assertRaisesRegex(ValueError, "provenance"):
                release.merge(root)


if __name__ == "__main__":
    unittest.main()
