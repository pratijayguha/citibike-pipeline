import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "ingest"))
from gbfs_parse import ANY_FILE_RE  # noqa: E402
from load_gcs_to_bq import _download  # noqa: E402


class FakeBucket:
    def blob(self, name):
        self.name = name
        return self

    def download_to_filename(self, path):
        Path(path).write_text(self.name)


def test_same_second_files_from_both_feeds_do_not_clash(tmp_path):
    f = "station_status_20261217T080030Z.json.gz"
    day = "raw/gbfs/station_status/dt=2026-12-17"
    names = [f"{day}/{f}", f"{day}/source=pc/{f}"]
    paths = [_download(FakeBucket(), n, tmp_path) for n in names]
    assert [p.read_text() for p in paths] == names
    assert all(ANY_FILE_RE.match(p.name) for p in paths)  # parsers match on the base name
