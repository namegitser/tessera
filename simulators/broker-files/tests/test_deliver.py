"""Spec for the delivery protocol (P05 step 5): .part -> rename -> marker last."""

from pathlib import Path

import pytest

from broker_files.deliver import deliver


class FakeSftp:
    """Records operations; can fail on the n-th put (a connection drop mid-delivery)."""

    def __init__(self, fail_on_put: int | None = None) -> None:
        self.ops: list[tuple[str, str]] = []
        self.files: set[str] = set()
        self.puts = 0
        self.fail_on_put = fail_on_put

    def put(self, localpath: str, remotepath: str) -> None:
        self.puts += 1
        if self.puts == self.fail_on_put:
            raise OSError("connection dropped")
        self.ops.append(("put", remotepath))
        self.files.add(remotepath)

    def posix_rename(self, oldpath: str, newpath: str) -> None:
        self.ops.append(("rename", newpath))
        self.files.discard(oldpath)
        self.files.add(newpath)


def _files(tmp_path: Path) -> tuple[list[Path], Path]:
    names = ["PB_ALPHA_POS_20260316.csv", "PB_ALPHA_CASH_20260316.csv", "PB_ALPHA_TXN_20260316.csv"]
    files = [tmp_path / n for n in names]
    for f in files:
        f.write_text("x\n")
    marker = tmp_path / "PB_ALPHA_20260316.done"
    marker.write_text("{}\n")
    return files, marker


def test_every_file_goes_part_then_rename_and_the_marker_is_last(tmp_path: Path) -> None:
    files, marker = _files(tmp_path)
    sftp = FakeSftp()

    deliver(sftp, files, marker)

    assert sftp.ops[0] == ("put", "upload/PB_ALPHA_POS_20260316.csv.part")
    assert sftp.ops[1] == ("rename", "upload/PB_ALPHA_POS_20260316.csv")
    assert sftp.ops[-1] == ("rename", "upload/PB_ALPHA_20260316.done")
    assert not any(f.endswith(".part") for f in sftp.files)


def test_a_drop_mid_delivery_leaves_no_marker(tmp_path: Path) -> None:
    files, marker = _files(tmp_path)
    sftp = FakeSftp(fail_on_put=2)  # the second file's upload fails

    with pytest.raises(OSError):
        deliver(sftp, files, marker)

    assert "upload/PB_ALPHA_20260316.done" not in sftp.files
    assert sftp.files == {"upload/PB_ALPHA_POS_20260316.csv"}  # complete files only, no marker
