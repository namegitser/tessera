"""Deliver files to the counterparty's SFTP drop like a real broker (P05 step 5; deep dive §5).

1. upload each file as NAME.part;
2. posix_rename it to NAME: atomic on the server, so a reader never sees a half-written file under
   its final name;
3. upload the .done marker LAST (same two steps). The ingest side acts only on a marker.
A failure anywhere leaves at most .part files and never a marker, so nothing half-delivered is read.
"""

from pathlib import Path
from typing import Protocol


class SftpLike(Protocol):
    def put(self, localpath: str, remotepath: str) -> object: ...

    def posix_rename(self, oldpath: str, newpath: str) -> None: ...


def deliver(
    sftp: SftpLike, files: list[Path], marker: Path, remote_dir: str = "upload"
) -> list[str]:
    """Upload the files, then the marker; returns the final remote names in upload order."""
    done = []
    for path in [*files, marker]:  # the marker strictly last
        final = f"{remote_dir}/{path.name}"
        sftp.put(str(path), final + ".part")
        sftp.posix_rename(final + ".part", final)
        done.append(final)
    return done


def connect(host: str, port: int, user: str, key_file: Path):  # type: ignore[no-untyped-def]
    """A paramiko SFTP session with key authentication (keys in .secrets/sftp/, git-ignored)."""
    import paramiko

    transport = paramiko.Transport((host, port))
    transport.connect(username=user, pkey=paramiko.Ed25519Key.from_private_key_file(str(key_file)))
    return paramiko.SFTPClient.from_transport(transport)
