import json
import os
import zlib
from pathlib import Path

from shardx.storage.files import StorageError, to_json


def encode(record):
    # JSON never has a real line break in it, so each record is one line
    data = to_json(record)
    return b"%08x %s\n" % (zlib.crc32(data), data)


def decode(line):
    checksum, _, data = line.partition(b" ")
    if checksum != b"%08x" % zlib.crc32(data):
        raise StorageError("the write-ahead log is corrupt")
    return json.loads(data)


class WriteAheadLog:
    """A file with every change since the last snapshot, one per line."""

    def __init__(self, path):
        self.path = Path(path)
        content = self.path.read_bytes() if self.path.exists() else b""

        # If we crashed while writing, the last line has no line break. That
        # change was never confirmed to anyone, so it can be removed. A bad
        # line anywhere else means real damage and gives an error in decode.
        self.size = content.rfind(b"\n") + 1
        self.count = len(self.parse(content[:self.size]))
        self.broken = False

        # no buffering, so nothing is left behind in memory if a write fails
        self.file = open(self.path, "ab", buffering=0)
        if len(content) > self.size:
            self.shorten(self.size)

    def parse(self, content):
        return [decode(line) for line in content.split(b"\n")[:-1]]

    def read(self):
        return self.parse(self.path.read_bytes())

    def append(self, records):
        """Write records and wait until they are really on the disk."""
        if self.broken:
            raise StorageError("the write-ahead log can't be used anymore")
        content = b"".join(encode(record) for record in records)
        try:
            if self.file.write(content) != len(content):
                raise OSError("could not write everything, is the disk full?")
            os.fsync(self.file.fileno())
        except OSError:
            # remove what was written, or the next record would end up behind
            # half a record
            self.broken = True
            self.shorten(self.size)
            self.broken = False
            raise
        self.size += len(content)
        self.count += len(records)

    def clear(self):
        self.shorten(0)
        self.size = 0
        self.count = 0

    def shorten(self, size):
        self.file.truncate(size)
        os.fsync(self.file.fileno())

    def close(self):
        self.file.close()
