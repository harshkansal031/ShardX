import json
import os
import time


class StorageError(Exception):
    pass


def to_json(data):
    return json.dumps(data).encode("utf-8")


def write_file(path, content):
    with open(path, "wb") as f:
        f.write(content)
        # make sure it is really on the disk and not only in a buffer
        f.flush()
        os.fsync(f.fileno())


def replace_file(path, content):
    """Write a file so that a crash leaves the old or new one, never half."""
    temp_path = path.with_name(path.name + ".tmp")
    write_file(temp_path, content)
    os.replace(temp_path, path)


class FolderLock:
    """Stops two processes from using the same folder.

    The system removes the lock when the process ends, even after a crash.
    """

    def __init__(self, path, wait=5.0):
        self.file = open(path, "ab")
        deadline = time.monotonic() + wait
        while True:
            try:
                self.lock()
                return
            except OSError:
                if time.monotonic() > deadline:
                    self.file.close()
                    raise StorageError(
                        f"{path.parent} is used by another process") from None
                time.sleep(0.05)

    def lock(self):
        if os.name == "nt":
            import msvcrt
            self.file.seek(0)
            msvcrt.locking(self.file.fileno(), msvcrt.LK_NBLCK, 1)
        else:
            import fcntl
            fcntl.flock(self.file, fcntl.LOCK_EX | fcntl.LOCK_NB)

    def release(self):
        self.file.close()
