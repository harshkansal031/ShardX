import json
import os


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
