import hashlib


def stable_hash(text):
    # python's hash() gives different values every time python starts
    digest = hashlib.sha256(text.encode("utf-8")).digest()
    return int.from_bytes(digest[:8], "big")
