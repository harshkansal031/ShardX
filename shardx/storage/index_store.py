import hashlib
import json
import shutil
from pathlib import Path

from shardx.core.document import Document
from shardx.core.engine import SearchEngine
from shardx.storage.files import StorageError, replace_file, to_json, write_file

FORMAT_VERSION = 2


def engine_to_data(engine):
    """Return everything in the engine as JSON data, by file name."""
    return {
        "settings.json": engine.settings(),
        "documents.json": [
            [doc.doc_id, doc.text, doc.metadata]
            for doc in engine.documents.values()
        ],
        "index.json": {
            "postings": engine.index.postings,
            "doc_lengths": engine.index.doc_lengths,
            "last_seq": engine.last_seq,
            "last_term": engine.last_term,
        },
    }


def engine_from_data(files):
    engine = SearchEngine(**files["settings.json"])
    for doc_id, text, metadata in files["documents.json"]:
        engine.documents[doc_id] = Document(doc_id, text, metadata)

    # use the saved postings so the text isn't analyzed again
    data = files["index.json"]
    engine.last_seq = data["last_seq"]
    engine.last_term = data["last_term"]
    index = engine.index
    index.postings = data["postings"]
    index.doc_lengths = data["doc_lengths"]
    index.total_tokens = sum(index.doc_lengths.values())
    index.doc_terms = {doc_id: [] for doc_id in index.doc_lengths}
    for term, docs in index.postings.items():
        for doc_id in docs:
            index.doc_terms[doc_id].append(term)

    if engine.documents.keys() != index.doc_lengths.keys():
        raise StorageError("documents and index don't match")
    return engine


class IndexStore:
    """Saves a search engine to a folder and loads it back.

    meta.json             which snapshot to use, and checksums of its files
    snapshot-3/
        settings.json     stop words and BM25 parameters
        documents.json    the original documents
        index.json        postings and document lengths
    """

    def __init__(self, path):
        self.path = Path(path)
        self.meta_path = self.path / "meta.json"

    def exists(self):
        return self.meta_path.exists()

    def create(self, **settings):
        """Create and save an empty index."""
        if self.exists():
            raise StorageError(f"there is already an index in {self.path}")
        engine = SearchEngine(**settings)
        self.save(engine)
        return engine

    def save(self, engine):
        files = engine_to_data(engine)

        # write everything to a new folder and leave the old one alone
        self.path.mkdir(parents=True, exist_ok=True)
        snapshot = self.path / f"snapshot-{self.next_number()}"
        snapshot.mkdir()
        checksums = {}
        for name, data in files.items():
            content = to_json(data)
            checksums[name] = hashlib.sha256(content).hexdigest()
            write_file(snapshot / name, content)

        # the new snapshot only counts once meta.json points to it
        replace_file(self.meta_path, to_json({
            "format_version": FORMAT_VERSION,
            "snapshot": snapshot.name,
            "checksums": checksums,
        }))

        for old in self.snapshots():
            if old != snapshot:
                shutil.rmtree(old, ignore_errors=True)

    def load(self):
        if not self.exists():
            raise StorageError(f"no index found in {self.path}")
        try:
            meta = json.loads(self.meta_path.read_bytes())
            version = meta["format_version"]
            if version != FORMAT_VERSION:
                raise StorageError(f"unsupported format version: {version}")

            files = {}
            for name in ("settings.json", "documents.json", "index.json"):
                content = (self.path / meta["snapshot"] / name).read_bytes()
                checksum = hashlib.sha256(content).hexdigest()
                if checksum != meta["checksums"][name]:
                    raise StorageError(f"{name} is corrupt")
                files[name] = json.loads(content)
            return engine_from_data(files)
        except (OSError, ValueError, KeyError, TypeError) as error:
            raise StorageError(f"can't load {self.path}: {error!r}") from error

    def delete(self):
        """Delete the index, but leave any other files in the folder."""
        if not self.exists():
            raise StorageError(f"no index found in {self.path}")
        # after this the index is gone, even if we crash before the rest
        self.meta_path.unlink()
        for snapshot in self.snapshots():
            shutil.rmtree(snapshot)
        if not any(self.path.iterdir()):
            self.path.rmdir()

    def snapshots(self):
        return [path for path in self.path.glob("snapshot-*")
                if path.is_dir() and path.name[9:].isdigit()]

    def next_number(self):
        # a crash can leave an unused snapshot, so look at all of them
        return max((int(p.name[9:]) for p in self.snapshots()), default=0) + 1
