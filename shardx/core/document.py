import json
from dataclasses import dataclass, field


@dataclass
class Document:
    doc_id: str
    text: str
    metadata: dict = field(default_factory=dict)  # stored but not searchable

    def __post_init__(self):
        if not isinstance(self.doc_id, str):
            raise TypeError("doc_id must be a string")
        if not self.doc_id.strip():
            raise ValueError("doc_id cannot be empty")
        if not isinstance(self.text, str):
            raise TypeError("text must be a string")
        if not isinstance(self.metadata, dict):
            raise TypeError("metadata must be a dict")

        # documents get saved to disk and sent between shards as JSON, so
        # find problems here. This also gives us our own copy of metadata.
        metadata = json.dumps(self.metadata, allow_nan=False, ensure_ascii=False)
        for value in (self.doc_id, self.text, metadata):
            value.encode("utf-8")  # raises an error for broken unicode
        self.metadata = json.loads(metadata)
