from dataclasses import dataclass, field


@dataclass
class SearchResult:
    doc_id: str
    score: float
    text: str = ""
    metadata: dict = field(default_factory=dict)
