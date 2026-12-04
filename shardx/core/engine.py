from shardx.core.analyzer import Analyzer
from shardx.core.document import Document
from shardx.core.inverted_index import InvertedIndex
from shardx.core.query_executor import execute
from shardx.core.query_parser import parse_query
from shardx.core.result import SearchResult
from shardx.core.scorer import BM25, scoring_parts, top_k


class SearchEngine:
    """A complete search engine for one machine, everything is in memory."""

    def __init__(self, stop_words=None, k1=1.2, b=0.75):
        self.index = InvertedIndex(Analyzer(stop_words))
        self.bm25 = BM25(k1, b)
        self.documents = {}
        # the last change that was applied, used by the write-ahead log
        self.last_seq = 0
        self.last_term = 0

    def settings(self):
        return {
            "stop_words": sorted(self.index.analyzer.stop_words),
            "k1": self.bm25.k1,
            "b": self.bm25.b,
        }

    def add(self, doc):
        doc = Document(doc.doc_id, doc.text, doc.metadata)  # our own copy
        self.index.add(doc)
        self.documents[doc.doc_id] = doc

    def update(self, doc):
        """Replace a document, or add it if it doesn't exist."""
        doc = Document(doc.doc_id, doc.text, doc.metadata)
        self.index.update(doc)
        self.documents[doc.doc_id] = doc

    def delete(self, doc_id):
        self.documents.pop(doc_id, None)
        return self.index.delete(doc_id)

    def get(self, doc_id):
        return self.documents.get(doc_id)

    def query_stats(self, query):
        """Return the numbers BM25 needs to score this query."""
        node = parse_query(query, self.index.analyzer)
        terms, _ = scoring_parts(node)
        return {
            "doc_count": len(self.documents),
            "total_tokens": self.index.total_tokens,
            "doc_freqs": {t: self.index.document_frequency(t) for t in terms},
        }

    def search(self, query, k=10, stats=None):
        """Return the k best results.

        stats can be passed in to score with numbers from a bigger collection
        than this one, which is needed when there are many shards.
        """
        if k < 1:
            raise ValueError("k must be at least 1")
        node = parse_query(query, self.index.analyzer)
        if node is None:
            return []
        if stats is None:
            stats = self.query_stats(query)

        scores = self.score(node, execute(node, self.index), stats)
        results = (SearchResult(doc_id, scores[doc_id]) for doc_id in scores)
        best = top_k(results, k)
        # only load the documents we actually return
        for result in best:
            doc = self.documents[result.doc_id]
            result.text = doc.text
            result.metadata = doc.metadata
        return best

    def score(self, node, matches, stats):
        scores = {doc_id: 0.0 for doc_id in matches}
        terms, prefixes = scoring_parts(node)
        doc_count = stats["doc_count"]
        average = stats["total_tokens"] / doc_count if doc_count else 0

        for term in terms:
            postings = self.index.get_postings(term)
            idf = self.bm25.idf(doc_count, stats["doc_freqs"].get(term, 0))
            # go through the smaller one, that helps when a common word is
            # combined with a rare one
            smaller, larger = sorted((postings, scores), key=len)
            for doc_id in smaller:
                if doc_id in larger:
                    length = self.index.doc_lengths[doc_id]
                    scores[doc_id] += self.bm25.score(
                        len(postings[doc_id]), length, idf, average)

        # every document that matches a prefix gets the same extra score
        for prefix in prefixes:
            for doc_id in self.index.docs_with_prefix(prefix):
                if doc_id in scores:
                    scores[doc_id] += 1.0
        return scores
