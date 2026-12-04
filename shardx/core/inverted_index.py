from bisect import bisect_left

from shardx.core.analyzer import Analyzer


class InvertedIndex:
    def __init__(self, analyzer=None):
        self.analyzer = analyzer or Analyzer()
        self.postings = {}     # term -> {doc_id: [positions]}
        self.doc_terms = {}    # doc_id -> list of its terms, used for deleting
        self.doc_lengths = {}  # doc_id -> number of tokens
        self.total_tokens = 0
        self.sorted_terms = None  # made when a prefix search needs it

    def add(self, doc):
        if doc.doc_id in self.doc_lengths:
            raise ValueError(f"document {doc.doc_id} already exists")
        self._insert(doc.doc_id, self.analyzer.analyze(doc.text))

    def update(self, doc):
        """Replace a document, or add it if it doesn't exist."""
        # analyze first, so if it fails the old version is still there
        tokens = self.analyzer.analyze(doc.text)
        self.delete(doc.doc_id)
        self._insert(doc.doc_id, tokens)

    def _insert(self, doc_id, tokens):
        positions = {}
        for term, position in tokens:
            positions.setdefault(term, []).append(position)

        for term in positions:
            if term not in self.postings:
                self.postings[term] = {}
                self.sorted_terms = None
            self.postings[term][doc_id] = positions[term]

        self.doc_terms[doc_id] = list(positions)
        self.doc_lengths[doc_id] = len(tokens)
        self.total_tokens += len(tokens)

    def delete(self, doc_id):
        """Return True if the document was deleted, False if not found."""
        if doc_id not in self.doc_lengths:
            return False

        for term in self.doc_terms.pop(doc_id):
            del self.postings[term][doc_id]
            # don't keep terms that no document uses anymore
            if not self.postings[term]:
                del self.postings[term]
                self.sorted_terms = None

        self.total_tokens -= self.doc_lengths.pop(doc_id)
        return True

    # the methods below expect a term that is already analyzed

    def get_postings(self, term):
        """Return {doc_id: [positions]}. Callers should not modify it."""
        return self.postings.get(term, {})

    def has_term(self, term):
        return term in self.postings

    def term_frequency(self, term, doc_id):
        return len(self.get_postings(term).get(doc_id, []))

    def document_frequency(self, term):
        return len(self.get_postings(term))

    def docs_with_prefix(self, prefix):
        """Return ids of documents with a term that starts with prefix."""
        if self.sorted_terms is None:
            self.sorted_terms = sorted(self.postings)

        # in a sorted list all terms with the same prefix are together
        result = set()
        i = bisect_left(self.sorted_terms, prefix)
        while (i < len(self.sorted_terms)
                and self.sorted_terms[i].startswith(prefix)):
            result.update(self.postings[self.sorted_terms[i]])
            i += 1
        return result

    def stats(self):
        doc_count = len(self.doc_lengths)
        average = self.total_tokens / doc_count if doc_count else 0
        return {
            "doc_count": doc_count,
            "term_count": len(self.postings),
            "total_tokens": self.total_tokens,
            "average_doc_length": average,
        }
