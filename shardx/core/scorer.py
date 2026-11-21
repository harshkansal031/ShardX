import heapq
import math

from shardx.core.query_parser import And, Or, Phrase, Prefix, Term


class BM25:
    def __init__(self, k1=1.2, b=0.75):
        if k1 < 0:
            raise ValueError("k1 cannot be negative")
        if not 0 <= b <= 1:
            raise ValueError("b must be between 0 and 1")
        self.k1 = k1  # how much repeating a term helps
        self.b = b    # how much long documents are penalized

    def idf(self, doc_count, doc_freq):
        # the 1 + keeps this positive even for very common terms
        return math.log(1 + (doc_count - doc_freq + 0.5) / (doc_freq + 0.5))

    def score(self, term_freq, doc_length, idf, average_length):
        length_ratio = doc_length / average_length if average_length else 1
        norm = self.k1 * (1 - self.b + self.b * length_ratio)
        return idf * term_freq * (self.k1 + 1) / (term_freq + norm)


def scoring_parts(node):
    """Return the terms and prefixes that should add to the score.

    Anything under a NOT is skipped.
    """
    terms = []
    prefixes = []

    def visit(node):
        if isinstance(node, Term):
            terms.append(node.term)
        elif isinstance(node, Phrase):
            terms.extend(term for term, _ in node.terms)
        elif isinstance(node, Prefix):
            prefixes.append(node.prefix)
        elif isinstance(node, (And, Or)):
            for part in node.parts:
                visit(part)

    visit(node)
    # remove duplicates but keep the order, so scores are always added up in
    # the same order and come out exactly the same
    return list(dict.fromkeys(terms)), list(dict.fromkeys(prefixes))


def top_k(results, k):
    """Return the k best results, ties are sorted by document id."""
    # nsmallest uses a heap of size k, so it doesn't sort everything
    return heapq.nsmallest(k, results, key=lambda r: (-r.score, r.doc_id))
