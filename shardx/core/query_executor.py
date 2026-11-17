from shardx.core.query_parser import And, Not, Or, Phrase, Prefix, Term


def execute(node, index):
    """Return the set of ids of the documents that match the query."""
    if isinstance(node, Term):
        return set(index.get_postings(node.term))
    if isinstance(node, Phrase):
        return match_phrase(node, index)
    if isinstance(node, Prefix):
        return match_prefix(node, index)
    if isinstance(node, And):
        return match_and(node, index)
    if isinstance(node, Or):
        result = set()
        for part in node.parts:
            result |= execute(part, index)
        return result
    if isinstance(node, Not):
        return set(index.doc_lengths) - execute(node.part, index)
    raise TypeError(f"unknown query node: {node}")


def match_and(node, index):
    # for "a NOT b" it's faster to remove b from a than to first find every
    # document without b
    include = [part for part in node.parts if not isinstance(part, Not)]
    exclude = [part.part for part in node.parts if isinstance(part, Not)]

    if include:
        result = set.intersection(*[execute(part, index) for part in include])
    else:
        result = set(index.doc_lengths)
    for part in exclude:
        result -= execute(part, index)
    return result


def match_prefix(node, index):
    result = set()
    for term in index.postings:
        if term.startswith(node.prefix):
            result.update(index.get_postings(term))
    return result


def match_phrase(node, index):
    # only documents with all the terms can have the phrase
    postings = [index.get_postings(term) for term, _ in node.terms]
    candidates = set(min(postings, key=len))
    for docs in postings:
        candidates.intersection_update(docs)

    result = set()
    for doc_id in candidates:
        # subtracting the offset gives where the phrase would have to start,
        # so the phrase is there if all terms agree on a start
        starts = None
        for (_, offset), docs in zip(node.terms, postings):
            term_starts = {position - offset for position in docs[doc_id]}
            starts = term_starts if starts is None else starts & term_starts
        if starts:
            result.add(doc_id)
    return result
