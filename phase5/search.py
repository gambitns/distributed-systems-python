"""Build 5.3 — Distributed mini-search (an Elasticsearch in miniature).

The idea in one sentence: split the index, not the query — every
index node holds a slice of an *inverted index*, and a query fans
out to all of them, merges the answers and ranks them.

    doc "the cat sat" --shard--> node 0: {"cat": {doc1: 1}, ...}
    doc "the dog sat" --shard--> node 1: {"dog": {doc2: 1}, ...}

    query "cat sat" --> fan out --> node 0 says doc1 scores 2
                                  --> node 1 says doc2 scores 1
                                  --> merge + rank: [doc1, doc2]

An *inverted index* maps each word to the documents containing
it (``term -> {doc_id: term frequency}``). That is the opposite
of a normal table, which maps each document to its words — hence
"inverted". Searching is then a dictionary lookup per word,
instead of scanning every document.

Scoring here is deliberately simple: a document's score is the
sum of the term frequencies of the query words in it (how many
times the words you asked for appear). Real systems (Lucene,
Elasticsearch) use TF-IDF / BM25, which additionally down-weight
words that appear in *every* document ("the" tells you nothing)
and normalise for document length. The fan-out / merge / rank
shape is the same either way; the scoring formula is swappable.

Failure mode — graceful degradation
-----------------------------------
If an index node dies, search does *not* fail: the query still
fans out to the live nodes and returns what they have, but the
result carries ``degraded=True`` and names the missing shards.
A missing shard means "some matching documents may be absent",
never "here are all the matches". That flag is the contract:
callers must show it (or retry, or fail loudly) rather than
silently present partial results as complete ones. Replication
(one extra copy of each shard) is what would remove the gap;
this build has none, on purpose, so the degraded path is visible.

B-tree index vs inverted index — same data, different question
--------------------------------------------------------------
Both index the same documents, but each answers one kind of
question well and the other badly:

* A *B-tree* index answers "find the document with this exact
  key / keys in this range": ``doc_id = 42``, or "all docs with
  ``created`` between Monday and Friday". It keeps keys sorted,
  so a point lookup or range scan is O(log n). It is terrible at
  "which documents contain the word 'cat'": the word is *inside*
  the document text, not a key, so the B-tree would have to scan
  every row and check.
* An *inverted index* answers "which documents contain this
  word (or these words)": ``"cat"`` -> {doc1, doc5, doc9} in
  O(1) per term. It is terrible at "give me doc 42" (it has no
  doc-id ordering) and at range queries over a field — for those
  you would build a B-tree *alongside* it, which is exactly what
  real databases do (one index per question).

Rule of thumb: B-tree = "find this row"; inverted index =
"find rows containing this word". Search engines are inverted
indexes with ranking on top; databases are B-trees (plus a few
inverted indexes for full-text search) underneath.
"""

import hashlib
import re
from dataclasses import dataclass, field

_WORD = re.compile(r"[a-z0-9]+")


def tokenize(text):
    """Lowercase words: ``"The Cat!"`` -> ``["the", "cat"]``."""
    return _WORD.findall(text.lower())


def _shard_for(doc_id, num_shards):
    """Stable shard for a document id (same hash as the log)."""
    digest = hashlib.sha256(str(doc_id).encode("utf-8")).digest()
    return int.from_bytes(digest[:8], "big") % num_shards


@dataclass
class SearchResult:
    """What a query returns: ranked doc ids, and whether it is partial.

    ``results`` is a list of ``(doc_id, score)`` sorted best-first.
    ``degraded`` is True when at least one index node was down, so
    matching documents may be missing. ``missing_shards`` names them.
    """

    results: list = field(default_factory=list)
    degraded: bool = False
    missing_shards: list = field(default_factory=list)


class InvertedIndexShard:
    """One index node: its slice of the inverted index.

    ``index`` maps ``term -> {doc_id: term frequency}`` and ``docs``
    keeps the raw text so a shard can be inspected or rebuilt.
    """

    def __init__(self, node_id):
        self.node_id = node_id
        self.alive = True
        self.index = {}   # term -> {doc_id: count}
        self.docs = {}    # doc_id -> text

    def add_document(self, doc_id, text):
        """Index one document (re-indexing replaces the old entry)."""
        if doc_id in self.docs:
            self.remove_document(doc_id)
        self.docs[doc_id] = text
        for term in tokenize(text):
            self.index.setdefault(term, {}).setdefault(doc_id, 0)
            self.index[term][doc_id] += 1

    def remove_document(self, doc_id):
        """Drop a document from this shard's index."""
        text = self.docs.pop(doc_id, None)
        if text is None:
            return
        for term in set(tokenize(text)):
            postings = self.index.get(term, {})
            postings.pop(doc_id, None)
            if not postings:
                self.index.pop(term, None)

    def search_term(self, term):
        """``{doc_id: term frequency}`` for one term ({} if absent)."""
        return dict(self.index.get(term, {}))

    def doc_count(self):
        """How many documents this shard holds."""
        return len(self.docs)


class DistributedSearch:
    """The query path: fan out to shards, merge, rank, flag gaps."""

    def __init__(self, num_shards=3):
        self.shards = [InvertedIndexShard(i) for i in range(num_shards)]

    @property
    def num_shards(self):
        return len(self.shards)

    def add_document(self, doc_id, text):
        """Route a document to its shard by hashing its id."""
        shard = self.shards[_shard_for(doc_id, self.num_shards)]
        if not shard.alive:
            raise RuntimeError(
                f"shard {shard.node_id} is down; document {doc_id!r} "
                "has nowhere to go (no replication in this build)")
        shard.add_document(doc_id, text)
        return shard.node_id

    def kill_node(self, node_id):
        """Simulate an index node dying (its documents are unreachable)."""
        self.shards[node_id].alive = False

    def revive_node(self, node_id):
        """Bring a node back. Its index survived (in-memory here)."""
        self.shards[node_id].alive = True

    def search(self, query, top_n=10):
        """Fan out, merge scores, rank best-first.

        Returns a :class:`SearchResult`. A dead shard contributes
        nothing but sets ``degraded=True`` and is named in
        ``missing_shards`` — the search degrades instead of failing.
        """
        scores = {}
        missing = []
        for shard in self.shards:
            if not shard.alive:
                missing.append(shard.node_id)
                continue
            for term in tokenize(query):
                for doc_id, tf in shard.search_term(term).items():
                    scores[doc_id] = scores.get(doc_id, 0) + tf
        ranked = sorted(scores.items(), key=lambda kv: (-kv[1], kv[0]))
        return SearchResult(
            results=ranked[:top_n],
            degraded=bool(missing),
            missing_shards=missing,
        )
