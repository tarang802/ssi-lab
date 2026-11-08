"""Exact dependency graph of a committed history.

Nodes are committed transactions. Edges follow Adya's direct
dependencies, with versions ordered by commit:

* ``ww``: Ti installed a version of k and Tj installed the next one.
* ``wr``: Tj read a version of k that Ti installed.
* ``rw``: Ti read a version of k (or saw k absent in a scanned range) and Tj
  installed the next version of k.

A history is conflict-serializable exactly when this graph is acyclic.
That is a slightly stronger requirement than the oracle's view
serializability, since blind writes can make a view-serializable history
cyclic. Unlike the oracle, this check works on any number of transactions.
Its job is to tell whether SSI's aborts were necessary.
"""

from __future__ import annotations

from dataclasses import dataclass, field

from .history import History, Read, Scan

INITIAL = 0  # writer id of versions present before any transaction ran


@dataclass
class DependencyGraph:
    nodes: list[int]
    edges: dict[tuple[int, int], set[str]] = field(default_factory=dict)

    def add(self, src: int, dst: int, kind: str) -> None:
        if src != dst:
            self.edges.setdefault((src, dst), set()).add(kind)

    def successors(self, node: int) -> list[int]:
        return [dst for (src, dst) in self.edges if src == node]

    def find_cycle(self) -> list[int] | None:
        """A list of transaction ids forming a cycle, or None."""
        adjacency: dict[int, list[int]] = {n: [] for n in self.nodes}
        for src, dst in self.edges:
            adjacency.setdefault(src, []).append(dst)
        white, grey, black = 0, 1, 2
        color = {n: white for n in adjacency}
        stack: list[int] = []

        def visit(node: int) -> list[int] | None:
            color[node] = grey
            stack.append(node)
            for nxt in adjacency.get(node, ()):
                if color.get(nxt, white) == grey:
                    return stack[stack.index(nxt):]
                if color.get(nxt, white) == white:
                    found = visit(nxt)
                    if found:
                        return found
            stack.pop()
            color[node] = black
            return None

        for node in sorted(adjacency):
            if color[node] == white:
                found = visit(node)
                if found:
                    return found
        return None

    @property
    def acyclic(self) -> bool:
        return self.find_cycle() is None


def build(history: History) -> DependencyGraph:
    txns = history.committed()
    graph = DependencyGraph([t.id for t in txns])

    # Version order per key: the initial version (if any), then committed writers.
    order: dict[str, list[int]] = {key: [INITIAL] for key in history.initial}
    for txn in txns:
        for key in txn.writes:
            order.setdefault(key, []).append(txn.id)

    def next_writer(key: str, observed: int | None) -> int | None:
        chain = order.get(key, [])
        if observed is None:  # key was absent: the next version is the first one
            return chain[0] if chain and chain[0] != INITIAL else None
        if observed not in chain:
            return None
        i = chain.index(observed)
        return chain[i + 1] if i + 1 < len(chain) else None

    for txn in txns:
        for key in txn.writes:
            chain = order[key]
            i = chain.index(txn.id)
            if i > 0 and chain[i - 1] != INITIAL:
                graph.add(chain[i - 1], txn.id, "ww")
        for op in txn.ops:
            if isinstance(op, Read):
                _read_edges(graph, txn.id, op.key, op.writer, next_writer)
            elif isinstance(op, Scan):
                for key in order:
                    if key in op.rng:
                        _read_edges(graph, txn.id, key, op.writers.get(key), next_writer)
    return graph


def _read_edges(graph, reader, key, writer, next_writer) -> None:
    if writer == reader:
        return  # read its own write
    if writer not in (None, INITIAL):
        graph.add(writer, reader, "wr")
    nxt = next_writer(key, writer)
    if nxt is not None:
        graph.add(reader, nxt, "rw")


def is_conflict_serializable(history: History) -> bool:
    return build(history).acyclic
