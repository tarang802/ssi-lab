"""Run every experiment and write results/benchmarks.md.

    python benchmarks/run.py                    # engine only
    SSILAB_PG_DSN=postgresql://... python benchmarks/run.py   # plus PostgreSQL
"""

from __future__ import annotations

import os
import platform
import random
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))

from workload import run_engine, run_postgres  # noqa: E402

from ssilab import Database, graph, run  # noqa: E402
from ssilab.schedules import DEFAULT_INITIAL, generate  # noqa: E402

HOT_SHARES = [0.0, 0.25, 0.5, 0.75, 0.9]
CAPS = [None, 32, 16, 8, 4, 2, 1]


def contention(dsn: str | None) -> list[str]:
    lines = [
        "## Abort rate and throughput against contention",
        "",
        "8 concurrent transactions; each reads two of 50 keys and increments the first. "
        "`hot` is the probability that a key is drawn from a 2-key hot set. Engine: 2,000 commits "
        "per cell, driven by the seeded single-thread scheduler, so its throughput is the Python "
        "engine's own speed. PostgreSQL: 8 threads for 5 s per cell.",
        "",
        "| System | Level | hot | abort rate | retries/commit | ww aborts | SSI aborts | commits/s |",
        "|---|---|---|---|---|---|---|---|",
    ]
    for level, pg_level in (("snapshot", "REPEATABLE READ"), ("serializable", "SERIALIZABLE")):
        for hot in HOT_SHARES:
            r = run_engine(level, hot)
            lines.append(
                f"| engine | {level} | {hot:.2f} | {r.abort_rate:.1%} | {r.retries_per_commit:.2f} | "
                f"{r.write_conflicts} | {r.serialization_failures} | {r.throughput:,.0f} |"
            )
        if dsn:
            for hot in HOT_SHARES:
                r = run_postgres(dsn, level, hot)
                lines.append(
                    f"| PostgreSQL | {pg_level} | {hot:.2f} | {r.abort_rate:.1%} | {r.retries_per_commit:.2f} | "
                    f"{r.write_conflicts} | {r.serialization_failures} | {r.throughput:,.0f} |"
                )
    return lines


def false_positives(samples: int = 3000) -> list[str]:
    """Run each random schedule at both levels and compare with the exact graph.

    An SSI abort is counted as a false positive when the same schedule under
    plain snapshot isolation commits a conflict-serializable history, so the
    abort prevented nothing.
    """
    rng = random.Random(2024)
    rows = []
    for n_txns in (3, 4, 6):
        ssi_aborts = needless = schedules_with_abort = needless_schedules = cyclic = 0
        for _ in range(samples):
            steps = generate(rng, n_txns=n_txns, max_ops=4)
            si = Database("snapshot", DEFAULT_INITIAL)
            run(steps, si)
            ssi = Database("serializable", DEFAULT_INITIAL)
            run(steps, ssi)
            si_ok = graph.is_conflict_serializable(si.history)
            cyclic += not si_ok
            n = ssi.stats.serialization_failures
            ssi_aborts += n
            if n:
                schedules_with_abort += 1
                if si_ok:
                    needless += n
                    needless_schedules += 1
        rate = needless / ssi_aborts if ssi_aborts else 0.0
        rows.append(
            f"| {n_txns} | {samples} | {cyclic} | {schedules_with_abort} | {ssi_aborts} | {needless} | {rate:.1%} |"
        )
    return [
        "## SSI false positives against the exact dependency graph",
        "",
        "Random schedules over 4 keys (gets, puts, range scans). Each schedule runs under snapshot "
        "isolation and under SSI. An SSI abort counts as a false positive when the snapshot-isolation "
        "run of the same schedule produced an acyclic dependency graph, so nothing needed preventing.",
        "",
        "| txns/schedule | schedules | SI cyclic | schedules with SSI abort | SSI aborts | false positives | FP rate |",
        "|---|---|---|---|---|---|---|",
        *rows,
    ]


def siread_cap() -> list[str]:
    lines = [
        "## SIREAD records against the cap",
        "",
        "SSI, 8 concurrent transactions, each reading 8 of 50 keys (one group, `k:`) and incrementing "
        "the first, hot share 0.25. A cap coarsens a transaction's key records into one group record, "
        "then one relation-wide record.",
        "",
        "| cap | peak SIREAD records | serialization failures | abort rate | retries/commit |",
        "|---|---|---|---|---|",
    ]
    for cap in CAPS:
        r = run_engine("serializable", 0.25, siread_cap=cap, reads=8)
        lines.append(
            f"| {cap if cap is not None else 'none'} | {r.peak_siread} | {r.serialization_failures} | "
            f"{r.abort_rate:.1%} | {r.retries_per_commit:.2f} |"
        )
    return lines


def environment(dsn: str | None) -> list[str]:
    lines = [
        "## Environment",
        "",
        f"- Python {platform.python_version()} on {platform.system()} {platform.release()} ({platform.machine()})",
        f"- CPU: {platform.processor() or 'unknown'}",
    ]
    if dsn:
        import psycopg

        with psycopg.connect(dsn) as conn:
            version = conn.execute("SHOW server_version").fetchone()[0]
        lines.append(f"- PostgreSQL {version} in Docker on the same machine, default configuration")
    return lines


def main() -> None:
    dsn = os.environ.get("SSILAB_PG_DSN")
    sections = [
        ["# Benchmarks", "", "Generated by `python benchmarks/run.py`."],
        environment(dsn),
        contention(dsn),
        false_positives(),
        siread_cap(),
    ]
    text = "\n\n".join("\n".join(s) for s in sections) + "\n"
    out = Path(__file__).resolve().parent.parent / "results" / "benchmarks.md"
    out.parent.mkdir(exist_ok=True)
    out.write_text(text, encoding="utf-8", newline="\n")
    print(text)


if __name__ == "__main__":
    main()
