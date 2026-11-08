"""Print the engine-vs-PostgreSQL scenario table as Markdown.

    SSILAB_PG_DSN=postgresql://... python -m ssilab.compare

Without a DSN only the engine columns are filled in.
"""

from __future__ import annotations

import sys

from . import Database, run
from .scenarios import ALL, LEVELS

PG_LEVEL = {"snapshot": "REPEATABLE READ", "serializable": "SERIALIZABLE"}


def _describe(committed: set[str], aborted: set[str]) -> str:
    if not aborted:
        return "all commit"
    return "aborts " + ", ".join(sorted(aborted))


def table(dsn: str | None) -> str:
    pg = None
    if dsn:
        from . import pg as pg_module

        pg = pg_module
    header = ["Scenario"]
    for level in LEVELS:
        header += [f"engine {level}", f"PostgreSQL {PG_LEVEL[level]}"]
    lines = ["| " + " | ".join(header) + " |", "|" + "---|" * len(header)]
    ok = True
    for scenario in ALL:
        row = [f"`{scenario.name}`"]
        for level in LEVELS:
            expected = scenario.expected[level]
            out = run(scenario.steps, Database(level, scenario.initial))
            match = expected.matches(out.committed, out.aborted, out.final)
            ok &= match
            row.append(_describe(out.committed, out.aborted) + ("" if match else " (unexpected)"))
            if pg is None:
                row.append("not run")
            else:
                pout = pg.run_scenario(scenario, level, dsn)
                pmatch = expected.matches(pout.committed, pout.aborted, pout.final)
                ok &= pmatch
                row.append(_describe(pout.committed, pout.aborted) + ("" if pmatch else " (unexpected)"))
        lines.append("| " + " | ".join(row) + " |")
    lines.append("")
    lines.append("Every cell matches the expected outcome." if ok else "Some cells did NOT match the expected outcome.")
    return "\n".join(lines)


def main() -> int:
    from .pg import dsn_from_env

    print(table(dsn_from_env()))
    return 0


if __name__ == "__main__":
    sys.exit(main())
