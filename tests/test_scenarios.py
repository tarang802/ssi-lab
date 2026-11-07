import pytest

from ssilab import Database, oracle, run
from ssilab.scenarios import ALL, LEVELS


@pytest.mark.parametrize("level", LEVELS)
@pytest.mark.parametrize("scenario", ALL, ids=lambda s: s.name)
def test_engine_matches_expected_table(scenario, level):
    db = Database(level, scenario.initial)
    out = run(scenario.steps, db)
    assert scenario.expected[level].matches(out.committed, out.aborted, out.final), out
    if level == "serializable":
        assert oracle.check(db.history)
