import pytest

from ssilab.scenarios import ALL, LEVELS

psycopg = pytest.importorskip("psycopg")
from ssilab import pg  # noqa: E402

pytestmark = pytest.mark.postgres


@pytest.fixture(scope="module")
def dsn():
    dsn = pg.dsn_from_env()
    if not dsn:
        pytest.skip("set SSILAB_PG_DSN to run against PostgreSQL")
    return dsn


@pytest.mark.parametrize("level", LEVELS)
@pytest.mark.parametrize("scenario", ALL, ids=lambda s: s.name)
def test_postgres_matches_expected_table(dsn, scenario, level):
    out = pg.run_scenario(scenario, level, dsn)
    assert scenario.expected[level].matches(out.committed, out.aborted, out.final), out
