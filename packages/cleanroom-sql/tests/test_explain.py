# SPDX-License-Identifier: Apache-2.0
"""`Session.explain`: the plan of a query from the SQL and the policy alone, with no backend read and no budget."""
from __future__ import annotations

import math

import pytest
from cleanroom_sql import PolicyViolation, Session, UnsupportedQuery, loads_policy
from cleanroom_sql.taxi import connect
from test_policy import _policy

GROUPED = ("SELECT z.borough, AVG(t.fare_amount), COUNT(*) FROM trips t "
           "JOIN taxi_zones z ON t.pu_location_id = z.location_id GROUP BY z.borough")


class NoBackend:
    def execute(self, sql):
        raise AssertionError(f"explain must not read the backend: {sql}")


@pytest.fixture
def blind():
    return Session.from_policy(loads_policy(_policy()), "analytics-team", NoBackend())


def test_explain_reads_no_data_and_spends_nothing(blind):
    plan = blind.explain(GROUPED, epsilon=0.3)  # a `from:` keyset and three measurements, on a backend that refuses every read
    assert blind.spent == 0
    assert plan.measurements == ("sum(fare_amount)", "count(fare_amount)", "count(*)")
    assert plan.sensitivities == (50 * 20000, 50, 50) and plan.group_by == ("taxi_zones.borough",)
    assert plan.epsilon_per_measurement == pytest.approx(0.1)
    assert plan.ci95_halfwidth[2] == pytest.approx(50 / 0.1 * math.log(20))


def test_columns_follow_the_result_rows(blind):
    plan = blind.explain(GROUPED, epsilon=0.3)
    assert [(name, role) for name, role, _ in plan.columns] == [
        ("taxi_zones.borough", "key"), ("avg(fare_amount)", "avg"), ("count(*)", "count")]
    assert plan.columns[1][2] is None  # no interval for an AVG
    assert plan.columns[2][2] == pytest.approx(plan.ci95_halfwidth[2])


def test_plan_matches_the_query_it_describes():
    session = Session.from_policy(loads_policy(_policy()), "analytics-team", connect(n_drivers=50))
    plan = session.explain(GROUPED, epsilon=0.3)
    res = session.query(GROUPED, epsilon=0.3)
    assert (plan.rewritten_sql, plan.sensitivities, plan.ci95_halfwidth, plan.epsilon_per_measurement) == (
        res.rewritten_sql, res.sensitivities, res.ci95_halfwidth, res.epsilon_per_measurement)
    assert len(res.rows[0]) == len(plan.columns)


@pytest.mark.parametrize("sql, epsilon, error", [
    ("SELECT MAX(fare_amount) FROM trips", 0.1, UnsupportedQuery),
    ("SELECT pu_location_id, COUNT(*) FROM trips GROUP BY pu_location_id", 0.1, PolicyViolation),  # no keyset declared
    ("SELECT COUNT(*) FROM trips", 5.0, PolicyViolation),  # above max_epsilon_per_query
    ("SELECT COUNT(*) FROM trips", 0, ValueError),
    ("SELECT COUNT(*) FROM trips", float("nan"), ValueError),
    ("SELECT COUNT(*) FROM trips", 1e-300, ValueError),  # the noise scale would overflow
])
def test_explain_refuses_what_query_refuses(blind, sql, epsilon, error):
    with pytest.raises(error):
        blind.explain(sql, epsilon)
