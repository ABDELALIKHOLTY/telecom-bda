"""Check threshold scans including tied scores and infeasible targets."""
import pytest

from scripts.churn_thresholds import choose, operating_points, report


def test_cannot_split_a_tie():
    rows = [(1, .8), (0, .8), (1, .4), (0, .4)]
    result = choose(rows)
    assert not result["joint"]
    assert result["at75"] is None
    assert result["at70"]["precision"] == .5
    assert len(list(operating_points(rows))) == 2


def test_test_labels_do_not_change_policy():
    rows = [(1, .8, "m"), (0, .2, "y")]
    other = [(0, .8, "m"), (1, .2, "y")]
    good = report(rows, rows)
    bad = report(rows, other)
    assert good["validation"] == bad["validation"]
    assert good["validation"]["joint"]
    assert good["historical_test"]["at70"]["precision"] == 1
    assert bad["historical_test"]["at70"]["precision"] == 0
    assert bad["alerts_by_contract"]["false_positive"] == {"m": 1}


@pytest.mark.parametrize("rows", [
    [], [(0, .1)], [(1, 2.), (0, .3)], [(0, .5), (1, float("nan"))],
])
def test_invalid_sample(rows):
    with pytest.raises(ValueError):
        choose(rows)
