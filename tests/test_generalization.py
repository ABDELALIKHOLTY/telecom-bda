"""Regression checks for the UCI generalization audit."""
import json
from pathlib import Path

import pytest

pytest.importorskip("sklearn")
pd = pytest.importorskip("pandas")
from scripts import audit_generalization as audit  # noqa: E402
from scripts import prepare_generalization as prep  # noqa: E402


def test_tied_scores():
    assert audit.evaluate([0, 1], [.5, .5], .5, True)["tp"] == 1
    assert audit.evaluate([0, 1], [.5, .5], .5, False)["tp"] == 0
    with pytest.raises(ValueError):
        audit.evaluate([1, 0], [.2, float("nan")], .5, True)


def test_groups_exclude_similar_usage():
    x = pd.DataFrame([[i, 0, 1, 0, 600*(i//2), 1, 3, 1, 1, 30]
                      for i in range(100)])
    x["label"] = x.index % 2
    x["fold"] = [-1]*20 + [0]*80
    result = prep.prepare(x)
    assert sum(result.novel == 1) == 20
    assert sum(result.fold == -2) == 6
    assert result[result.label >= 0].groupby(4).stress.nunique().max() == 1
    x.iloc[0, :10] = x.iloc[25, :10]
    with pytest.raises(ValueError, match="Duplicate"):
        prep.prepare(x)


@pytest.mark.parametrize("name", ["extra", "spark"])
def test_no_examples_counted_as_test(name):
    path = Path(__file__).resolve().parents[1] / "reports"
    data = json.loads((path / f"audit-{name}-summary.json").read_text())
    assert len(data["fictional"]) == 6
    assert data["test"]["n"] == 622
    assert data["novel"]["n"] == 144
    for key in ("tp", "fp", "fn", "tn", "n"):
        assert sum(data[f"group_{i}"][key] for i in range(5)) == (
            data["stress"][key])
    assert data["stress"]["n"] == 3150
