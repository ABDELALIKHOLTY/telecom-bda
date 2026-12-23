"""Vérifications hors ligne des exemples du notebook."""
import pytest

pd = pytest.importorskip("pandas")
from scripts.replay_churn import align, holdouts  # noqa: E402


def test_holdouts_exclude_train_ids_and_identical_profiles():
    clients = pd.DataFrame({"customerID": ["A", "B"]})
    rows = pd.DataFrame({"usage": [2, 3], "fold": [0, -1]})
    ibm, uci = holdouts(clients, {"A": 0}, rows, ["usage"])
    assert ibm.customerID.tolist() == ["B"]
    assert uci.usage.tolist() == [3]
    rows.loc[1, "usage"] = 2
    with pytest.raises(ValueError, match="Profil UCI"):
        holdouts(clients, {"A": 0}, rows, ["usage"])
    with pytest.raises(ValueError, match="IBM"):
        holdouts(clients, {"C": 0}, rows, ["usage"])


def test_align_uses_row_id_and_strict_spark_threshold():
    frame = pd.DataFrame(index=[42, 7])
    out = {"rows": [[7, .45, 0], [42, .8, 1]], "threshold": .45}
    assert align(frame, out, .45).pred.tolist() == [1, 0]
    with pytest.raises(ValueError):
        align(frame, out, .31)
    out["rows"][0][2] = 1
    with pytest.raises(ValueError):
        align(frame, out, .45)
