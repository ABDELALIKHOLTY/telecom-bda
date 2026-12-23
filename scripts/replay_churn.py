"""Rejouer les pipelines locaux sans envoyer les étiquettes à Spark."""
from io import BytesIO
import json
import subprocess
from zipfile import ZipFile, ZIP_DEFLATED

import pandas as pd


# Docker ne conserve ni CSV ni modèle de démonstration après la commande.
RUNNER = """
import io, subprocess, sys, tempfile, zipfile
with tempfile.TemporaryDirectory(prefix='s3-demo-') as folder:
    with zipfile.ZipFile(io.BytesIO(sys.stdin.buffer.read())) as z:
        z.extractall(folder)
    subprocess.run(['/spark/bin/spark-submit', '--master', 'local[2]',
                    '--conf', 'spark.ui.enabled=false',
                    '--py-files', folder + '/churn_features.py',
                    folder + '/replay_spark.py', folder], check=True)
"""


def holdouts(ibm, folds, uci, features):
    if not ibm.customerID.is_unique or not set(folds) <= set(ibm.customerID):
        raise ValueError("Identifiants IBM incompatibles")
    ibm_test = ibm.loc[~ibm.customerID.isin(folds)].copy()
    mask = uci.fold.eq(-1)
    if not set(uci.fold.unique()) <= set(range(-1, 5)):
        raise ValueError("Pli UCI inconnu")
    train_x = pd.MultiIndex.from_frame(uci.loc[~mask, features])
    test_x = pd.MultiIndex.from_frame(uci.loc[mask, features])
    if len(train_x.intersection(test_x)):
        raise ValueError("Profil UCI partagé entre apprentissage et test")
    return ibm_test, uci.loc[mask].copy()


def replay(root, archives, frames):
    payload = BytesIO()
    with ZipFile(payload, "w", ZIP_DEFLATED) as bundle:
        bundle.write(root / "scripts/replay_spark.py", "replay_spark.py")
        bundle.write(root / "spark-jobs/ml/churn_features.py",
                     "churn_features.py")
        for name, path in archives.items():
            frame = frames[name]
            if not frame.index.is_unique or set(frame) & {
                    "label", "Churn", "customerID", "fold"}:
                raise ValueError("Entrées non conformes")
            bundle.writestr(name + ".csv", frame.to_csv(index_label="rid"))
            with ZipFile(path) as model:
                for item in model.namelist():
                    if item.endswith("/"):
                        continue
                    relative = item.split("/", 1)[1]
                    if ".." in relative.split("/"):
                        raise ValueError("Chemin invalide")
                    bundle.writestr(name + "/" + relative, model.read(item))
    proc = subprocess.run(
        ["docker", "exec", "-i", "spark-master", "python3", "-c", RUNNER],
        input=payload.getvalue(), capture_output=True, timeout=300)
    lines = proc.stdout.decode().splitlines()
    result = [s[10:] for s in lines if s.startswith("S3_RESULT=")]
    if proc.returncode or not result:
        raise RuntimeError(proc.stderr.decode(errors="replace")[-3000:])
    return json.loads(result[-1])


def align(frame, output, threshold):
    scored = pd.DataFrame(output["rows"], columns=["rid", "score", "pred"])
    scored = scored.set_index("rid", verify_integrity=True)
    if (set(frame.index) != set(scored.index)
            or output["threshold"] != threshold
            or not scored.score.between(0, 1).all()
            or not scored.pred.eq(scored.score.gt(threshold)).all()):
        raise ValueError("Contrôler les lignes et le seuil du modèle Spark")
    return scored.loc[frame.index]
