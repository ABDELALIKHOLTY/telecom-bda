"""Render the S3 ML appendix from aggregate measurements and OOF scores."""
import json
import sys
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
from churn_thresholds import operating_points  # noqa: E402


def read(path):
    return json.loads(Path(path).read_text(encoding="utf8"))


def render(path):
    rows = read(path)
    result = read("reports/s3-operating-points.json")
    points = list(operating_points(rows))
    models = read("reports/s3-frontier.json")
    models["Spark RF"] = result["validation"]
    order = sorted(models, key=lambda k: -models[k]["at70"]["precision"])
    navy, green, pale, red = "#16374B", "#00786D", "#E4F3F1", "#A34525"
    fig = plt.figure(figsize=(8.27, 11.69))
    fig.patch.set_facecolor("white")

    def text(x, y, s, size=10, color=navy, bold=False):
        fig.text(x, y, s, fontsize=size, color=color,
                 weight="bold" if bold else "normal", va="top")

    text(.07, .963, "TELECOM BDA    /    SPRINT 3    /    ANNEXE L6",
         10, green, True)
    text(.07, .923, "Peut-on atteindre 75 % de précision", 21, navy, True)
    text(.07, .891, "avec 70 % de rappel ?", 21, navy, True)
    text(.07, .846, "Résiliations  •  5 714 clients  •  5 plis stratifiés  •  "
         "Scores produits hors pli", 10)
    text(.07, .797, "Forêt Spark MLlib", 12, navy, True)
    text(.544, .797, "Précision maximale", 12, navy, True)
    text(.544, .775, "avec au moins 70 % de rappel", 9)
    ax = fig.add_axes([.104, .49, .36, .245])
    ax.fill_between([70, 100], 75, 100, color=pale)
    ax.plot([100*p["recall"] for p in points],
            [100*p["precision"] for p in points], lw=1.2, color=green)
    ax.axvline(70, ls="--", color=red, lw=.8)
    ax.axhline(75, ls="--", color=red, lw=.8)
    ax.text(72, 91, "Cible", fontsize=9, color=green)
    ax.set(xlim=(0, 100), ylim=(0, 102), xlabel="Rappel (%)",
           ylabel="Précision (%)")
    ax.tick_params(labelsize=8)
    ax.spines[["top", "right"]].set_visible(False)
    for i, k in enumerate(order):
        y = .744 - i*.0247
        value = models[k]["at70"]["precision"]
        text(.544, y, k, 8.2, navy, k == "Spark RF")
        bar = fig.add_axes([.71, y-.010, .15, .008])
        bar.barh([0], [1], color=pale)
        bar.barh([0], [value], color=green)
        bar.axvline(.75, color=red)
        bar.set(xlim=(0, 1))
        bar.axis("off")
        text(.875, y, f"{value:.1%}".replace(".", ","), 8.5)
    text(.07, .423, "Effet du seuil sur le test historique", 13, navy, True)
    text(.07, .397, "1 329 profils, dont 328 départs. Seuils définis avant "
         "la lecture des résultats ci-dessous.", 9)
    for x, t in zip([.07, .245, .42, .57, .75],
                    ["Seuil", "Précision", "Rappel", "Détectés",
                     "Fausses alertes"]):
        text(x, .363, t, 9, green, True)
    for i, k in enumerate(["current", "at70", "old", "at75"]):
        r = result["historical_test"][k]
        for x, val in zip([.07, .245, .42, .57, .75], [
                f"{r['threshold']:.4f}", f"{r['precision']:.2%}",
                f"{r['recall']:.2%}", str(r["tp"]), str(r["fp"])]):
            text(x, .337-i*.025, val.replace(".", ","), 10, navy, i == 1)
    text(.07, .211, "Interprétation", 13, navy, True)
    best = models[order[0]]["at70"]["precision"]
    text(.07, .182, f"À rappel contraint, le maximum hors pli atteint "
         f"{best:.2%} ({order[0]}).".replace(".", ",").rstrip(",")+".")
    text(.07, .157, "Sur le test historique, passer de 0,31 à environ 0,344 "
         "évite 31 fausses alertes")
    text(.07, .137, "mais laisse échapper 11 départs de plus. À 0,6021, "
         "223 des 328 départs sont manqués.")
    text(.07, .100, "Les modèles ont été comparés sur les mêmes plis "
         "d’entraînement. Ces maxima exploratoires", 9)
    text(.07, .083, "restent à confirmer sur une cohorte ultérieure. "
         "Aucun nouveau seuil n’a été déployé.", 9)
    text(.07, .049, "Sources  s3-frontier.json / s3-operating-points.json",
         8, green, True)
    fig.savefig("docs/L6_Seuils.pdf")
    plt.close(fig)


if __name__ == "__main__":
    render(sys.argv[1])
