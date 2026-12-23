"""Offline integrity checks for Sprint 1 delivery files."""
from pathlib import Path
import re
import xml.etree.ElementTree as ET


DOCS = Path(__file__).resolve().parents[1] / "docs"


def test_diagram_links():
    root = ET.parse(DOCS / "L2_Sprint1.drawio").getroot()
    diagrams = root.findall("diagram")
    assert len(diagrams) == 11
    shared = ET.parse(DOCS / "architecture-telecom-bda.drawio").getroot()
    assert len(shared) == 7
    for left, right in zip(shared, diagrams[4:]):
        assert left.get("id") == right.get("id")
        # Draw.io changes viewport metadata when users switch tabs.
        for view in (left, right):
            for key in ("dx", "dy"):
                view.find("mxGraphModel").attrib.pop(key, None)
        assert ET.canonicalize(ET.tostring(left), strip_text=True) == (
            ET.canonicalize(ET.tostring(right), strip_text=True)
        )
    assert [d.get("id") for d in diagrams[:4]] == [
        "sprint1", "s1-deploy", "s1-actors", "s1-quality"
    ]
    for diagram in diagrams:
        cells = diagram.findall(".//mxCell")
        ids = {c.get("id") for c in cells}
        assert len(ids) == len(cells)
        for c in cells:
            if c.get("edge") == "1":
                for end in ("source", "target"):
                    if end in c.attrib:
                        assert c.get(end) in ids
                    else:
                        # Sequence arrows may use explicit coordinates.
                        point = c.find(f"mxGeometry/mxPoint[@as='{end}Point']")
                        assert point is not None, c.get("id")


def test_documented_services():
    compose = (DOCS.parent / "docker-compose.yml").read_text(encoding="utf8")
    services = compose.split("\nservices:\n", 1)[1]
    names = set(re.findall(r"^  ([a-z0-9-]+):\s*$", services, re.M))
    extras = {"monitoring", "streaming", "jupyter", "airflow-init",
              "airflow-webserver", "airflow-scheduler", "airflow-postgres"}
    assert extras <= names
    uml = (DOCS / "sprint1-uml.md").read_text(encoding="utf8")
    assert f"{len(names - extras)} services parmi les {len(names)}" in uml
    assert uml.count("```mermaid") == 5
    version = re.search(r"image: apache/hive:([\d.]+)", compose).group(1)
    assert f"hive-server {version}" in uml


def test_pdf_and_captures():
    data = (DOCS / "L2_Sprint1.pdf").read_bytes()
    assert data.startswith(b"%PDF-") and data.rstrip().endswith(b"%%EOF")
    for name in ["spark", "hdfs", "yarn"]:
        png = (DOCS / "captures" / (name + ".png")).read_bytes()
        assert png.startswith(b"\x89PNG\r\n\x1a\n")
        assert int.from_bytes(png[16:20], "big") >= 1200


def test_local_document_links():
    for page in DOCS.glob("*.md"):
        for target in re.findall(r"\]\(([^)]+)\)", page.read_text("utf8")):
            if not target.startswith(("https://", "http://", "#")):
                path = page.parent / target.split("#", 1)[0]
                assert path.is_file(), (page.name, target)
