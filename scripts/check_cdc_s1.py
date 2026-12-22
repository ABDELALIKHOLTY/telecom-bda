"""CDC checks. Exit 1 for deviations and 2 for incomplete evidence."""
import csv
import datetime
import shutil
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def run(*args):
    return subprocess.check_output(
        args, cwd=ROOT, text=True, timeout=60, stderr=subprocess.STDOUT
    ).strip()


def check():
    flags = []

    def record(status, detail):
        flags.append(status)
        print("[{}] {}".format(status, detail), flush=True)

    def test(ok, detail):
        record("PASS" if ok else "FAIL", detail)

    free = shutil.disk_usage(ROOT).free
    test(free >= 50_000_000_000, "Disk {:.2f} GB free / 50 GB".format(
        free / 1e9))
    test(sys.version_info >= (3, 9), "Host Python " + sys.version.split()[0])
    for container in ("spark-master", "spark-worker"):
        version = run("docker", "exec", container, "python3", "--version")
        major, minor = map(int, version.split()[-1].split(".")[:2])
        test((major, minor) >= (3, 9), container + " " + version)
    for name in ("hive-server", "hive-metastore"):
        image = run("docker", "inspect", "-f", "{{.Config.Image}}", name)
        test(image.startswith("apache/hive:3."), name + " " + image)
    topics = run("docker", "exec", "kafka", "kafka-topics",
                 "--bootstrap-server", "kafka:9092", "--describe",
                 "--topic", "cdr-events|network-alerts|billing-events")
    for topic in ("cdr-events", "network-alerts", "billing-events"):
        lines = [s for s in topics.splitlines() if "Topic: " + topic in s]
        isr = [s.split("Isr: ")[1].split()[0] for s in lines if "Isr: " in s]
        healthy = (len(isr) == 3
                   and all(set(x.split(",")) == {"1", "2", "3"} for x in isr)
                   and "min.insync.replicas=2" in lines[0])
        test(healthy, topic + " (3 partitions, 3 ISR, min ISR 2)")
    path = ROOT / "reports/monitoring/uptime.csv"
    if path.exists():
        with path.open(newline="") as stream:
            rows = list(csv.DictReader(stream))
        times = [datetime.datetime.fromisoformat(r["utc"]) for r in rows]
        gaps = sum((b - a).total_seconds() > 90
                   for a, b in zip(times, times[1:]))
        if rows:
            rate = 100 * sum(int(r["all_up"]) for r in rows) / len(rows)
            record("OPEN", "All probes {:.2f}% of {} samples, {} gap(s) >90s."
                   " Full-project availability unknown.".format(
                       rate, len(rows), gaps))
        else:
            record("OPEN", "No monitoring samples")
    else:
        record("OPEN", "Missing monitoring file")
    record("OPEN", "Verify GitHub privacy, supervisor access and L1 sign-off")
    return 1 if "FAIL" in flags else 2 if "OPEN" in flags else 0


if __name__ == "__main__":
    sys.exit(check())
