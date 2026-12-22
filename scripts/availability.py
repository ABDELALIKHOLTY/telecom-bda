"""Sample HDFS, YARN and Spark health and TCP reachability every minute."""
import csv
import datetime
import json
import socket
import time
import urllib.request


def fetch(url):
    with urllib.request.urlopen("http://" + url, timeout=4) as response:
        return json.load(response)


def probe(name):
    try:
        if name == "hdfs":
            url = ("namenode:9870/jmx?qry=Hadoop:service=NameNode,"
                   "name=FSNamesystemState")
            return fetch(url)["beans"][0]["NumLiveDataNodes"] >= 2
        if name == "yarn":
            url = "resourcemanager:8088/ws/v1/cluster/metrics"
            return fetch(url)["clusterMetrics"]["activeNodes"] >= 1
        if name == "spark":
            return fetch("spark-master:8080/json/")["aliveworkers"] >= 1
        host, port = name.split(":")
        with socket.create_connection((host, int(port)), timeout=4):
            return True
    except (OSError, ValueError, KeyError, IndexError) as exc:
        print(name, str(exc))
        return False


def main():
    targets = ["hdfs", "yarn", "spark", "hive-server:10000",
               "kafka:9092", "kafka2:9092", "kafka3:9092"]
    while True:
        start = time.monotonic()
        now = datetime.datetime.now(datetime.timezone.utc)
        flags = [int(probe(target)) for target in targets]
        row = [now.isoformat(), *flags, int(all(flags))]
        with open("/history/uptime.csv", "a", newline="") as out:
            writer = csv.writer(out)
            if out.tell() == 0:
                writer.writerow(["utc", *targets, "all_up"])
            writer.writerow(row)
        print(row)
        time.sleep(max(0, 60 - (time.monotonic() - start)))


if __name__ == "__main__":
    main()
