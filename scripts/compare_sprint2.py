"""Compare full Spark outputs from two deterministic million-CDR runs."""
import re
import sys


def validate_revenue(spark, run, top):
    """Recompute the 500 amounts with exact fractions from the raw records."""
    from collections import defaultdict
    from datetime import datetime
    from fractions import Fraction
    from pyspark.sql import functions as F

    customers = top.select("caller_msisdn").distinct()
    raw = spark.read.parquet("hdfs://namenode:9000/tmp/" + run + "/raw")
    rows = (raw.join(F.broadcast(customers), "caller_msisdn")
            .filter("status = 'SUCCESS'")
            .select("caller_msisdn", "call_start", "call_type",
                    "duration_sec", "data_mb"))
    totals = defaultdict(Fraction)
    for row in rows.collect():
        day = datetime.strptime(row.call_start[:10], "%Y-%m-%d")
        key = (row.caller_msisdn, day.strftime("%G-W%V"))
        if row.call_type == "VOICE":
            totals[key] += Fraction(row.duration_sec, 120)
        elif row.call_type == "DATA":
            totals[key] += Fraction(str(row.data_mb)) / 50
        else:
            totals[key] += Fraction(15, 100)
    for row in top.collect():
        exact = totals[row.caller_msisdn, row.report_week]
        cents = int(exact * 100 + Fraction(1, 2))
        if cents / 100 != row.estimated_revenue_mad:
            raise ValueError("Incorrect rounding in " + row.report_week)
    print("PASS exact revenue calculation")


def compare(first, second):
    from pyspark.sql import SparkSession

    for name in (first, second):
        if not re.fullmatch("s2_[0-9a-f]{12}", name):
            raise ValueError("Expected isolated audit ID")
    if first == second:
        raise ValueError("Expected two different audit IDs")
    spark = (SparkSession.builder.appName("CheckBatchResults")
             .config("spark.sql.shuffle.partitions", "4").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    try:
        for table in ("daily_kpi", "cell_performance", "top_clients",
                      "uci_churn_predictions"):
            left, right = [
                spark.read.parquet(
                    "hdfs://namenode:9000/tmp/{}/out/{}".format(run, table)
                ) for run in (first, second)
            ]
            if left.schema != right.schema:
                raise ValueError("Schema mismatch " + table)
            if table == "top_clients":
                validate_revenue(spark, second, right)
                amounts = left.exceptAll(right).count()
                print("Top rows changed including rounding", amounts)
                field = "estimated_revenue_mad"
                left, right = left.drop(field), right.drop(field)
            delta = left.exceptAll(right).union(right.exceptAll(left))
            differences = delta.count()
            print(table, "rows", left.count(), "differences", differences)
            if differences:
                raise ValueError("Mismatch " + table)
    finally:
        spark.stop()


if __name__ == "__main__":
    compare(*sys.argv[1:])
