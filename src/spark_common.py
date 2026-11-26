import os, sys, csv, time
from pathlib import Path
from pyspark.sql import SparkSession
import config

KAFKA_PKG = "org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.3"  # Spark 4.x = Scala 2.13

def get_spark(app, kafka=False, **conf):
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    b = (SparkSession.builder.appName(app).master(config.SPARK_MASTER)
         .config("spark.driver.host", os.getenv("DRIVER_HOST", config.MASTER_IP))
         .config("spark.driver.bindAddress", "0.0.0.0")
         .config("spark.sql.session.timeZone", "UTC"))
    if kafka:
        b = b.config("spark.jars.packages", KAFKA_PKG)
    for k, v in conf.items():
        b = b.config(k.replace("__", "."), v)
    spark = b.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark

def record(label, seconds):
    """Catat waktu ke benchmark.csv (bahan bab 'hasil benchmark & analisis')."""
    p = config.PROC / "benchmark.csv"
    new = not p.exists()
    with open(p, "a", newline="") as f:
        w = csv.writer(f)
        if new:
            w.writerow(["ts", "master", "label", "seconds"])
        w.writerow([time.strftime("%F %T"), config.SPARK_MASTER, label, round(seconds, 3)])
    print(f"[TIME] {label}: {seconds:.2f}s  (master={config.SPARK_MASTER})")

def timed(label, fn):
    t = time.time(); r = fn(); record(label, time.time() - t); return r
