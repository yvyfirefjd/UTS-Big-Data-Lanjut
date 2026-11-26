"""Soal 4c - bukti tidak ganda / tidak terlewat.
Hentikan producer dulu & tunggu semua data ter-proses, lalu:
  spark-submit verify_streaming.py --ckpt run10
Membandingkan nilai TERAKHIR tiap (window,wiki) hasil streaming vs agregasi batch atas topic yang sama,
hanya utk jendela yang sudah ditutup watermark (selisih = data terlambat yang dibuang)."""
import argparse, glob, json
from pyspark.sql import functions as F
import config
from schema import SCHEMA
from spark_common import get_spark

ap = argparse.ArgumentParser(); ap.add_argument("--ckpt", default="wiki_windows"); a = ap.parse_args()
latest = {}
for fn in sorted(glob.glob(str(config.PROC / "dashboard" / a.ckpt / "batch_*.json"))):
    for r in json.load(open(fn))["rows"]:
        latest[(r["window_start"], r["wiki"])] = r["edits"]          # update-mode: nilai terakhir menang
spark = get_spark("UTS1-Verify", kafka=True)
b = (spark.read.format("kafka").option("kafka.bootstrap.servers", config.BOOTSTRAP)
     .option("subscribe", config.TOPIC).option("startingOffsets", "earliest").load()
     .select(F.from_json(F.col("value").cast("string"), SCHEMA).alias("e")).select("e.*")
     .filter(F.col("type").isin("edit", "new")).withColumn("t", F.col("timestamp").cast("timestamp")))
mx = b.agg(F.max("t")).first()[0]
cut = mx - __import__("datetime").timedelta(minutes=4)               # jendela aman (di luar watermark+margin)
ref = {(str(r["s"]), r["wiki"]): r["n"] for r in
       b.groupBy(F.window("t", "1 minute").start.alias("s"), "wiki").agg(F.count("*").alias("n")).filter(F.col("s") < cut).collect()}
sel = {k: v for k, v in latest.items() if k in ref}
diff = {k: (sel.get(k), ref[k]) for k in ref if sel.get(k) != ref[k]}
print(f"jendela dibandingkan={len(ref)} cocok={len(ref)-len(diff)} beda={len(diff)}")
for k, v in list(diff.items())[:20]: print("  BEDA", k, "streaming,batch =", v)
spark.stop()
