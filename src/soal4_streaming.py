"""Soal 4 - Structured Streaming.
  python via spark-submit:  soal4_streaming.py --trigger 10 --ckpt run10 --minutes 5
  Restart (4c): ulangi dengan --ckpt SAMA.
"""
import argparse, json, time
from pyspark.sql import functions as F
import config
from schema import SCHEMA
from spark_common import get_spark

ap = argparse.ArgumentParser()
ap.add_argument("--trigger", type=int, default=10)
ap.add_argument("--ckpt", default="wiki_windows")
ap.add_argument("--minutes", type=float, default=5)
ap.add_argument("--start", default="earliest")
a = ap.parse_args()

spark = get_spark("UTS1-Soal4-Streaming", kafka=True, spark__sql__shuffle__partitions="8")
OUT = config.PROC / "dashboard" / a.ckpt
OUT.mkdir(parents=True, exist_ok=True)
METRICS = config.PROC / f"stream_metrics_{a.ckpt}.jsonl"

raw = (spark.readStream.format("kafka")
       .option("kafka.bootstrap.servers", config.BOOTSTRAP)
       .option("subscribe", config.TOPIC)
       .option("startingOffsets", a.start)
       .option("failOnDataLoss", "false").load())

ev = (raw.select(F.from_json(F.col("value").cast("string"), SCHEMA).alias("e")).select("e.*")
      .filter(F.col("wiki").isNotNull() & F.col("type").isin("edit", "new"))
      .withColumn("event_time", F.col("timestamp").cast("timestamp")))

agg = (ev.withWatermark("event_time", "2 minutes")
       .groupBy(F.window("event_time", "1 minute").alias("w"), "wiki")
       .agg(F.count("*").alias("edits"),
            F.round(F.avg(F.col("bot").cast("int")), 4).alias("bot_ratio"))
       .select(F.col("w.start").alias("window_start"), F.col("w.end").alias("window_end"),
               "wiki", "edits", "bot_ratio"))

def for_each_batch(df, batch_id):
    rows = [r.asDict() for r in df.collect()]            # hasil kecil -> tulis di driver (aman multi-PC)
    with open(OUT / f"batch_{batch_id:06d}.json", "w", encoding="utf-8") as f:
        json.dump({"batch_id": batch_id, "rows": rows}, f, default=str)
    print(f"[foreachBatch] batch={batch_id} baris={len(rows)}", flush=True)
    df.orderBy(F.desc("edits")).show(5, truncate=False)   # keluaran console

q = (agg.writeStream.outputMode("update")
     .foreachBatch(for_each_batch)
     .option("checkpointLocation", f"{config.CHECKPOINT_BASE}/{a.ckpt}")
     .trigger(processingTime=f"{a.trigger} seconds").start())

end = time.time() + a.minutes * 60
seen = -1
try:
    while q.isActive and time.time() < end:
        time.sleep(a.trigger)
        lp = q.lastProgress
        if lp and lp["batchId"] != seen:
            seen = lp["batchId"]
            d = lp.get("durationMs", {})
            row = {"batchId": seen, "numInputRows": lp["numInputRows"],
                   "inputRowsPerSecond": lp.get("inputRowsPerSecond"),
                   "processedRowsPerSecond": lp.get("processedRowsPerSecond"),
                   "triggerExecution_ms": d.get("triggerExecution"), "addBatch_ms": d.get("addBatch"),
                   "sources": [s["endOffset"] for s in lp["sources"]],
                   "watermark": lp.get("eventTime", {}).get("watermark")}
            print("[progress]", json.dumps(row), flush=True)
            with open(METRICS, "a") as f: f.write(json.dumps(row) + "\n")
finally:
    q.stop(); spark.stop()
