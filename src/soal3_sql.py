"""Soal 3 - DataFrame & SQL. Jalankan: scripts\\07_sql.cmd"""
import math, json, time
from operator import add
from pyspark.sql import functions as F
import config
from schema import SCHEMA
from spark_common import get_spark, record, timed

spark = get_spark("UTS1-Soal3-SQL")
sc = spark.sparkContext
T0 = time.time()

# ---------- 3a ----------
df = (spark.read.schema(SCHEMA).json(config.SNAPSHOT_URI)
      .filter(F.col("wiki").isNotNull())
      .withColumn("timestamp", F.col("timestamp").cast("timestamp"))
      .withColumn("selisih_byte", F.col("length_new") - F.coalesce(F.col("length_old"), F.lit(0))))
df.createOrReplaceTempView("wiki_events")
df.printSchema()
print("total baris:", df.count())
df.select("wiki", "type", "timestamp", "length_old", "length_new", "selisih_byte").show(5, truncate=False)

# ---------- 3b ----------
print("\n(i) edit per menit, 5 wiki teratas")
spark.sql("""
 WITH top5 AS (SELECT wiki FROM wiki_events GROUP BY wiki ORDER BY count(*) DESC LIMIT 5)
 SELECT date_trunc('minute', timestamp) AS menit, wiki, count(*) AS edit
 FROM wiki_events WHERE wiki IN (SELECT wiki FROM top5)
 GROUP BY 1, 2 ORDER BY 1, 3 DESC""").show(30, truncate=False)

print("(ii) persentase bot vs manusia per wiki")
pct = spark.sql("""
 SELECT wiki, count(*) AS total,
        sum(CASE WHEN bot THEN 1 ELSE 0 END) AS bot,
        sum(CASE WHEN NOT bot THEN 1 ELSE 0 END) AS manusia,
        round(100*avg(CASE WHEN bot THEN 1.0 ELSE 0 END),2) AS pct_bot,
        round(100*avg(CASE WHEN NOT bot THEN 1.0 ELSE 0 END),2) AS pct_manusia
 FROM wiki_events GROUP BY wiki ORDER BY total DESC""")
pct.show(15, truncate=False)

print("(iii) rata-rata & median |selisih_byte| per type")
spark.sql("""
 SELECT type, count(*) n, round(avg(abs(selisih_byte)),2) AS rata2,
        percentile_approx(abs(selisih_byte), 0.5) AS median
 FROM wiki_events GROUP BY type ORDER BY n DESC""").show(truncate=False)

print("(iv) 10 halaman idwiki dgn editor unik terbanyak")
spark.sql("""
 SELECT title, count(DISTINCT user) AS editor_unik, count(*) AS edit
 FROM wiki_events WHERE wiki='idwiki'
 GROUP BY title ORDER BY editor_unik DESC, edit DESC LIMIT 10""").show(truncate=False)

# --- konsistensi dengan RDD (Soal 2) ---
def pj(l):
    try:
        d = json.loads(l); return [(d["wiki"], (1, int(bool(d.get("bot"))), int(d.get("type") == "edit" and d.get("bot") is False)))] if d.get("wiki") else []
    except Exception:
        return []
rdd = sc.textFile(config.SNAPSHOT_URI).flatMap(pj).reduceByKey(lambda a, b: (a[0]+b[0], a[1]+b[1], a[2]+b[2])).collectAsMap()
sql = {r.wiki: (r.total, r.bot) for r in pct.collect()}
sql_h = {r.wiki: r.n for r in spark.sql("SELECT wiki, count(*) n FROM wiki_events WHERE type='edit' AND NOT bot GROUP BY wiki").collect()}
ok_pct = all(sql[w] == (v[0], v[1]) for w, v in rdd.items())
ok_h = all(sql_h.get(w, 0) == v[2] for w, v in rdd.items() if v[2])
print(f"\nKONSISTEN total&bot per wiki (SQL vs RDD): {ok_pct} | edit manusia per wiki (SQL vs RDD Soal2-i): {ok_h}")

# ---------- 3c. deteksi lonjakan ----------
w5 = df.groupBy("wiki", "title", F.window("timestamp", "5 minutes").alias("w")).count()
w5.cache()
qs = [0.5, 0.9, 0.95, 0.99, 0.999]
vals = w5.approxQuantile("count", qs, 0.001)
print("\nDistribusi edit per (halaman, jendela 5 menit):", dict(zip(qs, vals)))
k = max(int(math.ceil(vals[3])), 3)
print(f"k = max(ceil(P99)={vals[3]}, 3) = {k}  (lantai 3 agar bukan sekadar 2 edit biasa)")
w5.filter(F.col("count") >= k).orderBy(F.desc("count")).select("wiki", "title", "w.start", "count").show(20, truncate=False)

# ---------- 3d. explain + optimasi ----------
spark.conf.set("spark.sql.adaptive.enabled", "false")      # supaya plan fisik tampak apa adanya
q = df.groupBy("wiki").agg(F.count("*").alias("n"), F.avg(F.abs("selisih_byte")).alias("avg_abs"))
print("\n== explain (cari Exchange + HashAggregate partial/final) ==")
q.explain("formatted")

spark.conf.set("spark.sql.shuffle.partitions", "200")
timed("sql_3d_shuffle200", lambda: q.collect())
spark.conf.set("spark.sql.shuffle.partitions", "8")
timed("sql_3d_shuffle8", lambda: q.collect())

ref = spark.createDataFrame([("idwiki","Indonesia"),("enwiki","Inggris"),("wikidatawiki","Data"),
        ("commonswiki","Media"),("jawiki","Jawa"),("frwiki","Prancis"),("dewiki","Jerman"),("eswiki","Spanyol")],
        ["wiki","bahasa"])
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
j1 = df.join(ref, "wiki", "left").groupBy("bahasa").count()
timed("sql_3d_join_sortmerge", lambda: j1.collect())
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "10485760")
j2 = df.join(F.broadcast(ref), "wiki", "left").groupBy("bahasa").count()
timed("sql_3d_join_broadcast", lambda: j2.collect())
print("\n== explain join broadcast (BroadcastHashJoin) =="); j2.explain()
record("sql_TOTAL", time.time() - T0)
input("\nTekan Enter untuk menutup (screenshot Spark UI/SQL tab dulu)...")
spark.stop()
