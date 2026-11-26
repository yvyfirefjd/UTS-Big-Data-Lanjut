"""Soal 2 - Spark RDD. Jalankan: scripts\\06_rdd.cmd"""
import json, re, time
from operator import add
import config
from spark_common import get_spark, record

spark = get_spark("UTS1-Soal2-RDD")
sc = spark.sparkContext
T0 = time.time()

# ---------- 2a. parse + accumulator data rusak ----------
bad = sc.accumulator(0)

def parse(line):
    try:
        d = json.loads(line)
        if not isinstance(d, dict) or not d.get("wiki"):
            raise ValueError("bukan event valid")
        return [d]
    except Exception:
        bad.add(1)           # dihitung, TIDAK dibuang diam-diam
        return []

lines = sc.textFile(config.SNAPSHOT_URI)
parsed = lines.flatMap(parse)                       # narrow
n_ok = parsed.count()
n_bad = bad.value                                   # baca SEGERA setelah action pertama
print(f"\n== 2a == baris valid={n_ok}  baris rusak (accumulator)={n_bad}")
print("jumlah partisi:", parsed.getNumPartitions())
sizes = parsed.glom().map(len).collect()
print("elemen per partisi:", sizes, "| min/max =", min(sizes), max(sizes))

# ---------- 2b. operasi RDD murni ----------
top = lambda rdd, n: rdd.takeOrdered(n, key=lambda kv: -kv[1])

t = time.time()
human = parsed.filter(lambda d: d.get("type") == "edit" and d.get("bot") is False)   # narrow
r_i = top(human.map(lambda d: (d["wiki"], 1)).reduceByKey(add), 10)                 # map narrow, reduceByKey WIDE
record("rdd_2b_i_reduceByKey", time.time() - t)
print("\n(i) 10 wiki edit manusia terbanyak:"); [print("  ", x) for x in r_i]

idw = parsed.filter(lambda d: d["wiki"] == "idwiki")                                  # narrow
r_ii = top(idw.map(lambda d: (d.get("title"), 1)).reduceByKey(add), 10)               # WIDE
print("\n(ii) 10 halaman idwiki paling banyak disunting:"); [print("  ", x) for x in r_ii]

STOP = set("""yang dan di ke dari untuk dengan pada ini itu atau adalah dalam oleh tidak juga akan
sebagai ada telah lebih sudah para karena agar saya kami kita mereka dia nya the of and to in a is for
on by with as at from or an be this that it are was not no was were has have into per
revert reverted undo edit bot menambah mengubah perbaikan perubahan pengubahan membatalkan revisi
wp wikipedia lihat sunting ubah hapus tambah dll dsb sdh yg dg dr utk pd""".split())
CLEAN = re.compile(r"/\*.*?\*/|\[\[|\]\]|https?://\S+")
def words(d):
    c = CLEAN.sub(" ", d.get("comment") or "").lower()
    return [w for w in re.findall(r"[a-z]{3,}", c) if w not in STOP]

r_iii = top(idw.flatMap(words).map(lambda w: (w, 1)).reduceByKey(add), 15)            # flatMap narrow, reduceByKey WIDE
print("\n(iii) 15 kata terbanyak pada comment idwiki:"); [print("  ", x) for x in r_iii]
record("rdd_2b_total", time.time() - t)

# ---------- 2c. reduceByKey vs groupByKey ----------
pairs = human.map(lambda d: (d["wiki"], 1))
t = time.time(); a1 = top(pairs.reduceByKey(add), 10); t_red = time.time() - t
t = time.time(); a2 = pairs.groupByKey().mapValues(sum).takeOrdered(10, key=lambda kv: -kv[1]); t_grp = time.time() - t
record("rdd_2c_reduceByKey", t_red); record("rdd_2c_groupByKey", t_grp)
print("\n== 2c == hasil sama:", a1 == a2, f"| reduceByKey={t_red:.2f}s groupByKey={t_grp:.2f}s")
print(">> Buka Spark UI (http://192.168.100.244:4040) -> Stages: bandingkan Shuffle Write/Read tiap job. Screenshot!")

# ---------- 2d. lineage, job-stage-task, cache ----------
print("\n== 2d == lineage reduceByKey:")
print(pairs.reduceByKey(add).toDebugString().decode())

def three_actions(rdd):
    t = time.time()
    rdd.count()
    rdd.filter(lambda d: d["wiki"] == "idwiki").count()
    rdd.map(lambda d: (d["wiki"], 1)).reduceByKey(add).count()
    return time.time() - t

t_nc = three_actions(parsed)
parsed.cache(); parsed.count()               # materialisasi cache (1x biaya parse)
t_c = three_actions(parsed)
record("rdd_2d_3actions_tanpa_cache", t_nc); record("rdd_2d_3actions_dengan_cache", t_c)
print(f"3 action tanpa cache={t_nc:.2f}s | dengan cache={t_c:.2f}s | speedup x{t_nc/max(t_c,1e-9):.1f}")
print("Storage tab di Spark UI menampilkan RDD ter-cache. Screenshot!")
print(f"\n[catatan] accumulator saat 2a = {n_bad}; nilainya bisa membengkak bila dibaca setelah action lain (re-eksekusi lineage).")

record("rdd_TOTAL", time.time() - T0)
input("\nTekan Enter untuk menutup SparkSession (biarkan terbuka dulu untuk screenshot UI 4040)...")
spark.stop()
