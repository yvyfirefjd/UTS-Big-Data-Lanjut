"""Soal 1c - uji decoupling & at-least-once.
  python src\\consumer_test.py run       # commit offset MANUAL setelah hasil ditulis ke disk
  (Ctrl+C ~2 menit, producer tetap jalan, lalu jalankan lagi)
  python src\\consumer_test.py analyze   # hitung hilang / ganda
"""
import csv, json, os, sys
from collections import Counter, defaultdict
from kafka import KafkaConsumer, TopicPartition
import config

LOG = config.PROC / "consumed_log.csv"

def run():
    c = KafkaConsumer(config.TOPIC, bootstrap_servers=config.BOOTSTRAP, group_id=config.CONSUMER_GROUP,
                      enable_auto_commit=False, auto_offset_reset="earliest",
                      value_deserializer=lambda b: json.loads(b))
    new = not LOG.exists()
    f = open(LOG, "a", newline="", encoding="utf-8"); w = csv.writer(f)
    if new: w.writerow(["partition", "offset", "wiki", "eid"])
    print("consumer jalan, group =", config.CONSUMER_GROUP)
    try:
        while True:
            batch = c.poll(timeout_ms=1000, max_records=500)
            n = 0
            for tp, recs in batch.items():
                for r in recs:
                    w.writerow([tp.partition, r.offset, r.value.get("wiki"), r.value.get("eid")]); n += 1
            if n:
                f.flush(); os.fsync(f.fileno())
                c.commit()            # commit SETELAH diproses => at-least-once
                print(f"commit {n} pesan", flush=True)
    except KeyboardInterrupt:
        print("berhenti. posisi terakhir:", {tp.partition: c.position(tp) for tp in c.assignment()})
    finally:
        f.close(); c.close()

def analyze():
    rows = list(csv.DictReader(open(LOG, encoding="utf-8")))
    per = defaultdict(list)
    for r in rows: per[int(r["partition"])].append(int(r["offset"]))
    c = KafkaConsumer(bootstrap_servers=config.BOOTSTRAP)
    tps = [TopicPartition(config.TOPIC, p) for p in per]
    end, beg = c.end_offsets(tps), c.beginning_offsets(tps)
    missing = redelivered = 0
    for p in sorted(per):
        tp = TopicPartition(config.TOPIC, p); s = set(per[p])
        redelivered += len(per[p]) - len(s)
        miss = [o for o in range(beg[tp], max(s) + 1) if o not in s]
        missing += len(miss)
        print(f"partisi {p}: dikonsumsi={len(s)} offset {min(s)}..{max(s)} (end broker={end[tp]}) hilang={len(miss)}")
    keys = Counter((r["wiki"], r["eid"]) for r in rows if r["eid"] not in ("", "None"))
    dup_keys = sum(v - 1 for v in keys.values() if v > 1)
    print("\nTOTAL baris log          :", len(rows))
    print("Pesan HILANG (gap offset):", missing)
    print("Pesan GANDA (offset sama dikirim ulang):", redelivered)
    print("Duplikat tingkat sumber (wiki,eid sama, offset beda):", dup_keys)

if __name__ == "__main__":
    {"run": run, "analyze": analyze}[sys.argv[1] if len(sys.argv) > 1 else "run"]()
