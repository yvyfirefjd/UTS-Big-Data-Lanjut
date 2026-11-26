"""Ekspor snapshot topic -> JSONL (input sc.textFile Soal 2/3).
Pakai: python src\\export_topic.py [--max 0]"""
import argparse, json
from kafka import KafkaConsumer, TopicPartition
import config

ap = argparse.ArgumentParser(); ap.add_argument("--max", type=int, default=0)
a = ap.parse_args()
c = KafkaConsumer(bootstrap_servers=config.BOOTSTRAP, enable_auto_commit=False)
tps = [TopicPartition(config.TOPIC, p) for p in sorted(c.partitions_for_topic(config.TOPIC))]
c.assign(tps); c.seek_to_beginning(*tps)
end = c.end_offsets(tps)          # snapshot tetap = batas akhir saat ekspor dimulai
n = 0
with open(config.JSONL, "w", encoding="utf-8") as f:
    done = False
    while not done:
        for tp, recs in c.poll(timeout_ms=2000, max_records=5000).items():
            for r in recs:
                if r.offset < end[tp]:
                    f.write(r.value.decode("utf-8").replace("\n", " ") + "\n"); n += 1
        done = all(c.position(tp) >= end[tp] for tp in tps) or (a.max and n >= a.max)
print(f"diekspor {n} baris -> {config.JSONL}")
