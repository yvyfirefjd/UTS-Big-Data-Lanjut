"""Bukti Soal 1b: jumlah pesan, offset tiap partisi, laju (sampel 2x).
Pakai: python src\\kafka_stats.py [--interval 30]"""
import argparse, time
from kafka import KafkaConsumer, TopicPartition
import config

def snap(c, tps):
    return c.beginning_offsets(tps), c.end_offsets(tps)

ap = argparse.ArgumentParser(); ap.add_argument("--interval", type=int, default=30)
a = ap.parse_args()
c = KafkaConsumer(bootstrap_servers=config.BOOTSTRAP)
tps = [TopicPartition(config.TOPIC, p) for p in sorted(c.partitions_for_topic(config.TOPIC))]
b1, e1 = snap(c, tps); t1 = time.time()
print(f"{'partisi':<8}{'begin':>12}{'end':>12}{'jumlah':>12}")
for tp in tps:
    print(f"{tp.partition:<8}{b1[tp]:>12}{e1[tp]:>12}{e1[tp]-b1[tp]:>12}")
tot1 = sum(e1[tp] - b1[tp] for tp in tps)
print("TOTAL pesan:", tot1)
time.sleep(a.interval)
b2, e2 = snap(c, tps)
tot2 = sum(e2[tp] - b2[tp] for tp in tps)
print(f"Laju: {(tot2-tot1)/(time.time()-t1):.2f} pesan/detik  (selama {a.interval}s, +{tot2-tot1} pesan)")
