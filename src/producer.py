"""Soal 1b - SSE Wikimedia -> Kafka.
- User-Agent deskriptif, reconnect + backoff, resume lewat Last-Event-ID
- hanya field yang perlu; user anonim (IP) di-hash SHA-256+salt
- key pesan = wiki:title  (lihat tabel keputusan desain: menghindari skew key=wiki)
Pakai:  python src\\producer.py [--minutes 15]
"""
import argparse, hashlib, ipaddress, json, logging, sys, time
import requests
from kafka import KafkaProducer
import config

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s",
                    handlers=[logging.StreamHandler(), logging.FileHandler(config.PROC / "producer.log")])
log = logging.getLogger("producer")

def is_ip(s):
    try: ipaddress.ip_address(s); return True
    except Exception: return False

def mask_user(u):
    if u and is_ip(u):
        return "anon_" + hashlib.sha256((config.HASH_SALT + u).encode()).hexdigest()[:16], True
    return u, False

def slim(e):
    if not e.get("wiki"):
        return None
    user, anon = mask_user(e.get("user"))
    ln = e.get("length") or {}
    return {
        "eid": e.get("id") if e.get("id") is not None else e.get("log_id"),
        "id": e.get("id"), "type": e.get("type"), "wiki": e["wiki"],
        "server_name": e.get("server_name"), "title": e.get("title"),
        "namespace": e.get("namespace"), "user": user, "anon": anon,
        "bot": bool(e.get("bot")), "minor": bool(e.get("minor")),
        "timestamp": e.get("timestamp"),
        "length_old": ln.get("old"), "length_new": ln.get("new"),
        "comment": e.get("comment"),
    }

def sse_events(state):
    h = {"User-Agent": config.USER_AGENT, "Accept": "text/event-stream"}
    if state.get("last_id"):
        h["Last-Event-ID"] = state["last_id"]
    with requests.get(config.STREAM_URL, headers=h, stream=True, timeout=(10, 60)) as r:
        r.raise_for_status()
        r.encoding = "utf-8"
        log.info("terhubung ke EventStreams (resume=%s)", bool(state.get("last_id")))
        for line in r.iter_lines(decode_unicode=True):
            if not line or line.startswith(":"):
                continue
            if line.startswith("id:"):
                state["last_id"] = line[3:].strip()
            elif line.startswith("data:"):
                try:
                    yield json.loads(line[5:])
                except json.JSONDecodeError:
                    state["bad"] = state.get("bad", 0) + 1

def main():
    ap = argparse.ArgumentParser(); ap.add_argument("--minutes", type=float, default=0)
    a = ap.parse_args()
    prod = KafkaProducer(bootstrap_servers=config.BOOTSTRAP, acks="all", retries=10,
                         linger_ms=50, compression_type="gzip",
                         key_serializer=lambda k: k.encode(),
                         value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode())
    state, sent, errs = {}, 0, 0
    t0 = tlast = time.time(); nlast = 0; backoff = 1
    end = t0 + a.minutes * 60 if a.minutes else None
    try:
        while not end or time.time() < end:
            try:
                for e in sse_events(state):
                    m = slim(e)
                    if m:
                        prod.send(config.TOPIC, key=f"{m['wiki']}:{m['title']}", value=m)
                        sent += 1; backoff = 1
                    now = time.time()
                    if now - tlast >= 10:
                        log.info("terkirim=%d  laju=%.1f pesan/dtk  rata2=%.1f  bad=%d",
                                 sent, (sent - nlast) / (now - tlast), sent / (now - t0), state.get("bad", 0))
                        tlast, nlast = now, sent
                    if end and now >= end: break
            except (requests.RequestException, OSError) as ex:
                errs += 1
                log.warning("putus (%s) -> reconnect %ds", ex, backoff)
                time.sleep(backoff); backoff = min(backoff * 2, 30)
    except KeyboardInterrupt:
        pass
    finally:
        prod.flush(); prod.close()
        dur = time.time() - t0
        log.info("SELESAI: %d pesan / %.0f dtk = %.1f pesan/dtk, reconnect=%d", sent, dur, sent / max(dur, 1), errs)

if __name__ == "__main__":
    main()
