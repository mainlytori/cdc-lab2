"""One node of the cluster: chat with Lamport and vector clocks, causal delivery, and a replicated key-value store.

Nodes talk to each other over HTTP. Every pair of nodes has one ordered channel per direction:
a background thread per peer sends everything queued for that peer, in order, and retries until
the peer answers 200. Every item on a channel has a sequence number, so the receiver can drop
items it already handled (when an answer got lost and the sender retries).
"""
import json
import os
import threading
import time
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

NODE_ID = os.environ["NODE_ID"]                 # e.g. "node-a"
PEERS = os.environ["PEERS"].split(",")          # e.g. ["node-b:8000", "node-c:8000"]
PORT = int(os.environ.get("PORT", "8000"))
# Only for running without Docker: "node-b=127.0.0.1:9001,..." replaces the address of a peer.
OVERRIDE = dict(x.split("=") for x in os.environ.get("PEER_ADDR", "").split(",") if x)

PEER_IDS = [p.split(":")[0] for p in PEERS]     # "node-b:8000" -> "node-b"
ADDR = {pid: OVERRIDE.get(pid, p) for pid, p in zip(PEER_IDS, PEERS)}
ALL_IDS = sorted([NODE_ID, *PEER_IDS])

lock = threading.RLock()


# ---------- channels to the other nodes ----------

class Channel:
    """Ordered, exactly-once delivery of items to one peer. Keeps retrying while the peer is unreachable."""

    def __init__(self, peer):
        self.peer, self.url = peer, f"http://{ADDR[peer]}/internal"
        self.queue, self.next_seq = [], 1           # queue holds (seq, item) that the peer has not confirmed yet
        self.cond = threading.Condition(lock)
        threading.Thread(target=self.run, daemon=True).start()

    def send(self, item):                           # call with lock held
        self.queue.append((self.next_seq, item))
        self.next_seq += 1
        self.cond.notify()

    def run(self):
        while True:
            with self.cond:
                while not self.queue:
                    self.cond.wait()
                batch = self.queue[:200]
            body = json.dumps({"from": NODE_ID, "items": batch}).encode()
            try:
                req = urllib.request.Request(self.url, body, {"Content-Type": "application/json"}, method="POST")
                with urllib.request.urlopen(req, timeout=1) as r:   # a cut connection hangs: give up after 1 s
                    r.read()
            except OSError:
                time.sleep(0.2)
                continue
            with lock:
                last = batch[-1][0]
                self.queue = [x for x in self.queue if x[0] > last]


channels = {}               # peer id -> Channel
received_seq = {p: 0 for p in PEER_IDS}         # last channel sequence number handled, per peer


def broadcast(item):
    for ch in channels.values():
        ch.send(item)


def on_internal(sender, items):
    with lock:
        for seq, item in items:
            if seq <= received_seq[sender]:         # duplicate after a retry
                continue
            received_seq[sender] = seq
            HANDLERS[item["type"]](sender, item)


# ---------- Parts 1-3: chat ----------

lamport = 0
vc = {n: 0 for n in ALL_IDS}            # vector clock of this node: counts every send and every delivery
log = []                                # delivered messages, in delivery order
delivered = {n: 0 for n in ALL_IDS}     # how many messages from each node are in the log
pending = []                            # messages that arrived before something they depend on


def say(text):
    global lamport
    with lock:
        lamport += 1
        vc[NODE_ID] += 1
        msg = {"text": text, "from": NODE_ID, "lamport": lamport, "vc": dict(vc),
               "seen": dict(delivered), "seq": delivered[NODE_ID] + 1}
        log.append(msg)
        delivered[NODE_ID] += 1
        broadcast({"type": "chat", "msg": msg})


def deliverable(msg):
    return all(delivered[n] >= c for n, c in msg["seen"].items())


def deliver(msg):
    global lamport
    lamport = max(lamport, msg["lamport"]) + 1
    for n, c in msg["vc"].items():
        vc[n] = max(vc.get(n, 0), c)
    vc[NODE_ID] += 1
    log.append(msg)
    delivered[msg["from"]] += 1


def on_chat(sender, item):
    msg = item["msg"]
    if msg["seq"] <= delivered[msg["from"]] or any(p["from"] == msg["from"] and p["seq"] == msg["seq"] for p in pending):
        return                                      # already have it: not an event
    pending.append(msg)
    progress = True
    while progress:                                 # delivering one message can unblock others
        progress = False
        for p in list(pending):
            if deliverable(p):
                pending.remove(p)
                deliver(p)
                progress = True


# ---------- Part 4: replicated store ----------

store = {}          # key -> list of versions {"value": ..., "vc": {...}}
own_counter = {}    # key -> highest counter of this node used for that key


def before(x, y):
    """Vector clock x happened before y."""
    keys = x.keys() | y.keys()
    return all(x.get(k, 0) <= y.get(k, 0) for k in keys) and any(x.get(k, 0) < y.get(k, 0) for k in keys)


def same(x, y):
    return all(x.get(k, 0) == y.get(k, 0) for k in x.keys() | y.keys())


def add_version(key, version):
    """Keep every version that no other version is after."""
    versions = store.setdefault(key, [])
    own_counter[key] = max(own_counter.get(key, 0), version["vc"].get(NODE_ID, 0))
    if any(before(version["vc"], v["vc"]) or same(version["vc"], v["vc"]) for v in versions):
        return                                      # old or already known
    store[key] = [v for v in versions if not before(v["vc"], version["vc"])] + [version]


def put(key, value, context):
    with lock:
        clock = {k: int(c) for k, c in context.items() if c}
        clock[NODE_ID] = max(clock.get(NODE_ID, 0), own_counter.get(key, 0)) + 1
        version = {"value": value, "vc": clock}
        add_version(key, version)
        broadcast({"type": "kv", "key": key, "version": version})


def on_kv(sender, item):
    add_version(item["key"], item["version"])


# ---------- Part 6: Chandy-Lamport snapshot ----------
# Works because every channel is FIFO: a marker arrives after everything that was sent before it.

balance = 1000
snapshots = {}      # id -> {"balance": ..., "in_flight": {peer: [...]}, "open": set of peers still recorded}


def transfer(to, amount):
    global balance
    with lock:
        balance -= amount                           # the money leaves at once
        channels[to].send({"type": "money", "amount": amount})


def on_money(sender, item):
    global balance
    balance += item["amount"]
    for s in snapshots.values():
        if sender in s["open"]:                     # sent before the sender's marker, arrived after our record
            s["in_flight"][sender].append(item["amount"])


def record(sid):
    """Record own state, start recording every incoming channel, send a marker on every outgoing channel."""
    snapshots[sid] = {"balance": balance, "in_flight": {p: [] for p in PEER_IDS}, "open": set(PEER_IDS)}
    broadcast({"type": "marker", "id": sid})


def start_snapshot():
    sid = f"{NODE_ID}-{time.time_ns()}"
    with lock:
        record(sid)
    return sid


def on_marker(sender, item):
    sid = item["id"]
    if sid not in snapshots:
        record(sid)                                 # first marker: the channel it came on is empty
    snapshots[sid]["open"].discard(sender)          # this channel is done


HANDLERS = {"chat": on_chat, "kv": on_kv, "money": on_money, "marker": on_marker}


# ---------- HTTP ----------

class Handler(BaseHTTPRequestHandler):
    def reply(self, status, body):
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def body(self):
        return json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))) or "{}")

    def do_GET(self):
        if self.path == "/health":
            return self.reply(200, {"node": NODE_ID})
        if self.path == "/log":
            with lock:
                messages = [{k: m[k] for k in ("text", "from", "lamport", "vc")} for m in log]
            return self.reply(200, {"messages": messages})
        if self.path.startswith("/kv/"):
            with lock:
                versions = [dict(v) for v in store.get(self.path[4:], [])]
            return self.reply(200, {"versions": versions})
        if self.path == "/balance":
            with lock:
                return self.reply(200, {"balance": balance})
        if self.path.startswith("/snapshot/"):
            with lock:
                s = snapshots.get(self.path[len("/snapshot/"):])
                if s is None:
                    return self.reply(404, {"error": "unknown snapshot"})
                answer = {"done": not s["open"], "balance": s["balance"],
                          "in_flight": {p: list(x) for p, x in s["in_flight"].items()}}
            return self.reply(200, answer)
        self.reply(404, {"error": "not found"})

    def do_POST(self):
        if self.path == "/say":
            say(self.body()["text"])
            return self.reply(200, {"ok": True})
        if self.path == "/transfer":
            b = self.body()
            transfer(b["to"], int(b["amount"]))
            return self.reply(200, {"ok": True})
        if self.path == "/snapshot":
            return self.reply(200, {"id": start_snapshot()})
        if self.path == "/internal":
            b = self.body()
            on_internal(b["from"], b["items"])
            return self.reply(200, {"ok": True})
        self.reply(404, {"error": "not found"})

    def do_PUT(self):
        if self.path.startswith("/kv/"):
            b = self.body()
            put(self.path[4:], b["value"], b.get("context") or {})
            return self.reply(200, {"ok": True})
        self.reply(404, {"error": "not found"})

    def log_message(self, *args):
        pass


channels.update({p: Channel(p) for p in PEER_IDS})
ThreadingHTTPServer.daemon_threads = True
ThreadingHTTPServer(("0.0.0.0", PORT), Handler).serve_forever()
