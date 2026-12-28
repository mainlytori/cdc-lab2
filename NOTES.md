# Notes

Team: Tomiris Kuanysh (IT-2405), Kamila Balykova (IT-2406)

**How to run my image:**

```bash
docker pull ghcr.io/GITHUB-NAME/cdc-lab2:COMMIT-SHA
IMAGE=ghcr.io/GITHUB-NAME/cdc-lab2:COMMIT-SHA docker compose up      # three nodes on ports 8001-8003
curl -X POST localhost:8001/say -d '{"text": "hi"}'
curl localhost:8002/log
```

The image only needs `NODE_ID` and `PEERS`; it listens on port 8000. Everything is kept in memory.

**One design decision and why:**

All traffic between two nodes (chat messages, store versions, money transfers and snapshot markers) goes through
one ordered channel per peer. A background thread per peer sends everything queued for that peer in batches over
HTTP, with a 1 s timeout, and retries until it gets a 200. Every item carries a sequence number, so when an answer is
lost and the sender retries, the receiver skips what it already handled. This gives us exactly-once delivery during
partitions (Parts 1, 4, 5). It also gives FIFO channels, which Chandy-Lamport (Part 6) needs: a marker can never
overtake a transfer that was sent before it. On top of the channel, chat messages carry `seen` (how many messages from
each node the sender had delivered) and wait in a pending list until the receiver has delivered at least as many, which
gives causal order (Part 3).

**One bug I had, how I found it, and a link to the commit that fixed it:**

TODO
