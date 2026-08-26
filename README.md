# redis-py-geo-failover-example

This repo provides docker-based infrastructure and an E2E executable script showcasing geo
failover/failback with the [redis-py](https://github.com/redis/redis-py) `MultiDBClient` API.

Locally, the "geo distributed" setup is simulated by two independent standalone Redis containers.
There is no replication between them — in production this would be a Redis Active-Active
deployment where data is synchronized. The goal here is purely to demonstrate how the client
fails over from one endpoint to another and falls back once the preferred endpoint recovers.

## What the demo does

1. Connects a `MultiDBClient` to two Redis endpoints: `redis-east` (weight `1.0`, the active
   database) and `redis-west` (weight `0.5`).
2. Generates continuous GET/SET traffic in the background.
3. Automatically stops the `redis-east` container — the client detects the outage, logs a
   failover WARNING, and transparently routes traffic to `redis-west`. No exceptions surface.
4. Automatically restarts `redis-east` — health checks detect the recovery (INFO log), and
   within ~5 seconds (`auto_fallback_interval`) traffic falls back to the highest-weight endpoint.
5. Prints a summary and exits.

## 1. Setup infrastructure

Requires Docker with the compose plugin.

```bash
docker compose up -d --wait
```

This starts two standalone Redis 8.2 containers:

| Service      | Container    | Host port | Weight in the demo |
|--------------|--------------|-----------|--------------------|
| `redis-east` | `redis-east` | `16401`   | `1.0` (active)     |
| `redis-west` | `redis-west` | `16402`   | `0.5` (standby)    |

Verify both are healthy:

```bash
docker compose ps
```

## 2. Install dependencies

Requires Python 3.10+. `MultiDBClient` ships with redis-py since 7.0.0, but needs the
`circuit_breaker` extra (pulls in `pybreaker`) — a plain `pip install redis` is not enough:

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

## 3. Run the scenario

```bash
python main.py
```

The container stop/start is fully automated — the script shells out to `docker compose`
and prints a banner before doing so. Watch the output for the failover WARNING, the
`>>> ACTIVE DATABASE SWITCHED` events, and the recovery INFO log.

If you prefer to trigger the outage manually instead, comment out the `docker_compose("stop", ...)`
/ `docker_compose("start", ...)` lines in `main.py` and run these from a second terminal while
the script is running:

```bash
docker compose stop redis-east    # trigger failover
docker compose start redis-east   # trigger failback
```

## 4. Cleanup

```bash
docker compose down
deactivate   # leave the virtualenv
```

> **Note**: `MultiDBClient` is marked experimental in redis-py 8.1.0 and its API may change.
