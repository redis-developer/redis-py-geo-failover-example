"""E2E geo failover/failback showcase for redis-py MultiDBClient.

Runs GET/SET traffic against two local Redis containers (see
docker-compose.yml), stops the highest-weight ("active") one to trigger a
failover, then restarts it to observe the automatic fallback. The whole
scenario is automated, including stopping/starting the docker container.

Prerequisites: `docker compose up -d --wait` and dependencies from
requirements.txt (see README.md).
"""

import logging
import socket
import subprocess
import sys
import threading
import time
import warnings
from pathlib import Path

from redis.backoff import ExponentialWithJitterBackoff
from redis.event import EventDispatcher, EventListenerInterface
from redis.exceptions import ConnectionError as RedisConnectionError
from redis.exceptions import TimeoutError as RedisTimeoutError
from redis.multidb.client import MultiDBClient
from redis.multidb.config import DatabaseConfig, MultiDbConfig
from redis.multidb.event import ActiveDatabaseChanged
from redis.multidb.exception import (
    NoValidDatabaseException,
    TemporaryUnavailableException,
)
from redis.retry import Retry

REPO_ROOT = Path(__file__).parent
ACTIVE_SERVICE = "redis-east"  # docker-compose service of the highest-weight DB

EAST_URL = "redis://localhost:16401/0"
WEST_URL = "redis://localhost:16402/0"


def setup_logging() -> None:
    """MultiDBClient logs failover (WARNING) and recovery (INFO) on the
    'redis.multidb.client' logger — INFO severity must be enabled to see both."""
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
        datefmt="%H:%M:%S",
    )
    # MultiDBClient is @experimental and warns on construction; keep output clean.
    warnings.filterwarnings(
        "ignore", category=UserWarning, message="MultiDBClient is an experimental"
    )


def describe(database) -> str:
    kwargs = database.client.get_connection_kwargs()
    return f"{kwargs.get('host')}:{kwargs.get('port')} (weight={database.weight})"


class ActiveDatabaseSwitchListener(EventListenerInterface):
    """The client logs circuit transitions but not the switch itself —
    this listener makes the failover/failback moment explicit."""

    def listen(self, event: ActiveDatabaseChanged):
        print(
            f">>> ACTIVE DATABASE SWITCHED: {describe(event.old_database)} "
            f"-> {describe(event.new_database)}",
            flush=True,
        )


class TrafficGenerator(threading.Thread):
    """Background GET/SET traffic. Any surfaced exception fails the demo."""

    def __init__(self, client: MultiDBClient):
        super().__init__(daemon=True)
        self.client = client
        self._stop_event = threading.Event()
        self.ops = 0
        self.errors: list[Exception] = []

    def run(self):
        i = 0
        while not self._stop_event.is_set():
            i += 1
            try:
                self.client.set(f"key:{i}", f"value:{i}")
                self.client.get(f"key:{i}")
                self.ops += 2
            except Exception as e:  # noqa: BLE001 - any surfaced error fails the demo
                self.errors.append(e)
                print(f"!!! Traffic error: {e!r}", flush=True)
            time.sleep(0.2)

    def stop(self):
        self._stop_event.set()


def docker_compose(*args: str) -> None:
    result = subprocess.run(
        ["docker", "compose", *args],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
    )
    if result.returncode != 0:
        sys.exit(f"'docker compose {' '.join(args)}' failed:\n{result.stderr}")


def run_traffic(traffic: TrafficGenerator, seconds: float, label: str) -> None:
    print(f"--- {label} (running traffic for {seconds:.0f}s) ---", flush=True)
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        time.sleep(2)
        active = traffic.client.command_executor.active_database
        print(f"    traffic ok: {traffic.ops} ops, active={describe(active)}", flush=True)


def main() -> int:
    setup_logging()

    config = MultiDbConfig(
        databases_config=[
            # Higher weight -> preferred (active) database while healthy.
            DatabaseConfig(
                weight=1.0, from_url=EAST_URL, client_kwargs={"decode_responses": True}
            ),
            DatabaseConfig(
                weight=0.5, from_url=WEST_URL, client_kwargs={"decode_responses": True}
            ),
        ],
        # Enough retries to bridge the circuit-opening window, so failover is
        # transparent and no error ever surfaces to the traffic loop.
        # TemporaryUnavailableException (raised while no database is available)
        # is not retried by default, so it is added on top of the standard
        # connection/timeout errors.
        command_retry=Retry(
            backoff=ExponentialWithJitterBackoff(base=0.01, cap=1),
            retries=16,
            supported_errors=(
                RedisConnectionError,
                RedisTimeoutError,
                socket.timeout,
                TemporaryUnavailableException,
            ),
        ),
        # Defaults (min_num_failures=1000) target production traffic volumes;
        # lower thresholds let the failure detector open the circuit within a
        # couple of failed commands in this low-traffic demo.
        min_num_failures=2,
        failures_detection_window=2,
        health_check_interval=1,
        # Fall back to the recovered highest-weight database within seconds
        # instead of the 120s default.
        auto_fallback_interval=5,
        event_dispatcher=EventDispatcher(
            event_listeners={ActiveDatabaseChanged: [ActiveDatabaseSwitchListener()]}
        ),
    )

    print("=== Initializing MultiDBClient against redis-east:16401 (weight=1.0) "
          "and redis-west:16402 (weight=0.5) ===", flush=True)
    try:
        client = MultiDBClient(config)
        client.set("bootstrap", "ok")
    except (RedisConnectionError, ConnectionError, NoValidDatabaseException) as e:
        sys.exit(
            f"Could not connect to both Redis endpoints: {e}\n"
            "Start the infrastructure first: docker compose up -d --wait"
        )

    traffic = TrafficGenerator(client)
    traffic.start()

    try:
        run_traffic(traffic, 10, "Phase 1: traffic flows to the active database (redis-east)")

        print(f"\n!!! Stopping the ACTIVE database container '{ACTIVE_SERVICE}' — "
              "expect a failover WARNING in the logs\n", flush=True)
        docker_compose("stop", ACTIVE_SERVICE)

        run_traffic(traffic, 15, "Phase 2: traffic continues on redis-west, no exceptions")

        print(f"\n!!! Restarting '{ACTIVE_SERVICE}' — expect a recovery INFO log, "
              "then automatic fallback within ~5s\n", flush=True)
        docker_compose("start", ACTIVE_SERVICE)

        run_traffic(traffic, 15, "Phase 3: waiting for fallback to redis-east")
        run_traffic(traffic, 5, "Phase 4: traffic flows on the restored active database")
    finally:
        traffic.stop()
        # Close first to unblock any in-flight Redis calls in the background thread.
        client.close()
        traffic.join(timeout=15)
        if traffic.is_alive():
            sys.exit("Traffic thread did not stop within 15s")

    print(f"\n=== Scenario finished: {traffic.ops} operations, "
          f"{len(traffic.errors)} errors ===", flush=True)
    return 1 if traffic.errors else 0


if __name__ == "__main__":
    sys.exit(main())
