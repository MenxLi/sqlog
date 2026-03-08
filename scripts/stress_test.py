#!/usr/bin/env python3

from __future__ import annotations

import argparse
import random
import time
from collections import Counter
from concurrent.futures import ProcessPoolExecutor, as_completed

import requests


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Stress test the sqlog HTTP endpoint.",
    )
    parser.add_argument(
        "--base-url",
        default="http://127.0.0.1:3000",
        help="Base URL for the sqlog server.",
    )
    parser.add_argument(
        "--logger-count",
        type=int,
        default=2,
        help="Number of logger names to generate when --logger-names is not provided.",
    )
    parser.add_argument(
        "--logger-names",
        nargs="+",
        help="Explicit logger names. Overrides --logger-count when provided.",
    )
    parser.add_argument(
        "--requests-per-logger",
        type=int,
        default=10000,
        help="Number of requests to send per logger.",
    )
    parser.add_argument(
        "--workers",
        "--concurrency",
        dest="workers",
        type=int,
        default=100,
        help="Number of worker processes issuing requests.",
    )
    parser.add_argument(
        "--level",
        choices=["Trace", "Debug", "Info", "Warn", "Error", "Fatal"],
        default="Info",
        help="Log level value to send in each request.",
    )
    parser.add_argument(
        "--code",
        type=int,
        default=1001,
        help="Integer code included in each log record.",
    )
    parser.add_argument(
        "--message-prefix",
        default="stress-test",
        help="Prefix used when generating log messages.",
    )
    parser.add_argument(
        "--timeout",
        type=float,
        default=5.0,
        help="Per-request timeout in seconds.",
    )
    parser.add_argument(
        "--shuffle-loggers",
        action="store_true",
        help="Shuffle the generated request schedule across logger names.",
    )
    args = parser.parse_args()

    if args.logger_names:
        logger_names = [name.strip() for name in args.logger_names if name.strip()]
        if not logger_names:
            parser.error("--logger-names must contain at least one non-empty value")
        args.logger_names = logger_names
    elif args.logger_count < 1:
        parser.error("--logger-count must be at least 1")

    if args.requests_per_logger < 1:
        parser.error("--requests-per-logger must be at least 1")
    if args.workers < 1:
        parser.error("--workers must be at least 1")
    if args.timeout <= 0:
        parser.error("--timeout must be greater than 0")

    return args


def build_logger_names(args: argparse.Namespace) -> list[str]:
    if args.logger_names:
        return args.logger_names
    return [f"logger-{index:04d}" for index in range(args.logger_count)]


def build_schedule(
    logger_names: list[str],
    requests_per_logger: int,
    shuffle_loggers: bool,
) -> list[str]:
    schedule = []
    for logger_name in logger_names:
        schedule.extend([logger_name] * requests_per_logger)
    if shuffle_loggers:
        random.shuffle(schedule)
    return schedule


def create_session() -> requests.Session:
    session = requests.Session()
    session.headers.update({"Content-Type": "application/json"})
    return session


def send_log(
    session: requests.Session,
    *,
    base_url: str,
    logger_name: str,
    level: str,
    code: int,
    message_prefix: str,
    sequence: int,
    timeout: float,
) -> tuple[bool, int | str, float]:
    started_at = time.perf_counter()
    body = {
        "timestamp": time.time(),
        "level": level,
        "code": code,
        "message": f"{message_prefix} logger={logger_name} seq={sequence}",
    }

    url = f"{base_url.rstrip('/')}/{logger_name}/log"
    try:
        response = session.post(url, json=body, timeout=timeout)
        elapsed = time.perf_counter() - started_at
        if response.ok:
            return True, response.status_code, elapsed
        return False, response.status_code, elapsed
    except requests.RequestException as error:
        elapsed = time.perf_counter() - started_at
        return False, type(error).__name__, elapsed


def chunk_schedule(schedule: list[str], workers: int) -> list[list[tuple[int, str]]]:
    worker_count = min(workers, len(schedule))
    chunks: list[list[tuple[int, str]]] = [[] for _ in range(worker_count)]
    for sequence, logger_name in enumerate(schedule, start=1):
        chunks[(sequence - 1) % worker_count].append((sequence, logger_name))
    return [chunk for chunk in chunks if chunk]


def run_worker(
    batch: list[tuple[int, str]],
    *,
    base_url: str,
    level: str,
    code: int,
    message_prefix: str,
    timeout: float,
) -> tuple[int, list[float], dict[int | str, int]]:
    session = create_session()
    success_count = 0
    latencies: list[float] = []
    failures: Counter[int | str] = Counter()

    for sequence, logger_name in batch:
        ok, status_or_error, elapsed = send_log(
            session,
            base_url=base_url,
            logger_name=logger_name,
            level=level,
            code=code,
            message_prefix=message_prefix,
            sequence=sequence,
            timeout=timeout,
        )
        latencies.append(elapsed)
        if ok:
            success_count += 1
        else:
            failures[status_or_error] += 1

    session.close()
    return success_count, latencies, dict(failures)


def percentile(values: list[float], value: float) -> float:
    if not values:
        return 0.0
    index = int(round((len(values) - 1) * value))
    return values[index]


def main() -> int:
    args = parse_args()
    logger_names = build_logger_names(args)
    schedule = build_schedule(
        logger_names,
        args.requests_per_logger,
        args.shuffle_loggers,
    )
    work_batches = chunk_schedule(schedule, args.workers)
    total_requests = len(schedule)

    print(
        "Starting stress test: "
        f"base_url={args.base_url} total_requests={total_requests} "
        f"workers={len(work_batches)} logger_count={len(logger_names)}"
    )

    success_count = 0
    latencies: list[float] = []
    failures: Counter[int | str] = Counter()

    started_at = time.perf_counter()
    with ProcessPoolExecutor(max_workers=len(work_batches)) as executor:
        futures = [
            executor.submit(
                run_worker,
                batch,
                base_url=args.base_url,
                level=args.level,
                code=args.code,
                message_prefix=args.message_prefix,
                timeout=args.timeout,
            )
            for batch in work_batches
        ]

        for future in as_completed(futures):
            worker_success_count, worker_latencies, worker_failures = future.result()
            success_count += worker_success_count
            latencies.extend(worker_latencies)
            failures.update(worker_failures)

    total_elapsed = time.perf_counter() - started_at
    latencies.sort()
    failure_count = total_requests - success_count
    requests_per_second = total_requests / total_elapsed if total_elapsed > 0 else 0.0

    print("Completed stress test")
    print(f"  successful requests: {success_count}")
    print(f"  failed requests:     {failure_count}")
    print(f"  total duration:      {total_elapsed:.3f}s")
    print(f"  throughput:          {requests_per_second:.2f} req/s")
    print(f"  latency min:         {latencies[0] * 1000:.2f} ms")
    print(f"  latency p50:         {percentile(latencies, 0.50) * 1000:.2f} ms")
    print(f"  latency p95:         {percentile(latencies, 0.95) * 1000:.2f} ms")
    print(f"  latency max:         {latencies[-1] * 1000:.2f} ms")

    if failures:
        print("  failures by status/error:")
        for status_or_error, count in failures.most_common():
            print(f"    {status_or_error}: {count}")

    return 0 if failure_count == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())