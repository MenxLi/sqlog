# Sqlog

Fast logging server backed by sharded SQLite.

Handles 100k writes/sec at roughly 10 ms latency.

<details>
<summary>
Stress test.
</summary>

```sh
# start the server
cargo r --release -- --n-shards 8 -q
```

```sh
# run stress test
python scripts/stress_test.py --logger-count 4 --requests-per-logger 100_000 --workers 32 --threads-per-worker 4 --batch-size=8
Starting stress test: base_url=http://127.0.0.1:3000 total_records=400000 http_requests=50000 workers=32 threads_per_worker=4 logger_count=4 batch_size=8
Completed stress test
  successful HTTP requests: 50000
  failed HTTP requests:     0
  total log records:        400000
  total duration:           3.094s
  HTTP throughput:          16160.64 req/s
  record throughput:        129285.10 records/s
  latency min:              0.62 ms
  latency p50:              4.00 ms
  latency p95:              27.30 ms
  latency max:              111.15 ms
```

</details>

## Usage
- Use `--help` to see all config options.
- The app support multiple loggers, each identified by a unique name in the URL path. Each logger writes to its own SQLite database file (and sharded into multiple files internally for performance).
- Each log can be associate an integer categorical code.
- It support two endpoints for logging:
    - `POST /[logger_name]/log`: Accepts a single log record in JSON format.
    - `POST /[logger_name]/log_batch`: Accepts a batch of log records in JSON format, where each field is an array of values.
- Authentication is optional and can be enabled by setting a token in the server CLI config. If enabled, clients should include the token in the `Authorization` header as `Bearer <token>`.

## Example

Send a single log record:
```sh
curl -X POST http://[service_address]/[logger_name]/log \
    -H "Content-Type: application/json" \
    -H "Authorization: Bearer [token]" \
    -d '{
        "timestamp": 1741392000.123,
        "level": "info",
        "code": 1000,
        "message": "Hello, world!",
    }'
```

Send a batch of log records:
```sh
curl -X POST http://[service_address]/[logger_name]/log_batch \
    -H "Content-Type: application/json" \
    -H "Authorization: Bearer [token]" \
    -d '{
        "timestamps": [1741392000.123, 1741392000.456],
        "levels": ["info", "warn"],
        "codes": [1000, 1001],
        "messages": ["service started", "high memory usage"]
    }'
```







