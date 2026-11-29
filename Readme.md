# Sqlog

Fast logging server backed by SQLite, with concurrent write shards.

Handles 1 million records/sec at <10 ms latency.

<details>
<summary>
Stress test.
</summary>

Below test runs on my machine with AMD Ryzen 5 7500F CPU 
with Samsung SSD 980 under WSL2 environment.

```sh
# start the server
cargo r --release --bin sqlog -- --n-shards 8 -q
```

```sh
# run stress test
cargo run --release --bin stress -- -c 64 --loggers 8 --records-per-logger 500000 --batch 32
Completed stress test
  successful HTTP requests: 125000
  failed HTTP requests:     0
  total log records:        4000000
  total duration:           4.002s
  HTTP throughput:          31232 req/s
  record throughput:        999437 records/s
  client concurrency:       64
  latency p50:              1.57 ms
  latency p95:              3.82 ms
  latency p99:              6.29 ms
  latency max:              28.42 ms
```

</details>

## Usage

```sh
# build the project
cargo build --release

# run the server
./target/release/sqlog
```

- Use `--help` to see all config options.
- The app support multiple loggers, each identified by name in the URL path. Each logger writes to its own SQLite database file.
- Each log can be associated with an integer categorical code.
- It support two endpoints for logging:
    - `POST /[logger_name]/log`: Accepts a single log in JSON format.
    - `POST /[logger_name]/log_batch`: Accepts a batch of logs in JSON format, where each field is an array of values.
- Authentication is optional and can be enabled by setting a token in the server CLI config. If enabled, clients should include the token in the `Authorization` header as `Bearer <token>`.

## Example

Send a single log:
```sh
curl -X POST http://[service_address]/[logger_name]/log \
    -H "Content-Type: application/json" \
    -H "Authorization: Bearer [token]" \
    -d '{
        "timestamp": 1741392000.123,
        "level": "info",
        "code": 1000,
        "message": "Hello, world!"
    }'
```

Of the fields, only `message` is required.   
Send a batch of logs, omitting `timestamp` and `code` to use defaults:
```sh
curl -X POST http://[service_address]/[logger_name]/log_batch \
    -H "Content-Type: application/json" \
    -H "Authorization: Bearer [token]" \
    -d '{
        "levels": ["info", "warning"],
        "messages": ["service started", "high memory usage"]
    }'
```

## Body arguments

For single log entry, the body should be a JSON object with the following fields:

| Field     | Type    | Required | Default       | Description |
|-----------|---------|----------|---------------|-------------|
| message   | string  | Yes      | —             | The log message. |
| level     | string  | No       | `"info"`      | The log level ("debug", "info", "warn/warning", "error", "fatal"). |
| code      | integer | No       | `0`           | An integer categorical code associated with the log entry (`i32`). |
| timestamp | number  | No       | current time  | The timestamp of the log entry in seconds since the epoch (`f64`). |

For batch log entry, the body is the plural form of the single log entries (`messages`, `levels`, `codes`, `timestamps`), 
with each field being an array of values. The arrays should have the same length, representing multiple log entries.

## Data storage 

Each logger writes its logs to a separate SQLite database file. 
The database schema includes a table for log entries with columns corresponding to the fields described above: 

```sql
CREATE TABLE logs (
    idx INTEGER PRIMARY KEY AUTOINCREMENT,
    timestamp REAL NOT NULL,
    level INTEGER NOT NULL,
    code INTEGER NOT NULL,
    message TEXT NOT NULL
);
```
The level-name mapping:
```
0 = "debug"
1 = "info"
2 = "warn"
3 = "error"
4 = "fatal"
```
