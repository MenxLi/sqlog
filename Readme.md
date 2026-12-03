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
cargo r --release --bin stress -- -c 64 --loggers 8 --records-per-logger 500000 --batch 32
Completed stress test
  successful HTTP requests: 125000
  failed HTTP requests:     0
  total log records:        4000000
  total duration:           3.506s
  HTTP throughput:          35652 req/s
  record throughput:        1140879 records/s
  client concurrency:       64
  latency p50:              1.36 ms
  latency p95:              3.18 ms
  latency p99:              5.18 ms
  latency max:              25.24 ms
```

</details>

## How does it work?

Sqlog separates accepting logs from storing them:

- Requests are acknowledged as soon as logs are queued in memory, so the HTTP path never waits for disk.
- Sharded workers drain the queue in the background, writing to SQLite concurrently in large batches so commit costs are amortized.
- When the main database is busy, batches are parked in ephemeral shard files and merged back when it frees up, so writers never block each other.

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
- It support three endpoints for logging:
    - `POST /[logger_name]/log`: Accepts a single log in JSON format.
    - `POST /[logger_name]/log-batch`: Accepts a batch of logs in JSON format, where each field is an array of values.
    - `GET /[logger_name]/query`: Queries logs with optional filters.
- Authentication is optional and can be enabled by setting a token in the server CLI config. If enabled, clients should include the token in the `Authorization` header as `Bearer <token>`.

## Endpoints

### `POST /[logger_name]/log`
For single log entry, the body should be a JSON object with the following fields:

| Field     | Type    | Required | Default       | Description |
|-----------|---------|----------|---------------|-------------|
| message   | string  | Yes      | —             | The log message. |
| level     | string  | No       | `"info"`      | The log level ("debug", "info", "warn/warning", "error", "fatal"). |
| code      | integer | No       | `0`           | An integer categorical code associated with the log entry (`i32`). |
| timestamp | number  | No       | current time  | The timestamp of the log entry in seconds since the epoch (`f64`). |

Example:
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

### `POST /[logger_name]/log-batch`
For batch log entry, the body is the plural form of the single log entries (`messages`, `levels`, `codes`, `timestamps`), 
with each field being an array of values. The arrays should have the same length, representing multiple log entries.

Example:
```sh
curl -X POST http://[service_address]/[logger_name]/log-batch \
    -H "Content-Type: application/json" \
    -H "Authorization: Bearer [token]" \
    -d '{
        "timestamps": [1741392000.123, 1741392001.456],
        "levels": ["info", "warning"],
        "codes": [1000, 1001],
        "messages": ["Hello, world!", "Another log message"]
    }'
```

### `GET /[logger_name]/query`
For querying logs, the parameters are passed as query string arguments, all optional:

| Parameter   | Type    | Description |
|-------------|---------|-------------|
| level       | string  | Comma-separated list of log levels to filter by. |
| code        | string  | Comma-separated list of codes to filter by. |
| limit       | integer | Maximum number of log entries to return. |
| offset      | integer | Number of log entries to skip from the beginning. |
| time_start  | number  | Start time for the query range (inclusive). |
| time_end    | number  | End time for the query range (inclusive). |

The return contains a JSON object with the following fields:

| Field     | Type    | Description |
|-----------|---------|-------------|
| count     | integer | The number of log entries returned. |
| truncated | boolean | Indicates if the result was truncated due to the limit. |
| data      | object  | Same as the log-batch format, containing `messages`, `levels`, `codes`, and `timestamps` arrays. |

the `data` is always ordered by timestamp in ascending order (oldest first).

Example: 
```sh
curl -X GET "http://[service_address]/[logger_name]/query?level=info,debug&code=1000&limit=10" \
    -H "Authorization: Bearer [token]"
```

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

## File descriptor limits

Every shard keeps its SQLite connections open, so the server needs roughly `loggers x n_shards x 3` file descriptors. 
<!--(each shard database is opened twice — by its own connection and ATTACHed to the main one — plus the main database), plus one per client socket. -->
On some platforms, e.g. macOS limits a process to 256 by default, which makes database writes fail with `unable to open database file` under load. 
Run `ulimit -n 4096` there before starting the server.
