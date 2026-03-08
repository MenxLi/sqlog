use axum::extract::{Path, Json, State};
use sqlog::{Sqlog, SqlogConfig, LogType};
use clap::Parser;

#[derive(Parser, Debug)]
#[command(author, version, about, long_about = None)]
struct Args {

    /// Host and port to bind the server to (e.g., localhost:3000)
    #[arg(short, long, default_value = "127.0.0.1:3000")]
    addr: String,

    /// Directory to store log files
    #[arg(short, long, default_value = "./logs")]
    dir: String,

    /// Maximum number of loggers to keep in memory
    #[arg(short, long, default_value_t = 16)]
    logger_capacity: usize,

    /// Verbose mode (print logs to console)
    #[arg(long, default_value_t = true)]
    verbose: bool,

    /// Number of shards for each logger (higher means more concurrency but more disk files)
    #[arg(long, default_value_t = 4)]
    n_shards: usize,

    /// Buffer size for each shard (number of log records to buffer before flushing to disk)
    #[arg(long, default_value_t = 1000)]
    buffer_size: usize,

}



#[derive(Clone)]
struct AppState {
    sqlog: Sqlog,
}

async fn log_handler(
    State(state): State<AppState>, 
    Path(logger_name): Path<String>, 
    Json(record): Json<sqlog::LogRecord>, 
) -> String {
    state.sqlog.log(&logger_name, LogType::Single(record)).await.unwrap();
    "OK".to_string()
}

async fn log_batch_handler(
    State(state): State<AppState>, 
    Path(logger_name): Path<String>, 
    Json(batch): Json<sqlog::LogBatch>, 
) -> impl axum::response::IntoResponse {
    use axum::http::StatusCode;
    if !batch.is_valid() {
        return (StatusCode::BAD_REQUEST, "Invalid log batch".to_string());
    }
    state.sqlog.log(&logger_name, LogType::Batch(batch)).await.unwrap();
    return (StatusCode::OK, "OK".to_string());
}

#[tokio::main]
async fn main() {

    let args = Args::parse();

    let config = SqlogConfig {
        logdir: args.dir.into(),
        verbose: args.verbose,
        max_loggers: args.logger_capacity,
        logger_config: sqlog::loglite::LogLiteConfig {
            n_shards: args.n_shards,
            buffer_size: args.buffer_size,
            flush_interval: std::time::Duration::from_secs(10),
            drain_interval: std::time::Duration::from_secs(1),
        },
    };

    let state = AppState {
        sqlog: Sqlog::new(config),
    };

    let app = axum::Router::new()
        .route("/{logger_name}/log", axum::routing::post(log_handler))
        .route("/{logger_name}/log_batch", axum::routing::post(log_batch_handler))
        .with_state(state);

    let listener = tokio::net::TcpListener::bind(&args.addr).await
        .expect("Failed to bind to address");

    axum::serve(listener, app).await
        .expect("Failed to start server");

    println!("Hello, world!");
}
