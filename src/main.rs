use axum::extract::{Path, Json, State, Query};
use axum::http::{header, HeaderMap};
use sqlog::{Sqlog, SqlogConfig, LogType, QueryParams, QueryReturn};
use clap::Parser;
use sqlog::AppError;

/// A high-throughput logging service that accepts log messages via HTTP and stores them in SQLite databases.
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

    /// If set, the server will not print log messages to stdout (only store in files)
    #[arg(short, long, default_value_t = false)]
    quiet: bool,

    /// Token for authenticating log requests (optional),
    /// if set, clients must include this token in the `Authorization` header as `Bearer <token>`
    #[arg(long, default_value = None)]
    token: Option<String>,

    /// Number of shards for each logger (higher means more concurrency but more disk files)
    #[arg(long, default_value_t = 4)]
    n_shards: usize,

    /// Buffer size for each shard (number of log records to buffer before flushing to disk)
    #[arg(long, default_value_t = 1024)]
    buffer_size: usize,

}


#[derive(Clone)]
struct AppState {
    sqlog: Sqlog,
    token: Option<String>,
}

fn authorize(headers: &HeaderMap, token: Option<&str>) -> Result<(), AppError> {
    let Some(expected_token) = token else {
        return Ok(());
    };

    let Some(header_value) = headers.get(header::AUTHORIZATION) else {
        return Err(AppError::Unauthorized("Missing Authorization header".to_string()));
    };

    let Ok(header_value) = header_value.to_str() else {
        return Err(AppError::Unauthorized("Invalid Authorization header".to_string()));
    };

    let Some(provided_token) = header_value.strip_prefix("Bearer ") else {
        return Err(AppError::Unauthorized("Invalid Authorization header".to_string()));
    };

    if provided_token != expected_token {
        return Err(AppError::Unauthorized("Invalid token".to_string()));
    }

    Ok(())
}

async fn log_handler(
    State(state): State<AppState>, 
    headers: HeaderMap,
    Path(logger_name): Path<String>, 
    Json(record): Json<sqlog::LogRecord>, 
) -> Result<(), AppError> {
    authorize(&headers, state.token.as_deref())?;
    state.sqlog.log(&logger_name, LogType::Single(record)).await
}

async fn log_batch_handler(
    State(state): State<AppState>, 
    headers: HeaderMap,
    Path(logger_name): Path<String>, 
    Json(batch_raw): Json<sqlog::LogBatchRaw>, 
) -> Result<(), AppError> {
    authorize(&headers, state.token.as_deref())?;

    let batch = batch_raw.to_batch();
    if !batch.is_valid() {
        return Err(AppError::InvalidInput("Invalid log batch".to_string()));
    }
    state.sqlog.log(&logger_name, LogType::Batch(batch)).await
}

async fn query_handler(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(params): Query<QueryParams>,
    Path(logger_name): Path<String>,
) -> Result<Json<QueryReturn>, AppError> {
    authorize(&headers, state.token.as_deref())?;
    let lock = state.sqlog.lock_of(&logger_name).await;
    let db_path = state.sqlog.resolve_db_path(&logger_name)?;
    match lock {
        Some(lock) => {
            let _guard = lock.lock().await;
            sqlog::SQLiteReader::init( &db_path.to_string_lossy()).await?
                .query(params).await.map(Json)
        }
        None => {
            if std::fs::metadata(&db_path).is_ok() {
                sqlog::SQLiteReader::init( &db_path.to_string_lossy()).await?
                    .query(params).await.map(Json)
            } else {
                Err(AppError::NotFound("Logger not found".to_string()))
            }
        }
    }
}

#[tokio::main]
async fn main() {

    let args = Args::parse();

    let config = SqlogConfig {
        logdir: args.dir.into(),
        verbose: !args.quiet,
        max_loggers: args.logger_capacity,
        logger_config: sqlog::LogLiteConfig {
            n_shards: args.n_shards,
            buffer_size: args.buffer_size,
            flush_interval: std::time::Duration::from_secs(10),
            drain_interval: std::time::Duration::from_secs(60),
        },
    };

    let state = AppState {
        sqlog: Sqlog::new(config),
        token: args.token,
    };

    let app = axum::Router::new()
        .route("/{logger_name}/log", axum::routing::post(log_handler))
        .route("/{logger_name}/log_batch", axum::routing::post(log_batch_handler))  // backward compatibility
        .route("/{logger_name}/log-batch", axum::routing::post(log_batch_handler))
        .route("/{logger_name}/query", axum::routing::get(query_handler))
        .with_state(state.clone());

    let listener = tokio::net::TcpListener::bind(&args.addr).await
        .expect("Failed to bind to address");

    tokio::spawn({
        let sqlog = state.sqlog.clone();
        async move {
            loop {
                tokio::time::sleep(std::time::Duration::from_secs(5)).await;
                sqlog.print_stats();
            }
        }
    });

    println!("Server running on http://{}", args.addr);
    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal()).await
        .expect("Failed to start server");

    state.sqlog.close_all().await;
    println!("Server shutdown gracefully.");
}

async fn shutdown_signal() {
    let ctrl_c = async {
        tokio::signal::ctrl_c().await.unwrap();
    };

    let terminate = async {
        tokio::signal::unix::signal(
            tokio::signal::unix::SignalKind::terminate()
        )
        .unwrap()
        .recv()
        .await;
    };

    tokio::select! {
        _ = ctrl_c => {},
        _ = terminate => {},
    }

    println!("\nShutdown signal received...");
}
