use std::sync::Arc;
use tokio_rusqlite::{rusqlite, params};
use crate::AppError;

use super::log_record::{LogRecord, LogLevel, LogBatch};
use super::error::AppResult;

pub struct SQLiteDriver {
    pub main_db_path: String,
    pub shard_db_path: String,

    // connection to the main DB, with shard_db attached.
    main_conn: tokio_rusqlite::Connection,
    // connection to the shard DB
    shard_conn: tokio_rusqlite::Connection,
}

pub enum DBTarget {
    Main,
    Shard,
}
impl DBTarget {
    fn as_str(&self) -> &'static str {
        match self {
            DBTarget::Main => "main",
            DBTarget::Shard => "shard_db",
        }
    }
}

impl SQLiteDriver {
    /// Open a shard DB. Shards are ephemeral staging files, so they get an in-memory
    /// journal and no fsyncs. Simply delete the file and start over when it cannot be initialised.
    async fn open_shard(shard_db_path: &str) -> anyhow::Result<tokio_rusqlite::Connection> {
        let init_sql = r#"
            PRAGMA cache_size = -5000;
            PRAGMA journal_mode = MEMORY;
            PRAGMA synchronous = OFF;
            CREATE TABLE IF NOT EXISTS logs (
                idx INTEGER PRIMARY KEY AUTOINCREMENT,
                timestamp REAL NOT NULL,
                level INTEGER NOT NULL,
                code INTEGER NOT NULL,
                message TEXT NOT NULL
            );
        "#;

        for attempt in 0..2 {
            let conn = tokio_rusqlite::Connection::open(shard_db_path).await?;
            match conn.call(|conn| conn.execute_batch(init_sql)).await {
                Ok(()) => return Ok(conn),
                Err(e) if attempt == 0 => {
                    eprintln!("[Warn] Shard {shard_db_path} unusable ({e}), recreating it.");
                    drop(conn);
                    for suffix in ["", "-wal", "-shm"] {
                        std::fs::remove_file(format!("{shard_db_path}{suffix}")).ok();
                    }
                }
                Err(e) => return Err(e.into()),
            }
        }
        unreachable!()
    }

    pub async fn init(
        main_db_path: &str,
        shard_db_path: &str,
    ) -> anyhow::Result<Self> {

        let main_conn = tokio_rusqlite::Connection::open(main_db_path).await?;
        let shard_conn = Self::open_shard(shard_db_path).await?;

        let attach_sql = format!("ATTACH DATABASE '{}' AS shard_db", shard_db_path);
        main_conn.call(move |conn| {
            conn.execute_batch(&attach_sql)
        }).await?;

        for db_target in [DBTarget::Main, DBTarget::Shard] {
            let init_sql = format!(r#"
                CREATE TABLE IF NOT EXISTS {}.logs (
                    idx INTEGER PRIMARY KEY AUTOINCREMENT,
                    timestamp REAL NOT NULL,
                    level INTEGER NOT NULL,
                    code INTEGER NOT NULL,
                    message TEXT NOT NULL
                );
            "#, db_target.as_str());
            main_conn.call(move |conn| {
                conn.execute_batch(&init_sql)
            }).await?;
        }

        main_conn.call(move |conn| {
            conn.execute_batch(
                "CREATE INDEX IF NOT EXISTS main.index_log_ts ON logs(timestamp);"
            )
        }).await?;

        // direct flushes and drain commits both run on this connection, so keep the
        // rollback journal and full sync: a crash mid-drain must roll back
        main_conn.call(move |conn| {
            conn.execute_batch(
                r#" 
                PRAGMA cache_size = -10000; 
                "#
            )
        }).await?;

        Ok(Self { 
            main_db_path: main_db_path.to_string(),
            shard_db_path: shard_db_path.to_string(),
            main_conn,
            shard_conn,
        })
    }

    pub async fn insert_records(&self, target: DBTarget, records: Arc<Vec<LogRecord>>) -> anyhow::Result<()> {
        let insert_sql = r" INSERT INTO main.logs (timestamp, level, code, message) VALUES (?, ?, ?, ?)";
        let conn = match target {
            DBTarget::Main => &self.main_conn,
            DBTarget::Shard => &self.shard_conn,
        };
        conn.call(move |c| -> rusqlite::Result<()> {
            let tx = c.transaction()?;
            {
                let mut stmt = tx.prepare(&insert_sql)?;
                for record in records.iter() {
                    stmt.execute(params![
                        record.timestamp,
                        record.level as i32,
                        record.code,
                        record.message,
                    ])?;
                }
            }
            tx.commit()?;
            Ok(())
        }).await?;
        Ok(())
    }

    pub async fn drain_shard_to_main(&self) -> anyhow::Result<()> {
        let has_rows_sql = "SELECT EXISTS(SELECT 1 FROM shard_db.logs LIMIT 1)";
        let drain_sql = r#"
            INSERT INTO main.logs (timestamp, level, code, message)
            SELECT timestamp, level, code, message FROM shard_db.logs
        "#;
        let delete_sql = "DELETE FROM shard_db.logs";
        self.main_conn.call(move |conn| -> rusqlite::Result<()> {
            let has_rows: i64 = conn.query_row(has_rows_sql, [], |row| row.get(0))?;
            if has_rows == 0 {
                return Ok(());
            }

            let tx = conn.transaction()?;
            tx.execute(drain_sql, [])?;
            tx.execute(delete_sql, [])?;
            tx.commit()?;
            Ok(())
        }).await?;
        Ok(())
    }

    /// Return a drained shard's space to the filesystem. 
    /// Cheap right after drain_shard_to_main: the table is already empty, 
    /// so VACUUM mostly just drops free pages. 
    pub async fn shrink_shard(&self) -> anyhow::Result<()> {
        self.shard_conn.call(|conn| conn.execute_batch("VACUUM;")).await?;
        Ok(())
    }

    pub async fn close(self) -> anyhow::Result<()> {
        tokio::try_join!(
            self.main_conn.close(),
            self.shard_conn.close(),
        )?;
        Ok(())
    }

}

pub struct SQLiteReader {
    main: tokio_rusqlite::Connection,
}

pub const MAX_QUERY_LIMIT: usize = 65535;

#[derive(Default, serde::Deserialize)]
pub struct QueryParams {
    pub offset: Option<usize>,
    pub limit: Option<usize>,
    pub time_start: Option<f64>, 
    pub time_end: Option<f64>,

    /// comma-seperated list of log levels
    pub level: Option<String>,
    /// comma-separated list of codes to filter by
    pub code: Option<String>,
}

#[derive(serde::Serialize)]
pub struct QueryReturn {
    count: usize,
    truncated: bool,
    data: LogBatch,
}

impl SQLiteReader {
    pub async fn init(main_db_path: &str) -> anyhow::Result<Self> {
        let flags = rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX;
        let main = tokio_rusqlite::Connection::open_with_flags(main_db_path, flags).await?;
        Ok(Self { main })
    }

    pub async fn query(&self, params: QueryParams) -> AppResult<QueryReturn> {

        let mut sql = String::from("SELECT timestamp, level, code, message FROM logs");
        let mut conditions = Vec::new();
        let mut values: Vec<rusqlite::types::Value> = Vec::new();
        if let Some(time_start) = params.time_start {
            conditions.push("timestamp >= ?".to_string());
            values.push(rusqlite::types::Value::Real(time_start));
        }
        if let Some(time_end) = params.time_end {
            conditions.push("timestamp <= ?".to_string());
            values.push(rusqlite::types::Value::Real(time_end));
        }
        if let Some(level) = params.level {
            let levels = level.split(',')
                .map(str::trim)
                .map(str::parse::<LogLevel>)
                .collect::<Result<Vec<LogLevel>, _>>()?;
            conditions.push(format!("level IN ({})", vec!["?"; levels.len()].join(", ")));
            values.extend(levels.into_iter().map(|level| rusqlite::types::Value::Integer(level as i32 as i64)));
        }
        if let Some(code) = params.code {
            let codes = code.split(',')
                .map(str::trim)
                .map(str::parse::<i32>)
                .collect::<Result<Vec<i32>, _>>()
                .map_err(|_| AppError::InvalidInput("Failed to parse code".to_string()))?;
            conditions.push(format!("code IN ({})", vec!["?"; codes.len()].join(", ")));
            values.extend(codes.into_iter().map(|code| rusqlite::types::Value::Integer(code as i64)));
        }

        if !conditions.is_empty() {
            sql.push_str(" WHERE ");
            sql.push_str(&conditions.join(" AND "));
        }
        sql.push_str(" ORDER BY timestamp, idx");   // oldest first
        let limit = params.limit.unwrap_or(MAX_QUERY_LIMIT).min(MAX_QUERY_LIMIT);
        // Fetch one row beyond the page so truncated is exact, not just len == limit.
        sql.push_str(" LIMIT ?");
        values.push(rusqlite::types::Value::Integer(limit as i64 + 1));
        if let Some(offset) = params.offset {
            sql.push_str(" OFFSET ?");
            values.push(rusqlite::types::Value::Integer(offset as i64));
        }

        let mut logs = self.main.call(move |conn| {
            let mut stmt = conn.prepare(&sql)?;
            let rows = stmt.query_map(rusqlite::params_from_iter(values.iter()), |row| {
                Ok(LogRecord {
                    timestamp: row.get(0)?,
                    level: LogLevel::from(row.get::<_, i32>(1)?),
                    code: row.get(2)?,
                    message: row.get(3)?,
                })
            })?;
            rows.collect::<rusqlite::Result<Vec<_>>>()
        }).await.map_err(|e| anyhow::anyhow!(e))?;
        let truncated = logs.len() > limit;
        logs.truncate(limit);
        Ok(QueryReturn {
            count: logs.len(),
            truncated,
            data: logs.into(),
        })
    }
}