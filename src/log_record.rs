use anyhow::Result;
use tokio_rusqlite::{rusqlite, params};

#[derive(serde::Deserialize, Debug, Copy, Clone)]
#[serde(rename_all = "lowercase")]
#[repr(i32)]
pub enum LogLevel {
    Trace = 0,
    Debug = 1, 
    Info = 2,
    Warn = 3,
    Error = 4,
    Fatal = 5,
}

impl From<i32> for LogLevel {
    fn from(value: i32) -> Self {
        match value {
            0 => LogLevel::Trace,
            1 => LogLevel::Debug,
            2 => LogLevel::Info,
            3 => LogLevel::Warn,
            4 => LogLevel::Error,
            5 => LogLevel::Fatal,
            _ => LogLevel::Info, // Default to Info for unknown values
        }
    }
}

#[derive(serde::Deserialize, Debug, Clone)]
pub struct LogRecord {
    pub timestamp: f64,     // Unix timestamp in seconds 
    pub level: LogLevel,
    pub code: i32,          // Optional code for categorizing log messages
    pub message: String,
}

impl LogRecord {
    pub fn fmt(&self) -> String {
        // print with color based on log level
        let level_str = match self.level {
            LogLevel::Trace => "\x1b[34mTRACE\x1b[0m", // Blue
            LogLevel::Debug => "\x1b[36mDEBUG\x1b[0m", // Cyan
            LogLevel::Info => "\x1b[32mINFO\x1b[0m",  // Green
            LogLevel::Warn => "\x1b[33mWARN\x1b[0m",  // Yellow
            LogLevel::Error => "\x1b[31mERROR\x1b[0m", // Red
            LogLevel::Fatal => "\x1b[35mFATAL\x1b[0m", // Magenta
        };

        let time_str = {
            let secs = self.timestamp as i64;
            let nsecs = ((self.timestamp - secs as f64) * 1e9) as u32;

            let dt_utc = chrono::DateTime::<chrono::Utc>::from_timestamp_secs(
                secs,
            ).unwrap_or(chrono::DateTime::<chrono::Utc>::MIN_UTC);
            let dt_utc = dt_utc + chrono::Duration::nanoseconds(nsecs as i64);
            let dt_local = dt_utc.with_timezone(&chrono::Local);
            dt_local.format("%Y-%m-%d %H:%M:%S%.3f").to_string()
        };

        format!("[{}] [{} ({})]: {}", time_str, level_str, self.code, self.message)
    }
}

pub async fn init_database(path: &str) -> Result<()> {
    let conn = tokio_rusqlite::Connection::open(path).await?;
    let init_sql = r#"
    PRAGMA JOURNAL_MODE = MEMORY;
    CREATE TABLE IF NOT EXISTS logs (
        idx INTEGER PRIMARY KEY AUTOINCREMENT,
        timestamp REAL NOT NULL,
        level INTEGER NOT NULL,
        code INTEGER NOT NULL,
        message TEXT NOT NULL
    );"#;
    conn.call(|conn| conn.execute_batch(init_sql)).await?;
    Ok(())
}

pub async fn insert_database(path: &str, records: Vec<LogRecord>) -> Result<()> {
    let conn = tokio_rusqlite::Connection::open(path).await?;
    let insert_sql = "INSERT INTO logs (timestamp, level, code, message) VALUES (?, ?, ?, ?)";
    conn.call(move |conn| -> rusqlite::Result<()> {
        let tx = conn.transaction()?;
        {
            let mut stmt = tx.prepare(insert_sql)?;
            for record in records {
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
    })
    .await?;
    Ok(())
}


/// Drains all log records from the source database into the destination database, 
pub async fn drain_database(src_path: &str, dst_path: &str) -> Result<()> {
    let conn = tokio_rusqlite::Connection::open(dst_path).await?;
    let attach_sql = format!("ATTACH DATABASE '{}' AS src_db", src_path);
    let drain_sql = "
        INSERT INTO logs (timestamp, level, code, message)
        SELECT timestamp, level, code, message FROM src_db.logs
        ORDER BY idx ASC
    ";
    let delete_sql = "DELETE FROM src_db.logs";
    let detach_sql = "DETACH DATABASE src_db";
    conn.call(move |conn| -> rusqlite::Result<()> {
        conn.execute_batch(&[
            &attach_sql,
            drain_sql,
            delete_sql,
            detach_sql,
        ].join(";\n"))?;
        Ok(())
    })
    .await?;
    Ok(())
}

#[derive(serde::Deserialize, Debug, Clone)]
pub struct LogBatch {
    pub timestamps: Vec<f64>,
    pub levels: Vec<LogLevel>,
    pub codes: Vec<i32>,
    pub messages: Vec<String>,
}

impl LogBatch {
    pub fn to_records(self) -> Vec<LogRecord> {
        self.timestamps.into_iter().zip(self.levels).zip(self.codes).zip(self.messages)
            .map(|(((timestamp, level), code), message)| LogRecord {
                timestamp,
                level,
                code,
                message,
            })
            .collect()
    }

    pub fn is_valid(&self) -> bool {
        let len = self.timestamps.len();
        self.levels.len() == len && self.codes.len() == len && self.messages.len() == len
    }
}

pub enum LogType {
    Batch(LogBatch),
    Single(LogRecord),
}
