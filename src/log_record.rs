use super::error::{AppError};

#[derive(serde::Deserialize, serde::Serialize, Debug, Copy, Clone, PartialEq, Eq, Hash)]
#[serde(rename_all = "lowercase")]
#[repr(i32)]
pub enum LogLevel {
    Debug = 0, 
    Info = 1,
    #[serde(alias = "warning")]
    Warn = 2,
    Error = 3,
    Fatal = 4,
}

impl From<i32> for LogLevel {
    fn from(value: i32) -> Self {
        match value {
            0 => LogLevel::Debug,
            1 => LogLevel::Info,
            2 => LogLevel::Warn,
            3 => LogLevel::Error,
            4 => LogLevel::Fatal,
            _ => LogLevel::Info, // Default to Info for unknown values
        }
    }
}

impl std::str::FromStr for LogLevel {
    type Err = AppError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value.to_lowercase().as_str() {
            "debug" => Ok(LogLevel::Debug),
            "info" => Ok(LogLevel::Info),
            "warn" | "warning" => Ok(LogLevel::Warn),
            "error" => Ok(LogLevel::Error),
            "fatal" => Ok(LogLevel::Fatal),
            "0" => Ok(LogLevel::Debug),
            "1" => Ok(LogLevel::Info),
            "2" => Ok(LogLevel::Warn),
            "3" => Ok(LogLevel::Error),
            "4" => Ok(LogLevel::Fatal),
            _ => Err(AppError::InvalidInput(format!("unknown log level: {}", value))),
        }
    }
}

fn default_timestamp() -> f64 {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default();
    now.as_secs_f64()
}
fn default_log_level() -> LogLevel {
    LogLevel::Info
}

#[derive(serde::Deserialize, Debug, Clone)]
pub struct LogRecord {
    /// Unix timestamp in seconds, default to current time if not provided
    #[serde(default = "default_timestamp")]
    pub timestamp: f64,     

    /// Log level, default to Info if not provided
    #[serde(default = "default_log_level")]
    pub level: LogLevel,

    /// Optional code field for categorizing logs, default to 0 if not provided
    #[serde(default)]
    pub code: i32,

    /// The log message content
    pub message: String,
}

impl LogRecord {
    pub fn format(level: LogLevel, code: i32, timestamp: f64, message: &str) -> String {
        let level_str = match level {
            LogLevel::Debug => "\x1b[34mDEBUG\x1b[0m", // Blue
            LogLevel::Info => "\x1b[36mINFO\x1b[0m", // Cyan
            LogLevel::Warn => "\x1b[33mWARN\x1b[0m",  // Yellow
            LogLevel::Error => "\x1b[31mERROR\x1b[0m", // Red
            LogLevel::Fatal => "\x1b[35mFATAL\x1b[0m", // Magenta
        };

        let time_str = {
            let secs = timestamp as i64;
            let nsecs = ((timestamp - secs as f64) * 1e9) as u32;

            let dt_utc = chrono::DateTime::<chrono::Utc>::from_timestamp_secs(
                secs,
            ).unwrap_or(chrono::DateTime::<chrono::Utc>::MIN_UTC);
            let dt_utc = dt_utc + chrono::Duration::nanoseconds(nsecs as i64);
            let dt_local = dt_utc.with_timezone(&chrono::Local);
            dt_local.format("%Y-%m-%d %H:%M:%S%.3f").to_string()
        };

        format!("[{}] [{} ({})]: {}", time_str, level_str, code, message)
    }
}

/// An intermidiate struct for deserializing log batches from JSON, 
/// allowing optional fields with defaults
#[derive(serde::Deserialize, Debug, Clone)]
pub struct LogBatchRaw {
    #[serde(default)]
    pub timestamps: Option<Vec<f64>>,
    #[serde(default)]
    pub levels: Option<Vec<LogLevel>>,
    #[serde(default)]
    pub codes: Option<Vec<i32>>,
    pub messages: Vec<String>,
}

impl LogBatchRaw {
    pub fn to_batch(self) -> LogBatch {
        let len = self.messages.len();
        let timestamps = self.timestamps.unwrap_or_else(|| vec![default_timestamp(); len]);
        let levels = self.levels.unwrap_or_else(|| vec![default_log_level(); len]);
        let codes = self.codes.unwrap_or_else(|| vec![0; len]);
        LogBatch {
            timestamps,
            levels,
            codes,
            messages: self.messages,
        }
    }
}

#[derive(serde::Deserialize, serde::Serialize, Debug, Clone)]
pub struct LogBatch {
    pub timestamps: Vec<f64>,
    pub levels: Vec<LogLevel>,
    pub codes: Vec<i32>,
    pub messages: Vec<String>,
}

impl From<Vec<LogRecord>> for LogBatch {
    fn from(records: Vec<LogRecord>) -> Self {
        let len = records.len();
        let mut timestamps = Vec::with_capacity(len);
        let mut levels = Vec::with_capacity(len);
        let mut codes = Vec::with_capacity(len);
        let mut messages = Vec::with_capacity(len);
        for record in records {
            timestamps.push(record.timestamp);
            levels.push(record.level);
            codes.push(record.code);
            messages.push(record.message);
        }
        Self {
            timestamps,
            levels,
            codes,
            messages,
        }
    }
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

    pub fn iter_fields(&self) -> impl Iterator<Item = (f64, LogLevel, i32, &str)> {
        let len = self.messages.len().min(self.timestamps.len())
            .min(self.levels.len()).min(self.codes.len());
        (0..len).map(move |i| (self.timestamps[i], self.levels[i], self.codes[i], self.messages[i].as_str()))
    }
}

pub enum LogType {
    Batch(LogBatch),
    Single(LogRecord),
}
