use std::collections::HashMap;
use std::path::PathBuf;
use tokio::sync::Mutex;
use std::sync::Arc;
use anyhow::Result;

use crate::AppResult;

use super::log_record::{LogRecord, LogType};
use super::loglite::{LogLite, LogLiteConfig};
use super::stat_counter::StatCounter;
use super::error::AppError;

pub struct SqlogConfig {
    pub logdir: PathBuf,
    pub verbose: bool,
    pub max_loggers: usize,
    pub logger_config: LogLiteConfig,
}

#[derive(Clone)]
pub struct Sqlog {
    config: Arc<SqlogConfig>,
    loggers: Arc<Mutex<HashMap<String, Arc<LogLite>>>>,
    stat: Arc<std::sync::Mutex<StatCounter>>,
}

pub async fn clear_unused_loggers(loggers: &mut HashMap<String, Arc<LogLite>>) {
    // map lock held by caller, so no new clone can appear, 
    // hence into_inner on each extracted Arc should not fail.
    let mut evicted = loggers.extract_if(
        |_, logger| Arc::strong_count(logger) == 1 && logger.is_db_idle(),
    );
    while let Some((_, logger)) = evicted.next() {
        if let Some(inner) = Arc::into_inner(logger) {
            inner.close().await;
        }
    }
}

impl Sqlog {
    pub fn new(config: SqlogConfig) -> Self {
        if !config.logdir.exists() {
            std::fs::create_dir(&config.logdir).expect("Failed to create log directory");
        }

        Self {
            config: Arc::new(config),
            loggers: Arc::new(Mutex::new(HashMap::new())),
            stat: Arc::new(std::sync::Mutex::new(StatCounter::new())),
        }
    }

    pub fn print_stats(&self) {
        let mut stat = self.stat.lock().unwrap();
        let time_str = chrono::Local::now().format("%Y-%m-%d %H:%M:%S").to_string();
        stat.update(None);
        println!("[{}] {}", time_str, stat.fmt());
    }

    fn validate_logger_name(logger_name: &str) -> Result<(), AppError> {
        if logger_name.contains('/') || logger_name.contains('\\') || logger_name.contains("..") {
            return Err(AppError::InvalidInput(format!("Invalid logger name: {}", logger_name)));
        }
        Ok(())
    }

    pub async fn log(&self, logger_name: &str, value: LogType) -> Result<(), AppError> {
        Self::validate_logger_name(logger_name)?;

        {
            let mut stat = self.stat.lock().unwrap();
            stat.update(Some(&value));
        }

        if self.config.verbose {
            match &value {
                LogType::Single(record) => println!(
                    "[{}] {}", logger_name, 
                    LogRecord::format(record.level, record.code, record.timestamp, &record.message)
                ), 
                LogType::Batch(batch) => {
                    let output = batch.iter_fields()
                        .map(|(timestamp, level, code, message)| {
                            format!("[{}] {}", logger_name, LogRecord::format(level, code, timestamp, message))
                        })
                        .collect::<Vec<_>>()
                        .join("\n");
                    println!("{}", output);
                }
            }
        }

        let logger = {
            let mut loggers = self.loggers.lock().await;

            // fast path: logger already exists in the map
            if let Some(existing) = loggers.get(logger_name) {
                Arc::clone(existing)
            } 
            // slow path: logger not found, create a new one
            else {
                if loggers.len() >= self.config.max_loggers {
                    clear_unused_loggers(&mut loggers).await;
                    if loggers.len() >= self.config.max_loggers {
                        return Err(AppError::Overload("Maximum number of loggers reached and no unused loggers to clear".to_string()));
                    }
                }

                let logger_path = self.resolve_db_path(logger_name)?;
                let logger = Arc::new(LogLite::spawn(logger_path, &self.config.logger_config).await?);
                loggers.insert(logger_name.to_string(), Arc::clone(&logger));
                logger
            }
        };

        logger.log(value).await?;
        Ok(())
    }

    pub async fn lock_of(&self, logger_name: &str) -> Option<Arc<Mutex<()>>> {
        Self::validate_logger_name(logger_name).ok()?;
        let loggers = self.loggers.lock().await;
        loggers.get(logger_name).map(|logger| Arc::clone(&logger.lock))
    }

    pub fn resolve_db_path(&self, logger_name: &str) -> AppResult<PathBuf> {
        Self::validate_logger_name(logger_name)?;
        Ok(self.config.logdir.join(format!("{}.db", logger_name)))
    }

    pub async fn close_all(&self) {
        let mut loggers = self.loggers.lock().await;
        for (_, logger) in loggers.drain() {
            if let Some(logger) = Arc::into_inner(logger) {
                logger.close().await;
            } else {
                println!("[!Error] Failed to unwrap logger Arc, some resources may not be released properly");
            }
        }
    }
}