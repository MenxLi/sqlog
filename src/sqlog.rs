use std::collections::HashMap;
use std::path::PathBuf;
use tokio::sync::Mutex;
use std::sync::Arc;
use anyhow::Result;

use super::log_record::{LogType};
use super::loglite::{LogLite, LogLiteConfig};
use super::stat_counter::StatCounter;

pub struct SqlogConfig {
    pub logdir: PathBuf,
    pub verbose: bool,
    pub max_loggers: usize,
    pub logger_config: LogLiteConfig,
}

#[derive(Clone)]
pub struct Sqlog {
    config: Arc<SqlogConfig>,
    loggers: Arc<Mutex<HashMap<String, LogLite>>>,
    stat: Arc<std::sync::Mutex<StatCounter>>,
}

pub async fn clear_unused_loggers(loggers: &mut HashMap<String, LogLite>) {
    // flush all loggers to try some direct flushes to parent database, 
    // which may make some loggers clear and can be removed...but not guaranteed.
    // TODO: parallel flushes to speed up the process?
    for logger in loggers.values() {
        if !logger.is_clear() && logger.is_db_idle() {
            logger.flush_all().await;
        }
    }

    let keys_to_remove = loggers.iter()
        .filter_map(|(name, logger)| {
            if logger.is_clear() {
                Some(name.clone())
            } else {
                None
            }
        })
        .collect::<Vec<_>>();

    for key in keys_to_remove {
        if let Some(logger) = loggers.remove(&key) {
            logger.close().await;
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

    pub async fn log(&self, logger_name: &str, value: LogType) -> Result<()> {
        if logger_name.contains('/') || logger_name.contains('\\') || logger_name.contains("..") {
            return Err(anyhow::anyhow!("Invalid logger name: {}", logger_name));
        }

        {
            let mut stat = self.stat.lock().unwrap();
            stat.update(&value);
        }

        if self.config.verbose {
            match &value {
                LogType::Single(record) => println!("[{}] {}", logger_name, record.fmt()), 
                LogType::Batch(batch) => {
                    let batch = batch.clone();
                    let lines = batch.to_records().into_iter()
                        .map(|r| format!("[{}] {}", logger_name, r.fmt()))
                        .collect::<Vec<_>>();
                    let output = lines.join("\n");
                    println!("{}", output);
                }
            }
        }

        {
            print!("\r{}\r", self.stat.lock().unwrap().fmt());
            use std::io::Write;
            std::io::stdout().flush().unwrap();
        }

        let mut loggers = self.loggers.lock().await;
        if let Some(logger) = loggers.get(logger_name) {
            logger.log(value).await.unwrap();
        } else {
            if loggers.len() >= self.config.max_loggers {
                clear_unused_loggers(&mut loggers).await;
                if loggers.len() >= self.config.max_loggers {
                    return Err(anyhow::anyhow!("Maximum number of loggers reached and no unused loggers to clear"));
                }
            }

            let logger_path = self.config.logdir.join(format!("{}.db", logger_name));
            let logger = LogLite::spawn(logger_path, &self.config.logger_config).await.unwrap();
            logger.log(value).await?;
            loggers.insert(logger_name.to_string(), logger);
        }
        Ok(())
    }

    pub async fn close_all(&self) {
        let mut loggers = self.loggers.lock().await;
        for (_, logger) in loggers.drain() {
            logger.close().await;
        }
    }
}