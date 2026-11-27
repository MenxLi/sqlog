use std::sync::Arc;
use tokio::sync::{watch, mpsc, Mutex};
use anyhow::Result;
use super::log_record::LogRecord; 
use super::sqlite_driver::{DBTarget, SQLiteDriver};

pub struct LogWorker {
    pub shutdown_rx: watch::Receiver<bool>,
    pub wakeup_drain_tx: watch::Sender<bool>,
    pub log_rx: Arc<Mutex<mpsc::Receiver<Vec::<LogRecord>>>>,
    pub lock: Arc<Mutex<()>>,
    pub driver: SQLiteDriver,
    pub buffer_size: usize,
    pub state: Mutex<WorkerState>,
}

pub struct WorkerState {
    buffer: Vec<LogRecord>,
    last_flush: std::time::Instant,
    drained: bool,
}

impl WorkerState {
    pub fn new(expected_buffer_size: usize) -> Self {
        Self {
            buffer: Vec::with_capacity(expected_buffer_size + expected_buffer_size / 2),
            last_flush: std::time::Instant::now(),
            drained: true,
        }
    }
}

impl LogWorker {

    pub async fn run(&self) {
        loop {
            let record = {
                let mut rx = self.log_rx.lock().await;
                rx.recv().await
            };

            match record {
                Some(record) => {
                    let need_flush = {
                        let mut state = self.state.lock().await;
                        state.buffer.extend(record);
                        state.buffer.len() >= self.buffer_size
                    };
                    if need_flush {
                        self.flush().await;
                    }
                }
                None => {
                    self.flush().await;
                    break;
                }
            }
        }

        self.drain().await.unwrap_or_else(|e| {
            println!("[!Error] Failed to drain logs during shutdown: {}", e);
        });
        
    }

    pub async fn drain(&self) -> Result<()> {
        // hold a lock to ensure no flush is happening during drain
        let mut state = self.state.lock().await;   
        if state.drained {
            return Ok(())
        }
        let _lock = self.lock.lock().await;
        self.driver.drain_shard_to_main().await?;
        state.drained = true;
        Ok(())
    }

    pub async fn flush_loop(&self, min_flush_interval: std::time::Duration) {
        let mut shutdown_rx = self.shutdown_rx.clone();
        loop {
            if shutdown_rx.borrow().clone() { break; }
            tokio::select! {
                _ = tokio::time::sleep(min_flush_interval) => {
                    self.flush().await;
                }
                _ = shutdown_rx.changed() => {
                    break;
                }
            }
        }
    }

    pub async fn flush(&self) {
        let mut state = self.state.lock().await;
        if state.buffer.is_empty() { return; }

        let mut buffer = Vec::with_capacity(self.buffer_size);
        std::mem::swap(&mut buffer, &mut state.buffer);
        let buffer = Arc::new(buffer);

        // first try directly flush to parent database
        let mut direct_flushed = false;
        if let Ok(_lock) = self.lock.try_lock() {
            match self.driver.insert_records(DBTarget::Main, Arc::clone(&buffer)).await {
                Ok(()) => direct_flushed = true,

                // since we hold the global lock, 
                // failure here likely means external lock or other issues.
                Err(e) => println!("[Warn] Failed to flush logs to parent database {}: {}. Falling back to shard.", self.driver.main_db_path, e),
            }
        }
        // when fail, flush to shard and mark drain flag
        if !direct_flushed {
            if let Err(e) = self.driver.insert_records(DBTarget::Shard, buffer).await {
                println!("[!Error] Failed to flush logs to shard database {}: {}", self.driver.shard_db_path, e);
            }
            state.drained = false;
            self.wakeup_drain_tx.send(true).unwrap_or_else(
                |e| { println!("[!Error] Failed to send wakeup drain signal: {}", e); }
            );
        }

        state.last_flush = std::time::Instant::now();
    }

    pub fn is_clear(&self) -> bool {
        if let Ok(state) = self.state.try_lock() {
            state.buffer.is_empty() && state.drained
        } else {
            false
        }
    }

    pub async fn close(self) -> Result<()> {
        self.driver.close().await?;
        Ok(())
    }

}