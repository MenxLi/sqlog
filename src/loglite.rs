use std::path::PathBuf;
use tokio::sync::{mpsc, Mutex, watch};
use std::sync::Arc;
use anyhow::Result;
use super::log_record::{ LogRecord, LogType };
use super::log_worker::{LogWorker, WorkerState};
use super::sqlite_driver::SQLiteDriver;

pub struct LogLiteConfig {

    pub n_shards: usize,

    /// per shard buffer size
    pub buffer_size: usize,

    /// how often the flush loop should check for flushing, 
    /// should be set to a high value to avoid unnecessary flushes, 
    /// since flushes will be triggered by buffer size anyway
    pub flush_interval: std::time::Duration,

    /// how often the drain loop should force drain logs to parent database,
    /// can be set to a large value since drains will be triggered by internal signals
    pub drain_interval: std::time::Duration,    
}

pub struct LogLite {
    // lock that is held during direct flushes or drains to parent database,
    lock: Arc<Mutex<()>>,
    log_tx: mpsc::Sender<Vec::<LogRecord>>,
    shutdown_tx: watch::Sender<bool>, 
    workers: Vec<Arc<LogWorker>>,
    worker_handles: Vec<tokio::task::JoinHandle<()>>,
    worker_daemon_handles: Vec<tokio::task::JoinHandle<()>>,
    drain_daemon_handle: tokio::task::JoinHandle<()>, 
}

impl LogLite {
    pub async fn spawn(path: PathBuf, config: &LogLiteConfig) -> Result<Self> {

        // init_database(&path.to_string_lossy()).await?;

        let (log_tx, log_rx) = mpsc::channel(config.buffer_size);

        let mut workers = Vec::with_capacity(config.n_shards);
        let mut worker_handles = Vec::with_capacity(config.n_shards);
        let mut worker_daemon_handles = Vec::with_capacity(config.n_shards);

        let log_rx = Arc::new(Mutex::new(log_rx));
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let (wakeup_drain_tx, wakeup_drain_rx) = watch::channel(false);

        let shard_dir = path.with_extension("shards");
        if !shard_dir.exists() {
            std::fs::create_dir(&shard_dir).expect("Failed to create shard directory");
        }
        if !shard_dir.is_dir() {
            return Err(anyhow::anyhow!("Shard path {} is not a directory", shard_dir.display()));
        }

        let lock = Arc::new(Mutex::new(()));
        for i in 0..config.n_shards {
            let worker_path = shard_dir.join(format!("shard{}.db", i));
            let worker = Arc::new(
                LogWorker {
                    shutdown_rx: shutdown_rx.clone(),
                    wakeup_drain_tx: wakeup_drain_tx.clone(),
                    log_rx: log_rx.clone(),
                    lock: lock.clone(),
                    driver: SQLiteDriver::init(
                        &path.to_string_lossy(),
                        &worker_path.to_string_lossy(), 
                    ).await?,
                    buffer_size: config.buffer_size,
                    state: Mutex::new(
                        WorkerState::new(config.buffer_size)
                    ),
                }
            );

            let _worker = worker.clone();
            worker_handles.push(tokio::spawn(async move { _worker.run().await }));

            let _worker = worker.clone();
            let _flush_interval = config.flush_interval.clone();
            worker_daemon_handles.push(tokio::spawn(async move { 
                _worker.flush_loop(_flush_interval).await 
            }));

            workers.push(worker);
        }

        let drain_daemon_handle = tokio::spawn({
            let path = path.clone();
            let workers = workers.clone();
            let drain_interval = config.drain_interval.clone();
            async move {
                let mut shutdown_rx = shutdown_rx.clone();
                let mut wakeup_drain_rx = wakeup_drain_rx.clone();
                'outer: loop {
                    // first check if we need to wake up the drain loop, 
                    // if not, wait for either shutdown signal, wakeup signal, or drain interval timeout
                    if wakeup_drain_rx.borrow().clone() {
                        wakeup_drain_tx.send(false).unwrap_or_else(
                            |e| { println!("[!Error] Failed to reset wakeup drain signal: {}", e); }
                        );
                    }
                    else {
                        tokio::select! {
                            _ = shutdown_rx.changed() => {
                                break 'outer;
                            }
                            _ = wakeup_drain_rx.changed() => {
                                wakeup_drain_tx.send(false).unwrap_or_else(
                                    |e| { println!("[!Error] Failed to reset wakeup drain signal: {}", e); }
                                );
                            }
                            _ = tokio::time::sleep(drain_interval) => {}
                        }
                    }

                    for worker in &workers {
                        if shutdown_rx.borrow().clone() { break 'outer; }
                        if let Err(e) = worker.drain().await {
                            println!("[!Error] Failed to drain logs from worker: {}",  e);
                        }
                    }
                }
            }
        });

        Ok(Self {
            lock,
            log_tx,
            shutdown_tx,
            workers,
            worker_handles,
            worker_daemon_handles,
            drain_daemon_handle,
        })
    }

    pub async fn log(&self, v: LogType) -> Result<()> {
        match v {
            LogType::Single(record) => {
                self.log_tx.send(vec![record]).await?;
            }
            LogType::Batch(batch) => {
                self.log_tx.send(batch.to_records()).await?;
            }
        }
        Ok(())
    }

    /// test if any worker is doing direct flush or drain to parent database
    pub fn is_db_idle(&self) -> bool {
        match self.lock.try_lock() {
            Ok(_) => true,
            Err(_) => false,
        }
    }

    /// flush all logs in the buffer to disk, 
    /// this is a synchronous function that will wait until all logs are flushed,
    pub async fn flush_all(&self) {
        for worker in &self.workers {
            worker.flush().await;
        }
    }

    /// returns true if all logs have been flushed to disk and there are no pending logs in the buffer, 
    /// **this function should be called when `log` is not being called anymore**
    pub fn is_clear(&self) -> bool {
        for worker in &self.workers {
            if !worker.is_clear() {
                return false;
            }
        }
        true
    }

    pub async fn close(self) {
        drop(self.log_tx);

        for handle in self.worker_handles {
            let _ = handle.await;
        }

        self.shutdown_tx.send(true).unwrap_or_else(
            |e | {
                println!("[!Error] Failed to send shutdown signal: {}", e);
            }
        );

        for handle in self.worker_daemon_handles {
            let _ = handle.await;
        }

        self.drain_daemon_handle.await.ok();

        for worker in self.workers {
            match std::sync::Arc::try_unwrap(worker) {
                Ok(worker) => {
                    worker.close().await.ok();
                }
                Err(_) => {
                    // should not happen...
                    println!("[!Error] Failed to unwrap worker Arc, some resources may not be released properly");
                }
            }
        }
    }

}
