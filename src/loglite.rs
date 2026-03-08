use std::path::PathBuf;
use tokio::sync::{mpsc, Mutex, watch};
use std::sync::Arc;
use std::sync::atomic;
use anyhow::Result;
use super::log_record::{
    LogRecord, LogType, 
    init_database, insert_database, drain_database
};

struct AtomicInstant {
    base: std::time::Instant,
    elapsed: atomic::AtomicU64,
}

impl AtomicInstant {
    fn new() -> Self {
        Self {
            base: std::time::Instant::now(),
            elapsed: atomic::AtomicU64::new(0),
        }
    }

    fn store_now(&self) {
        let now = std::time::Instant::now();
        let elapsed = now.duration_since(self.base).as_millis() as u64;
        self.elapsed.store(elapsed, atomic::Ordering::SeqCst);
    }

    fn load(&self) -> std::time::Instant {
        let elapsed = self.elapsed.load(atomic::Ordering::SeqCst);
        self.base + std::time::Duration::from_millis(elapsed)
    }
}

pub struct LogLiteConfig {
    pub n_shards: usize,
    pub buffer_size: usize,                     // per shard buffer size

    /// how often the flush loop should check for flushing, 
    /// should be set to a high value to avoid unnecessary flushes, 
    /// since flushes will be triggered by buffer size anyway
    pub flush_interval: std::time::Duration,

    /// how often the drain loop should check for draining, 
    /// can be set to a low value since it won't do anything if there are no logs to drain
    pub drain_interval: std::time::Duration,    
}

pub struct LogLite {
    pub path: PathBuf,
    tx: mpsc::Sender<LogRecord>,
    shutdown_tx: watch::Sender<bool>, 
    workers: Vec<Arc<LogWorker>>,
    worker_handles: Vec<tokio::task::JoinHandle<()>>,
    worker_daemon_handles: Vec<tokio::task::JoinHandle<()>>,
    drain_daemon_handle: tokio::task::JoinHandle<()>, 
    last_log_time: AtomicInstant,
}

impl LogLite {
    pub async fn spawn(path: PathBuf, config: &LogLiteConfig) -> Result<Self> {

        init_database(&path.to_string_lossy()).await?;

        let (tx, rx) = mpsc::channel(config.buffer_size);

        let mut workers = Vec::with_capacity(config.n_shards);
        let mut worker_handles = Vec::with_capacity(config.n_shards);
        let mut worker_daemon_handles = Vec::with_capacity(config.n_shards);

        let rx = Arc::new(Mutex::new(rx));
        let (shutdown_tx, shutdown_rx) = watch::channel(false);

        let shard_dir = path.with_extension("shards");
        if !shard_dir.exists() {
            std::fs::create_dir(&shard_dir).expect("Failed to create shard directory");
        }
        if !shard_dir.is_dir() {
            return Err(anyhow::anyhow!("Shard path {} is not a directory", shard_dir.display()));
        }

        for i in 0..config.n_shards {
            let worker_path = shard_dir.join(format!("shard{}.db", i));
            let worker = Arc::new(
                LogWorker::init(
                    shutdown_rx.clone(),
                    rx.clone(), 
                    worker_path,
                    config.buffer_size, 
                    ).await?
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
                'outer: loop {
                    for worker in &workers {
                        if shutdown_rx.borrow().clone() { break; }
                        tokio::select! {
                            _ = shutdown_rx.changed() => {
                                break 'outer;
                            }
                            _ = tokio::time::sleep(drain_interval) => {}
                        }
                        if let Err(e) = worker.drain(path.clone()).await {
                            println!("[!Error] Failed to drain logs from worker {}: {}", worker.path.display(), e);
                        }
                    }
                }
                // final drain
                for worker in &workers {
                    if let Err(e) = worker.drain(path.clone()).await {
                        println!("[!Error] Failed to drain logs from worker {}: {}", worker.path.display(), e);
                    }
                }
            }
        });

        Ok(Self {
            path,
            tx,
            shutdown_tx,
            workers,
            worker_handles,
            worker_daemon_handles,
            drain_daemon_handle,
            last_log_time: AtomicInstant::new(),
        })
    }

    pub async fn log(&self, v: LogType) -> Result<()> {
        match v {
            LogType::Single(record) => {
                self.tx.send(record).await?;
            }
            LogType::Batch(batch) => {
                for record in batch.to_records() {
                    self.tx.send(record).await?;
                }
            }
        }
        self.last_log_time.store_now();
        Ok(())
    }

    pub fn last_log_time(&self) -> std::time::Instant {
        self.last_log_time.load()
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
        drop(self.tx);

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

    }

}

pub struct LogWorker {
    shutdown_rx: watch::Receiver<bool>,
    rx: Arc<Mutex<mpsc::Receiver<LogRecord>>>,
    path: PathBuf,
    buffer_size: usize,
    state: Mutex<WorkerState>,
}

struct WorkerState {
    buffer: Vec<LogRecord>,
    last_flush: std::time::Instant,
    drained: bool,
}

impl LogWorker {
    async fn init(
        shutdown_rx: watch::Receiver<bool>,
        rx: Arc<Mutex<mpsc::Receiver<LogRecord>>>, 
        path: PathBuf, 
        buffer_size: usize
    ) -> Result<Self> {
        if let Err(e) = init_database(&path.to_string_lossy()).await {
            println!("[!Error] Failed to initialize database {}: {}", path.display(), e);
            return Err(anyhow::anyhow!(e));
        }
        Ok(Self {
            shutdown_rx,
            rx,
            path,
            buffer_size,
            state: Mutex::new(WorkerState {
                buffer: Vec::with_capacity(buffer_size + buffer_size / 2),
                last_flush: std::time::Instant::now(),
                drained: true, 
            }),
        })
    }

    async fn run(&self) {
        loop {
            let record = {
                let mut rx = self.rx.lock().await;
                rx.recv().await
            };

            match record {
                Some(record) => {
                    let mut state = self.state.lock().await;
                    state.buffer.push(record);
                    if state.buffer.len() >= self.buffer_size {
                        self.flush(&mut state).await;
                    }
                }
                None => {
                    break;
                }
            }
        }

        let mut state = self.state.lock().await;
        if !state.buffer.is_empty() {
            self.flush(&mut state).await;
        }
    }

    async fn drain(&self, parent_path: PathBuf) -> Result<()> {
        let mut state = self.state.lock().await;   // hold a lock to ensure no flush is happening during drain
        if state.drained {
            return Ok(())
        }
        drain_database(&self.path.to_string_lossy(), &parent_path.to_string_lossy()).await?;
        state.drained = true;
        Ok(())
    }

    async fn flush_loop(&self, min_flush_interval: std::time::Duration) {
        let mut shutdown_rx = self.shutdown_rx.clone();
        loop {
            if shutdown_rx.borrow().clone() { break; }
            tokio::select! {
                _ = tokio::time::sleep(min_flush_interval) => {
                    let mut state = self.state.lock().await;
                    if !state.buffer.is_empty() && state.last_flush.elapsed() >= min_flush_interval {
                        self.flush(&mut state).await;
                    }
                }
                _ = shutdown_rx.changed() => {
                    break;
                }
            }
        }
    }

    async fn flush(&self, state: &mut WorkerState) {
        let mut buffer = Vec::with_capacity(self.buffer_size);
        if state.buffer.is_empty() { return; }
        std::mem::swap(&mut buffer, &mut state.buffer);
        if let Err(e) = insert_database(&self.path.to_string_lossy(), buffer).await {
            println!("[!Error] Failed to flush logs to database {}: {}", self.path.display(), e);
        }
        state.last_flush = std::time::Instant::now();
        state.drained = false;
    }

    fn is_clear(&self) -> bool {
        if let Ok(state) = self.state.try_lock() {
            state.buffer.is_empty() && state.drained
        } else {
            false
        }
    }

}