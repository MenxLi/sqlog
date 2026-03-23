use std::path::PathBuf;
use std::sync::Arc;
use tokio::sync::{watch, mpsc, Mutex};
use anyhow::Result;
use super::log_record::{
    LogRecord, 
    init_database, insert_database, drain_database
};

pub struct LogWorker {
    pub shutdown_rx: watch::Receiver<bool>,
    pub wakeup_drain_tx: watch::Sender<bool>,
    pub rx: Arc<Mutex<mpsc::Receiver<LogRecord>>>,
    pub path: PathBuf,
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
    pub async fn init( self, ) -> Result<Self> {
        if let Err(e) = init_database(&self.path.to_string_lossy()).await {
            println!("[!Error] Failed to initialize database {}: {}", self.path.display(), e);
            return Err(anyhow::anyhow!(e));
        }
        Ok(self)
    }

    pub async fn run(&self) {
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

    pub async fn drain(&self, parent_path: PathBuf) -> Result<()> {
        let mut state = self.state.lock().await;   // hold a lock to ensure no flush is happening during drain
        if state.drained {
            return Ok(())
        }
        drain_database(&self.path.to_string_lossy(), &parent_path.to_string_lossy()).await?;
        state.drained = true;
        Ok(())
    }

    pub async fn flush_loop(&self, min_flush_interval: std::time::Duration) {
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
        self.wakeup_drain_tx.send(true).unwrap_or_else(
            |e| { println!("[!Error] Failed to send wakeup drain signal: {}", e); }
        );
    }

    pub fn is_clear(&self) -> bool {
        if let Ok(state) = self.state.try_lock() {
            state.buffer.is_empty() && state.drained
        } else {
            false
        }
    }

}