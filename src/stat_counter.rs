use std::collections::HashMap;
use super::log_record::{LogLevel, LogType};

const LEVEL_ORDER: [LogLevel; 5] = [
    LogLevel::Debug,
    LogLevel::Info,
    LogLevel::Warn,
    LogLevel::Error,
    LogLevel::Fatal,
];

const LEVEL_DECAY_FACTOR: f32 = 0.05;
const REQUEST_DECAY_FACTOR: f64 = 0.05;
const REQUEST_UPDATE_INTERVAL_SECS: f64 = 0.1;

pub struct StatCounter {
    request_frequency: f64, 
    request_counter: u64,
    request_last_update: std::time::Instant,

    level_frequency: HashMap<LogLevel, f32>,

}

impl StatCounter {
    pub fn new() -> Self {
        Self {
            request_frequency: 0.0,
            request_counter: 0,
            request_last_update: std::time::Instant::now(),

            level_frequency: HashMap::from([
                (LogLevel::Debug, 1.0 / 5.0),
                (LogLevel::Info, 1.0 / 5.0),
                (LogLevel::Warn, 1.0 / 5.0),
                (LogLevel::Error, 1.0 / 5.0),
                (LogLevel::Fatal, 1.0 / 5.0),
            ]),
        }
    }

    fn apply_level_distribution(&mut self, level_counts: &HashMap<LogLevel, usize>, total_count: usize) {
        for level in LEVEL_ORDER {
            let current = self.level_frequency.get(&level).copied().unwrap_or(0.0);
            let observed_ratio = if total_count > 0 {
                level_counts.get(&level).copied().unwrap_or(0) as f32 / total_count as f32
            } else {
                0.0
            };

            let updated = (1.0 - LEVEL_DECAY_FACTOR) * current + LEVEL_DECAY_FACTOR * observed_ratio;
            self.level_frequency.insert(level, updated);
        }
    }

    fn update_request_frequency(&mut self, added_requests: u64) {
        self.request_counter += added_requests;

        let elapsed = self.request_last_update.elapsed().as_secs_f64();
        if elapsed >= REQUEST_UPDATE_INTERVAL_SECS {
            let sampled_rate = self.request_counter as f64 / elapsed;
            let alpha = 1.0 - (1.0 - REQUEST_DECAY_FACTOR).powf(elapsed / REQUEST_UPDATE_INTERVAL_SECS);
            self.request_frequency = (1.0 - alpha) * self.request_frequency + alpha * sampled_rate;

            self.request_counter = 0;
            self.request_last_update = std::time::Instant::now();
        }
    }

    pub fn update(&mut self, record: Option<&LogType>) {

        let record = match record {
            Some(r) => r,
            None => {
                self.update_request_frequency(0);
                return;
            }
        };

        match record {
            LogType::Single(record) => {
                let mut level_counts = HashMap::with_capacity(1);
                level_counts.insert(record.level, 1);
                self.apply_level_distribution(&level_counts, 1);

                self.update_request_frequency(1);
            },
            LogType::Batch(batch) => {
                let mut level_counts: HashMap<LogLevel, usize> = HashMap::new();
                for level in &batch.levels {
                    *level_counts.entry(*level).or_insert(0) += 1;
                }
                self.apply_level_distribution(&level_counts, batch.levels.len());

                self.update_request_frequency(batch.timestamps.len() as u64);
            }
        }
    }

    pub fn fmt(&self) -> String {
        let req_freq_str = {
            if self.request_frequency >= 1000.0 {
                format!("{:.2}K rec/s", self.request_frequency / 1000.0)
            } else {
                format!("{:.2} rec/s", self.request_frequency)
            }
        };

        let mut output = format!("{} >", req_freq_str);
        for level in LEVEL_ORDER {
            let freq = self.level_frequency.get(&level).copied().unwrap_or(0.0);
            output += &format!(" {:?}: {:.2}", level, freq);
        }
        output
    }

}