/*
 *
 *  * Copyright (c) 2025 Couchbase, Inc.
 *  *
 *  * Licensed under the Apache License, Version 2.0 (the "License");
 *  * you may not use this file except in compliance with the License.
 *  * You may obtain a copy of the License at
 *  *
 *  *    http://www.apache.org/licenses/LICENSE-2.0
 *  *
 *  * Unless required by applicable law or agreed to in writing, software
 *  * distributed under the License is distributed on an "AS IS" BASIS,
 *  * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *  * See the License for the specific language governing permissions and
 *  * limitations under the License.
 *
 */

use hdrhistogram::Histogram;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Mutex, MutexGuard, OnceLock};
use std::time::Duration;

const MAX_SHARDS: usize = 64;

const SIGNIFICANT_FIGURES: u8 = 2;

/// One hour. Longer latencies saturate; the max is tracked exactly elsewhere.
pub(super) const HIGHEST_TRACKABLE_US: u64 = 3_600_000_000;

/// 128 bytes also covers adjacent-line prefetching.
#[repr(align(128))]
#[derive(Default)]
pub(super) struct Padded<T>(pub(super) T);

impl<T> std::ops::Deref for Padded<T> {
    type Target = T;

    fn deref(&self) -> &T {
        &self.0
    }
}

pub(super) fn new_histogram() -> Histogram<u64> {
    Histogram::new_with_bounds(1, HIGHEST_TRACKABLE_US, SIGNIFICANT_FIGURES)
        .expect("valid histogram bounds")
}

pub(super) fn as_micros(d: Duration) -> u64 {
    u64::try_from(d.as_micros()).unwrap_or(u64::MAX)
}

pub(super) fn shard_count() -> usize {
    static COUNT: OnceLock<usize> = OnceLock::new();
    *COUNT.get_or_init(|| {
        std::thread::available_parallelism()
            .map_or(8, |n| n.get())
            .next_power_of_two()
            .min(MAX_SHARDS)
    })
}

static NEXT_SHARD: AtomicUsize = AtomicUsize::new(0);

thread_local! {
    static SHARD: usize = NEXT_SHARD.fetch_add(1, Ordering::Relaxed);
}

fn thread_shard() -> usize {
    SHARD.try_with(|s| *s).unwrap_or(0)
}

pub(super) fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    // A panic while holding the lock leaves plain counts, which are still usable.
    m.lock().unwrap_or_else(|e| e.into_inner())
}

#[derive(Default)]
struct Shard {
    app: Option<Histogram<u64>>,
    srv: Option<Histogram<u64>>,
}

pub(super) fn add_into(target: &mut Option<Histogram<u64>>, h: &Histogram<u64>) {
    match target {
        Some(t) => {
            let _ = t.add(h);
        }
        None => *target = Some(h.clone()),
    }
}

fn drain_one(from: &mut Option<Histogram<u64>>, target: &mut Option<Histogram<u64>>) {
    if let Some(h) = from.as_mut().filter(|h| !h.is_empty()) {
        add_into(target, h);
        h.reset();
    }
}

/// `hdrhistogram` is not thread-safe, so each thread keeps to one shard. KV's application and
/// server histograms share a shard's lock, so an attempt takes one lock.
pub(super) struct ShardedHistograms {
    shards: Box<[Padded<Mutex<Shard>>]>,
    /// Per shard, so counting them takes no lock.
    unsampled: Box<[Padded<AtomicU64>]>,
}

impl Default for ShardedHistograms {
    fn default() -> Self {
        Self {
            shards: (0..shard_count()).map(|_| Padded::default()).collect(),
            unsampled: (0..shard_count()).map(|_| Padded::default()).collect(),
        }
    }
}

impl ShardedHistograms {
    #[inline]
    pub(super) fn record_unsampled(&self) {
        self.unsampled[thread_shard() % self.unsampled.len()].fetch_add(1, Ordering::Relaxed);
    }

    pub(super) fn take_unsampled(&self) -> u64 {
        self.unsampled
            .iter()
            .map(|c| c.swap(0, Ordering::Relaxed))
            .sum()
    }

    pub(super) fn record(&self, app_micros: u64, srv_micros: Option<u64>) {
        self.record_in_shard(thread_shard(), app_micros, srv_micros);
    }

    pub(super) fn record_in_shard(&self, shard: usize, app_micros: u64, srv_micros: Option<u64>) {
        let mut guard = lock(&self.shards[shard % self.shards.len()]);
        guard
            .app
            .get_or_insert_with(new_histogram)
            .saturating_record(app_micros);
        if let Some(srv) = srv_micros {
            guard
                .srv
                .get_or_insert_with(new_histogram)
                .saturating_record(srv);
        }
    }

    pub(super) fn drain_into(
        &self,
        app: &mut Option<Histogram<u64>>,
        srv: &mut Option<Histogram<u64>>,
    ) {
        for shard in self.shards.iter() {
            let mut guard = lock(shard);
            drain_one(&mut guard.app, app);
            drain_one(&mut guard.srv, srv);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn within_one_percent(actual: u64, expected: u64) -> bool {
        let diff = actual.abs_diff(expected) as f64;
        diff <= expected as f64 * 0.01
    }

    fn drain(h: &ShardedHistograms) -> (Option<Histogram<u64>>, Option<Histogram<u64>>) {
        let (mut app, mut srv) = (None, None);
        h.drain_into(&mut app, &mut srv);
        (app, srv)
    }

    #[test]
    fn percentiles_are_within_one_percent_at_several_magnitudes() {
        for magnitude in [1_000u64, 10_000, 1_000_000, 1_000_000_000] {
            let h = ShardedHistograms::default();
            for i in 1..=1000u64 {
                h.record(i * magnitude / 1000, None);
            }
            let (app, srv) = drain(&h);
            assert!(srv.is_none());
            let merged = app.unwrap();
            assert_eq!(merged.len(), 1000);
            for (q, expected) in [(0.5, magnitude / 2), (0.99, magnitude * 99 / 100)] {
                let v = merged.value_at_quantile(q);
                assert!(within_one_percent(v, expected), "p{q} {v} at {magnitude}");
            }
        }
    }

    #[test]
    fn values_above_the_highest_trackable_saturate() {
        let h = ShardedHistograms::default();
        h.record(u64::MAX, None);
        let merged = drain(&h).0.unwrap();
        assert_eq!(merged.len(), 1);
        assert!(merged.max() >= HIGHEST_TRACKABLE_US);
    }
}
