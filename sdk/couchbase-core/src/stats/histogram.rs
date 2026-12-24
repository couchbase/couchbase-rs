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

//! Latency histograms, sharded across mutexes (`hdrhistogram` is not thread-safe). Each thread
//! keeps to one shard, so threads rarely contend; KV's application and server histograms share a
//! shard's mutex, so one attempt takes one lock.

use hdrhistogram::Histogram;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Mutex, MutexGuard, OnceLock};
use std::time::Duration;

const MAX_SHARDS: usize = 64;

/// Two significant figures: about 1% error.
const SIGNIFICANT_FIGURES: u8 = 2;

/// One hour, in microseconds. Longer latencies saturate; the max is tracked exactly elsewhere.
pub(super) const HIGHEST_TRACKABLE_US: u64 = 3_600_000_000;

/// Aligns a value to its own cache lines (128 bytes covers adjacent-line prefetching).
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

/// The available parallelism rounded up to a power of two, capped.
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
    // During thread teardown the thread-local is gone; any shard is still correct.
    SHARD.try_with(|s| *s).unwrap_or(0)
}

pub(super) fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    // Stats must never take the SDK down: a panic while holding the lock leaves plain counts,
    // which are still usable.
    m.lock().unwrap_or_else(|e| e.into_inner())
}

/// Each histogram is allocated on first use, then reset rather than freed.
#[derive(Default)]
struct Shard {
    app: Option<Histogram<u64>>,
    srv: Option<Histogram<u64>>,
}

fn drain_one(from: &mut Option<Histogram<u64>>, target: &mut Option<Histogram<u64>>) {
    let Some(h) = from.as_mut().filter(|h| !h.is_empty()) else {
        return;
    };
    match target {
        // Same bounds on both sides, so this cannot fail.
        Some(t) => {
            let _ = t.add(&*h);
        }
        None => *target = Some(h.clone()),
    }
    h.reset();
}

pub(super) struct ShardedHistograms {
    shards: Box<[Padded<Mutex<Shard>>]>,
    /// Attempts not timed (sampling), per shard, so counting them takes no lock.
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

    pub(super) fn shards(&self) -> usize {
        self.shards.len()
    }

    /// Adds every shard into `app` and `srv` and resets the shards.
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
    fn shard_count_is_a_capped_power_of_two() {
        let n = shard_count();
        assert!(n.is_power_of_two());
        assert!((1..=MAX_SHARDS).contains(&n));
        assert_eq!(ShardedHistograms::default().shards(), n);
    }

    #[test]
    fn padding_aligns_to_128_bytes() {
        assert_eq!(std::mem::align_of::<Padded<Mutex<Shard>>>(), 128);
        let h = ShardedHistograms::default();
        if h.shards() > 1 {
            let a = &h.shards[0] as *const _ as usize;
            let b = &h.shards[1] as *const _ as usize;
            assert!(b - a >= 128);
        }
    }

    #[test]
    fn percentiles_are_within_one_percent_at_several_magnitudes() {
        for magnitude in [
            1_000u64,
            10_000,
            100_000,
            1_000_000,
            10_000_000,
            1_000_000_000,
        ] {
            let h = ShardedHistograms::default();
            // 1..=1000 steps of magnitude/1000: p50 is the 500th value, p99 the 990th.
            for i in 1..=1000u64 {
                h.record(i * magnitude / 1000, None);
            }
            let (app, srv) = drain(&h);
            assert!(srv.is_none());
            let merged = app.unwrap();
            assert_eq!(merged.len(), 1000);
            let p50 = merged.value_at_quantile(0.5);
            let p99 = merged.value_at_quantile(0.99);
            assert!(
                within_one_percent(p50, magnitude / 2),
                "p50 {p50} for magnitude {magnitude}"
            );
            assert!(
                within_one_percent(p99, magnitude * 99 / 100),
                "p99 {p99} for magnitude {magnitude}"
            );
        }
    }

    #[test]
    fn single_values_are_within_one_percent() {
        for v in [1u64, 7, 99, 101, 1_234, 56_789, 2_000_000, 123_456_789] {
            let h = ShardedHistograms::default();
            h.record(v, Some(v));
            let (app, srv) = drain(&h);
            let got = app.unwrap().value_at_quantile(0.5);
            assert!(within_one_percent(got, v), "{got} for {v}");
            let got = srv.unwrap().value_at_quantile(0.5);
            assert!(within_one_percent(got, v), "srv {got} for {v}");
        }
    }

    #[test]
    fn shards_merge_into_one_histogram_and_reset() {
        let h = ShardedHistograms::default();
        let n = h.shards();
        for shard in 0..n {
            for _ in 0..10 {
                h.record_in_shard(shard, 100 * (shard as u64 + 1), Some(7));
            }
        }
        let (app, srv) = drain(&h);
        let merged = app.unwrap();
        assert_eq!(merged.len(), 10 * n as u64);
        assert_eq!(srv.unwrap().len(), 10 * n as u64);
        assert!(within_one_percent(merged.min(), 100));
        assert!(within_one_percent(merged.max(), 100 * n as u64));
        for shard in 0..n {
            let v = 100 * (shard as u64 + 1);
            assert_eq!(merged.count_at(v), 10, "shard {shard}");
        }

        // Drained shards are empty, and draining again adds nothing.
        let (again, again_srv) = drain(&h);
        assert!(again.is_none() && again_srv.is_none());

        // Draining into an existing histogram adds to it.
        h.record_in_shard(0, 100, None);
        let mut existing = Some(merged);
        h.drain_into(&mut existing, &mut None);
        assert_eq!(existing.unwrap().len(), 10 * n as u64 + 1);
    }

    #[test]
    fn values_above_the_highest_trackable_saturate() {
        let h = ShardedHistograms::default();
        h.record(u64::MAX, None);
        let merged = drain(&h).0.unwrap();
        assert_eq!(merged.len(), 1);
        assert!(merged.max() >= HIGHEST_TRACKABLE_US);
    }

    #[test]
    fn as_micros_saturates() {
        assert_eq!(as_micros(Duration::from_micros(12)), 12);
        assert_eq!(as_micros(Duration::MAX), u64::MAX);
    }
}
