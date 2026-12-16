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

//! `sched_lag` for the `net` line (SDK-RFC 87): how late the reporter's own one-second tick
//! runs. A large lag means the runtime was starved, e.g. by application code blocking worker
//! threads.

use std::time::Duration;

/// Waits for the interval's next tick and returns how late it fired, on tokio's clock (so it
/// works with the clock paused in tests).
///
/// Use `MissedTickBehavior::Delay`: with `Burst`, the ticks missed during a stall fire back to
/// back afterwards, as noise.
pub async fn tick_and_measure(interval: &mut tokio::time::Interval) -> Duration {
    // `tick` resolves with the instant the tick was due.
    interval.tick().await.elapsed()
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::time::MissedTickBehavior;

    #[test]
    fn blocked_runtime_shows_as_lag() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap();
        rt.block_on(async {
            let mut ticker = tokio::time::interval(Duration::from_millis(20));
            ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);
            // The first tick is immediate.
            let first = tick_and_measure(&mut ticker).await;
            assert!(first < Duration::from_millis(100), "first {first:?}");

            // Block the only runtime thread well past the next tick.
            std::thread::sleep(Duration::from_millis(120));
            let lag = tick_and_measure(&mut ticker).await;
            assert!(lag >= Duration::from_millis(90), "lag {lag:?}");
        });
    }
}
