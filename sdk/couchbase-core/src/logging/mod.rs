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

use crate::log_redaction::not_sensitive;
use std::fmt::Display;
use tracing::{debug, info, warn, Level};

pub(crate) mod config;
pub mod credential_identity;
pub(crate) mod http;
pub(crate) mod kv;
pub mod outcome;

pub(crate) fn log_at(level: Level, line: &dyn Display) {
    match level {
        Level::WARN => warn!("{}", not_sensitive(line)),
        Level::INFO => info!("{}", not_sensitive(line)),
        _ => debug!("{}", not_sensitive(line)),
    }
}
