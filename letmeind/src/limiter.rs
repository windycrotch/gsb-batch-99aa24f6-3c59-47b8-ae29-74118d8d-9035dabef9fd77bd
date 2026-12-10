// -*- coding: utf-8 -*-
//
// Copyright (C) 2024 - 2026 Michael Büsch <m@bues.ch>
//
// Licensed under the Apache License version 2.0
// or the MIT license, at your option.
// SPDX-License-Identifier: Apache-2.0 OR MIT

use crate::{
    Opts,
    limiter::{global::GlobalLimiter, ip::IpLimiter},
};
use std::sync::Arc;

mod global;
mod ip;

pub use global::GlobalLimiterPermit;
pub use ip::IpLimiterPermit;

/// The two strict admission limiters: per-source-IP and global.
///
/// Admission is always non-blocking. The [`crate::session::SessionManager`]
/// acquires both permits while admitting a connection and owns the permits
/// for the whole lifetime of the admitted session.
pub struct Limiter {
    /// Maximum number of simultaneous sessions from the same IP address.
    pub ip_lim: Arc<IpLimiter>,

    /// Maximum number of simultaneous sessions globally.
    pub global_lim: Arc<GlobalLimiter>,
}

impl Limiter {
    /// Create the limiters from the parsed command line options.
    #[must_use]
    pub fn new(opts: &Opts) -> Self {
        Self {
            ip_lim: Arc::new(IpLimiter::new(
                opts.num_ip_connections
                    .min(opts.num_connections)
                    .max(1),
            )),
            global_lim: Arc::new(GlobalLimiter::new(opts.num_connections)),
        }
    }
}

// vim: ts=4 sw=4 expandtab
