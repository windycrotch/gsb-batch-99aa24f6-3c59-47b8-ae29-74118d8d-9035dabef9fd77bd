// -*- coding: utf-8 -*-
//
// Copyright (C) 2024 - 2026 Michael Büsch <m@bues.ch>
//
// Licensed under the Apache License version 2.0
// or the MIT license, at your option.
// SPDX-License-Identifier: Apache-2.0 OR MIT

use std::sync::Arc;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

/// Global concurrency limiter for all admitted control sessions.
///
/// The limiter is a strict counting semaphore: acquisition is
/// non-blocking (`try_acquire`). When all slots are occupied the new
/// session is rejected immediately instead of queued or evicting another
/// session. Reclamation of stale unauthenticated sessions is performed by
/// the session manager's reaper; released permits become available again
/// as soon as the owning session task finishes.
#[derive(Debug)]
pub struct GlobalLimiter {
    sema: Arc<Semaphore>,
    max_permits: usize,
}

impl GlobalLimiter {
    /// Create a new `GlobalLimiter` with `max_permits` simultaneous slots.
    #[must_use]
    pub fn new(max_permits: usize) -> Self {
        let max_permits = max_permits.max(1);
        Self {
            sema: Arc::new(Semaphore::new(max_permits)),
            max_permits,
        }
    }

    /// Try to acquire a global slot without waiting.
    ///
    /// Returns a permit that releases the slot on drop, or `None` if the
    /// global limit is currently reached.
    pub fn try_acquire(&self) -> Option<GlobalLimiterPermit> {
        Arc::clone(&self.sema)
            .try_acquire_owned()
            .ok()
            .map(|_permit| GlobalLimiterPermit { _permit })
    }

    /// Configured maximum number of global slots.
    #[must_use]
    pub fn max_permits(&self) -> usize {
        self.max_permits
    }
}

/// An owned global slot permit.
///
/// Dropping the permit returns the slot to the [`GlobalLimiter`].
#[derive(Debug)]
pub struct GlobalLimiterPermit {
    /// Held for its `Drop` implementation, which releases the semaphore slot.
    _permit: OwnedSemaphorePermit,
}

// vim: ts=4 sw=4 expandtab
