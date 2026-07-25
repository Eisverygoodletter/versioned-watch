//! A synchronisation primitive that stores the latest version of a value.
//! 
//! ```rust
//! # use std::time::Duration;
//! use versioned_watch::VersionedWatch;
//! // You can initialise it statically without a value
//! static DURATION_CONFIG: VersionedWatch<Duration> = VersionedWatch::new();
//! // writing thread
//! # fn do_things_with_config(_: &Duration) {}
//! fn thread_1() {
//!     loop {
//!         // .. change DURATION_CONFIG once in a while ..
//!         DURATION_CONFIG.set(Duration::from_secs(2));
//!     }
//! }
//! // reader thread
//! async fn thread_2() {
//!     let mut local_dur_setting = DURATION_CONFIG.get_local_value().await;
//!     loop {
//!         // `update` only takes as much time as an atomicu32 read if nothing has
//!         // been changed, so it's faster (no locking).
//!         local_dur_setting.update(&DURATION_CONFIG).await;
//!         do_things_with_config(&local_dur_setting.value);  
//!    }
//! }
//! ```

use std::{mem::MaybeUninit, sync::atomic::AtomicU32};

use async_lock::Mutex;
use event_listener::Event;

/// A synchronisation primitive which may or may not contain the latest
/// version of a value.
#[derive(Debug)]
pub struct VersionedWatch<T> {
    value: Mutex<MaybeUninit<T>>,
    version: AtomicU32,
    event: Event,
}

/// Encodes which version the value is.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct ValueVersion(pub u32);

impl<T> VersionedWatch<T> {
    // no defaults for this because its unclear whether new or new_with_value
    // is a more reasonable default.
    /// Construct a new [`VersionedWatch`] with no value inside it.
    #[allow(clippy::new_without_default)]
    pub const fn new() -> Self {
        Self {
            value: Mutex::new(MaybeUninit::uninit()),
            version: AtomicU32::new(0),
            event: Event::new(),
        }
    }
    /// Construct a new [`VersionedWatch`] with a value insdie it.
    pub const fn new_with_value(value: T) -> Self {
        Self {
            value: Mutex::new(MaybeUninit::new(value)),
            version: AtomicU32::new(1),
            event: Event::new(),
        }
    }
    /// Returns true if there is currently a value inside the mutex.
    fn update_version(&self) -> bool {
        self.version.update(
            std::sync::atomic::Ordering::SeqCst,
            std::sync::atomic::Ordering::SeqCst,
            |v| {
                let new_value = v.wrapping_add(1);
                if new_value == 0 { 1 } else { new_value }
            },
        ) != 0
    }
    /// Change the value of [`VersionedWatch`] and notify all listeners that it has
    /// changed.
    pub fn set(&self, value: T) -> Option<T> {
        let mut lock = self.value.lock_blocking();
        let old = {
            let old = if self.update_version() {
                unsafe {
                    let stored_loc = lock.assume_init_mut();
                    Some(core::mem::replace(stored_loc, value))
                }
            } else {
                // nothing was there
                lock.write(value);
                None
            };
            self.event.notify(usize::MAX);
            old
        };
        core::mem::drop(lock);
        old
    }
    /// [`VersionedWatch::set`] but blocks asynchronously, allowing other tasks to run.
    pub async fn set_async(&self, value: T) -> Option<T> {
        let mut lock = self.value.lock().await;
        let old = {
            let old = if self.update_version() {
                unsafe {
                    let stored_loc = lock.assume_init_mut();
                    Some(core::mem::replace(stored_loc, value))
                }
            } else {
                // nothing was there
                lock.write(value);
                None
            };
            self.event.notify(usize::MAX);
            old
        };
        core::mem::drop(lock);
        old
    }
    /// Returns the current version of the value stored.
    pub fn version(&self) -> ValueVersion {
        ValueVersion(self.version.load(std::sync::atomic::Ordering::SeqCst))
    }
    /// Check if the watch currently contains a value.
    pub fn contains_value(&self) -> bool {
        self.version.load(std::sync::atomic::Ordering::SeqCst) != 0
    }
    /// Wait until there is a value present then immediately get a clone. It's
    /// possible that this misses the first version(s) of the value.
    pub async fn get(&self) -> T
    where
        T: Clone,
    {
        self.get_local_value().await.value
    }
    /// Wait for the next version of the value.
    pub async fn get_next(&self) -> T
    where
        T: Clone,
    {
        self.event.listen().await;
        unsafe { self.value.lock().await.assume_init_ref().clone() }
    }
    /// Get a local value with a paired version.
    pub async fn get_local_value(&self) -> LocalValue<T>
    where
        T: Clone,
    {
        if !self.contains_value() {
            self.event.listen().await;
        }
        let version = self.version();
        let value = unsafe { self.value.lock().await.assume_init_ref().clone() };
        LocalValue { value, version }
    }
}

/// A local copy of a value obtained from a [`VersionedWatch`]. Call
/// [`VersionedWatch::get_local_value`] to get one, then call [`Self::update`]
/// to update it as the [`VersionedWatch`]'s value gets changed.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Copy)]
pub struct LocalValue<T> {
    pub value: T,
    version: ValueVersion,
}

impl<T> LocalValue<T> {
    /// If the [`VersionedWatch`] has a new version of the value then update
    /// to that new value, otherwise keep the value and version the same.
    /// Returns `Some(old_value)` if the value was changed.
    ///
    /// Versions loop around at [`u32::MAX`] so its possible that this check
    /// is inaccurate.
    pub async fn update(&mut self, watch: &VersionedWatch<T>) -> Option<T>
    where
        T: Clone,
    {
        if watch.version() != self.version {
            Some(core::mem::replace(self, watch.get_local_value().await).value)
        }
        else {
            None
        }
    }
}

impl<T> Drop for VersionedWatch<T> {
    fn drop(&mut self) {
        if !std::mem::needs_drop::<T>() {
            return;
        }
        if self.version.load(std::sync::atomic::Ordering::SeqCst) != 0 {
            unsafe { self.value.lock_blocking().assume_init_drop() };
        }
    }
}

#[test]
fn version_loopback() {
    let watch = VersionedWatch::new_with_value(());
    assert!(watch.contains_value());
    watch
        .version
        .store(u32::MAX, std::sync::atomic::Ordering::SeqCst);
    watch.set(());
    assert!(watch.contains_value());
}
