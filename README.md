# Versioned latest-value synchronisation primitive
If you need to synchronise a value across several threads with the following
requirements:
- Change the value from any thread without constructing senders
- Read the value from any thread asynchronously with `smol`
- The reading thread(s) use the value in a very hot loop
- The value is seldom changed
- The value is clonable
- You don't care if the reading thread(s) miss the newest value once or twice
  immediately after the value is written.

Then this crate might be useful for you!

This crate introduces the `VersionedWatch` which allows you to `set/set_async`
values and `get` the latest version of values. You can also create a local copy
using `VersionedWatch::get_local_value` to create a local copy that
can be updated.

```rs
// The watch is initially empty.
static DURATION_CONFIG: VersionedWatch<Duration> = VersionedWatch::new();

// writing thread
fn thread_1() {
    loop {
        // .. change DURATION_CONFIG once in a while ..
        DURATION_CONFIG.set(Duration::from_secs(2));
    }
}

// reader thread
async fn thread_2() {
    let mut local_dur_setting = DURATION_CONFIG.get_local_value().await;
    loop {
        // `update` only takes as much time as an atomicu32 read if nothing has
        // been changed, so it's faster (no locking).
        local_dur_setting.update(&DURATION_CONFIG).await;
        do_things_with_config(&local_dur_setting.value);  
    }
}
```


Heavily inspired by `embassy-sync`'s Watch.

## Contributing
Feel free to send in issues and PRs!