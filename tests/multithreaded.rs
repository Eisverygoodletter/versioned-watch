use std::thread;

use smol_versioned_watch::VersionedWatch;

#[test]
fn sync_get_set() {
    static WATCH: VersionedWatch<u32> = VersionedWatch::new();
    let read_thread = thread::spawn(|| {
        smol::block_on(async {
            assert_eq!(1, WATCH.get().await);
        });
    });
    thread::spawn(|| {
        WATCH.set(1);
    })
    .join()
    .unwrap();
    read_thread.join().unwrap();
}
#[test]
fn async_get_next() {
    static WATCH: VersionedWatch<u32> = VersionedWatch::new();
    let waiting_task = smol::spawn(async {
        assert_eq!(2, WATCH.get_next().await);
    });
    let waiting_task2 = smol::spawn(async {
        assert_eq!(2, WATCH.get_local_value().await.value);
    });
    std::thread::sleep(std::time::Duration::from_millis(10));
    smol::block_on(WATCH.set_async(2));
    smol::block_on(waiting_task);
    smol::block_on(waiting_task2);
}
