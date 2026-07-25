use std::sync::atomic::AtomicBool;

use smol_versioned_watch::VersionedWatch;

#[test]
fn drop_is_run() {
    static DROP_BOOL: AtomicBool = AtomicBool::new(false);
    struct TheDropper;
    impl Drop for TheDropper {
        fn drop(&mut self) {
            DROP_BOOL.store(true, std::sync::atomic::Ordering::SeqCst);
        }
    }
    assert_eq!(DROP_BOOL.load(std::sync::atomic::Ordering::SeqCst), false);
    {
        let _to_drop: VersionedWatch<TheDropper> = VersionedWatch::new();
    }
    // no dropping empty space
    assert_eq!(DROP_BOOL.load(std::sync::atomic::Ordering::SeqCst), false);
    {
        let _to_drop = VersionedWatch::new_with_value(TheDropper);
    }
    // drops the actual value
    assert_eq!(DROP_BOOL.load(std::sync::atomic::Ordering::SeqCst), true);
}

#[test]
fn updating_value() {
    let watch = VersionedWatch::new_with_value(1);
    smol::block_on(async {
        let mut local_value = watch.get_local_value().await;
        assert_eq!(local_value.value, 1);
        assert_eq!(watch.set(1234), Some(1));
        local_value.update(&watch).await;
        assert_eq!(local_value.value, 1234);
        assert_eq!(watch.set(12345), Some(1234));
        local_value.update(&watch).await;
        assert_eq!(local_value.value, 12345);
        assert_eq!(watch.set_async(123456).await, Some(12345));
        local_value.update(&watch).await;
        assert_eq!(local_value.value, 123456);
        assert_eq!(watch.set_async(1234567).await, Some(123456));
        local_value.update(&watch).await;
        assert_eq!(local_value.value, 1234567);
    });
}

#[test]
fn setting_from_nothing() {
    let watch = VersionedWatch::new();
    watch.set(());
    let watch2 = VersionedWatch::new();
    smol::block_on(async { watch2.set_async(()).await });
}

#[test]
fn same_version() {
    let watch = VersionedWatch::new_with_value(1);
    smol::block_on(async {
        let mut local = watch.get_local_value().await;
        let unupdated = local.clone();
        local.update(&watch).await;
        assert_eq!(local, unupdated);
    });
}
