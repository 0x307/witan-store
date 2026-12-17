use witan_store::{Checkpoint, MemoryStore, Store};

fn check_view(store: &mut impl Store) {
    let checkpoint = Checkpoint {
        revision: 7,
        metadata: vec![17],
        records: [
            vec![],
            vec![0],
            vec![0, 255],
            vec![1],
            vec![2, 0],
            vec![255],
            vec![255, 0],
        ]
        .into_iter()
        .enumerate()
        .map(|(n, k)| (k, vec![n as u8]))
        .collect(),
    };
    assert!(store.read_selected(0, &[]).unwrap().is_none());
    store.initialize(&checkpoint).unwrap();
    for prefix in [0, 1, 5, 255] {
        let mut expected = checkpoint.clone();
        expected
            .records
            .retain(|key, _| key.first() == Some(&prefix) || key.is_empty() || key == &[1]);
        assert_eq!(
            store.read_selected(prefix, &[&[], &[1], &[42]]).unwrap(),
            Some(expected)
        );
    }
    let mut exact = checkpoint.clone();
    exact.records.retain(|k, _| k == &[1] || k == &[0, 255]);
    assert_eq!(
        store.read_exact(&[&[1], &[0, 255], &[5]]).unwrap(),
        Some(exact)
    );
    assert!(store.read_exact(&[]).unwrap().unwrap().records.is_empty());
    assert_eq!(store.read().unwrap(), Some(checkpoint));
}

#[test]
fn memory_selected_view() {
    check_view(&mut MemoryStore::default());
}

#[cfg(feature = "sqlite")]
#[test]
fn sqlite_selected_view() {
    check_view(&mut witan_store::SqliteStore::open(":memory:").unwrap());
}

#[cfg(feature = "sqlite")]
#[test]
fn immutable_values_never_overwrite() {
    use witan_store::{BlobStore, SqliteBlobs};
    let mut pool = SqliteBlobs::open(":memory:").unwrap();
    let id = [1; 64];
    pool.put(&id, b"abc").unwrap();
    pool.put(&id, b"abc").unwrap();
    assert!(pool.put(&id, b"bad").is_err());
    assert!(pool.get(&id, 4).is_err());
    assert!(pool.get(&[2; 64], 3).is_err());
    assert_eq!(pool.get(&id, 3).unwrap(), b"abc");
}
