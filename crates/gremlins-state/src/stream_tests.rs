use super::contracts::{StateStore, STREAM_PART_SIZE};
use super::filesystem::FileSystemStateStore;

#[tokio::test]
async fn blob_listing() {
    let dir = tempfile::tempdir().unwrap();
    let filesystem = FileSystemStateStore::from_path(dir.path().to_path_buf());
    {
        let store = &filesystem as &dyn StateStore;
        let descriptions = [
            store.state_uri_display(),
            store.artifact_uri_display(),
            store.blob_uri_display("bin/a"),
            store.blob_uri_display("bin/nested/a"),
        ];
        for (index, description) in descriptions.iter().enumerate() {
            assert!(!description.trim().is_empty());
            for other in &descriptions[..index] {
                assert_ne!(description, other);
            }
        }
        assert!(store.list_blobs("").await.unwrap().is_empty());
        for name in [
            "bin/z",
            "bin/nested/b",
            "other/a",
            "bin/a",
            "bin/nested/a",
            "bin/.blob_helpers.tmp/report",
            "bin/.blob_pending.tmp",
            "bin/nested/.blob_pending.tmp",
        ] {
            store
                .publish_blob_if_absent(name, b"blob".to_vec())
                .await
                .unwrap();
        }
        assert_eq!(store.blob_uri_display("bin/a"), descriptions[2]);
        assert_eq!(store.blob_uri_display("bin/nested/a"), descriptions[3]);
        assert_eq!(
            store.list_blobs("bin/").await.unwrap(),
            [
                "bin/.blob_helpers.tmp/report",
                "bin/.blob_pending.tmp",
                "bin/a",
                "bin/nested/.blob_pending.tmp",
                "bin/nested/a",
                "bin/nested/b",
                "bin/z",
            ]
        );
        assert_eq!(
            store.list_blobs("bin/nested/").await.unwrap(),
            [
                "bin/nested/.blob_pending.tmp",
                "bin/nested/a",
                "bin/nested/b"
            ]
        );
        assert_eq!(
            store.list_blobs("bin/nested/b").await.unwrap(),
            ["bin/nested/b"]
        );
        assert!(store.list_blobs("missing/").await.unwrap().is_empty());
        assert!(store.list_blobs("bin/no-match").await.unwrap().is_empty());
        assert_eq!(
            store.list_blobs("").await.unwrap(),
            [
                "bin/.blob_helpers.tmp/report",
                "bin/.blob_pending.tmp",
                "bin/a",
                "bin/nested/.blob_pending.tmp",
                "bin/nested/a",
                "bin/nested/b",
                "bin/z",
                "other/a",
            ]
        );
    }
}

#[tokio::test]
async fn filesystem_blob_listing_skips_in_flight_publications() {
    let dir = tempfile::tempdir().unwrap();
    let store = FileSystemStateStore::from_path(dir.path().to_path_buf());
    std::fs::create_dir_all(dir.path().join("bin/nested")).unwrap();
    for name in [
        ".blob_..0123456789abcdef.tmp",
        "bin/.blob_..0123456789abcdef.tmp",
        "bin/nested/.blob_..0123456789abcdef.tmp",
    ] {
        std::fs::write(dir.path().join(name), b"partial").unwrap();
        assert!(store
            .publish_blob_if_absent(name, b"blob".to_vec())
            .await
            .is_err());
    }
    store
        .publish_blob_if_absent("bin/ready", b"blob".to_vec())
        .await
        .unwrap();
    assert_eq!(store.list_blobs("").await.unwrap(), ["bin/ready"]);
    assert_eq!(store.list_blobs("bin/").await.unwrap(), ["bin/ready"]);
    assert!(store.list_blobs("bin/nested/").await.unwrap().is_empty());
}

#[tokio::test]
async fn stream_writes_publish_a_part() {
    let dir = tempfile::tempdir().unwrap();
    let filesystem = FileSystemStateStore::from_path(dir.path().to_path_buf());
    {
        let store = &filesystem as &dyn StateStore;
        let name = "command_logs/output.log";
        let mut writer = store.append_stream(name).await.unwrap();
        let mut expected = vec![b'a'; STREAM_PART_SIZE - 1];
        writer.write(&expected).await.unwrap();
        assert!(store
            .read_stream(name, 0..u64::MAX)
            .await
            .unwrap()
            .bytes
            .is_empty());

        writer.write(b"bc").await.unwrap();
        expected.extend_from_slice(b"bc");
        let chunk = store.read_stream(name, 0..u64::MAX).await.unwrap();
        assert_eq!(chunk.bytes, expected);
        assert_eq!(chunk.len, expected.len() as u64);
        writer.close().await.unwrap();
    }
}

#[tokio::test]
async fn stream_contract() {
    let dir = tempfile::tempdir().unwrap();
    let filesystem = FileSystemStateStore::from_path(dir.path().to_path_buf());
    {
        let store = &filesystem as &dyn StateStore;
        let name = "command_logs/output.log";
        let mut writer = store.append_stream(name).await.unwrap();
        writer.write(b"first line\n").await.unwrap();
        assert!(store
            .read_stream(name, 0..100)
            .await
            .unwrap()
            .bytes
            .is_empty());
        writer.flush().await.unwrap();
        let chunk = store.read_stream(name, 0..100).await.unwrap();
        assert_eq!(chunk.bytes, b"first line\n");
        assert_eq!(chunk.len, 11);
        let chunk = store.read_stream(name, 2..7).await.unwrap();
        assert_eq!(chunk.bytes, b"rst l");
        assert_eq!(chunk.len, 11);
        let chunk = store.read_stream(name, 100..200).await.unwrap();
        assert!(chunk.bytes.is_empty());
        assert_eq!(chunk.len, 11);
        for range in [7..7, std::ops::Range { start: 7, end: 2 }] {
            let chunk = store.read_stream(name, range).await.unwrap();
            assert!(chunk.bytes.is_empty());
            assert_eq!(chunk.len, 11);
        }
        assert!(store.append_stream(name).await.is_err());
        writer.write(b"second\n").await.unwrap();
        writer.sync().await.unwrap();
        assert_eq!(
            store.read_stream(name, 0..100).await.unwrap().bytes,
            b"first line\nsecond\n"
        );
        writer.sync().await.unwrap();
        writer.close().await.unwrap();

        let mut writer = store.append_stream(name).await.unwrap();
        writer.write(b"third\n").await.unwrap();
        writer.flush().await.unwrap();
        writer.write(b"unpublished").await.unwrap();
        drop(writer);

        let mut writer = store.append_stream(name).await.unwrap();
        writer.write(b"last\n").await.unwrap();
        writer.close().await.unwrap();
        let chunk = store.read_stream(name, 0..100).await.unwrap();
        assert_eq!(chunk.bytes, b"first line\nsecond\nthird\nlast\n");
        assert_eq!(chunk.len, chunk.bytes.len() as u64);
    }
}
