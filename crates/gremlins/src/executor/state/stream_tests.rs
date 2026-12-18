use super::contracts::STREAM_PART_SIZE;
use super::{FileSystemStateStore, MemoryStore, StateStore};

#[tokio::test]
async fn stream_writes_publish_a_part_for_filesystem_and_memory() {
    let dir = tempfile::tempdir().unwrap();
    let filesystem = FileSystemStateStore::from_path(dir.path().to_path_buf());
    let memory = MemoryStore::default();
    for store in [&filesystem as &dyn StateStore, &memory] {
        let name = "command_logs/output.log";
        let mut writer = store.append_stream(name).await.unwrap();
        let mut expected = vec![b'a'; STREAM_PART_SIZE - 1];
        writer.write(&expected).await.unwrap();
        assert!(store
            .read_stream(name, 0..u64::MAX)
            .unwrap()
            .bytes
            .is_empty());

        writer.write(b"bc").await.unwrap();
        expected.extend_from_slice(b"bc");
        let chunk = store.read_stream(name, 0..u64::MAX).unwrap();
        assert_eq!(chunk.bytes, expected);
        assert_eq!(chunk.len, expected.len() as u64);
        writer.close().await.unwrap();
    }
}

#[tokio::test]
async fn stream_contract_for_filesystem_and_memory() {
    let dir = tempfile::tempdir().unwrap();
    let filesystem = FileSystemStateStore::from_path(dir.path().to_path_buf());
    let memory = MemoryStore::default();
    for store in [&filesystem as &dyn StateStore, &memory] {
        let name = "command_logs/output.log";
        let mut writer = store.append_stream(name).await.unwrap();
        writer.write(b"first line\n").await.unwrap();
        assert!(store.read_stream(name, 0..100).unwrap().bytes.is_empty());
        writer.flush().await.unwrap();
        let chunk = store.read_stream(name, 0..100).unwrap();
        assert_eq!(chunk.bytes, b"first line\n");
        assert_eq!(chunk.len, 11);
        let chunk = store.read_stream(name, 2..7).unwrap();
        assert_eq!(chunk.bytes, b"rst l");
        assert_eq!(chunk.len, 11);
        let chunk = store.read_stream(name, 100..200).unwrap();
        assert!(chunk.bytes.is_empty());
        assert_eq!(chunk.len, 11);
        for range in [7..7, std::ops::Range { start: 7, end: 2 }] {
            let chunk = store.read_stream(name, range).unwrap();
            assert!(chunk.bytes.is_empty());
            assert_eq!(chunk.len, 11);
        }
        assert!(store.append_stream(name).await.is_err());
        writer.write(b"second\n").await.unwrap();
        writer.sync().await.unwrap();
        assert_eq!(
            store.read_stream(name, 0..100).unwrap().bytes,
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
        let chunk = store.read_stream(name, 0..100).unwrap();
        assert_eq!(chunk.bytes, b"first line\nsecond\nthird\nlast\n");
        assert_eq!(chunk.len, chunk.bytes.len() as u64);
    }
}
