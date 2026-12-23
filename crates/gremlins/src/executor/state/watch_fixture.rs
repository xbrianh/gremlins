//! Query-only saved Watch scenarios; no definition publication or recovery.
use super::{
    attempt_dir_path, blob_names::definition_archive_name, durable::read_json_map, write_state,
};
use serde_json::json;
use std::fs;

const REVISION: &str = "0123456789abcdef0123456789abcdef";

pub(crate) fn persist_watch_history(definition: &[u8], lines: &[String]) {
    persist("watch-abcd", definition, Some(lines));
}

pub(crate) fn persist_saved_watch_tree(definition: &[u8]) {
    persist("gr-tree", definition, None);
}

fn persist(id: &str, definition: &[u8], lines: Option<&[String]>) {
    let dir = attempt_dir_path(id, 1);
    fs::create_dir_all(dir.parent().expect("attempt parent")).expect("create fixture root");
    fs::create_dir(&dir).expect("create fresh Watch attempt");
    let archive = dir.join(definition_archive_name(REVISION).expect("valid fixture revision"));
    fs::create_dir_all(archive.parent().expect("archive parent"))
        .expect("create definition archive directory");
    fs::write(archive, definition).expect("write Watch definition archive");
    fs::write(dir.join("definition.json"), definition).expect("write editable Watch alias");
    if let Some(lines) = lines {
        fs::write(dir.join("log"), format!("{}\n", lines.join("\n")))
            .expect("write ordered Watch history");
    }
    let checkpoint = json!({"id": id, "definition_revision": REVISION});
    write_state(
        &dir,
        checkpoint.as_object().expect("fixture checkpoint object"),
    )
    .expect("write complete Watch checkpoint last");
}

pub(crate) fn corrupt_saved_watch_tree() {
    let dir = attempt_dir_path("gr-tree", 1);
    let checkpoint = read_json_map(&dir.join("state.json")).expect("read saved tree checkpoint");
    assert_eq!(
        checkpoint.get("definition_revision"),
        Some(&json!(REVISION))
    );
    let archive = definition_archive_name(REVISION).expect("valid fixture revision");
    fs::write(dir.join(archive), b"corrupt definition").expect("corrupt committed tree archive");
}
