#!/usr/bin/env bats

setup() {
    SCRIPT="$BATS_TEST_DIRNAME/../dependency_graph"
    cd "$(mktemp -d "$BATS_TEST_TMPDIR/repo.XXXX")"
    git init -q .
    git config user.email test@example.com
    git config user.name test
    mkdir -p crates/app/src/store
    printf '[package]\nname = "app"\n' > crates/app/Cargo.toml
    echo 'mod run; mod store;' > crates/app/src/lib.rs
    cat > crates/app/src/store/mod.rs <<'RS'
mod disk;
pub(crate) use disk::DiskStore;
pub(crate) trait Store {
    fn read(&self);
}
RS
    cat > crates/app/src/store/disk.rs <<'RS'
pub(crate) struct DiskStore {
    root: String,
}
impl super::Store for DiskStore {
    fn read(&self) {}
}
RS
    cat > crates/app/src/run.rs <<'RS'
use crate::store::Store;
fn run(store: &dyn Store) { store.read(); }
RS
    git add . && git commit -qm base
}

@test "reports what a change does to module boundaries" {
    cat > crates/app/src/run.rs <<'RS'
use crate::store::Store;
// crate::store::Commented
fn run(store: &dyn Store) {
    let disk = store.as_any().downcast_ref::<crate::store::DiskStore>();
}
#[cfg(test)]
mod tests {
    use crate::store::OnlyInTests;
}
RS
    sed -i.bak 's/    root: String/    pub(crate) root: String/' crates/app/src/store/disk.rs
    sed -i.bak 's/    fn read(&self);/    fn read(\&self);\n    fn as_any(\&self);/' crates/app/src/store/mod.rs
    git add '*.rs' && git commit -qm change

    run "$SCRIPT" diff HEAD~1
    [ "$status" -eq 0 ]
    expected='### New dependencies

- `app::run` → `app::store::disk::DiskStore` (struct, implements Store; **modules not linked before**; also used by 0 other modules) at crates/app/src/run.rs:4

### Removed dependencies

None.

### More downcasts than before

- `app::run` to `DiskStore`: 0 → 1, now at crates/app/src/run.rs:4

### Made more visible

- field `app::store::disk::DiskStore::root`: private → pub(crate) at crates/app/src/store/disk.rs:2

### New visible fields on existing structs

None.

### New methods on existing traits

- `app::store::Store::as_any` at crates/app/src/store/mod.rs:5'
    diff <(echo "$expected") <(echo "$output")
}
