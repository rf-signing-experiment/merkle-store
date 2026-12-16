use std::{
    collections::{BTreeMap, BTreeSet},
    convert::Infallible,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};

use futures::{TryStreamExt, executor::block_on};
use merkle_store::{
    Change, ContentHash, Error, MerkleStore, SizedHash, TreeParameters, TreeReader, TreeWriter,
    memstore::MemoryStore,
};

/// A shareable MemoryStore that counts node reads.
#[derive(Clone, Default)]
struct Shared {
    inner: Arc<MemoryStore>,
    node_reads: Arc<AtomicUsize>,
}

impl TreeReader for Shared {
    type Error = Infallible;
    async fn read(
        &self,
        hash: &ContentHash,
        size_limit: usize,
        is_data: bool,
    ) -> Result<Option<Vec<u8>>, Infallible> {
        if !is_data {
            self.node_reads.fetch_add(1, Ordering::SeqCst);
        }
        self.inner.read(hash, size_limit, is_data).await
    }
}

impl TreeWriter for Shared {
    async fn write(
        &self,
        hash: &ContentHash,
        data: Vec<u8>,
        is_data: bool,
    ) -> Result<(), Infallible> {
        self.inner.write(hash, data, is_data).await
    }
    async fn delete(&self, hash: &ContentHash, is_data: bool) -> Result<(), Infallible> {
        self.inner.delete(hash, is_data).await
    }
}

type Files = BTreeMap<String, Vec<u8>>;
type Listing = BTreeMap<String, SizedHash>;

fn store(backend: &Shared, (depth, breadth): (u8, u8)) -> MerkleStore<Shared> {
    MerkleStore::new(backend.clone(), 4, TreeParameters { depth, breadth })
}

/// Commits `files` to a fresh store; returns the root and its listing.
async fn commit(backend: &Shared, shape: (u8, u8), files: &Files) -> (Option<SizedHash>, Listing) {
    let store = store(backend, shape);
    for (name, data) in files {
        store.put_object(name, data.clone()).await.unwrap();
    }
    store.commit().await.unwrap();
    (
        store.root(),
        store.enumerate().await.unwrap().into_iter().collect(),
    )
}

/// The diff computed from listings.
fn expected(old: &Listing, new: &Listing) -> Vec<Change> {
    let names: BTreeSet<_> = old.keys().chain(new.keys()).collect();
    names
        .into_iter()
        .filter_map(|name| {
            let name = name.clone();
            match (old.get(&name).copied(), new.get(&name).copied()) {
                (Some(old), Some(new)) if old != new => Some(Change::Modified { name, old, new }),
                (Some(hash), None) => Some(Change::Removed { name, hash }),
                (None, Some(hash)) => Some(Change::Added { name, hash }),
                _ => None,
            }
        })
        .collect()
}

/// 200 files, then a copy with removes, edits and adds.
fn old_and_new() -> (Files, Files) {
    let old: Files = (0..200u8).map(|i| (format!("f{i}"), vec![1, i])).collect();
    let mut new = old.clone();
    for i in (0..200u8).step_by(7) {
        new.remove(&format!("f{i}"));
    }
    for i in (0..230u8).step_by(11) {
        new.insert(format!("f{i}"), vec![2, i]);
    }
    (old, new)
}

async fn diff(
    store: &MerkleStore<Shared>,
    old: Option<SizedHash>,
    new: Option<SizedHash>,
) -> Vec<Change> {
    let mut changes: Vec<_> = store.diff(old, new).try_collect().await.unwrap();
    changes.sort_by(|a, b| a.name().cmp(b.name()));
    changes
}

#[test]
fn matches_listing() {
    let (old_files, new_files) = old_and_new();
    for shape in [(0, 4), (2, 4), (3, 2), (2, 8)] {
        block_on(async {
            let backend = Shared::default();
            let (old_root, old) = commit(&backend, shape, &old_files).await;
            let (new_root, new) = commit(&backend, shape, &new_files).await;
            let empty = Listing::new();
            let sides = [(None, &empty), (old_root, &old), (new_root, &new)];
            let store = store(&backend, shape);
            for (x, x_list) in sides {
                for (y, y_list) in sides {
                    assert_eq!(
                        diff(&store, x, y).await,
                        expected(x_list, y_list),
                        "{shape:?}"
                    );
                }
            }
        });
    }
}

#[test]
fn different_shapes_error() {
    let (old_files, new_files) = old_and_new();
    for (a, b) in [((2, 4), (2, 8)), ((2, 4), (1, 4)), ((0, 4), (2, 4))] {
        block_on(async {
            let backend = Shared::default();
            let (old_root, _) = commit(&backend, a, &old_files).await;
            let (new_root, _) = commit(&backend, b, &new_files).await;
            let result: Result<Vec<_>, _> = store(&backend, a)
                .diff(old_root, new_root)
                .try_collect()
                .await;
            assert!(
                matches!(result, Err(Error::ShapeMismatch)),
                "{a:?} -> {b:?}"
            );
        });
    }
}

#[test]
fn loads_only_changed_paths() {
    block_on(async {
        let shape = (3, 4);
        let backend = Shared::default();
        let mut files: Files = (0..2000u32)
            .map(|i| (format!("f{i}"), i.to_le_bytes().to_vec()))
            .collect();
        let (old_root, _) = commit(&backend, shape, &files).await;
        files.insert("f42".into(), vec![9]);
        let (new_root, _) = commit(&backend, shape, &files).await;

        // Cold node cache.
        let reader = store(&backend, shape);
        let before = backend.node_reads.load(Ordering::SeqCst);
        let changes = diff(&reader, old_root, new_root).await;
        let reads = backend.node_reads.load(Ordering::SeqCst) - before;

        assert_eq!(changes.len(), 1);
        assert_eq!(changes[0].name(), "f42");
        // One root-to-leaf path per root.
        assert_eq!(reads, 2 * 4);
    });
}
