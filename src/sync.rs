use std::sync::Arc;

use freqfs::DirLock;
use get_size::GetSize;
use pathlink::PathBuf;
use safecast::TryCastInto;
use tc_collection::{Collection, CollectionState, Restore, StorageContext};
use tc_error::{TCError, TCResult};
use tc_ir::{IntoView, Public, Scalar, Sha256Hash, Transact, TxnId};
use txn_lock::queue::task::{Task, TaskQueue};

use crate::storage::{self, CapturedCollection, ChainFile, ChainFileType, MutationRecord, Store};

enum PendingWrite {
    Mutation(MutationRecord),
    Replacement(Arc<CapturedCollection>),
}

impl GetSize for PendingWrite {
    fn get_heap_size(&self) -> usize {
        match self {
            Self::Mutation(record) => record.get_heap_size(),
            Self::Replacement(capture) => capture.get_heap_size(),
        }
    }
}

fn transaction_file(id: TxnId, writes: Vec<PendingWrite>) -> Option<ChainFile> {
    match writes.as_slice() {
        [] => None,
        [PendingWrite::Replacement(capture)] => Some(ChainFile::Replacement {
            id,
            capture: Arc::clone(capture),
        }),
        _ => {
            let records = writes.into_iter().map(|write| match write {
                PendingWrite::Mutation(record) => record,
                PendingWrite::Replacement(_) => unreachable!("exclusive replacement admission"),
            });
            Some(ChainFile::Transaction {
                id,
                records: Arc::new(records.collect()),
            })
        }
    }
}

fn pending(capacity: usize) -> TCResult<TaskQueue<TxnId, PendingWrite>> {
    if capacity == 0 {
        return Err(TCError::bad_request(
            "Chain mutation capacity must be positive",
        ));
    }

    Ok(TaskQueue::new(capacity))
}

pub(crate) struct Inner<Txn: StorageContext, FE> {
    pub(crate) subject: Collection<Txn>,
    store: Store<Txn, FE>,
    queue: TaskQueue<TxnId, PendingWrite>,
    // Immutable admission configuration, computed where the file composition is
    // known. Native routing need not know how the host persists that composition.
    record_capacity: usize,
}

/// A durable request WAL around a native persistent collection.
/// Application mutations enter through this owner; returned collection views
/// are read-only. Callers relinquish mutable aliases when handing over the subject.
pub struct SyncChain<Txn: StorageContext, FE = ChainFile> {
    pub(crate) inner: Arc<Inner<Txn, FE>>,
}

impl<Txn: StorageContext, FE> Clone for SyncChain<Txn, FE> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
        }
    }
}

impl<Txn: StorageContext + 'static, FE: ChainFileType> SyncChain<Txn, FE> {
    async fn new(
        subject: Collection<Txn>,
        store: Store<Txn, FE>,
        queue: TaskQueue<TxnId, PendingWrite>,
    ) -> Self {
        let record_capacity = store
            .root
            .read()
            .await
            .max_file_size()
            .saturating_sub(FE::from(ChainFile::default()).get_size())
            // Immutable replay snapshots share the Vec allocation with the cache.
            // Its container lives in the Arc, outside the file's inline envelope.
            .saturating_sub(std::mem::size_of::<Vec<MutationRecord>>());

        Self {
            inner: Arc::new(Inner {
                subject,
                store,
                queue,
                record_capacity,
            }),
        }
    }

    /// Publish an empty WAL around an unpublished canonical subject.
    /// The caller durably establishes the delegated WAL and capture roots.
    /// The caller transfers exclusive mutation and lifecycle ownership. Retained
    /// mutable aliases must not be used, and storage must not be reopened independently.
    pub async fn create(
        subject: Collection<Txn>,
        root: DirLock<FE>,
        values: DirLock<Txn::File>,
        capacity: usize,
    ) -> TCResult<Self> {
        let queue = pending(capacity)?;
        if !subject.is_persistent() {
            return Err(TCError::bad_request(
                "SyncChain requires a persistent collection owner",
            ));
        }
        if !root.read().await.is_empty() || !values.read().await.is_empty() {
            return Err(TCError::bad_request("creation requires empty WAL storage"));
        }

        let mut operation = queue.operation().await?;
        operation.arm();
        let committed = root
            .write()
            .await
            .create_file::<FE>(storage::COMMITTED.into(), FE::from(ChainFile::default()))
            .await?;

        committed.sync_all().await?;
        operation.complete();
        Ok(Self::new(subject, Store { root, values }, queue).await)
    }

    /// Check the frontier before invoking the caller's strict native subject loader.
    /// The returned owner must remain unpublished until recovery succeeds.
    pub async fn open<L, Loaded>(
        subject: L,
        root: DirLock<FE>,
        values: DirLock<Txn::File>,
        capacity: usize,
    ) -> TCResult<Self>
    where
        L: FnOnce() -> Loaded,
        Loaded: std::future::Future<Output = TCResult<Collection<Txn>>>,
    {
        let queue = pending(capacity)?;
        let store = Store { root, values };
        store.frontier().await?;

        let subject = subject().await?;
        if !subject.is_persistent() {
            return Err(TCError::bad_request(
                "SyncChain requires a persistent collection owner",
            ));
        }

        Ok(Self::new(subject, store, queue).await)
    }

    /// Replay an opened, unpublished owner after the caller has assembled its runtime.
    /// Readiness and transaction expiry must remain stopped until this succeeds.
    pub async fn recover<S, F, Fut>(&self, mut transaction: F) -> TCResult<()>
    where
        S: CollectionState<Txn = Txn> + TryCastInto<Collection<Txn>>,
        F: FnMut(TxnId) -> Fut + Send,
        Fut: std::future::Future<Output = TCResult<Txn>> + Send,
    {
        self.inner.queue.validate_fresh()?;
        let finalized = self.inner.store.frontier().await?;
        let mut operation = self.inner.queue.operation().await?;
        operation.arm();
        if let Some(frontier) = finalized {
            self.inner.subject.finalize(&frontier).await?;
            operation.finalize(frontier)?;
        }

        let transactions = self.inner.store.transactions().await?;
        for (&id, file) in &transactions {
            if finalized.is_some_and(|frontier| id <= frontier) {
                continue;
            }

            // Release the WAL guard before native storage or capability acquisition.
            // Replay independently retains the immutable payload after releasing
            // its WAL guard. Clone only the selected record when invocation consumes it.
            let history = {
                let file = file.read::<ChainFile>().await?;
                file.check_transaction(id)?;
                (*file).clone()
            };
            self.inner
                .subject
                .recover(id, || async {
                    let txn = transaction(id).await?;
                    if txn.id() != id {
                        return Err(TCError::bad_request(
                            "recovery transaction identity mismatch",
                        ));
                    }

                    match history {
                        ChainFile::Replacement { capture, .. } => {
                            let snapshot =
                                self.inner.store.resolve_collection(id, &capture).await?;
                            self.inner.subject.restore(&txn, &snapshot).await?;
                        }
                        ChainFile::Transaction { records, .. } => {
                            for record in records.iter().cloned() {
                                match record {
                                    MutationRecord::Put(path, key, value) => {
                                        let value =
                                            self.inner.store.resolve::<S>(id, *value).await?;
                                        self.inner.subject.put(&txn, &path, key, value).await?;
                                    }
                                    MutationRecord::Delete(path, key) => {
                                        <Collection<Txn> as Public<S>>::delete(
                                            &self.inner.subject,
                                            &txn,
                                            &path,
                                            key,
                                        )
                                        .await?;
                                    }
                                }
                            }
                        }
                        ChainFile::Frontier { .. } => unreachable!("validated transaction file"),
                    }

                    Ok(())
                })
                .await?;

            operation.commit(&id)?;
        }

        self.inner.store.reclaim(finalized, &transactions).await?;
        operation.complete();
        Ok(())
    }

    /// Open, validate, and recover using caller-supplied original-ID capabilities.
    pub async fn load<S, L, Loaded, F, Fut>(
        subject: L,
        root: DirLock<FE>,
        values: DirLock<Txn::File>,
        capacity: usize,
        transaction: F,
    ) -> TCResult<Self>
    where
        S: CollectionState<Txn = Txn> + TryCastInto<Collection<Txn>>,
        L: FnOnce() -> Loaded,
        Loaded: std::future::Future<Output = TCResult<Collection<Txn>>>,
        F: FnMut(TxnId) -> Fut + Send,
        Fut: std::future::Future<Output = TCResult<Txn>> + Send,
    {
        let chain = Self::open(subject, root, values, capacity).await?;
        chain.recover::<S, _, _>(transaction).await?;
        Ok(chain)
    }
}

impl<Txn: StorageContext + 'static, FE: Send + Sync> SyncChain<Txn, FE> {
    pub fn class(&self) -> tc_collection::CollectionType {
        self.inner.subject.class()
    }

    /// Return the primary-key width of a Table subject.
    pub fn key_width(&self) -> Option<usize> {
        self.inner.subject.key_width()
    }

    /// Inspect the immutable schema of this Chain's subject.
    pub fn schema(&self) -> TCResult<tc_collection::collection::CollectionSchema> {
        self.inner.subject.schema()
    }

    /// Stage an independent capture as this Chain's only write in the transaction.
    pub async fn replace_from(&self, txn: &Txn, source: &Collection<Txn>) -> TCResult<()> {
        let mut task = self.inner.queue.start_if(txn.id(), <[_]>::is_empty).await?;
        let (reference, captured) = self.inner.store.capture_collection(txn, source).await?;

        task.record_bounded(
            PendingWrite::Replacement(Arc::new(reference)),
            self.inner.record_capacity,
        )?;

        self.inner.subject.restore(txn, &captured).await?;
        task.complete().map_err(Into::into)
    }

    /// Hash the transaction-visible subject, including its class, schema, and contents.
    pub async fn hash(&self, txn: &Txn) -> TCResult<Sha256Hash> {
        self.readable(txn)?;
        self.inner.subject.hash(txn.id()).await
    }

    pub(crate) fn readable(&self, txn: &Txn) -> TCResult<()> {
        self.inner.queue.readable(txn.id()).map_err(Into::into)
    }

    pub(crate) async fn put_recorded<S, F, Fut>(
        &self,
        txn: &Txn,
        path: PathBuf,
        key: Scalar,
        value: S,
        selected: F,
    ) -> TCResult<()>
    where
        S: CollectionState<Txn = Txn> + TryCastInto<Collection<Txn>>,
        F: FnOnce(S) -> Fut + Send,
        Fut: std::future::Future<Output = TCResult<()>> + Send,
    {
        let mut task = self.start_mutation(txn.id()).await?;

        let (value, accepted) = self.inner.store.capture(txn, value).await?;
        task.record_bounded(
            PendingWrite::Mutation(MutationRecord::Put(path, key, Box::new(value))),
            self.inner.record_capacity,
        )?;

        // Apply the same native values retained for replay, including the exact
        // materialization of a lazy floating-point Tensor input.
        selected(accepted).await?;
        task.complete().map_err(Into::into)
    }

    pub(crate) async fn delete_recorded<F, Fut>(
        &self,
        txn: &Txn,
        path: PathBuf,
        key: Scalar,
        selected: F,
    ) -> TCResult<()>
    where
        F: FnOnce() -> Fut + Send,
        Fut: std::future::Future<Output = TCResult<()>> + Send,
    {
        let mut task = self.start_mutation(txn.id()).await?;
        task.record_bounded(
            PendingWrite::Mutation(MutationRecord::Delete(path, key)),
            self.inner.record_capacity,
        )?;

        selected().await?;
        task.complete().map_err(Into::into)
    }

    async fn start_mutation(&self, id: TxnId) -> TCResult<Task<'_, TxnId, PendingWrite>> {
        self.inner
            .queue
            .start_if(id, |prior| {
                !matches!(prior.first(), Some(PendingWrite::Replacement(_)))
            })
            .await
            .map_err(Into::into)
    }
}

impl<Txn: StorageContext + 'static, FE: Send + Sync> IntoView for SyncChain<Txn, FE> {
    type Txn = Txn;

    type View = tc_collection::CollectionView;

    async fn into_view(self, txn: Txn) -> TCResult<Self::View> {
        self.readable(&txn)?;
        self.inner.subject.clone().into_view(txn).await
    }
}

impl<Txn: StorageContext + 'static, FE: ChainFileType> Transact for SyncChain<Txn, FE> {
    async fn commit(&self, id: TxnId) -> TCResult<()> {
        let mut operation = self.inner.queue.operation().await?;
        let Some(writes) = operation.commit(&id)? else {
            return Ok(());
        };

        if let Some(history) = transaction_file(id, writes) {
            self.inner.store.publish_transaction(history).await?;
        }

        self.inner.subject.commit(id).await?;
        operation.complete();
        Ok(())
    }

    async fn rollback(&self, id: &TxnId) -> TCResult<()> {
        let mut operation = self.inner.queue.operation().await?;
        if !operation.check_rollback(id)? {
            return Ok(());
        }

        operation.arm();
        self.inner.subject.rollback(id).await?;
        self.inner.store.remove_captures(*id).await?;
        operation.rollback(id)?;
        operation.complete();
        Ok(())
    }

    async fn finalize(&self, cutoff: &TxnId) -> TCResult<()> {
        let mut operation = self.inner.queue.operation().await?;
        operation.check_finalize(cutoff)?;
        let finalized = self.inner.store.frontier().await?;
        if finalized.is_some_and(|prior| *cutoff <= prior) {
            return Ok(());
        }

        let transactions = self.inner.store.transactions_through(*cutoff).await?;
        operation.arm();
        self.inner.subject.finalize(cutoff).await?;
        self.inner.store.publish_frontier(Some(*cutoff)).await?;

        self.inner
            .store
            .clean_through(*cutoff, &transactions)
            .await?;

        operation.finalize(*cutoff)?;
        operation.complete();
        Ok(())
    }
}

impl<Txn: StorageContext + std::fmt::Debug, FE> std::fmt::Debug for SyncChain<Txn, FE> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("SyncChain")
            .field(&self.inner.subject)
            .finish()
    }
}

#[cfg(test)]
#[path = "../tests/unit/sync.rs"]
mod tests;
