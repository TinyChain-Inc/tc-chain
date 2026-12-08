use super::*;

impl<Txn: StorageContext + 'static, FE: ChainFileType> SyncChain<Txn, FE> {
    // A restart prefix after durable WAL publication, before native commit.
    pub(crate) async fn publish_before_subject_commit(&self, id: TxnId) {
        let mut operation = self.inner.queue.operation().await.unwrap();
        let writes = operation.commit(&id).unwrap().unwrap();
        self.inner
            .store
            .publish_transaction(transaction_file(id, writes).unwrap())
            .await
            .unwrap();

        operation.complete();
    }
}
