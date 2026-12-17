use pathlink::{PathBuf, PathSegment};
use safecast::TryCastInto;
use tc_collection::{Collection, CollectionState, StorageContext};
use tc_error::TCResult;
use tc_ir::{Handler, Route, Scalar};

use crate::SyncChain;

type Completion<'a, Txn, S> = Box<
    dyn FnOnce(&'a Txn, Scalar, Option<S>) -> futures::future::BoxFuture<'a, TCResult<()>>
        + Send
        + 'a,
>;

struct ChainHandler<'a, Txn: StorageContext, FE, S: CollectionState<Txn = Txn>> {
    chain: &'a SyncChain<Txn, FE>,
    path: PathBuf,
    leaf: Box<dyn Handler<'a, S> + 'a>,
    complete: Option<Completion<'a, Txn, S>>,
}

impl<Txn, FE, S> Route<S> for SyncChain<Txn, FE>
where
    Txn: StorageContext + 'static,
    FE: Send + Sync,
    S: CollectionState<Txn = Txn> + TryCastInto<Collection<Txn>>,
{
    fn route<'a>(&'a self, path: &[PathSegment]) -> Option<Box<dyn Handler<'a, S> + 'a>> {
        self.handler(path, None)
    }
}

impl<Txn: StorageContext, FE: Send + Sync> SyncChain<Txn, FE> {
    /// Complete an admitted mutation after local application, before releasing
    /// its task. PUT supplies the captured value and DELETE supplies no value.
    /// An error or cancellation fails the task just like a local write failure.
    pub fn route_with<'a, S, F, Fut>(
        &'a self,
        path: &[PathSegment],
        complete: F,
    ) -> Option<Box<dyn Handler<'a, S> + 'a>>
    where
        S: CollectionState<Txn = Txn> + TryCastInto<Collection<Txn>>,
        F: FnOnce(&'a Txn, Scalar, Option<S>) -> Fut + Send + 'a,
        Fut: Future<Output = TCResult<()>> + Send + 'a,
    {
        self.handler(
            path,
            Some(Box::new(move |txn, key, value| {
                Box::pin(complete(txn, key, value))
            })),
        )
    }

    fn handler<'a, S>(
        &'a self,
        path: &[PathSegment],
        complete: Option<Completion<'a, Txn, S>>,
    ) -> Option<Box<dyn Handler<'a, S> + 'a>>
    where
        S: CollectionState<Txn = Txn> + TryCastInto<Collection<Txn>>,
    {
        Some(Box::new(ChainHandler {
            complete,
            chain: self,
            path: PathBuf::from_slice(path),
            leaf: self.inner.subject.route(path)?,
        }))
    }
}

impl<'a, Txn, FE, S> Handler<'a, S> for ChainHandler<'a, Txn, FE, S>
where
    Txn: StorageContext + 'static,
    FE: Send + Sync,
    S: CollectionState<Txn = Txn> + TryCastInto<Collection<Txn>>,
{
    fn get<'txn>(self: Box<Self>) -> Option<tc_ir::GetHandler<'a, 'txn, S>>
    where
        'txn: 'a,
    {
        let Self { chain, leaf, .. } = *self;
        let get = leaf.get()?;

        Some(Box::new(move |txn, key| {
            Box::pin(async move {
                chain.readable(txn)?;
                get(txn, key).await
            })
        }))
    }

    fn post<'txn>(self: Box<Self>) -> Option<tc_ir::PostHandler<'a, 'txn, S>>
    where
        'txn: 'a,
    {
        let Self { chain, leaf, .. } = *self;
        let post = leaf.post()?;

        Some(Box::new(move |txn, params| {
            Box::pin(async move {
                chain.readable(txn)?;
                post(txn, params).await
            })
        }))
    }

    fn put<'txn>(self: Box<Self>) -> Option<tc_ir::PutHandler<'a, 'txn, S>>
    where
        'txn: 'a,
    {
        let Self {
            chain,
            path,
            leaf,
            complete,
        } = *self;

        let put = leaf.put()?;

        Some(Box::new(move |txn, key, value| {
            Box::pin(async move {
                chain
                    .put_recorded(txn, path, key.clone(), value, |accepted| async move {
                        if let Some(complete) = complete {
                            put(txn, key.clone(), accepted.clone()).await?;
                            complete(txn, key, Some(accepted)).await
                        } else {
                            put(txn, key, accepted).await
                        }
                    })
                    .await
            })
        }))
    }

    fn delete<'txn>(self: Box<Self>) -> Option<tc_ir::DeleteHandler<'a, 'txn, S>>
    where
        'txn: 'a,
    {
        let Self {
            chain,
            path,
            leaf,
            complete,
        } = *self;

        let delete = leaf.delete()?;

        Some(Box::new(move |txn, key| {
            Box::pin(async move {
                chain
                    .delete_recorded(txn, path, key.clone(), || async move {
                        if let Some(complete) = complete {
                            delete(txn, key.clone()).await?;
                            complete(txn, key, None).await
                        } else {
                            delete(txn, key).await
                        }
                    })
                    .await
            })
        }))
    }
}
