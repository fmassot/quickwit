// Copyright 2021-Present Datadog, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Fault-injecting and I/O-counting decorator around [`Storage`] and [`StorageFactory`].

use std::ops::Range;
use std::path::Path;
use std::pin::Pin;
use std::sync::Arc;

use async_trait::async_trait;
use futures::{StreamExt, stream};
use quickwit_common::uri::Uri;
use quickwit_config::StorageBackend;
use quickwit_storage::{
    BulkDeleteError, ListObjectsStream, OwnedBytes, PutPayload, SendableAsync, Storage,
    StorageErrorKind, StorageFactory, StorageResolverError, StorageResult,
};
use tokio::io::AsyncRead;

use crate::faults::FaultDecision;
use crate::storage_faults::{FaultRuleAction, StorageFaultController, StorageOp, StorageOpKind};

/// Fault-injecting and I/O-counting decorator around any [`Storage`] implementation.
#[derive(Debug)]
pub struct FaultyStorage {
    inner: Arc<dyn Storage>,
    controller: StorageFaultController,
}

impl FaultyStorage {
    /// Wraps `inner` with fault injection driven by `controller`.
    pub fn new(inner: Arc<dyn Storage>, controller: StorageFaultController) -> Self {
        Self { inner, controller }
    }

    /// Returns the wrapped [`Storage`] instance (for oracle inspection bypassing faults).
    pub fn inner(&self) -> &Arc<dyn Storage> {
        &self.inner
    }

    /// Returns the [`StorageFaultController`] governing this storage wrapper.
    pub fn controller(&self) -> &StorageFaultController {
        &self.controller
    }

    async fn apply_fault(&self, op: StorageOp<'_>, op_name: &'static str) -> StorageResult<()> {
        if let Some(action) = self.controller.match_rule(op) {
            match action {
                FaultRuleAction::InjectTransientError => {
                    return Err(StorageErrorKind::Service.with_error(anyhow::anyhow!(
                        "simulated rule transient error on `{op_name}`"
                    )));
                }
                FaultRuleAction::InjectTimeout => {
                    return Err(StorageErrorKind::Timeout
                        .with_error(anyhow::anyhow!("simulated rule timeout on `{op_name}`")));
                }
                FaultRuleAction::Stall { duration_opt } => {
                    self.controller.wait_stall(duration_opt).await;
                }
            }
        }

        match self.controller.decide_probabilistic() {
            FaultDecision::Proceed { latency } => {
                if !latency.is_zero() {
                    tokio::time::sleep(latency).await;
                }
                Ok(())
            }
            FaultDecision::InjectTransientError { latency } => {
                if !latency.is_zero() {
                    tokio::time::sleep(latency).await;
                }
                Err(StorageErrorKind::Service
                    .with_error(anyhow::anyhow!("simulated transient error on `{op_name}`")))
            }
            FaultDecision::InjectTimeout { latency } => {
                if !latency.is_zero() {
                    tokio::time::sleep(latency).await;
                }
                Err(StorageErrorKind::Timeout
                    .with_error(anyhow::anyhow!("simulated timeout on `{op_name}`")))
            }
        }
    }
}

#[async_trait]
impl Storage for FaultyStorage {
    async fn check_connectivity(&self) -> anyhow::Result<()> {
        self.apply_fault(
            StorageOp {
                kind: StorageOpKind::CheckConnectivity,
                path: None,
            },
            "check_connectivity",
        )
        .await?;
        self.inner.check_connectivity().await
    }

    async fn put(&self, path: &Path, payload: Box<dyn PutPayload>) -> StorageResult<()> {
        let num_bytes = payload.len();
        self.apply_fault(
            StorageOp {
                kind: StorageOpKind::Put,
                path: Some(path),
            },
            "put",
        )
        .await?;
        self.inner.put(path, payload).await?;
        self.controller.stats().record_put(num_bytes);
        Ok(())
    }

    fn copy_to<'life0, 'life1, 'life2, 'async_trait>(
        &'life0 self,
        path: &'life1 Path,
        output: &'life2 mut dyn SendableAsync,
    ) -> Pin<Box<dyn std::future::Future<Output = StorageResult<()>> + Send + 'async_trait>>
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        'life2: 'async_trait,
        Self: 'async_trait,
    {
        Box::pin(async move {
            self.apply_fault(
                StorageOp {
                    kind: StorageOpKind::Get,
                    path: Some(path),
                },
                "copy_to",
            )
            .await?;
            self.inner.copy_to(path, output).await?;
            let num_bytes = self.inner.file_num_bytes(path).await.unwrap_or(0);
            self.controller.stats().record_get(num_bytes);
            Ok(())
        })
    }

    async fn get_slice(&self, path: &Path, range: Range<usize>) -> StorageResult<OwnedBytes> {
        self.apply_fault(
            StorageOp {
                kind: StorageOpKind::Get,
                path: Some(path),
            },
            "get_slice",
        )
        .await?;
        let bytes = self.inner.get_slice(path, range).await?;
        self.controller.stats().record_get(bytes.len() as u64);
        Ok(bytes)
    }

    async fn get_slice_into(
        &self,
        path: &Path,
        range: Range<usize>,
        buf: &mut [u8],
    ) -> StorageResult<()> {
        let num_bytes = range.len() as u64;
        self.apply_fault(
            StorageOp {
                kind: StorageOpKind::Get,
                path: Some(path),
            },
            "get_slice_into",
        )
        .await?;
        self.inner.get_slice_into(path, range, buf).await?;
        self.controller.stats().record_get(num_bytes);
        Ok(())
    }

    async fn get_slice_stream(
        &self,
        path: &Path,
        range: Range<usize>,
    ) -> StorageResult<Box<dyn AsyncRead + Send + Unpin>> {
        let expected_bytes = range.len() as u64;
        self.apply_fault(
            StorageOp {
                kind: StorageOpKind::Get,
                path: Some(path),
            },
            "get_slice_stream",
        )
        .await?;
        let stream_reader = self.inner.get_slice_stream(path, range).await?;
        self.controller.stats().record_get(expected_bytes);
        Ok(stream_reader)
    }

    async fn get_all(&self, path: &Path) -> StorageResult<OwnedBytes> {
        self.apply_fault(
            StorageOp {
                kind: StorageOpKind::Get,
                path: Some(path),
            },
            "get_all",
        )
        .await?;
        let bytes = self.inner.get_all(path).await?;
        self.controller.stats().record_get(bytes.len() as u64);
        Ok(bytes)
    }

    async fn delete(&self, path: &Path) -> StorageResult<()> {
        self.apply_fault(
            StorageOp {
                kind: StorageOpKind::Delete,
                path: Some(path),
            },
            "delete",
        )
        .await?;
        self.inner.delete(path).await?;
        self.controller.stats().record_delete();
        Ok(())
    }

    async fn bulk_delete<'a>(&self, paths: &[&'a Path]) -> Result<(), BulkDeleteError> {
        if let Err(storage_error) = self
            .apply_fault(
                StorageOp {
                    kind: StorageOpKind::Delete,
                    path: paths.first().copied(),
                },
                "bulk_delete",
            )
            .await
        {
            return Err(BulkDeleteError {
                error: Some(storage_error),
                ..Default::default()
            });
        }
        self.inner.bulk_delete(paths).await?;
        self.controller.stats().record_delete();
        Ok(())
    }

    fn list(&self, prefix: &Path) -> ListObjectsStream {
        let op = StorageOp {
            kind: StorageOpKind::List,
            path: Some(prefix),
        };
        if let Some(action) = self.controller.match_rule(op) {
            match action {
                FaultRuleAction::InjectTransientError => {
                    let err = StorageErrorKind::Service
                        .with_error(anyhow::anyhow!("simulated rule transient error on `list`"));
                    return stream::once(async move { Err(err) }).boxed();
                }
                FaultRuleAction::InjectTimeout => {
                    let err = StorageErrorKind::Timeout
                        .with_error(anyhow::anyhow!("simulated rule timeout on `list`"));
                    return stream::once(async move { Err(err) }).boxed();
                }
                FaultRuleAction::Stall { duration_opt } => {
                    let controller = self.controller.clone();
                    let inner = Arc::clone(&self.inner);
                    let prefix_buf = prefix.to_path_buf();
                    return stream::once(async move {
                        controller.wait_stall(duration_opt).await;
                        controller.stats().record_list();
                        inner.list(&prefix_buf)
                    })
                    .flatten()
                    .boxed();
                }
            }
        }
        match self.controller.decide_probabilistic() {
            FaultDecision::Proceed { latency } => {
                if latency.is_zero() {
                    self.controller.stats().record_list();
                    self.inner.list(prefix)
                } else {
                    let stats = self.controller.stats();
                    let inner = Arc::clone(&self.inner);
                    let prefix_buf = prefix.to_path_buf();
                    stream::once(async move {
                        tokio::time::sleep(latency).await;
                        stats.record_list();
                        inner.list(&prefix_buf)
                    })
                    .flatten()
                    .boxed()
                }
            }
            FaultDecision::InjectTransientError { latency } => stream::once(async move {
                if !latency.is_zero() {
                    tokio::time::sleep(latency).await;
                }
                Err(StorageErrorKind::Service
                    .with_error(anyhow::anyhow!("simulated transient error on `list`")))
            })
            .boxed(),
            FaultDecision::InjectTimeout { latency } => stream::once(async move {
                if !latency.is_zero() {
                    tokio::time::sleep(latency).await;
                }
                Err(StorageErrorKind::Timeout
                    .with_error(anyhow::anyhow!("simulated timeout on `list`")))
            })
            .boxed(),
        }
    }

    async fn file_num_bytes(&self, path: &Path) -> StorageResult<u64> {
        self.apply_fault(
            StorageOp {
                kind: StorageOpKind::FileNumBytes,
                path: Some(path),
            },
            "file_num_bytes",
        )
        .await?;
        self.inner.file_num_bytes(path).await
    }

    fn uri(&self) -> &Uri {
        self.inner.uri()
    }
}

/// [`StorageFactory`] adapter that registers [`FaultyStorage`] into
/// `StorageResolver::builder().register(...)`.
pub struct FaultyStorageFactory {
    inner: Box<dyn StorageFactory>,
    controller: StorageFaultController,
}

impl FaultyStorageFactory {
    /// Wraps an existing [`StorageFactory`] (for example `RamStorageFactory`).
    pub fn new(inner: Box<dyn StorageFactory>, controller: StorageFaultController) -> Self {
        Self { inner, controller }
    }
}

#[async_trait]
impl StorageFactory for FaultyStorageFactory {
    fn backend(&self) -> StorageBackend {
        self.inner.backend()
    }

    async fn resolve(&self, uri: &Uri) -> Result<Arc<dyn Storage>, StorageResolverError> {
        let storage = self.inner.resolve(uri).await?;
        let wrapped = FaultyStorage::new(storage, self.controller.clone());
        Ok(Arc::new(wrapped))
    }
}

#[cfg(test)]
mod tests {
    use std::path::Path;
    use std::sync::Arc;

    use quickwit_storage::{RamStorage, Storage, StorageErrorKind};

    use super::*;
    use crate::env::SimSeed;
    use crate::storage_faults::StorageOpMatcher;

    #[tokio::test]
    async fn test_faulty_storage_counters_and_outage() {
        let ram = Arc::new(RamStorage::default());
        let controller = StorageFaultController::new(SimSeed(42));
        let storage = FaultyStorage::new(ram, controller.clone());

        storage
            .put(
                Path::new("split-1.split"),
                Box::new(b"hello-world".to_vec()),
            )
            .await
            .unwrap();
        let data = storage.get_all(Path::new("split-1.split")).await.unwrap();
        assert_eq!(data.as_slice(), b"hello-world");

        let stats = controller.stats().snapshot();
        assert_eq!(stats.put_requests, 1);
        assert_eq!(stats.put_bytes, 11);
        assert_eq!(stats.get_requests, 1);
        assert_eq!(stats.get_bytes, 11);
        assert_eq!(stats.injected_faults, 0);

        controller.set_unavailable(true);
        let err = storage
            .get_all(Path::new("split-1.split"))
            .await
            .unwrap_err();
        assert_eq!(err.kind(), StorageErrorKind::Service);
        assert_eq!(controller.stats().snapshot().injected_faults, 1);
    }

    #[tokio::test(start_paused = true)]
    async fn test_composable_stall_rule_and_release() {
        let ram = Arc::new(RamStorage::default());
        let controller = StorageFaultController::new(SimSeed(99));
        controller.add_rule(
            StorageOpMatcher::put_suffix(".split"),
            FaultRuleAction::Stall { duration_opt: None },
            Some(1),
        );
        let storage = Arc::new(FaultyStorage::new(ram, controller.clone()));

        storage
            .put(Path::new("meta.json"), Box::new(b"{}".to_vec()))
            .await
            .unwrap();
        assert_eq!(controller.stalled_ops(), 0);

        let storage_clone = Arc::clone(&storage);
        let put_task = tokio::spawn(async move {
            storage_clone
                .put(Path::new("a.split"), Box::new(b"abc".to_vec()))
                .await
        });
        tokio::task::yield_now().await;
        assert_eq!(controller.stalled_ops(), 1);
        assert!(!put_task.is_finished());

        controller.release_stalled();
        put_task.await.unwrap().unwrap();

        storage
            .put(Path::new("b.split"), Box::new(b"def".to_vec()))
            .await
            .unwrap();
        assert_eq!(controller.stalled_ops(), 1);
    }
}
