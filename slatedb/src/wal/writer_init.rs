use crate::dispatcher::MessageHandlerExecutor;
use crate::error::SlateDBError;
use crate::iter::IterationOrder;
use crate::manifest::Manifest;
use crate::sst_iter::SstIteratorOptions;
use crate::tablestore::TableStore;
use crate::utils::WatchableOnceCellReader;
use crate::wal::{WalError, WriterInitResult, WriterManifest};
use crate::wal_buffer::WalBufferManager;
use crate::wal_replay::{WalIterator, WalIteratorOptions};
use crate::{wal, Settings};
use async_trait::async_trait;
use fail_parallel::{fail_point_send, FailPointTx};
use slatedb_common::metrics::MetricsRecorderHelper;
use std::sync::Arc;
use std::time::Duration;

/// Keep enough WAL SST opens in flight to hide object-store latency during
/// recovery, while avoiding an unbounded increase in replay memory.
const MAX_WAL_REPLAY_SST_BATCH_SIZE: usize = 16;

#[derive(Clone, Copy)]
pub(crate) struct WalWriterInitOptions {
    max_wal_bytes_size: usize,
    wal_replay_sst_batch_size: usize,
    max_flush_interval: Option<Duration>,
}

impl From<&Settings> for WalWriterInitOptions {
    fn from(settings: &Settings) -> Self {
        // WAL SSTs are normally bounded by l0_sst_size_bytes. Use the
        // existing unflushed-memory budget to limit how many eager WAL opens
        // recovery may have in flight, without adding another public setting.
        let wal_replay_sst_batch_size = MAX_WAL_REPLAY_SST_BATCH_SIZE.min(
            settings
                .max_unflushed_bytes
                .checked_div(settings.l0_sst_size_bytes)
                .unwrap_or(0)
                .max(1),
        );
        Self {
            max_wal_bytes_size: settings.l0_sst_size_bytes,
            wal_replay_sst_batch_size,
            max_flush_interval: settings.flush_interval,
        }
    }
}

pub(crate) struct WalWriterInit {
    closed_result_reader: WatchableOnceCellReader<Result<(), SlateDBError>>,
    recorder: MetricsRecorderHelper,
    table_store: Arc<TableStore>,
    max_wal_bytes_size: usize,
    wal_replay_sst_batch_size: usize,
    max_flush_interval: Option<Duration>,
    empty_wal_id: u64,
    task_executor: Arc<MessageHandlerExecutor>,
    #[cfg_attr(not(test), allow(dead_code))]
    fp_tx: FailPointTx,
}

impl WalWriterInit {
    pub(crate) async fn load(
        closed_result_reader: WatchableOnceCellReader<Result<(), SlateDBError>>,
        recorder: MetricsRecorderHelper,
        table_store: Arc<TableStore>,
        options: WalWriterInitOptions,
        manifest: &Manifest,
        task_executor: Arc<MessageHandlerExecutor>,
        fp_tx: FailPointTx,
    ) -> Result<Self, SlateDBError> {
        let empty_wal_id = table_store
            .next_wal_sst_id(manifest.core.replay_after_wal_id)
            .await?;
        fail_point_send!(fp_tx, "LoadEmptyWalId");
        Ok(Self {
            closed_result_reader,
            recorder,
            table_store,
            max_wal_bytes_size: options.max_wal_bytes_size,
            wal_replay_sst_batch_size: options.wal_replay_sst_batch_size,
            max_flush_interval: options.max_flush_interval,
            empty_wal_id,
            task_executor,
            fp_tx,
        })
    }
}

#[async_trait]
impl wal::WriterInit for WalWriterInit {
    async fn fence_and_init(
        &self,
        writer_manifest: &mut WriterManifest,
    ) -> Result<WriterInitResult, WalError> {
        let mut empty_wal_id = self.empty_wal_id;
        let mut manifest = writer_manifest.manifest();
        // verify that the empty_wal_id we computed is still valid. Its possible that between
        // computing empty_wal_id and fencing the manifest, the fenced writer advanced the gc
        // boundary (replay_after_wal_id)
        if empty_wal_id <= manifest.core().replay_after_wal_id {
            // the wal gc boundary advanced because the old writer finished a flush - recompute
            // the next wal id
            empty_wal_id = self
                .table_store
                .next_wal_sst_id(manifest.core().replay_after_wal_id)
                .await?;
            writer_manifest.refresh().await?;
            manifest = writer_manifest.manifest();
            fail_point_send!(self.fp_tx, "ReloadEmptyWalId");
            // at this point we still hold the epoch, so it should not be possible for the barrier
            // to have advanced past the computed empty_wal_id
            assert!(empty_wal_id > manifest.core().replay_after_wal_id);
        }
        let manifest = manifest.clone();

        let mut _attempt = 0;
        loop {
            _attempt += 1;
            let wrote_fence = match self.table_store.write_wal_fence(empty_wal_id).await {
                Ok(()) => true,
                Err(SlateDBError::Fenced) => false,
                Err(err) => return Err(err.into()),
            };
            fail_point_send!(self.fp_tx, format!("{}:{}", "WriteWalFence", _attempt));

            if wrote_fence {
                // this writer is the only writer that could have written replay_after_wal_id,
                // so it should not be possible for it to have advanced past the fencing wal.
                // older writers would have failed with a stale epoch
                let replay_after_wal_id = manifest.core().replay_after_wal_id;
                assert!(empty_wal_id > replay_after_wal_id);
                let replay_iterator = WalIterator::range(
                    replay_after_wal_id + 1..empty_wal_id + 1,
                    WalIteratorOptions {
                        sst_batch_size: self.wal_replay_sst_batch_size,
                        sst_iter_options: SstIteratorOptions {
                            max_fetch_tasks: 1,
                            blocks_to_fetch: 256,
                            cache_blocks: false,
                            cache_metadata: false,
                            eager_spawn: true,
                            order: IterationOrder::Ascending,
                            prefix: None,
                            filter_context: None,
                        },
                    },
                    self.table_store.clone(),
                )?;
                let wal_writer = WalBufferManager::start_new(
                    self.closed_result_reader.clone(),
                    &self.recorder,
                    empty_wal_id,
                    self.table_store.clone(),
                    self.max_wal_bytes_size,
                    self.max_flush_interval,
                    self.task_executor.clone(),
                )
                .await?;
                let result = WriterInitResult {
                    replay_iterator: Box::new(replay_iterator),
                    wal_writer: Box::new(wal_writer),
                };
                return Ok(result);
            } else {
                // Refresh validates that we own the latest epoch still.
                writer_manifest.refresh().await?;
                fail_point_send!(self.fp_tx, format!("{}:{}", "RefreshManifest", _attempt));
                // The old writer managed to write a WAL before we could write the fencing wal.
                // Try the next wal ID
                empty_wal_id += 1;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{WalWriterInitOptions, MAX_WAL_REPLAY_SST_BATCH_SIZE};
    use crate::Settings;

    #[test]
    fn wal_replay_batch_size_uses_default_memory_budget() {
        let options = WalWriterInitOptions::from(&Settings::default());
        assert_eq!(
            options.wal_replay_sst_batch_size,
            MAX_WAL_REPLAY_SST_BATCH_SIZE
        );
    }

    #[test]
    fn wal_replay_batch_size_is_limited_by_unflushed_memory_budget() {
        let mut settings = Settings::default();
        settings.l0_sst_size_bytes = 64 * 1024 * 1024;
        settings.max_unflushed_bytes = settings.l0_sst_size_bytes + 1;

        let options = WalWriterInitOptions::from(&settings);
        assert_eq!(options.wal_replay_sst_batch_size, 1);
    }
}
