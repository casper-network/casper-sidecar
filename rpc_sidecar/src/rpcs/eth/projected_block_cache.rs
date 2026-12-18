//! A per-server cache of the Ethereum projections of Casper blocks.

use std::{
    collections::{HashMap, VecDeque},
    future::Future,
    sync::{Arc, Mutex, MutexGuard, PoisonError, Weak},
};

use casper_json_rpc::{ConfigLimit, Error as RpcError, RequestHandlersBuilder};
use casper_types::{BlockHash, evm};
use tokio::sync::OnceCell;
use tracing::debug;

use super::{
    super::{NodeClient, RpcWithParams},
    projection::ProjectedBlock,
    transaction_response::BlockTransactions,
};

/// Most blocks the cache holds: about half an hour of Casper blocks at 8 s each.
const DEFAULT_MAX_BLOCKS: usize = 256;

/// Most estimated bytes the cached projections may hold. A typical block's projection is tens of
/// KiB, so this bound only matters for blocks with unusually large or many logs.
const DEFAULT_MAX_BYTES: usize = 64 * 1024 * 1024;

/// The outcome of projecting one block: the block, `None` if the node doesn't know it, or an error.
type Projection = Result<Option<Arc<ProjectedBlock>>, RpcError>;

/// Caches hashes-only [`ProjectedBlock`]s by Casper block hash, so receipt and block lookups don't
/// fetch every transaction of a block from the node again on each request.
///
/// A cached projection never goes stale. The node serves `BlockWithSignatures` only for blocks in
/// its complete, executed range, Casper never reverts a stored block, and a stored block's
/// transactions and execution results don't change. `latest`, `safe` and `finalized` all resolve
/// to such a block, and a request that names a block by height or tag is still resolved to a hash
/// by reading the block from the node before the cache is consulted, so tags keep tracking the tip.
/// Only successful projections are stored, so a block the node can't fully serve yet is fetched
/// again by the next request.
///
/// The cache holds at most `max_blocks` blocks and `max_bytes` estimated bytes, evicting the
/// oldest insertion first. Concurrent requests for a block that isn't cached share one projection
/// and its outcome.
pub struct ProjectedBlockCache {
    max_blocks: usize,
    max_bytes: usize,
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    blocks: HashMap<BlockHash, Entry>,
    /// Hashes of the cached blocks, oldest insertion first.
    insertion_order: VecDeque<BlockHash>,
    /// The cached block that includes each EVM transaction.
    transaction_blocks: HashMap<evm::Hash, BlockHash>,
    bytes: usize,
    /// The projections in progress. An entry lives as long as a request is waiting on it.
    in_flight: HashMap<BlockHash, Weak<OnceCell<Projection>>>,
}

struct Entry {
    block: Arc<ProjectedBlock>,
    bytes: usize,
}

impl ProjectedBlockCache {
    pub fn new() -> Self {
        Self::with_limits(DEFAULT_MAX_BLOCKS, DEFAULT_MAX_BYTES)
    }

    pub(super) fn with_limits(max_blocks: usize, max_bytes: usize) -> Self {
        Self {
            max_blocks,
            max_bytes,
            state: Mutex::new(State::default()),
        }
    }

    /// A cache that stores nothing, for handlers called without a server's cache.
    pub(super) fn disabled() -> Self {
        Self::with_limits(0, 0)
    }

    /// Returns the cached block that includes the EVM transaction `transaction_hash`.
    pub(super) fn get_by_transaction(
        &self,
        transaction_hash: evm::Hash,
    ) -> Option<Arc<ProjectedBlock>> {
        let state = self.lock();
        let block_hash = state.transaction_blocks.get(&transaction_hash)?;
        state.get(block_hash)
    }

    /// Caches `block`, which must be a hashes-only projection of the block `block_hash`, and
    /// returns it shared. A block larger than the whole byte budget is returned but not cached.
    pub(super) fn insert(
        &self,
        block_hash: BlockHash,
        block: ProjectedBlock,
    ) -> Arc<ProjectedBlock> {
        debug_assert!(
            matches!(block.transactions, BlockTransactions::Hashes(_)),
            "only hashes-only projections are cached"
        );
        let bytes = block.estimated_size();
        let block = Arc::new(block);
        if self.max_blocks == 0 || bytes > self.max_bytes {
            return block;
        }
        let mut state = self.lock();
        if let Some(cached) = state.get(&block_hash) {
            return cached;
        }
        while state.blocks.len() >= self.max_blocks
            || state.bytes.saturating_add(bytes) > self.max_bytes
        {
            if !state.evict_oldest() {
                break;
            }
        }
        for receipt in &block.receipts {
            state
                .transaction_blocks
                .insert(receipt.transaction_hash, block_hash);
        }
        state.bytes += bytes;
        state.insertion_order.push_back(block_hash);
        state.blocks.insert(
            block_hash,
            Entry {
                block: Arc::clone(&block),
                bytes,
            },
        );
        block
    }

    /// Returns the cached projection of the block `block_hash`, or caches and returns the one
    /// `project` produces. `Ok(None)` from `project` means the node doesn't know the block.
    ///
    /// While one request projects a block, others for the same block wait and share its outcome,
    /// an error included, instead of fetching the block's transactions again. If the projecting
    /// request is dropped, a waiting one takes over.
    pub(super) async fn get_or_project<F, Fut>(
        &self,
        block_hash: BlockHash,
        project: F,
    ) -> Projection
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<Option<ProjectedBlock>, RpcError>>,
    {
        let projection = {
            let mut state = self.lock();
            if let Some(block) = state.get(&block_hash) {
                return Ok(Some(block));
            }
            state
                .in_flight
                .retain(|_, projection| projection.strong_count() > 0);
            match state.in_flight.get(&block_hash).and_then(Weak::upgrade) {
                Some(projection) => projection,
                None => {
                    let projection = Arc::new(OnceCell::new());
                    state
                        .in_flight
                        .insert(block_hash, Arc::downgrade(&projection));
                    projection
                }
            }
        };
        projection
            .get_or_init(|| async {
                let block = project().await?;
                Ok(block.map(|block| self.insert(block_hash, block)))
            })
            .await
            .clone()
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        // The state stays consistent enough to serve from even if a holder panicked: a dangling
        // transaction index entry only turns a hit into a miss.
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    #[cfg(test)]
    pub(super) fn get(&self, block_hash: &BlockHash) -> Option<Arc<ProjectedBlock>> {
        self.lock().get(block_hash)
    }

    #[cfg(test)]
    pub(super) fn cached_block_count(&self) -> usize {
        self.lock().blocks.len()
    }
}

impl Default for ProjectedBlockCache {
    fn default() -> Self {
        Self::new()
    }
}

impl State {
    fn get(&self, block_hash: &BlockHash) -> Option<Arc<ProjectedBlock>> {
        self.blocks
            .get(block_hash)
            .map(|entry| Arc::clone(&entry.block))
    }

    /// Evicts the oldest cached block. Returns `false` if the cache was empty.
    fn evict_oldest(&mut self) -> bool {
        let Some(block_hash) = self.insertion_order.pop_front() else {
            return false;
        };
        if let Some(entry) = self.blocks.remove(&block_hash) {
            self.bytes -= entry.bytes;
            for receipt in &entry.block.receipts {
                if self.transaction_blocks.get(&receipt.transaction_hash) == Some(&block_hash) {
                    self.transaction_blocks.remove(&receipt.transaction_hash);
                }
            }
        }
        true
    }
}

/// Registers `R` as the handler for its method, passing each request the server's
/// `block_cache` along with the node client. `handle` takes the place of `R::do_handle_request`.
pub(super) fn register_with_block_cache<R, F, Fut>(
    node_client: Arc<dyn NodeClient>,
    block_cache: Arc<ProjectedBlockCache>,
    handle: F,
    handlers_builder: &mut RequestHandlersBuilder,
    limit: ConfigLimit,
) where
    R: RpcWithParams,
    F: Fn(Arc<dyn NodeClient>, Arc<ProjectedBlockCache>, R::RequestParams) -> Fut
        + Send
        + Sync
        + 'static,
    Fut: Future<Output = Result<R::ResponseResult, RpcError>> + Send,
{
    let handler = move |maybe_params| {
        let request = R::try_parse_params(maybe_params)
            .map(|params| handle(Arc::clone(&node_client), Arc::clone(&block_cache), params));
        async move {
            let result = request?.await;
            if let Err(error) = &result {
                debug!(?error, method = R::METHOD, "Error when handling request.");
            }
            result
        }
    };
    handlers_builder.register_handler(R::METHOD, handler, &limit);
}
