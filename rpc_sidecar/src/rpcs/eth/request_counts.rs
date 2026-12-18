//! How many node requests the receipt and block RPCs make, with a server's
//! [`ProjectedBlockCache`] and with a disabled one, which behaves as the RPCs did before the cache.

use std::sync::Arc;

use casper_binary_port::InformationRequestTag::{BlockHeader, BlockWithSignatures, Transaction};
use casper_json_rpc::Params;
use casper_types::{BlockHash, evm, testing::TestRng};
use futures::future::join_all;
use serde_json::{Value, json};

use super::{
    super::RpcWithParams,
    get_block_by_number::{BlockResponse, GetBlockByNumber},
    get_block_receipts::GetBlockReceipts,
    get_transaction_receipt::{GetTransactionReceipt, TransactionReceiptResponse},
    projected_block_cache::ProjectedBlockCache,
    test_chain::{CountingNode, RequestCounts},
};

/// EVM transactions in the busiest Casper blocks of the OP Stack spike (40-45 batch transactions).
const SPIKE_BLOCK_TRANSACTIONS: usize = 45;

/// The RPC handlers of one server, all sharing `block_cache`, backed by `node`.
struct Server {
    node: Arc<CountingNode>,
    block_cache: Arc<ProjectedBlockCache>,
}

impl Server {
    fn new(node: CountingNode, block_cache: ProjectedBlockCache) -> Self {
        Self::sharing(&Arc::new(node), block_cache)
    }

    /// A server backed by the same node as other servers, but with its own cache.
    fn sharing(node: &Arc<CountingNode>, block_cache: ProjectedBlockCache) -> Self {
        Self {
            node: Arc::clone(node),
            block_cache: Arc::new(block_cache),
        }
    }

    fn cached(node: CountingNode) -> Self {
        Self::new(node, ProjectedBlockCache::new())
    }

    fn uncached(node: CountingNode) -> Self {
        Self::new(node, ProjectedBlockCache::disabled())
    }

    /// Returns the node requests made since the last call.
    fn requests(&self) -> RequestCounts {
        self.node.take_requests()
    }

    async fn try_receipt(
        &self,
        hash: evm::Hash,
    ) -> Result<Option<TransactionReceiptResponse>, casper_json_rpc::Error> {
        let params = GetTransactionReceipt::try_parse_params(positional(vec![json!(format!(
            "0x{}",
            hash.to_hex_string()
        ))]))
        .unwrap();
        GetTransactionReceipt::handle(self.node.clone(), self.block_cache.clone(), params).await
    }

    async fn receipt(&self, hash: evm::Hash) -> TransactionReceiptResponse {
        self.try_receipt(hash)
            .await
            .unwrap()
            .expect("an executed transaction should have a receipt")
    }

    /// Looks up the receipt of every EVM transaction of the block at `height`, one at a time.
    async fn every_receipt(&self, height: u64) -> Vec<TransactionReceiptResponse> {
        let mut receipts = Vec::new();
        for hash in self.node.evm_hashes(height) {
            receipts.push(self.receipt(hash).await);
        }
        receipts
    }

    async fn try_block_receipts(
        &self,
        block: Value,
    ) -> Result<Option<Vec<TransactionReceiptResponse>>, casper_json_rpc::Error> {
        let params = GetBlockReceipts::try_parse_params(positional(vec![block])).unwrap();
        GetBlockReceipts::handle(self.node.clone(), self.block_cache.clone(), params).await
    }

    async fn block_receipts(&self, block: Value) -> Vec<TransactionReceiptResponse> {
        self.try_block_receipts(block)
            .await
            .unwrap()
            .expect("the block should be known")
    }

    async fn block_by_number(&self, height: u64, full_transactions: bool) -> BlockResponse {
        let params = GetBlockByNumber::try_parse_params(positional(vec![
            height_param(height),
            json!(full_transactions),
        ]))
        .unwrap();
        GetBlockByNumber::handle(self.node.clone(), self.block_cache.clone(), params)
            .await
            .unwrap()
            .expect("the block should be known")
    }

    fn block_hash(&self, height: u64) -> BlockHash {
        *self.node.block(height).hash()
    }
}

fn positional(params: Vec<Value>) -> Option<Params> {
    Some(Params::Array(params))
}

fn height_param(height: u64) -> Value {
    json!(format!("0x{height:x}"))
}

#[tokio::test]
async fn uncached_receipt_lookup_fetches_every_transaction_of_its_block() {
    let rng = &mut TestRng::new();
    for n in [1, 4, 10] {
        let server = Server::uncached(CountingNode::new(rng, &[n]));
        let hashes = server.node.evm_hashes(0);

        // The receipt's own transaction, its block, then every transaction of the block again.
        server.receipt(hashes[n - 1]).await;
        let one = server.requests();
        assert_eq!(one.of(Transaction), n + 1, "n = {n}");
        assert_eq!(one.of(BlockWithSignatures), 1, "n = {n}");
        assert_eq!(one.total(), n + 2, "n = {n}");

        server.every_receipt(0).await;
        assert_eq!(server.requests().total(), n * (n + 2), "n = {n}");

        server.block_receipts(height_param(0)).await;
        let block = server.requests();
        assert_eq!(block.of(BlockHeader), 1, "n = {n}");
        assert_eq!(block.of(BlockWithSignatures), 1, "n = {n}");
        assert_eq!(block.of(Transaction), n, "n = {n}");
    }
}

#[tokio::test]
async fn cached_receipt_lookups_fetch_each_block_once() {
    let rng = &mut TestRng::new();
    let n = SPIKE_BLOCK_TRANSACTIONS;
    let server = Server::cached(CountingNode::new(rng, &[n]));
    let hashes = server.node.evm_hashes(0);

    // The first lookup projects the block, as before.
    server.receipt(hashes[0]).await;
    assert_eq!(server.requests().total(), n + 2);

    // The block's other receipts are served from the cache: 0 requests instead of n + 2 each,
    // so polling the whole block costs n + 2 requests instead of n * (n + 2) = 2,115.
    for hash in &hashes[1..] {
        server.receipt(*hash).await;
    }
    assert_eq!(server.requests().total(), 0);

    // A block lookup by number or tag still reads the block to resolve it, but nothing more.
    server.block_receipts(height_param(0)).await;
    let by_number = server.requests();
    assert_eq!(by_number.of(BlockHeader), 1);
    assert_eq!(by_number.of(BlockWithSignatures), 1);
    assert_eq!(by_number.total(), 2);
    server.block_receipts(json!("latest")).await;
    assert_eq!(server.requests().total(), 1);
}

#[tokio::test]
async fn concurrent_receipt_lookups_share_one_block_projection() {
    let rng = &mut TestRng::new();
    let n = SPIKE_BLOCK_TRANSACTIONS;
    let server = Server::cached(CountingNode::new(rng, &[n]));
    let hashes = server.node.evm_hashes(0);

    let receipts = join_all(hashes.iter().map(|hash| server.receipt(*hash))).await;

    // Each lookup reads its own transaction to find the block, then all of them wait for one
    // projection of it, instead of each fetching the whole block.
    let requests = server.requests();
    assert_eq!(requests.of(BlockWithSignatures), 1);
    assert_eq!(requests.of(Transaction), 2 * n);
    assert_eq!(requests.total(), 2 * n + 1);

    let uncached = Server::sharing(&server.node, ProjectedBlockCache::disabled());
    assert_eq!(receipts, uncached.every_receipt(0).await);
}

#[tokio::test]
async fn concurrent_receipt_lookups_share_a_failed_projection() {
    let rng = &mut TestRng::new();
    let n = SPIKE_BLOCK_TRANSACTIONS;
    let server = Server::cached(CountingNode::new(rng, &[n]));
    let hashes = server.node.evm_hashes(0);
    // The node can't serve the block's last transaction, so projecting the block fails there.
    server.node.withhold(hashes[n - 1]);

    let results = join_all(hashes[..n - 1].iter().map(|hash| server.try_receipt(*hash))).await;

    assert!(results.iter().all(Result::is_err));
    // One attempt at the block, whose failure every waiting lookup shares, instead of each lookup
    // fetching the block's transactions again in turn.
    let requests = server.requests();
    assert_eq!(requests.of(BlockWithSignatures), 1);
    assert_eq!(requests.of(Transaction), (n - 1) + n);
    assert_eq!(server.block_cache.cached_block_count(), 0);
}

#[tokio::test]
async fn cached_responses_match_uncached_ones() {
    let rng = &mut TestRng::new();
    let node = Arc::new(CountingNode::new(rng, &[3, 10]));
    let height = 1;
    let uncached = Server::sharing(&node, ProjectedBlockCache::disabled());
    let expected_receipts = uncached.every_receipt(height).await;
    let expected_block = uncached.block_by_number(height, false).await;
    let expected_full_block = uncached.block_by_number(height, true).await;

    // Receipts served from a block cached by an earlier receipt lookup.
    let server = Server::sharing(&node, ProjectedBlockCache::new());
    assert_eq!(server.every_receipt(height).await, expected_receipts);
    assert_eq!(
        server.block_receipts(height_param(height)).await,
        expected_receipts
    );
    assert_eq!(server.block_by_number(height, false).await, expected_block);
    assert_eq!(
        server.block_by_number(height, true).await,
        expected_full_block
    );

    // Receipts served from a block cached by a full-transactions block lookup.
    let server = Server::sharing(&node, ProjectedBlockCache::new());
    assert_eq!(
        server.block_by_number(height, true).await,
        expected_full_block
    );
    server.requests();
    assert_eq!(server.every_receipt(height).await, expected_receipts);
    assert_eq!(server.requests().total(), 0);
}

#[tokio::test]
async fn latest_tag_follows_the_node_tip() {
    let rng = &mut TestRng::new();
    let server = Server::cached(CountingNode::new(rng, &[2, 3]));

    server.node.set_tip(0);
    assert_eq!(server.block_receipts(json!("latest")).await.len(), 2);
    server.node.set_tip(1);
    assert_eq!(server.block_receipts(json!("latest")).await.len(), 3);
    server.requests();

    // Both blocks are cached now, yet each `latest` lookup still asks the node for its tip.
    server.node.set_tip(0);
    assert_eq!(server.block_receipts(json!("latest")).await.len(), 2);
    assert_eq!(server.requests().of(BlockWithSignatures), 1);
}

#[tokio::test]
async fn failed_projection_is_not_cached() {
    let rng = &mut TestRng::new();
    let server = Server::cached(CountingNode::new(rng, &[3]));
    let hashes = server.node.evm_hashes(0);

    server.node.withhold(hashes[2]);
    assert!(server.try_block_receipts(json!("latest")).await.is_err());
    assert_eq!(server.block_cache.cached_block_count(), 0);

    server.node.release_withheld();
    assert_eq!(server.block_receipts(json!("latest")).await.len(), 3);
    assert_eq!(server.block_cache.cached_block_count(), 1);
}

#[tokio::test]
async fn evicts_the_oldest_block_beyond_the_block_bound() {
    let rng = &mut TestRng::new();
    let server = Server::new(
        CountingNode::new(rng, &[2, 2, 2]),
        ProjectedBlockCache::with_limits(2, usize::MAX),
    );
    for height in 0..3 {
        server.block_receipts(height_param(height)).await;
    }
    assert_eq!(server.block_cache.cached_block_count(), 2);
    assert!(server.block_cache.get(&server.block_hash(0)).is_none());
    server.requests();

    // The evicted block's receipts are projected again; the others are still cached.
    server.receipt(server.node.evm_hashes(2)[0]).await;
    assert_eq!(server.requests().total(), 0);
    server.receipt(server.node.evm_hashes(0)[0]).await;
    assert_eq!(server.requests().total(), 2 + 2);
}

#[tokio::test]
async fn evicts_the_oldest_blocks_beyond_the_byte_bound() {
    let rng = &mut TestRng::new();
    let node = Arc::new(CountingNode::new(rng, &[2, 2, 2]));
    // Every block holds the same shape of receipts, so their projections are the same size.
    let sizing = Server::sharing(&node, ProjectedBlockCache::new());
    sizing.block_receipts(height_param(0)).await;
    let block_size = sizing
        .block_cache
        .get(&sizing.block_hash(0))
        .unwrap()
        .estimated_size();

    let server = Server::sharing(
        &node,
        ProjectedBlockCache::with_limits(usize::MAX, 2 * block_size),
    );
    for height in 0..3 {
        server.block_receipts(height_param(height)).await;
    }
    assert_eq!(server.block_cache.cached_block_count(), 2);
    assert!(server.block_cache.get(&server.block_hash(0)).is_none());

    // A block over the whole budget is served but not cached.
    let server = Server::sharing(
        &node,
        ProjectedBlockCache::with_limits(usize::MAX, block_size - 1),
    );
    server.block_receipts(height_param(0)).await;
    assert_eq!(server.block_cache.cached_block_count(), 0);
}
