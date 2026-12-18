use std::{mem::size_of, sync::Arc};

use alloy_consensus::{
    Eip658Value, Receipt as AlloyReceipt, ReceiptEnvelope, ReceiptWithBloom, TxType,
    proofs::calculate_receipt_root,
};
use alloy_primitives::{
    Address as AlloyAddress, B256, Bloom, Bytes as AlloyBytes, Log as AlloyLog,
};
use casper_json_rpc::Error as RpcError;
use casper_types::{
    Block, BlockHash, BlockIdentifier, Digest, EvmTransactionHash, Transaction, TransactionHash,
    evm, execution::ExecutionResult,
};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use super::{
    super::NodeClient,
    eth_u256::EthU256,
    projected_block_cache::ProjectedBlockCache,
    transaction_response::{BlockTransactions, TransactionLocation, project_transaction},
    types::{EthAddress, HexData, block_hash_to_evm_hash, internal_error},
};

/// Ethereum log response entry.
#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct LogResponse {
    pub(crate) address: EthAddress,
    pub(crate) topics: Vec<evm::Topic>,
    pub(crate) data: HexData,
    pub(crate) block_hash: evm::Hash,
    pub(crate) block_number: EthU256,
    pub(crate) transaction_hash: evm::Hash,
    pub(crate) transaction_index: EthU256,
    pub(crate) log_index: EthU256,
    pub(crate) removed: bool,
}

#[derive(Clone, Debug)]
pub(crate) struct ProjectedReceipt {
    pub(crate) transaction_type: EthU256,
    pub(crate) transaction_hash: evm::Hash,
    pub(crate) block_hash: evm::Hash,
    pub(crate) block_number: EthU256,
    pub(crate) from: EthAddress,
    pub(crate) to: Option<EthAddress>,
    pub(crate) contract_address: Option<EthAddress>,
    pub(crate) status: EthU256,
    pub(crate) gas_used: EthU256,
    pub(crate) effective_gas_price: EthU256,
    pub(crate) logs: Vec<LogResponse>,
    pub(crate) logs_bloom: HexData,
    pub(crate) transaction_index: EthU256,
    pub(crate) cumulative_gas_used: EthU256,
}

#[derive(Clone, Debug)]
pub(crate) struct ProjectedBlock {
    pub(crate) number: EthU256,
    pub(crate) hash: evm::Hash,
    pub(crate) parent_hash: evm::Hash,
    pub(crate) parent_beacon_block_root: evm::Hash,
    pub(crate) miner: EthAddress,
    pub(crate) transactions_root: evm::Hash,
    pub(crate) state_root: evm::Hash,
    pub(crate) receipts_root: evm::Hash,
    pub(crate) logs_bloom: HexData,
    pub(crate) gas_used: EthU256,
    pub(crate) timestamp: EthU256,
    pub(crate) transactions: BlockTransactions,
    pub(crate) receipts: Vec<ProjectedReceipt>,
}

impl ProjectedBlock {
    pub(crate) fn receipt(&self, transaction_hash: evm::Hash) -> Option<&ProjectedReceipt> {
        self.receipts
            .iter()
            .find(|receipt| receipt.transaction_hash == transaction_hash)
    }

    /// This projection with its transactions listed by hash only.
    pub(crate) fn hashes_only(&self) -> ProjectedBlock {
        ProjectedBlock {
            number: self.number,
            hash: self.hash,
            parent_hash: self.parent_hash,
            parent_beacon_block_root: self.parent_beacon_block_root,
            miner: self.miner,
            transactions_root: self.transactions_root,
            state_root: self.state_root,
            receipts_root: self.receipts_root,
            logs_bloom: self.logs_bloom.clone(),
            gas_used: self.gas_used,
            timestamp: self.timestamp,
            transactions: BlockTransactions::Hashes(
                self.receipts
                    .iter()
                    .map(|receipt| receipt.transaction_hash)
                    .collect(),
            ),
            receipts: self.receipts.clone(),
        }
    }

    /// Approximate memory held by this projection's hashes-only form, used to bound caches.
    pub(crate) fn estimated_size(&self) -> usize {
        size_of::<Self>()
            + self.logs_bloom.len()
            + self
                .receipts
                .iter()
                .map(|receipt| size_of::<evm::Hash>() + receipt.estimated_size())
                .sum::<usize>()
    }
}

impl ProjectedReceipt {
    fn estimated_size(&self) -> usize {
        size_of::<Self>()
            + self.logs_bloom.len()
            + self
                .logs
                .iter()
                .map(|log| {
                    size_of::<LogResponse>()
                        + log.topics.len() * size_of::<evm::Topic>()
                        + log.data.len()
                })
                .sum::<usize>()
    }
}

/// Returns the EVM transaction hashes of the block identified by `identifier`, in
/// transaction-index order, or `None` if no such block is known.
///
/// This is the cheap companion to [`project_block`] for callers that only need the block's
/// transaction list (`eth_getBlockTransactionCountBy*`, `eth_getTransactionByBlock*AndIndex`):
/// it is a single node round-trip and never fetches a transaction body or execution result.
pub(crate) async fn block_evm_transaction_hashes(
    node_client: &dyn NodeClient,
    identifier: Option<BlockIdentifier>,
) -> Result<Option<Vec<evm::Hash>>, RpcError> {
    let Some(block_with_signatures) = node_client
        .read_block_with_signatures(identifier)
        .await
        .map_err(internal_error)?
    else {
        return Ok(None);
    };
    let hashes = block_with_signatures
        .block()
        .all_transaction_hashes()
        .filter_map(|hash| match hash {
            TransactionHash::Evm(hash) => Some(hash.hash()),
            TransactionHash::Deploy(_) | TransactionHash::V1(_) => None,
        })
        .collect();
    Ok(Some(hashes))
}

/// Returns `true` if `identifier` resolves to a block known to the node. A single node
/// round-trip that only reads the block header.
pub(crate) async fn block_exists(
    node_client: &dyn NodeClient,
    identifier: Option<BlockIdentifier>,
) -> Result<bool, RpcError> {
    Ok(node_client
        .read_block_header(identifier)
        .await
        .map_err(internal_error)?
        .is_some())
}

/// Returns the receipt of the EVM transaction `hash` and the hash of its block, or `None` until the
/// transaction is executed. A transaction in a block `block_cache` holds needs no node request;
/// otherwise its block is projected once and cached for the block's other receipts.
pub(crate) async fn project_transaction_receipt(
    node_client: Arc<dyn NodeClient>,
    block_cache: &ProjectedBlockCache,
    hash: evm::Hash,
) -> Result<Option<(evm::Hash, ProjectedReceipt)>, RpcError> {
    if let Some(block) = block_cache.get_by_transaction(hash)
        && let Some(receipt) = block.receipt(hash)
    {
        return Ok(Some((block.hash, receipt.clone())));
    }
    let transaction_hash = TransactionHash::from(EvmTransactionHash::from_raw(hash.value()));
    let Some(transaction_with_info) = node_client
        .read_transaction_with_execution_info(transaction_hash, true)
        .await
        .map_err(internal_error)?
    else {
        return Ok(None);
    };
    let (transaction, maybe_execution_info) = transaction_with_info.into_inner();
    let Some(execution_info) = maybe_execution_info else {
        return Ok(None);
    };
    if !matches!(transaction, Transaction::Evm(_)) {
        return Err(internal_error(
            "transaction hash did not resolve to EVM transaction",
        ));
    }
    // A transaction can have a block location before its execution result is available.
    // Until both the result and block can be read, there is no receipt to return yet.
    let Some(execution_result) = execution_info.execution_result else {
        return Ok(None);
    };
    if !matches!(execution_result, ExecutionResult::Evm(_)) {
        return Err(internal_error(
            "EVM transaction did not resolve to EVM execution result",
        ));
    }

    let Some(block) = project_block_cached(
        node_client,
        block_cache,
        Some(BlockIdentifier::Hash(execution_info.block_hash)),
    )
    .await?
    else {
        return Ok(None);
    };
    let receipt = block
        .receipt(hash)
        .cloned()
        .ok_or_else(|| internal_error("receipt block does not contain EVM transaction hash"))?;
    Ok(Some((block.hash, receipt)))
}

/// Lean companion to [`project_block`] for logs-only consumers (`eth_subscribe`'s log delivery,
/// `eth_getLogs`, `eth_getFilterLogs`/`eth_getFilterChanges` - see `log_filter::logs_for_block`).
/// Unlike `project_block`, this never needs a transaction's full body (sender/recipient/envelope
/// kind) - only its execution result - so it reads through
/// [`NodeClient::read_transaction_execution_result`] instead of
/// `read_transaction_with_execution_info`. That distinction matters for caching: the former can
/// be served entirely from data already carried by `SidecarEvent::TransactionProcessed` (no node
/// fetch), while the latter requires the transaction body, which is not.
pub(crate) async fn project_block_logs(
    node_client: Arc<dyn NodeClient>,
    identifier: Option<BlockIdentifier>,
) -> Result<Option<Vec<LogResponse>>, RpcError> {
    let Some(block_with_signatures) = node_client
        .read_block_with_signatures(identifier)
        .await
        .map_err(internal_error)?
    else {
        return Ok(None);
    };
    let block = block_with_signatures.block();
    let block_number = block.height();
    let evm_hashes = block
        .all_transaction_hashes()
        .filter_map(|hash| match hash {
            TransactionHash::Evm(hash) => Some(hash),
            TransactionHash::Deploy(_) | TransactionHash::V1(_) => None,
        })
        .collect::<Vec<_>>();

    let mut log_index = 0usize;
    let mut logs = Vec::new();
    for (transaction_index, evm_transaction_hash) in evm_hashes.into_iter().enumerate() {
        let transaction_hash = TransactionHash::from(evm_transaction_hash);
        let Some(execution_result) = node_client
            .read_transaction_execution_result(transaction_hash)
            .await
            .map_err(internal_error)?
        else {
            return Err(internal_error(
                "block EVM transaction did not include execution result",
            ));
        };
        let ExecutionResult::Evm(evm_execution_result) = execution_result else {
            return Err(internal_error(
                "block EVM transaction resolved to non-EVM execution result",
            ));
        };
        let transaction_hash = evm_transaction_hash.hash();
        let tx_logs = evm_execution_result
            .receipt
            .logs
            .iter()
            .enumerate()
            .map(|(offset, log)| {
                receipt_log_response(
                    log,
                    *block.hash(),
                    block_number,
                    transaction_hash,
                    transaction_index,
                    log_index + offset,
                )
            })
            .collect::<Vec<_>>();
        log_index = log_index.saturating_add(tx_logs.len());
        logs.extend(tx_logs);
    }
    Ok(Some(logs))
}

/// Projects the block identified by `identifier`, fetching each of its EVM transactions from the
/// node. Prefer [`project_block_cached`] unless full transaction bodies are needed.
pub(crate) async fn project_block(
    node_client: Arc<dyn NodeClient>,
    identifier: Option<BlockIdentifier>,
    full_transactions: bool,
) -> Result<Option<ProjectedBlock>, RpcError> {
    let Some(block_with_signatures) = node_client
        .read_block_with_signatures(identifier)
        .await
        .map_err(internal_error)?
    else {
        return Ok(None);
    };
    project_stored_block(
        node_client.as_ref(),
        block_with_signatures.block(),
        full_transactions,
    )
    .await
    .map(Some)
}

/// Returns the hashes-only projection of the block identified by `identifier`, from
/// `block_cache` if it holds the block, or else projected and cached.
///
/// A block named by hash needs no node request when cached. A height or tag is first resolved by
/// reading the block from the node, so it always reflects the node's current view.
pub(crate) async fn project_block_cached(
    node_client: Arc<dyn NodeClient>,
    block_cache: &ProjectedBlockCache,
    identifier: Option<BlockIdentifier>,
) -> Result<Option<Arc<ProjectedBlock>>, RpcError> {
    if let Some(BlockIdentifier::Hash(block_hash)) = identifier {
        return block_cache
            .get_or_project(block_hash, || async {
                let Some(block_with_signatures) = node_client
                    .read_block_with_signatures(identifier)
                    .await
                    .map_err(internal_error)?
                else {
                    return Ok(None);
                };
                let block = block_with_signatures.block();
                if *block.hash() != block_hash {
                    return Err(internal_error(
                        "node returned a different block than the requested hash",
                    ));
                }
                project_stored_block(node_client.as_ref(), block, false)
                    .await
                    .map(Some)
            })
            .await;
    }
    let Some(block_with_signatures) = node_client
        .read_block_with_signatures(identifier)
        .await
        .map_err(internal_error)?
    else {
        return Ok(None);
    };
    let block = block_with_signatures.block();
    block_cache
        .get_or_project(*block.hash(), || async {
            project_stored_block(node_client.as_ref(), block, false)
                .await
                .map(Some)
        })
        .await
}

async fn project_stored_block(
    node_client: &dyn NodeClient,
    block: &Block,
    full_transactions: bool,
) -> Result<ProjectedBlock, RpcError> {
    let block_hash = block_hash_to_evm_hash(block.hash());
    let block_number = block.height();
    let block_hashes = block
        .all_transaction_hashes()
        .collect::<Vec<TransactionHash>>();
    let evm_hashes = block_hashes
        .iter()
        .copied()
        .filter_map(|hash| match hash {
            TransactionHash::Evm(hash) => Some(hash),
            TransactionHash::Deploy(_) | TransactionHash::V1(_) => None,
        })
        .collect::<Vec<_>>();

    let mut cumulative_gas_used = 0u64;
    let mut log_index = 0usize;
    let mut block_alloy_logs = Vec::new();
    let mut alloy_receipts = Vec::new();
    let mut receipts = Vec::new();
    let mut transaction_hashes = Vec::new();
    let mut transaction_responses = full_transactions.then(Vec::new);

    for (transaction_index, evm_transaction_hash) in evm_hashes.iter().copied().enumerate() {
        let transaction_hash = TransactionHash::from(evm_transaction_hash);
        let Some(transaction_with_info) = node_client
            .read_transaction_with_execution_info(transaction_hash, true)
            .await
            .map_err(internal_error)?
        else {
            return Err(internal_error(
                "block EVM transaction was not found by transaction hash",
            ));
        };
        let (transaction, maybe_execution_info) = transaction_with_info.into_inner();
        let Some(execution_info) = maybe_execution_info else {
            return Err(internal_error(
                "block EVM transaction did not include execution info",
            ));
        };
        let Some(execution_result) = execution_info.execution_result else {
            return Err(internal_error(
                "block EVM transaction did not include execution result",
            ));
        };
        let Transaction::Evm(evm_transaction) = transaction else {
            return Err(internal_error(
                "block EVM transaction hash resolved to non-EVM transaction",
            ));
        };
        if evm_transaction.hash() != evm_transaction_hash {
            return Err(internal_error(
                "block EVM transaction lookup returned a different stored transaction hash",
            ));
        }
        let ExecutionResult::Evm(evm_execution_result) = execution_result else {
            return Err(internal_error(
                "block EVM transaction resolved to non-EVM execution result",
            ));
        };
        if execution_info.block_hash != *block.hash() || execution_info.block_height != block_number
        {
            return Err(internal_error(
                "block EVM transaction execution info identifies a different block",
            ));
        }

        let receipt = &evm_execution_result.receipt;
        cumulative_gas_used = cumulative_gas_used.saturating_add(receipt.gas_used);
        let transaction_hash = evm_transaction_hash.hash();
        let logs = receipt
            .logs
            .iter()
            .enumerate()
            .map(|(offset, log)| {
                receipt_log_response(
                    log,
                    *block.hash(),
                    block_number,
                    transaction_hash,
                    transaction_index,
                    log_index + offset,
                )
            })
            .collect::<Vec<_>>();
        log_index = log_index.saturating_add(logs.len());

        let alloy_logs = receipt
            .logs
            .iter()
            .map(alloy_log_from_evm_log)
            .collect::<Vec<_>>();
        let receipt_bloom = alloy_primitives::logs_bloom(&alloy_logs);
        block_alloy_logs.extend(alloy_logs.iter().cloned());
        let alloy_receipt = ReceiptWithBloom {
            receipt: AlloyReceipt {
                status: Eip658Value::Eip658(receipt.status.is_success()),
                cumulative_gas_used,
                logs: alloy_logs,
            },
            logs_bloom: receipt_bloom,
        };
        alloy_receipts.push(receipt_envelope(
            evm_transaction.kind().type_id(),
            alloy_receipt,
        )?);

        transaction_hashes.push(transaction_hash);
        if let Some(transaction_responses) = transaction_responses.as_mut() {
            transaction_responses.push(project_transaction(
                &evm_transaction,
                TransactionLocation::BlockIncluded {
                    block_hash,
                    block_number,
                    transaction_index,
                    effective_gas_price: receipt.effective_gas_price,
                },
            )?);
        }
        receipts.push(ProjectedReceipt {
            transaction_type: EthU256::from(evm_transaction.kind().type_id()),
            transaction_hash,
            block_hash,
            block_number: EthU256::from(block_number),
            from: EthAddress::from(evm_transaction.from()),
            to: evm_transaction.to().map(EthAddress::from),
            contract_address: receipt.contract_address.map(EthAddress::from),
            status: EthU256::from(receipt.status.eth_status()),
            gas_used: EthU256::from(receipt.gas_used),
            effective_gas_price: EthU256::from(receipt.effective_gas_price),
            logs,
            logs_bloom: bloom_hex(&receipt_bloom),
            transaction_index: EthU256::from(transaction_index),
            cumulative_gas_used: EthU256::from(cumulative_gas_used),
        });
    }

    let receipts_root = calculate_receipt_root(&alloy_receipts);
    let block_bloom = alloy_primitives::logs_bloom(&block_alloy_logs);

    let transactions = match transaction_responses {
        Some(transactions) => BlockTransactions::Full(transactions),
        None => BlockTransactions::Hashes(transaction_hashes),
    };

    Ok(ProjectedBlock {
        number: EthU256::from(block_number),
        hash: block_hash,
        parent_hash: block_hash_to_evm_hash(block.parent_hash()),
        parent_beacon_block_root: block_hash_to_evm_hash(block.parent_hash()),
        miner: EthAddress::from(evm::Address::from_block_proposer_public_key(
            block.proposer(),
        )),
        transactions_root: digest_to_evm_hash(block.body_hash()),
        state_root: digest_to_evm_hash(block.state_root_hash()),
        receipts_root: b256_to_evm_hash(receipts_root),
        logs_bloom: bloom_hex(&block_bloom),
        gas_used: EthU256::from(cumulative_gas_used),
        timestamp: EthU256::from(block.timestamp().millis() / 1_000),
        transactions,
        receipts,
    })
}

fn receipt_envelope(
    transaction_type: u8,
    receipt: ReceiptWithBloom<AlloyReceipt>,
) -> Result<ReceiptEnvelope, RpcError> {
    match transaction_type {
        0 => Ok(ReceiptEnvelope::from_typed(TxType::Legacy, receipt)),
        1 => Ok(ReceiptEnvelope::from_typed(TxType::Eip2930, receipt)),
        2 => Ok(ReceiptEnvelope::from_typed(TxType::Eip1559, receipt)),
        4 => Ok(ReceiptEnvelope::from_typed(TxType::Eip7702, receipt)),
        other => Err(internal_error(format!(
            "unsupported EVM receipt transaction type: {other}"
        ))),
    }
}

fn receipt_log_response(
    log: &evm::Log,
    block_hash: BlockHash,
    block_number: u64,
    transaction_hash: evm::Hash,
    transaction_index: usize,
    log_index: usize,
) -> LogResponse {
    LogResponse {
        address: EthAddress::from(log.address),
        topics: log.topics.clone(),
        data: HexData::from(log.data.as_ref()),
        block_hash: block_hash_to_evm_hash(block_hash),
        block_number: EthU256::from(block_number),
        transaction_hash,
        transaction_index: EthU256::from(transaction_index),
        log_index: EthU256::from(log_index),
        removed: false,
    }
}

fn alloy_log_from_evm_log(log: &evm::Log) -> AlloyLog {
    AlloyLog::new_unchecked(
        AlloyAddress::from_slice(log.address.as_ref()),
        log.topics
            .iter()
            .map(|topic| B256::from_slice(topic.as_ref()))
            .collect(),
        AlloyBytes::copy_from_slice(log.data.as_ref()),
    )
}

fn digest_to_evm_hash(digest: impl AsRef<[u8]>) -> evm::Hash {
    let mut bytes = [0u8; evm::HASH_LENGTH];
    bytes.copy_from_slice(digest.as_ref());
    evm::Hash::new(bytes)
}

pub(crate) fn evm_hash_to_block_hash(hash: evm::Hash) -> BlockHash {
    BlockHash::new(Digest::from_raw(hash.value()))
}

fn b256_to_evm_hash(hash: B256) -> evm::Hash {
    let mut bytes = [0u8; evm::HASH_LENGTH];
    bytes.copy_from_slice(hash.as_slice());
    evm::Hash::new(bytes)
}

fn bloom_hex(bloom: &Bloom) -> HexData {
    HexData::from(bloom.as_slice())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn receipt_envelope_supports_eip7702_transaction_type() {
        let envelope = receipt_envelope(4, empty_receipt()).unwrap();
        assert_eq!(envelope.tx_type(), TxType::Eip7702);
    }

    fn empty_receipt() -> ReceiptWithBloom<AlloyReceipt> {
        ReceiptWithBloom {
            receipt: AlloyReceipt {
                status: Eip658Value::Eip658(true),
                cumulative_gas_used: 0,
                logs: Vec::new(),
            },
            logs_bloom: Bloom::default(),
        }
    }
}
