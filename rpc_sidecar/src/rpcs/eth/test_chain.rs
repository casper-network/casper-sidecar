//! An in-memory node serving EVM blocks over the binary-port protocol, counting every request it
//! answers. Used to measure how many node round-trips an Ethereum JSON-RPC method costs.

use std::{
    collections::{BTreeMap, HashMap, HashSet},
    sync::Mutex,
};

use alloy_consensus::{SignableTransaction, TxEip1559, TxEnvelope, crypto::secp256k1};
use alloy_eips::{Encodable2718, eip2930::AccessList};
use alloy_primitives::{Address as AlloyAddress, B256, Bytes as AlloyBytes, TxKind, U256};
use async_trait::async_trait;
use casper_binary_port::{
    BinaryResponse, BinaryResponseAndRequest, Command, GetRequest, InformationRequest,
    InformationRequestTag, TransactionWithExecutionInfo,
};
use casper_types::{
    Block, BlockIdentifier, BlockSignatures, BlockWithSignatures, ChainspecRawBytes,
    EvmTransaction, ExecutionInfo, TestBlockBuilder, TimeDiff, Timestamp, Transaction,
    TransactionHash,
    bytesrepr::{Bytes, ToBytes},
    evm,
    execution::{EvmExecutionResult, ExecutionResult},
    testing::TestRng,
};

use crate::{ClientError, NodeClient};

/// Gas used by the EVM transaction at `index` within its block.
pub(super) fn gas_used(index: usize) -> u64 {
    21_000 + index as u64
}

/// Number of logs emitted by the EVM transaction at `index` within its block.
pub(super) fn log_count(index: usize) -> usize {
    index % 3
}

/// A node that knows a fixed chain of blocks, each holding only EVM transactions, and answers
/// `BlockWithSignatures`, `BlockHeader` and `Transaction` information requests for it.
pub(super) struct CountingNode {
    blocks: Vec<BlockWithSignatures>,
    transactions: HashMap<TransactionHash, (Transaction, ExecutionInfo)>,
    /// Height of the node's highest block. Blocks above it are unknown, as if not yet produced.
    tip: Mutex<u64>,
    /// Transactions the node answers as unknown, as if it couldn't serve them yet.
    withheld: Mutex<HashSet<evm::Hash>>,
    requests: Mutex<Vec<InformationRequestTag>>,
}

impl CountingNode {
    /// Builds a chain of blocks at heights `0..transactions_per_block.len()`, where block `h`
    /// holds `transactions_per_block[h]` EVM transactions.
    pub(super) fn new(rng: &mut TestRng, transactions_per_block: &[usize]) -> Self {
        let mut blocks = Vec::new();
        let mut transactions = HashMap::new();
        let mut nonce = 0u64;
        for (height, &count) in transactions_per_block.iter().enumerate() {
            let block_transactions = (0..count)
                .map(|_| {
                    nonce += 1;
                    Transaction::from(evm_transaction(nonce))
                })
                .collect::<Vec<_>>();
            let block = Block::V2(
                TestBlockBuilder::new()
                    .height(height as u64)
                    .transactions(block_transactions.iter())
                    .build(rng),
            );
            let mut by_hash = block_transactions
                .into_iter()
                .map(|transaction| (transaction.hash(), transaction))
                .collect::<HashMap<_, _>>();
            for (index, hash) in block.all_transaction_hashes().enumerate() {
                let transaction = by_hash
                    .remove(&hash)
                    .expect("block lists only the transactions it was built from");
                let execution_info = ExecutionInfo {
                    block_hash: *block.hash(),
                    block_height: block.height(),
                    execution_result: Some(ExecutionResult::Evm(Box::new(execution_result(
                        index, rng,
                    )))),
                };
                transactions.insert(hash, (transaction, execution_info));
            }
            blocks.push(BlockWithSignatures::new(
                block,
                BlockSignatures::random(rng),
            ));
        }
        let tip = blocks.len().saturating_sub(1) as u64;
        Self {
            blocks,
            transactions,
            tip: Mutex::new(tip),
            withheld: Mutex::new(HashSet::new()),
            requests: Mutex::new(Vec::new()),
        }
    }

    /// Makes the block at `height` the node's highest.
    pub(super) fn set_tip(&self, height: u64) {
        *self.tip.lock().unwrap() = height;
    }

    /// Makes the node answer requests for the EVM transaction `hash` as if it didn't know it.
    pub(super) fn withhold(&self, hash: evm::Hash) {
        self.withheld.lock().unwrap().insert(hash);
    }

    pub(super) fn release_withheld(&self) {
        self.withheld.lock().unwrap().clear();
    }

    pub(super) fn block(&self, height: u64) -> &Block {
        self.blocks[height as usize].block()
    }

    /// The EVM transaction hashes of the block at `height`, in transaction-index order.
    pub(super) fn evm_hashes(&self, height: u64) -> Vec<evm::Hash> {
        self.block(height)
            .all_transaction_hashes()
            .map(|hash| match hash {
                TransactionHash::Evm(hash) => hash.hash(),
                other => panic!("test chain holds only EVM transactions, got {other:?}"),
            })
            .collect()
    }

    /// Returns the requests answered since the last call, counted by kind, and resets the count.
    pub(super) fn take_requests(&self) -> RequestCounts {
        let requests = std::mem::take(&mut *self.requests.lock().unwrap());
        let mut by_kind = BTreeMap::new();
        for tag in requests {
            *by_kind.entry(format!("{tag:?}")).or_insert(0) += 1;
        }
        RequestCounts { by_kind }
    }

    fn find_block(&self, identifier: Option<BlockIdentifier>) -> Option<&BlockWithSignatures> {
        let tip = *self.tip.lock().unwrap();
        let produced = &self.blocks[..=tip as usize];
        match identifier {
            None => produced.last(),
            Some(BlockIdentifier::Height(height)) => produced.get(height as usize),
            Some(BlockIdentifier::Hash(hash)) => {
                produced.iter().find(|block| block.block().hash() == &hash)
            }
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(super) struct RequestCounts {
    pub(super) by_kind: BTreeMap<String, usize>,
}

impl RequestCounts {
    pub(super) fn total(&self) -> usize {
        self.by_kind.values().sum()
    }

    pub(super) fn of(&self, tag: InformationRequestTag) -> usize {
        self.by_kind.get(&format!("{tag:?}")).copied().unwrap_or(0)
    }
}

#[async_trait]
impl NodeClient for CountingNode {
    /// Served without a request, as `NodeStateCache` serves it in production.
    async fn read_chainspec_bytes(&self) -> Result<ChainspecRawBytes, ClientError> {
        Ok(ChainspecRawBytes::new(
            br#"
[evm]
enabled = true
chain_id = 7
spec = "osaka"
block_gas_limit = 30000000
base_fee = 3
wei_per_mote = 1000000000
max_nonce_gap = 16
transaction_lanes = [[100, 131072, 1024, 1000000, 50]]
"#
            .to_vec()
            .into(),
            None,
            None,
        ))
    }

    async fn send_request(&self, req: Command) -> Result<BinaryResponseAndRequest, ClientError> {
        let Command::Get(GetRequest::Information { info_type_tag, key }) = &req else {
            panic!("unexpected node request: {req:?}");
        };
        let tag = InformationRequestTag::try_from(*info_type_tag)
            .expect("request should carry a known information tag");
        let request = InformationRequest::try_from((tag, key.as_slice()))
            .expect("request should carry a well-formed information key");
        self.requests.lock().unwrap().push(tag);
        // A real request is a network round-trip: let other in-flight RPCs run meanwhile, so tests
        // can observe how concurrent requests interleave.
        tokio::task::yield_now().await;
        let response = match request {
            InformationRequest::BlockWithSignatures(identifier) => {
                BinaryResponse::from_option(self.find_block(identifier).cloned())
            }
            InformationRequest::BlockHeader(identifier) => BinaryResponse::from_option(
                self.find_block(identifier)
                    .map(|block| block.block().clone_header()),
            ),
            InformationRequest::Transaction { hash, .. } => {
                let withheld = match hash {
                    TransactionHash::Evm(hash) => {
                        self.withheld.lock().unwrap().contains(&hash.hash())
                    }
                    TransactionHash::Deploy(_) | TransactionHash::V1(_) => false,
                };
                let known = self.transactions.get(&hash).filter(|_| !withheld);
                BinaryResponse::from_option(known.map(|(transaction, execution_info)| {
                    TransactionWithExecutionInfo::new(
                        transaction.clone(),
                        Some(execution_info.clone()),
                    )
                }))
            }
            other => panic!("unexpected information request: {other:?}"),
        };
        let payload = Bytes::from(req.to_bytes().expect("request should serialize"));
        Ok(BinaryResponseAndRequest::new(response, payload))
    }
}

fn evm_transaction(nonce: u64) -> EvmTransaction {
    let transaction = TxEip1559 {
        chain_id: 7,
        nonce,
        gas_limit: 60_000,
        max_fee_per_gas: 3_000,
        max_priority_fee_per_gas: 0,
        to: TxKind::Call(AlloyAddress::from([0x55; 20])),
        value: U256::from(13),
        access_list: AccessList::default(),
        input: AlloyBytes::from(vec![0xbe, 0xef]),
    };
    let signature =
        secp256k1::sign_message(B256::from([7; 32]), transaction.signature_hash()).unwrap();
    let envelope: TxEnvelope = transaction.into_signed(signature).into();
    EvmTransaction::from_signed_rlp(
        envelope.encoded_2718(),
        Timestamp::from(1_000),
        TimeDiff::from_seconds(300),
    )
    .unwrap()
}

fn execution_result(index: usize, rng: &mut TestRng) -> EvmExecutionResult {
    let mut result = EvmExecutionResult::random(rng);
    result.error_message = None;
    result.receipt = evm::Receipt {
        status: evm::ReceiptStatus::Success,
        gas_used: gas_used(index),
        effective_gas_price: 1_500,
        contract_address: None,
        logs: (0..log_count(index))
            .map(|log| evm::Log {
                address: evm::Address::new([0x77; 20]),
                topics: vec![evm::Topic::new([log as u8; 32])],
                data: Bytes::from(vec![index as u8; 32]),
            })
            .collect(),
    };
    result
}
