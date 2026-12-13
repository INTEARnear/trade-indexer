use async_trait::async_trait;
use inindexer::{
    BlockRange, MessageStreamer,
    near_indexer_primitives::{CryptoHash, types::BlockHeight},
    neardata::NeardataProvider,
};
use intear_events::events::trade::trade_pool_change::{
    AidolsPool, IntearAssetWithBalance, IntearPlachFeeConfiguration, IntearPlachFeeReceiver,
    IntearPlachPool, IntearQoqPool, IntearQoqPoolRateSource, RefDclPool,
};
use std::{
    collections::{HashMap, HashSet},
    path::PathBuf,
};
use tokio::{sync::mpsc, task::JoinHandle};

use inindexer::{
    Indexer, IndexerExecutionOutcomeWithReceipt, IndexerOptions, StreamerMessage,
    near_indexer_primitives::types::AccountId,
    run_indexer,
    transaction_trees::{ExecutedReceipt, TransactionTree},
};

use crate::{
    BalanceChangeSwap, LiquidityChange, LiquidityChangeKind, PoolChangeEvent, PoolId, PoolType,
    RawPoolSwap, ReceiptEvent, TradeContext, TradeEventHandler, TradeIndexer, receipt_events,
    ref_finance_state,
};

#[derive(Default)]
struct TestHandler {
    pool_swaps: HashMap<AccountId, Vec<(RawPoolSwap, TradeContext)>>,
    balance_change_swaps:
        HashMap<AccountId, Vec<(BalanceChangeSwap, TradeContext, Option<String>)>>,
    state_changes: Vec<PoolChangeEvent>,
    liquidity_pool_events: Vec<(TradeContext, PoolId, HashMap<AccountId, i128>)>,
    liquidity_changes: Vec<(TradeContext, LiquidityChange)>,
}

/// The trees also read the blocks just before the range, which have the transactions of the
/// receipts at its start. In the congestion of early 2024, gas refunds came up to 30 blocks after
/// their transactions.
const WARM_UP_BLOCKS: BlockHeight = 50;

fn options(range: BlockRange) -> IndexerOptions {
    IndexerOptions {
        warm_up_blocks: WARM_UP_BLOCKS,
        ..IndexerOptions::default_with_range(range)
    }
}

const RECORD_ENV_VAR: &str = "RECORD_FIXTURES";

pub struct FixtureBlocks;

#[async_trait]
impl MessageStreamer for FixtureBlocks {
    type Error = std::convert::Infallible;

    async fn stream(
        self,
        first_block_inclusive: BlockHeight,
        last_block_exclusive: Option<BlockHeight>,
    ) -> Result<
        (
            JoinHandle<Result<(), Self::Error>>,
            mpsc::Receiver<StreamerMessage>,
        ),
        Self::Error,
    > {
        let last_block_exclusive =
            last_block_exclusive.expect("Block fixtures need a range with an end");
        let path = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(format!(
            "fixtures/blocks/{first_block_inclusive}-{last_block_exclusive}.json.zst"
        ));
        let blocks: Vec<StreamerMessage> = if path.exists() {
            let compressed = std::fs::read(&path).unwrap();
            serde_json::from_slice(&zstd::decode_all(compressed.as_slice()).unwrap()).unwrap()
        } else if std::env::var_os(RECORD_ENV_VAR).is_some() {
            let mut blocks =
                download_from_neardata(first_block_inclusive, last_block_exclusive).await;
            strip_unused_warm_up_data(&mut blocks, first_block_inclusive + WARM_UP_BLOCKS);
            let json = serde_json::to_vec(&blocks).unwrap();
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(&path, zstd::encode_all(json.as_slice(), 19).unwrap()).unwrap();
            blocks
        } else {
            panic!(
                "No block fixture {}, run the test with {RECORD_ENV_VAR}=1 to download it",
                path.display()
            );
        };

        let (sender, receiver) = mpsc::channel(blocks.len());
        for block in blocks {
            sender.try_send(block).unwrap();
        }
        Ok((tokio::spawn(async { Ok(()) }), receiver))
    }
}

async fn download_from_neardata(
    first_block_inclusive: BlockHeight,
    last_block_exclusive: BlockHeight,
) -> Vec<StreamerMessage> {
    let (handle, mut receiver) = NeardataProvider::mainnet()
        .stream(first_block_inclusive, Some(last_block_exclusive))
        .await
        .unwrap();
    let mut blocks = Vec::new();
    while let Some(block) = receiver.recv().await {
        blocks.push(block);
    }
    handle.await.unwrap().unwrap();
    blocks
}

/// Warm-up blocks only fill the transaction trees, so they only need the transactions and
/// receipts of the trees that the tested blocks use. The rest is most of the fixture size.
fn strip_unused_warm_up_data(blocks: &mut [StreamerMessage], first_tested_block: BlockHeight) {
    let first_tested_block_index =
        blocks.partition_point(|block| block.block.header.height < first_tested_block);
    let (warm_up_blocks, tested_blocks) = blocks.split_at_mut(first_tested_block_index);
    let used_transactions: HashSet<CryptoHash> = tested_blocks
        .iter()
        .flat_map(|block| &block.shards)
        .flat_map(|shard| &shard.receipt_execution_outcomes)
        .map(|receipt| receipt.tx_hash)
        .collect();
    for shard in warm_up_blocks
        .iter_mut()
        .flat_map(|block| &mut block.shards)
    {
        shard
            .receipt_execution_outcomes
            .retain(|receipt| used_transactions.contains(&receipt.tx_hash));
        shard.state_changes.clear();
        if let Some(chunk) = &mut shard.chunk {
            chunk.transactions.retain(|transaction| {
                used_transactions.contains(&transaction.outcome.execution_outcome.id)
            });
            chunk.receipts.clear();
            chunk.local_receipts.clear();
            chunk.instant_receipts.clear();
        }
    }
}

#[async_trait]
impl TradeEventHandler for TestHandler {
    async fn on_raw_pool_swap(&mut self, context: TradeContext, swap: RawPoolSwap) {
        self.pool_swaps
            .entry(context.trader.clone())
            .or_default()
            .push((swap, context));
    }

    async fn on_balance_change_swap(
        &mut self,
        context: TradeContext,
        balance_changes: BalanceChangeSwap,
        referrer: Option<String>,
    ) {
        self.balance_change_swaps
            .entry(context.trader.clone())
            .or_default()
            .push((balance_changes, context, referrer));
    }

    async fn on_pool_change(&mut self, pool: PoolChangeEvent) {
        self.state_changes.push(pool);
    }

    async fn on_liquidity_pool(
        &mut self,
        context: TradeContext,
        pool_id: PoolId,
        tokens: HashMap<AccountId, i128>,
    ) {
        self.liquidity_pool_events.push((context, pool_id, tokens));
    }

    async fn on_liquidity_change(&mut self, context: TradeContext, change: LiquidityChange) {
        self.liquidity_changes.push((context, change));
    }

    async fn flush_events(&mut self, _block_height: BlockHeight) {
        // No-op for test handler
    }
}

#[tokio::test]
async fn detects_ref_trades() {
    let mut indexer = TradeIndexer {
        handler: TestHandler::default(),
        is_testnet: false,
    };

    run_indexer(
        &mut indexer,
        FixtureBlocks,
        options(BlockRange::Range {
            start_inclusive: 176281650,
            end_exclusive: Some(176281660),
        }),
    )
    .await
    .unwrap();

    assert_eq!(
        *indexer
            .handler
            .pool_swaps
            .get(&"slimedragon.near".parse::<AccountId>().unwrap())
            .unwrap(),
        vec![(
            RawPoolSwap {
                pool: "REF-5515".to_owned(),
                token_in: "wrap.near".parse().unwrap(),
                token_out: "17208628f84f5d6ad33f0da3bbbeb27ffcb398eac501a31bd6ad2011e36133a1"
                    .parse()
                    .unwrap(),
                amount_in: 1000000000000000000000000,
                amount_out: 1833478,
                referrer: Some("dex-aggregator.intear.near".parse().unwrap()),
            },
            TradeContext {
                trader: "slimedragon.near".parse().unwrap(),
                block_height: 176281654,
                block_timestamp_nanosec: 1765398885775797408,
                transaction_id: "DuwK7zJfaArmEvSZ29KsZhRAMyZ9GuMmXtE5BUX4vaHT"
                    .parse()
                    .unwrap(),
                receipt_id: "B7pQmNfMQ8j6zBYRnzRsUoNw8mkPmDArWz8vff7X7TFS"
                    .parse()
                    .unwrap(),
            }
        )]
    );
    assert_eq!(
        *indexer
            .handler
            .balance_change_swaps
            .get(&"slimedragon.near".parse::<AccountId>().unwrap())
            .unwrap(),
        vec![(
            BalanceChangeSwap {
                balance_changes: HashMap::from_iter([
                    ("wrap.near".parse().unwrap(), -1000000000000000000000000),
                    (
                        "17208628f84f5d6ad33f0da3bbbeb27ffcb398eac501a31bd6ad2011e36133a1"
                            .parse()
                            .unwrap(),
                        1833478
                    )
                ]),
                pool_swaps: vec![RawPoolSwap {
                    pool: "REF-5515".to_owned(),
                    token_in: "wrap.near".parse().unwrap(),
                    token_out: "17208628f84f5d6ad33f0da3bbbeb27ffcb398eac501a31bd6ad2011e36133a1"
                        .parse()
                        .unwrap(),
                    amount_in: 1000000000000000000000000,
                    amount_out: 1833478,
                    referrer: Some("dex-aggregator.intear.near".parse().unwrap()),
                }]
            },
            TradeContext {
                trader: "slimedragon.near".parse().unwrap(),
                block_height: 176281654,
                block_timestamp_nanosec: 1765398885775797408,
                transaction_id: "DuwK7zJfaArmEvSZ29KsZhRAMyZ9GuMmXtE5BUX4vaHT"
                    .parse()
                    .unwrap(),
                receipt_id: "B7pQmNfMQ8j6zBYRnzRsUoNw8mkPmDArWz8vff7X7TFS"
                    .parse()
                    .unwrap(),
            },
            Some("dex-aggregator.intear.near".to_string())
        )]
    );
}

#[tokio::test]
async fn detects_ref_multistep_trades() {
    let mut indexer = TradeIndexer {
        handler: TestHandler::default(),
        is_testnet: false,
    };

    run_indexer(
        &mut indexer,
        FixtureBlocks,
        options(BlockRange::Range {
            start_inclusive: 118_214_454,
            end_exclusive: Some(118_214_461),
        }),
    )
    .await
    .unwrap();

    assert_eq!(
        *indexer
            .handler
            .pool_swaps
            .get(&"williamxx.near".parse::<AccountId>().unwrap())
            .unwrap(),
        vec![
            (
                RawPoolSwap {
                    pool: "REF-4663".to_owned(),
                    token_in: "intel.tkn.near".parse().unwrap(),
                    token_out: "wrap.near".parse().unwrap(),
                    amount_in: 137002618695271800286520468,
                    amount_out: 26780878168917710181181086,
                    referrer: None,
                },
                TradeContext {
                    trader: "williamxx.near".parse().unwrap(),
                    block_height: 118214456,
                    block_timestamp_nanosec: 1714810103667818241,
                    transaction_id: "HQs1nW3B7XAc6RT7vP6vmmp2YRz19pY1avf6rWQpby3a"
                        .parse()
                        .unwrap(),
                    receipt_id: "8Ux6ezDRgMAXsVtKysjhz7vvWSGrg5Fc2bYLeFVZACK"
                        .parse()
                        .unwrap(),
                }
            ),
            (
                RawPoolSwap {
                    pool: "REF-4921".to_owned(),
                    token_in: "intel.tkn.near".parse().unwrap(),
                    token_out: "wojak.tkn.near".parse().unwrap(),
                    amount_in: 3527689591892726209943536,
                    amount_out: 134692454322063117313149,
                    referrer: None,
                },
                TradeContext {
                    trader: "williamxx.near".parse().unwrap(),
                    block_height: 118214456,
                    block_timestamp_nanosec: 1714810103667818241,
                    transaction_id: "HQs1nW3B7XAc6RT7vP6vmmp2YRz19pY1avf6rWQpby3a"
                        .parse()
                        .unwrap(),
                    receipt_id: "8Ux6ezDRgMAXsVtKysjhz7vvWSGrg5Fc2bYLeFVZACK"
                        .parse()
                        .unwrap(),
                }
            ),
            (
                RawPoolSwap {
                    pool: "REF-4875".to_owned(),
                    token_in: "wojak.tkn.near".parse().unwrap(),
                    token_out: "wrap.near".parse().unwrap(),
                    amount_in: 134692454322063117313149,
                    amount_out: 689165024382991682878108,
                    referrer: None,
                },
                TradeContext {
                    trader: "williamxx.near".parse().unwrap(),
                    block_height: 118214456,
                    block_timestamp_nanosec: 1714810103667818241,
                    transaction_id: "HQs1nW3B7XAc6RT7vP6vmmp2YRz19pY1avf6rWQpby3a"
                        .parse()
                        .unwrap(),
                    receipt_id: "8Ux6ezDRgMAXsVtKysjhz7vvWSGrg5Fc2bYLeFVZACK"
                        .parse()
                        .unwrap(),
                }
            )
        ]
    );
    assert_eq!(
        *indexer
            .handler
            .balance_change_swaps
            .get(&"williamxx.near".parse::<AccountId>().unwrap())
            .unwrap(),
        vec![(
            BalanceChangeSwap {
                balance_changes: HashMap::from_iter([
                    ("wrap.near".parse().unwrap(), 27470043193300701864059194),
                    (
                        "intel.tkn.near".parse().unwrap(),
                        -140530308287164526496464004
                    )
                ]),
                pool_swaps: vec![
                    RawPoolSwap {
                        pool: "REF-4663".to_owned(),
                        token_in: "intel.tkn.near".parse().unwrap(),
                        token_out: "wrap.near".parse().unwrap(),
                        amount_in: 137002618695271800286520468,
                        amount_out: 26780878168917710181181086,
                        referrer: None,
                    },
                    RawPoolSwap {
                        pool: "REF-4921".to_owned(),
                        token_in: "intel.tkn.near".parse().unwrap(),
                        token_out: "wojak.tkn.near".parse().unwrap(),
                        amount_in: 3527689591892726209943536,
                        amount_out: 134692454322063117313149,
                        referrer: None,
                    },
                    RawPoolSwap {
                        pool: "REF-4875".to_owned(),
                        token_in: "wojak.tkn.near".parse().unwrap(),
                        token_out: "wrap.near".parse().unwrap(),
                        amount_in: 134692454322063117313149,
                        amount_out: 689165024382991682878108,
                        referrer: None,
                    }
                ]
            },
            TradeContext {
                trader: "williamxx.near".parse().unwrap(),
                block_height: 118214456,
                block_timestamp_nanosec: 1714810103667818241,
                transaction_id: "HQs1nW3B7XAc6RT7vP6vmmp2YRz19pY1avf6rWQpby3a"
                    .parse()
                    .unwrap(),
                receipt_id: "8Ux6ezDRgMAXsVtKysjhz7vvWSGrg5Fc2bYLeFVZACK"
                    .parse()
                    .unwrap(),
            },
            None
        )]
    );
}

#[tokio::test]
async fn detects_ref_tearbot_trades() {
    let mut indexer = TradeIndexer {
        handler: TestHandler::default(),
        is_testnet: false,
    };

    run_indexer(
        &mut indexer,
        FixtureBlocks,
        options(BlockRange::Range {
            start_inclusive: 176281537,
            end_exclusive: Some(176281542),
        }),
    )
    .await
    .unwrap();

    assert_eq!(
        *indexer
            .handler
            .pool_swaps
            .get(
                &"sneering_enigma.user.intear.near"
                    .parse::<AccountId>()
                    .unwrap()
            )
            .unwrap(),
        vec![
            (
                RawPoolSwap {
                    pool: "REF-5720".to_owned(),
                    token_in: "wrap.near".parse().unwrap(),
                    token_out: "abg-966.meme-cooking.near".parse().unwrap(),
                    amount_in: 6000000000000000000000,
                    amount_out: 193501745035556127133,
                    referrer: Some("dex-aggregator.intear.near".parse().unwrap()),
                },
                TradeContext {
                    trader: "sneering_enigma.user.intear.near".parse().unwrap(),
                    block_height: 176281539,
                    block_timestamp_nanosec: 1765398816755525308,
                    transaction_id: "DZ6cW9R9fErbuHAvEJ5ePQ5bXCqJCVHxHRR2FmLox2qg"
                        .parse()
                        .unwrap(),
                    receipt_id: "2m5w3t654ku8m4e1PJbUYg2agRWX2A2827NBMsTfUEQr"
                        .parse()
                        .unwrap(),
                }
            ),
            (
                RawPoolSwap {
                    pool: "REF-5789".to_owned(),
                    token_in: "abg-966.meme-cooking.near".parse().unwrap(),
                    token_out: "bullish-1254.meme-cooking.near".parse().unwrap(),
                    amount_in: 193501745035556127133,
                    amount_out: 9544440457365313592258,
                    referrer: Some("dex-aggregator.intear.near".parse().unwrap()),
                },
                TradeContext {
                    trader: "sneering_enigma.user.intear.near".parse().unwrap(),
                    block_height: 176281539,
                    block_timestamp_nanosec: 1765398816755525308,
                    transaction_id: "DZ6cW9R9fErbuHAvEJ5ePQ5bXCqJCVHxHRR2FmLox2qg"
                        .parse()
                        .unwrap(),
                    receipt_id: "2m5w3t654ku8m4e1PJbUYg2agRWX2A2827NBMsTfUEQr"
                        .parse()
                        .unwrap(),
                }
            ),
            (
                RawPoolSwap {
                    pool: "REF-5846".to_owned(),
                    token_in: "bullish-1254.meme-cooking.near".parse().unwrap(),
                    token_out: "noear-324.meme-cooking.near".parse().unwrap(),
                    amount_in: 9544440457365313592258,
                    amount_out: 2363249266849562417601,
                    referrer: Some("dex-aggregator.intear.near".parse().unwrap()),
                },
                TradeContext {
                    trader: "sneering_enigma.user.intear.near".parse().unwrap(),
                    block_height: 176281539,
                    block_timestamp_nanosec: 1765398816755525308,
                    transaction_id: "DZ6cW9R9fErbuHAvEJ5ePQ5bXCqJCVHxHRR2FmLox2qg"
                        .parse()
                        .unwrap(),
                    receipt_id: "2m5w3t654ku8m4e1PJbUYg2agRWX2A2827NBMsTfUEQr"
                        .parse()
                        .unwrap(),
                }
            ),
            (
                RawPoolSwap {
                    pool: "REF-6558".to_owned(),
                    token_in: "noear-324.meme-cooking.near".parse().unwrap(),
                    token_out: "jambo-1679.meme-cooking.near".parse().unwrap(),
                    amount_in: 2363249266849562417601,
                    amount_out: 5039386076374332885,
                    referrer: Some("dex-aggregator.intear.near".parse().unwrap()),
                },
                TradeContext {
                    trader: "sneering_enigma.user.intear.near".parse().unwrap(),
                    block_height: 176281539,
                    block_timestamp_nanosec: 1765398816755525308,
                    transaction_id: "DZ6cW9R9fErbuHAvEJ5ePQ5bXCqJCVHxHRR2FmLox2qg"
                        .parse()
                        .unwrap(),
                    receipt_id: "2m5w3t654ku8m4e1PJbUYg2agRWX2A2827NBMsTfUEQr"
                        .parse()
                        .unwrap(),
                }
            ),
            (
                RawPoolSwap {
                    pool: "REF-6594".to_owned(),
                    token_in: "wrap.near".parse().unwrap(),
                    token_out: "zolanear-1726.meme-cooking.near".parse().unwrap(),
                    amount_in: 4000000000000000000000,
                    amount_out: 276893747748111517610,
                    referrer: Some("dex-aggregator.intear.near".parse().unwrap()),
                },
                TradeContext {
                    trader: "sneering_enigma.user.intear.near".parse().unwrap(),
                    block_height: 176281539,
                    block_timestamp_nanosec: 1765398816755525308,
                    transaction_id: "DZ6cW9R9fErbuHAvEJ5ePQ5bXCqJCVHxHRR2FmLox2qg"
                        .parse()
                        .unwrap(),
                    receipt_id: "2m5w3t654ku8m4e1PJbUYg2agRWX2A2827NBMsTfUEQr"
                        .parse()
                        .unwrap(),
                }
            ),
            (
                RawPoolSwap {
                    pool: "REF-6604".to_owned(),
                    token_in: "zolanear-1726.meme-cooking.near".parse().unwrap(),
                    token_out: "gp.token0.near".parse().unwrap(),
                    amount_in: 276893747748111517610,
                    amount_out: 3552779985208586898576,
                    referrer: Some("dex-aggregator.intear.near".parse().unwrap()),
                },
                TradeContext {
                    trader: "sneering_enigma.user.intear.near".parse().unwrap(),
                    block_height: 176281539,
                    block_timestamp_nanosec: 1765398816755525308,
                    transaction_id: "DZ6cW9R9fErbuHAvEJ5ePQ5bXCqJCVHxHRR2FmLox2qg"
                        .parse()
                        .unwrap(),
                    receipt_id: "2m5w3t654ku8m4e1PJbUYg2agRWX2A2827NBMsTfUEQr"
                        .parse()
                        .unwrap(),
                }
            ),
            (
                RawPoolSwap {
                    pool: "REF-6520".to_owned(),
                    token_in: "gp.token0.near".parse().unwrap(),
                    token_out: "jambo-1679.meme-cooking.near".parse().unwrap(),
                    amount_in: 3552779985208586898576,
                    amount_out: 3368505006729851836,
                    referrer: Some("dex-aggregator.intear.near".parse().unwrap()),
                },
                TradeContext {
                    trader: "sneering_enigma.user.intear.near".parse().unwrap(),
                    block_height: 176281539,
                    block_timestamp_nanosec: 1765398816755525308,
                    transaction_id: "DZ6cW9R9fErbuHAvEJ5ePQ5bXCqJCVHxHRR2FmLox2qg"
                        .parse()
                        .unwrap(),
                    receipt_id: "2m5w3t654ku8m4e1PJbUYg2agRWX2A2827NBMsTfUEQr"
                        .parse()
                        .unwrap(),
                }
            )
        ]
    );
    assert_eq!(
        *indexer
            .handler
            .balance_change_swaps
            .get(
                &"sneering_enigma.user.intear.near"
                    .parse::<AccountId>()
                    .unwrap()
            )
            .unwrap(),
        vec![(
            BalanceChangeSwap {
                balance_changes: HashMap::from_iter([
                    ("wrap.near".parse().unwrap(), -10000000000000000000000),
                    (
                        "jambo-1679.meme-cooking.near".parse().unwrap(),
                        8407891083104184721
                    )
                ]),
                pool_swaps: vec![
                    RawPoolSwap {
                        pool: "REF-5720".to_owned(),
                        token_in: "wrap.near".parse().unwrap(),
                        token_out: "abg-966.meme-cooking.near".parse().unwrap(),
                        amount_in: 6000000000000000000000,
                        amount_out: 193501745035556127133,
                        referrer: Some("dex-aggregator.intear.near".parse().unwrap()),
                    },
                    RawPoolSwap {
                        pool: "REF-5789".to_owned(),
                        token_in: "abg-966.meme-cooking.near".parse().unwrap(),
                        token_out: "bullish-1254.meme-cooking.near".parse().unwrap(),
                        amount_in: 193501745035556127133,
                        amount_out: 9544440457365313592258,
                        referrer: Some("dex-aggregator.intear.near".parse().unwrap()),
                    },
                    RawPoolSwap {
                        pool: "REF-5846".to_owned(),
                        token_in: "bullish-1254.meme-cooking.near".parse().unwrap(),
                        token_out: "noear-324.meme-cooking.near".parse().unwrap(),
                        amount_in: 9544440457365313592258,
                        amount_out: 2363249266849562417601,
                        referrer: Some("dex-aggregator.intear.near".parse().unwrap()),
                    },
                    RawPoolSwap {
                        pool: "REF-6558".to_owned(),
                        token_in: "noear-324.meme-cooking.near".parse().unwrap(),
                        token_out: "jambo-1679.meme-cooking.near".parse().unwrap(),
                        amount_in: 2363249266849562417601,
                        amount_out: 5039386076374332885,
                        referrer: Some("dex-aggregator.intear.near".parse().unwrap()),
                    },
                    RawPoolSwap {
                        pool: "REF-6594".to_owned(),
                        token_in: "wrap.near".parse().unwrap(),
                        token_out: "zolanear-1726.meme-cooking.near".parse().unwrap(),
                        amount_in: 4000000000000000000000,
                        amount_out: 276893747748111517610,
                        referrer: Some("dex-aggregator.intear.near".parse().unwrap()),
                    },
                    RawPoolSwap {
                        pool: "REF-6604".to_owned(),
                        token_in: "zolanear-1726.meme-cooking.near".parse().unwrap(),
                        token_out: "gp.token0.near".parse().unwrap(),
                        amount_in: 276893747748111517610,
                        amount_out: 3552779985208586898576,
                        referrer: Some("dex-aggregator.intear.near".parse().unwrap()),
                    },
                    RawPoolSwap {
                        pool: "REF-6520".to_owned(),
                        token_in: "gp.token0.near".parse().unwrap(),
                        token_out: "jambo-1679.meme-cooking.near".parse().unwrap(),
                        amount_in: 3552779985208586898576,
                        amount_out: 3368505006729851836,
                        referrer: Some("dex-aggregator.intear.near".parse().unwrap()),
                    }
                ]
            },
            TradeContext {
                trader: "sneering_enigma.user.intear.near".parse().unwrap(),
                block_height: 176281539,
                block_timestamp_nanosec: 1765398816755525308,
                transaction_id: "DZ6cW9R9fErbuHAvEJ5ePQ5bXCqJCVHxHRR2FmLox2qg"
                    .parse()
                    .unwrap(),
                receipt_id: "2m5w3t654ku8m4e1PJbUYg2agRWX2A2827NBMsTfUEQr"
                    .parse()
                    .unwrap(),
            },
            Some("dex-aggregator.intear.near".to_string())
        )]
    );
}

#[tokio::test]
async fn detects_ref_arbitrage_trades() {
    let mut indexer = TradeIndexer {
        handler: TestHandler::default(),
        is_testnet: false,
    };

    run_indexer(
        &mut indexer,
        FixtureBlocks,
        options(BlockRange::Range {
            start_inclusive: 118_212_504,
            end_exclusive: Some(118_212_506),
        }),
    )
    .await
    .unwrap();

    assert_eq!(
        *indexer
            .handler
            .pool_swaps
            .get(&"bot.marior.near".parse::<AccountId>().unwrap())
            .unwrap(),
        vec![
            (
                RawPoolSwap {
                    pool: "REF-4369".to_owned(),
                    token_in: "wrap.near".parse().unwrap(),
                    token_out: "token.0xshitzu.near".parse().unwrap(),
                    amount_in: 520000000000000000000000,
                    amount_out: 3244576408763446222268,
                    referrer: None,
                },
                TradeContext {
                    trader: "bot.marior.near".parse().unwrap(),
                    block_height: 118212505,
                    block_timestamp_nanosec: 1714807557910817723,
                    transaction_id: "8GxZPccqVMhXmrU1kZMJ1fSrnZ28kaPipiYQRPNT43BG"
                        .parse()
                        .unwrap(),
                    receipt_id: "FGYgTGuWkJD6W7wFXmFkP95rxdGbmxPWbNLTttFEwUam"
                        .parse()
                        .unwrap(),
                }
            ),
            (
                RawPoolSwap {
                    pool: "REF-4821".to_owned(),
                    token_in: "token.0xshitzu.near".parse().unwrap(),
                    token_out: "nkok.tkn.near".parse().unwrap(),
                    amount_in: 3244576408763446222268,
                    amount_out: 11186538717588640655335259,
                    referrer: None,
                },
                TradeContext {
                    trader: "bot.marior.near".parse().unwrap(),
                    block_height: 118212505,
                    block_timestamp_nanosec: 1714807557910817723,
                    transaction_id: "8GxZPccqVMhXmrU1kZMJ1fSrnZ28kaPipiYQRPNT43BG"
                        .parse()
                        .unwrap(),
                    receipt_id: "FGYgTGuWkJD6W7wFXmFkP95rxdGbmxPWbNLTttFEwUam"
                        .parse()
                        .unwrap(),
                }
            ),
            (
                RawPoolSwap {
                    pool: "REF-4913".to_owned(),
                    token_in: "nkok.tkn.near".parse().unwrap(),
                    token_out: "slush.tkn.near".parse().unwrap(),
                    amount_in: 11186538717588640655335259,
                    amount_out: 88180050805911386368580,
                    referrer: None,
                },
                TradeContext {
                    trader: "bot.marior.near".parse().unwrap(),
                    block_height: 118212505,
                    block_timestamp_nanosec: 1714807557910817723,
                    transaction_id: "8GxZPccqVMhXmrU1kZMJ1fSrnZ28kaPipiYQRPNT43BG"
                        .parse()
                        .unwrap(),
                    receipt_id: "FGYgTGuWkJD6W7wFXmFkP95rxdGbmxPWbNLTttFEwUam"
                        .parse()
                        .unwrap(),
                }
            ),
            (
                RawPoolSwap {
                    pool: "REF-4911".to_owned(),
                    token_in: "slush.tkn.near".parse().unwrap(),
                    token_out: "wojak.tkn.near".parse().unwrap(),
                    amount_in: 88180050805911386368580,
                    amount_out: 102552548670451059547623,
                    referrer: None,
                },
                TradeContext {
                    trader: "bot.marior.near".parse().unwrap(),
                    block_height: 118212505,
                    block_timestamp_nanosec: 1714807557910817723,
                    transaction_id: "8GxZPccqVMhXmrU1kZMJ1fSrnZ28kaPipiYQRPNT43BG"
                        .parse()
                        .unwrap(),
                    receipt_id: "FGYgTGuWkJD6W7wFXmFkP95rxdGbmxPWbNLTttFEwUam"
                        .parse()
                        .unwrap(),
                }
            ),
            (
                RawPoolSwap {
                    pool: "REF-4875".to_owned(),
                    token_in: "wojak.tkn.near".parse().unwrap(),
                    token_out: "wrap.near".parse().unwrap(),
                    amount_in: 102552548670451059547623,
                    amount_out: 525408551701397302192601,
                    referrer: None,
                },
                TradeContext {
                    trader: "bot.marior.near".parse().unwrap(),
                    block_height: 118212505,
                    block_timestamp_nanosec: 1714807557910817723,
                    transaction_id: "8GxZPccqVMhXmrU1kZMJ1fSrnZ28kaPipiYQRPNT43BG"
                        .parse()
                        .unwrap(),
                    receipt_id: "FGYgTGuWkJD6W7wFXmFkP95rxdGbmxPWbNLTttFEwUam"
                        .parse()
                        .unwrap(),
                }
            )
        ]
    );
    assert_eq!(
        *indexer
            .handler
            .balance_change_swaps
            .get(&"bot.marior.near".parse::<AccountId>().unwrap())
            .unwrap(),
        vec![(
            BalanceChangeSwap {
                balance_changes: HashMap::from_iter([(
                    "wrap.near".parse().unwrap(),
                    5408551701397302192601
                )]),
                pool_swaps: vec![
                    RawPoolSwap {
                        pool: "REF-4369".to_owned(),
                        token_in: "wrap.near".parse().unwrap(),
                        token_out: "token.0xshitzu.near".parse().unwrap(),
                        amount_in: 520000000000000000000000,
                        amount_out: 3244576408763446222268,
                        referrer: None,
                    },
                    RawPoolSwap {
                        pool: "REF-4821".to_owned(),
                        token_in: "token.0xshitzu.near".parse().unwrap(),
                        token_out: "nkok.tkn.near".parse().unwrap(),
                        amount_in: 3244576408763446222268,
                        amount_out: 11186538717588640655335259,
                        referrer: None,
                    },
                    RawPoolSwap {
                        pool: "REF-4913".to_owned(),
                        token_in: "nkok.tkn.near".parse().unwrap(),
                        token_out: "slush.tkn.near".parse().unwrap(),
                        amount_in: 11186538717588640655335259,
                        amount_out: 88180050805911386368580,
                        referrer: None,
                    },
                    RawPoolSwap {
                        pool: "REF-4911".to_owned(),
                        token_in: "slush.tkn.near".parse().unwrap(),
                        token_out: "wojak.tkn.near".parse().unwrap(),
                        amount_in: 88180050805911386368580,
                        amount_out: 102552548670451059547623,
                        referrer: None,
                    },
                    RawPoolSwap {
                        pool: "REF-4875".to_owned(),
                        token_in: "wojak.tkn.near".parse().unwrap(),
                        token_out: "wrap.near".parse().unwrap(),
                        amount_in: 102552548670451059547623,
                        amount_out: 525408551701397302192601,
                        referrer: None,
                    }
                ]
            },
            TradeContext {
                trader: "bot.marior.near".parse().unwrap(),
                block_height: 118212505,
                block_timestamp_nanosec: 1714807557910817723,
                transaction_id: "8GxZPccqVMhXmrU1kZMJ1fSrnZ28kaPipiYQRPNT43BG"
                    .parse()
                    .unwrap(),
                receipt_id: "FGYgTGuWkJD6W7wFXmFkP95rxdGbmxPWbNLTttFEwUam"
                    .parse()
                    .unwrap(),
            },
            None
        )]
    );
}

#[tokio::test]
async fn doesnt_detect_failed_ref_arbitrage_trades() {
    let mut indexer = TradeIndexer {
        handler: TestHandler::default(),
        is_testnet: false,
    };

    run_indexer(
        &mut indexer,
        FixtureBlocks,
        options(BlockRange::Range {
            start_inclusive: 118_214_071,
            end_exclusive: Some(118_214_073),
        }),
    )
    .await
    .unwrap();

    assert_eq!(
        indexer
            .handler
            .pool_swaps
            .get(&"bot.marior.near".parse::<AccountId>().unwrap()),
        None
    );
    assert_eq!(
        indexer
            .handler
            .balance_change_swaps
            .get(&"bot.marior.near".parse::<AccountId>().unwrap()),
        None
    );
}

#[tokio::test]
async fn doesnt_detect_failed_ref_trades() {
    let mut indexer = TradeIndexer {
        handler: TestHandler::default(),
        is_testnet: false,
    };

    run_indexer(
        &mut indexer,
        FixtureBlocks,
        options(BlockRange::Range {
            start_inclusive: 112_087_639,
            end_exclusive: Some(112_087_643),
        }),
    )
    .await
    .unwrap();

    assert_eq!(
        indexer
            .handler
            .pool_swaps
            .get(&"slimegirl.near".parse::<AccountId>().unwrap()),
        None
    );
    assert_eq!(
        indexer
            .handler
            .balance_change_swaps
            .get(&"slimegirl.near".parse::<AccountId>().unwrap()),
        None
    );
}

#[tokio::test]
async fn detects_delegate_ref_trades() {
    let mut indexer = TradeIndexer {
        handler: TestHandler::default(),
        is_testnet: false,
    };

    run_indexer(
        &mut indexer,
        FixtureBlocks,
        options(BlockRange::Range {
            start_inclusive: 115_224_414,
            end_exclusive: Some(115_224_420),
        }),
    )
    .await
    .unwrap();

    assert_eq!(
        *indexer
            .handler
            .pool_swaps
            .get(&"alanmain.near".parse::<AccountId>().unwrap())
            .unwrap(),
        vec![
            (
                RawPoolSwap {
                    pool: "REF-3879".to_owned(),
                    token_in: "usdt.tether-token.near".parse().unwrap(),
                    token_out: "wrap.near".parse().unwrap(),
                    amount_in: 29992989,
                    amount_out: 4403363405586660846534469,
                    referrer: None,
                },
                TradeContext {
                    trader: "alanmain.near".parse().unwrap(),
                    block_height: 115224417,
                    block_timestamp_nanosec: 1711109366547729030,
                    transaction_id: "AM6t5vuuShi8qFjunBzvWbqCo9rh9Ttk4XzJnPXAvGsk"
                        .parse()
                        .unwrap(),
                    receipt_id: "2rb7u5GeRdDLnyM9ggKg4RMBge3UMCbuwk5Gr9fC5jon"
                        .parse()
                        .unwrap(),
                }
            ),
            (
                RawPoolSwap {
                    pool: "REF-4663".to_owned(),
                    token_in: "wrap.near".parse().unwrap(),
                    token_out: "intel.tkn.near".parse().unwrap(),
                    amount_in: 4403363405586660846534469,
                    amount_out: 43884510175556511587239906,
                    referrer: None,
                },
                TradeContext {
                    trader: "alanmain.near".parse().unwrap(),
                    block_height: 115224417,
                    block_timestamp_nanosec: 1711109366547729030,
                    transaction_id: "AM6t5vuuShi8qFjunBzvWbqCo9rh9Ttk4XzJnPXAvGsk"
                        .parse()
                        .unwrap(),
                    receipt_id: "2rb7u5GeRdDLnyM9ggKg4RMBge3UMCbuwk5Gr9fC5jon"
                        .parse()
                        .unwrap(),
                }
            ),
            (
                RawPoolSwap {
                    pool: "REF-4668".to_owned(),
                    token_in: "usdt.tether-token.near".parse().unwrap(),
                    token_out: "intel.tkn.near".parse().unwrap(),
                    amount_in: 11647,
                    amount_out: 17258755648110183139126,
                    referrer: None,
                },
                TradeContext {
                    trader: "alanmain.near".parse().unwrap(),
                    block_height: 115224417,
                    block_timestamp_nanosec: 1711109366547729030,
                    transaction_id: "AM6t5vuuShi8qFjunBzvWbqCo9rh9Ttk4XzJnPXAvGsk"
                        .parse()
                        .unwrap(),
                    receipt_id: "2rb7u5GeRdDLnyM9ggKg4RMBge3UMCbuwk5Gr9fC5jon"
                        .parse()
                        .unwrap(),
                }
            )
        ]
    );
    assert_eq!(
        *indexer
            .handler
            .balance_change_swaps
            .get(&"alanmain.near".parse::<AccountId>().unwrap())
            .unwrap(),
        vec![(
            BalanceChangeSwap {
                balance_changes: HashMap::from_iter([
                    (
                        "intel.tkn.near".parse().unwrap(),
                        43901768931204621770379032
                    ),
                    ("usdt.tether-token.near".parse().unwrap(), -30004636)
                ]),
                pool_swaps: vec![
                    RawPoolSwap {
                        pool: "REF-3879".to_owned(),
                        token_in: "usdt.tether-token.near".parse().unwrap(),
                        token_out: "wrap.near".parse().unwrap(),
                        amount_in: 29992989,
                        amount_out: 4403363405586660846534469,
                        referrer: None,
                    },
                    RawPoolSwap {
                        pool: "REF-4663".to_owned(),
                        token_in: "wrap.near".parse().unwrap(),
                        token_out: "intel.tkn.near".parse().unwrap(),
                        amount_in: 4403363405586660846534469,
                        amount_out: 43884510175556511587239906,
                        referrer: None,
                    },
                    RawPoolSwap {
                        pool: "REF-4668".to_owned(),
                        token_in: "usdt.tether-token.near".parse().unwrap(),
                        token_out: "intel.tkn.near".parse().unwrap(),
                        amount_in: 11647,
                        amount_out: 17258755648110183139126,
                        referrer: None,
                    }
                ]
            },
            TradeContext {
                trader: "alanmain.near".parse().unwrap(),
                block_height: 115224417,
                block_timestamp_nanosec: 1711109366547729030,
                transaction_id: "AM6t5vuuShi8qFjunBzvWbqCo9rh9Ttk4XzJnPXAvGsk"
                    .parse()
                    .unwrap(),
                receipt_id: "2rb7u5GeRdDLnyM9ggKg4RMBge3UMCbuwk5Gr9fC5jon"
                    .parse()
                    .unwrap(),
            },
            None
        )]
    );
}

#[tokio::test]
async fn detects_ref_state_changes() {
    let mut indexer = TradeIndexer {
        handler: TestHandler::default(),
        is_testnet: false,
    };

    run_indexer(
        &mut indexer,
        FixtureBlocks,
        options(BlockRange::Range {
            start_inclusive: 118_210_089,
            end_exclusive: Some(118_210_094),
        }),
    )
    .await
    .unwrap();

    assert_eq!(
        indexer.handler.state_changes,
        vec![PoolChangeEvent {
            pool_id: "REF-5059".to_owned(),
            receipt_id: "VPrcZiwgFqKgW9eev4CUKJ4TN8Jk1jSZ2sqFAHothnN"
                .parse()
                .unwrap(),
            block_height: 118210091,
            block_timestamp_nanosec: 1714804406674985128,
            pool: PoolType::Ref(ref_finance_state::Pool::SimplePool(
                ref_finance_state::SimplePool {
                    token_account_ids: vec![
                        "meek.tkn.near".parse().unwrap(),
                        "wrap.near".parse().unwrap()
                    ],
                    amounts: vec![828179771760105311265410344967355, 9801232357889642407258332],
                    volumes: vec![
                        ref_finance_state::SwapVolume {
                            input: 9848609675470765100937508071657111,
                            output: 46120275647008127734385064
                        },
                        ref_finance_state::SwapVolume {
                            input: 52320628138265857406741776,
                            output: 14320429903710659789672097345488919
                        }
                    ],
                    total_fee: 30,
                    exchange_fee: 0,
                    referral_fee: 0,
                    shares_prefix: vec![2, 195, 19, 0, 0],
                    shares_total_supply: 1495131888301825452817183
                }
            ))
        }]
    );
}

#[tokio::test]
async fn detects_ref_hot_tg_trades() {
    let mut indexer = TradeIndexer {
        handler: TestHandler::default(),
        is_testnet: false,
    };

    run_indexer(
        &mut indexer,
        FixtureBlocks,
        options(BlockRange::Range {
            start_inclusive: 124_427_306,
            end_exclusive: Some(124_427_323),
        }),
    )
    .await
    .unwrap();

    assert_eq!(
        *indexer
            .handler
            .pool_swaps
            .get(&"acejapan.tg".parse::<AccountId>().unwrap())
            .unwrap(),
        vec![
            (
                RawPoolSwap {
                    pool: "REF-5222".to_string(),
                    token_in: "dd.tg".parse().unwrap(),
                    token_out: "wrap.near".parse().unwrap(),
                    amount_in: 933200000000,
                    amount_out: 1694993438147166311514743,
                    referrer: Some("owner.herewallet.near".parse().unwrap()),
                },
                TradeContext {
                    trader: "acejapan.tg".parse().unwrap(),
                    block_height: 124427317,
                    block_timestamp_nanosec: 1722139552074832400,
                    transaction_id: "BJJiADeRfDhgvTNbmyJz3Xj1P86iQmX9791RXo33KxCN"
                        .parse()
                        .unwrap(),
                    receipt_id: "4wVWyZd2k1vbSQCw4HzvvKVqrgsUYRiEoiRDQUtYX5Yu"
                        .parse()
                        .unwrap()
                }
            ),
            (
                RawPoolSwap {
                    pool: "REF-3879".to_string(),
                    token_in: "wrap.near".parse().unwrap(),
                    token_out: "usdt.tether-token.near".parse().unwrap(),
                    amount_in: 1694993438147166311514743,
                    amount_out: 9458256,
                    referrer: Some("owner.herewallet.near".parse().unwrap()),
                },
                TradeContext {
                    trader: "acejapan.tg".parse().unwrap(),
                    block_height: 124427317,
                    block_timestamp_nanosec: 1722139552074832400,
                    transaction_id: "BJJiADeRfDhgvTNbmyJz3Xj1P86iQmX9791RXo33KxCN"
                        .parse()
                        .unwrap(),
                    receipt_id: "4wVWyZd2k1vbSQCw4HzvvKVqrgsUYRiEoiRDQUtYX5Yu"
                        .parse()
                        .unwrap()
                }
            )
        ]
    );
    assert_eq!(
        *indexer
            .handler
            .balance_change_swaps
            .get(&"acejapan.tg".parse::<AccountId>().unwrap())
            .unwrap(),
        vec![(
            BalanceChangeSwap {
                balance_changes: HashMap::from_iter([
                    ("usdt.tether-token.near".parse().unwrap(), 9458256),
                    ("dd.tg".parse().unwrap(), -933200000000),
                ]),
                pool_swaps: vec![
                    RawPoolSwap {
                        pool: "REF-5222".to_string(),
                        token_in: "dd.tg".parse().unwrap(),
                        token_out: "wrap.near".parse().unwrap(),
                        amount_in: 933200000000,
                        amount_out: 1694993438147166311514743,
                        referrer: Some("owner.herewallet.near".parse().unwrap()),
                    },
                    RawPoolSwap {
                        pool: "REF-3879".to_string(),
                        token_in: "wrap.near".parse().unwrap(),
                        token_out: "usdt.tether-token.near".parse().unwrap(),
                        amount_in: 1694993438147166311514743,
                        amount_out: 9458256,
                        referrer: Some("owner.herewallet.near".parse().unwrap()),
                    }
                ]
            },
            TradeContext {
                trader: "acejapan.tg".parse().unwrap(),
                block_height: 124427317,
                block_timestamp_nanosec: 1722139552074832400,
                transaction_id: "BJJiADeRfDhgvTNbmyJz3Xj1P86iQmX9791RXo33KxCN"
                    .parse()
                    .unwrap(),
                receipt_id: "4wVWyZd2k1vbSQCw4HzvvKVqrgsUYRiEoiRDQUtYX5Yu"
                    .parse()
                    .unwrap()
            },
            Some("owner.herewallet.near".to_string())
        )]
    );
}

#[tokio::test]
async fn detects_ref_liquidity_add() {
    let mut indexer = TradeIndexer {
        handler: TestHandler::default(),
        is_testnet: false,
    };

    run_indexer(
        &mut indexer,
        FixtureBlocks,
        options(BlockRange::Range {
            start_inclusive: 129_352_974,
            end_exclusive: Some(129_352_978),
        }),
    )
    .await
    .unwrap();

    assert_eq!(
        indexer.handler.liquidity_pool_events,
        vec![(
            TradeContext {
                trader: "slimedragon.near".parse().unwrap(),
                block_height: 129352975,
                block_timestamp_nanosec: 1727829382059005601,
                transaction_id: "HyaTXZkaEDhPouF3L2AfmE4Pg8epP2kzX2d4jxgvnknE"
                    .parse()
                    .unwrap(),
                receipt_id: "GFU7m8uKS7unATiG6KSPjqa2zBjH1BaVoJMSQrR2rkF6"
                    .parse()
                    .unwrap(),
            },
            "REF-4663".to_owned(),
            HashMap::from_iter([
                ("wrap.near".parse().unwrap(), 999999999999999915648607),
                (
                    "intel.tkn.near".parse().unwrap(),
                    15869989324782287999975226
                )
            ])
        )]
    );

    assert_eq!(
        indexer.handler.liquidity_changes,
        vec![(
            TradeContext {
                trader: "slimedragon.near".parse().unwrap(),
                block_height: 129352975,
                block_timestamp_nanosec: 1727829382059005601,
                transaction_id: "HyaTXZkaEDhPouF3L2AfmE4Pg8epP2kzX2d4jxgvnknE"
                    .parse()
                    .unwrap(),
                receipt_id: "GFU7m8uKS7unATiG6KSPjqa2zBjH1BaVoJMSQrR2rkF6"
                    .parse()
                    .unwrap(),
            },
            LiquidityChange {
                pool: "REF-4663".to_owned(),
                kind: LiquidityChangeKind::Add,
                token_a: "wrap.near".parse().unwrap(),
                amount_a: 999999999999999915648607,
                token_b: "intel.tkn.near".parse().unwrap(),
                amount_b: 15869989324782287999975226,
            }
        )]
    );
}

#[tokio::test]
async fn detects_ref_liquidity_remove() {
    let mut indexer = TradeIndexer {
        handler: TestHandler::default(),
        is_testnet: false,
    };

    run_indexer(
        &mut indexer,
        FixtureBlocks,
        options(BlockRange::Range {
            start_inclusive: 129_364_250,
            end_exclusive: Some(129_364_254),
        }),
    )
    .await
    .unwrap();

    assert_eq!(
        indexer.handler.liquidity_pool_events,
        vec![(
            TradeContext {
                trader: "slimedragon.near".parse().unwrap(),
                block_height: 129364252,
                block_timestamp_nanosec: 1727842012958701333,
                transaction_id: "7B124NAr1MktLjGbjiYFPBP1guXSkgp5TzAJvFzmX4xb"
                    .parse()
                    .unwrap(),
                receipt_id: "89gwSxyXaWDABkjgRSpRTKVEced9RpCX2UT8uXR5FsJR"
                    .parse()
                    .unwrap(),
            },
            "REF-4663".to_owned(),
            HashMap::from_iter([
                ("wrap.near".parse().unwrap(), -1000312838374558764552331),
                (
                    "intel.tkn.near".parse().unwrap(),
                    -15865198314126424586378752
                )
            ])
        )]
    );

    assert_eq!(
        indexer.handler.liquidity_changes,
        vec![(
            TradeContext {
                trader: "slimedragon.near".parse().unwrap(),
                block_height: 129364252,
                block_timestamp_nanosec: 1727842012958701333,
                transaction_id: "7B124NAr1MktLjGbjiYFPBP1guXSkgp5TzAJvFzmX4xb"
                    .parse()
                    .unwrap(),
                receipt_id: "89gwSxyXaWDABkjgRSpRTKVEced9RpCX2UT8uXR5FsJR"
                    .parse()
                    .unwrap(),
            },
            LiquidityChange {
                pool: "REF-4663".to_owned(),
                kind: LiquidityChangeKind::Remove,
                token_a: "wrap.near".parse().unwrap(),
                amount_a: 1000312838374558764552331,
                token_b: "intel.tkn.near".parse().unwrap(),
                amount_b: 15865198314126424586378752,
            }
        )]
    );
}

#[tokio::test]
async fn detects_ref_swap_by_output() {
    let mut indexer = TradeIndexer {
        handler: TestHandler::default(),
        is_testnet: false,
    };

    run_indexer(
        &mut indexer,
        FixtureBlocks,
        options(BlockRange::Range {
            start_inclusive: 131_092_276,
            end_exclusive: Some(131_092_280),
        }),
    )
    .await
    .unwrap();

    assert_eq!(
        *indexer
            .handler
            .pool_swaps
            .get(&"fiery_drone.user.intear.near".parse::<AccountId>().unwrap())
            .unwrap(),
        vec![(
            RawPoolSwap {
                pool: "REF-4663".to_owned(),
                token_in: "wrap.near".parse().unwrap(),
                token_out: "intel.tkn.near".parse().unwrap(),
                amount_in: 706788683547272399546037,
                amount_out: 14932514982037617660395520,
                referrer: None,
            },
            TradeContext {
                trader: "fiery_drone.user.intear.near".parse().unwrap(),
                block_height: 131092278,
                block_timestamp_nanosec: 1729777813518885252,
                transaction_id: "39rFvuHaD7BXgteZHjPxkzxPmXN7ffmhhP3NKn6EjHoj"
                    .parse()
                    .unwrap(),
                receipt_id: "AeUZ7w79WAFjoJkAKogWWU8HSPo9rwjY6yhyjumM7Md5"
                    .parse()
                    .unwrap(),
            }
        )]
    );
    assert_eq!(
        *indexer
            .handler
            .balance_change_swaps
            .get(&"fiery_drone.user.intear.near".parse::<AccountId>().unwrap())
            .unwrap(),
        vec![(
            BalanceChangeSwap {
                balance_changes: HashMap::from_iter([
                    ("wrap.near".parse().unwrap(), -706788683547272399546037),
                    (
                        "intel.tkn.near".parse().unwrap(),
                        14932514982037617660395520,
                    )
                ]),
                pool_swaps: vec![RawPoolSwap {
                    pool: "REF-4663".to_owned(),
                    token_in: "wrap.near".parse().unwrap(),
                    token_out: "intel.tkn.near".parse().unwrap(),
                    amount_in: 706788683547272399546037,
                    amount_out: 14932514982037617660395520,
                    referrer: None,
                },]
            },
            TradeContext {
                trader: "fiery_drone.user.intear.near".parse().unwrap(),
                block_height: 131092278,
                block_timestamp_nanosec: 1729777813518885252,
                transaction_id: "39rFvuHaD7BXgteZHjPxkzxPmXN7ffmhhP3NKn6EjHoj"
                    .parse()
                    .unwrap(),
                receipt_id: "AeUZ7w79WAFjoJkAKogWWU8HSPo9rwjY6yhyjumM7Md5"
                    .parse()
                    .unwrap(),
            },
            None
        )]
    );
}

#[tokio::test]
async fn detects_ref_swap_by_output_transfer() {
    let mut indexer = TradeIndexer {
        handler: TestHandler::default(),
        is_testnet: false,
    };

    run_indexer(
        &mut indexer,
        FixtureBlocks,
        options(BlockRange::Range {
            start_inclusive: 142_760_523,
            end_exclusive: Some(142_760_532),
        }),
    )
    .await
    .unwrap();

    assert_eq!(
        *indexer
            .handler
            .pool_swaps
            .get(
                &"d0ebc7d872d5e3ee9281e9492aa5aca606cbc829c7dfc915a168ac75ccc23e7e"
                    .parse::<AccountId>()
                    .unwrap()
            )
            .unwrap(),
        vec![(
            RawPoolSwap {
                pool: "REF-6031".to_owned(),
                token_in: "end.aidols.near".parse().unwrap(),
                token_out: "wrap.near".parse().unwrap(),
                amount_in: 3696035670585457669556649429,
                amount_out: 78838174273858921161827,
                referrer: None,
            },
            TradeContext {
                trader: "d0ebc7d872d5e3ee9281e9492aa5aca606cbc829c7dfc915a168ac75ccc23e7e"
                    .parse()
                    .unwrap(),
                block_height: 142760528,
                block_timestamp_nanosec: 1743008136820312282,
                transaction_id: "FeEQwTYHWY5iHBUELM7DDBrmoNNaZzWztvmYjXB5cCDD"
                    .parse()
                    .unwrap(),
                receipt_id: "8hPEQfwhxU1zt1grxiLHysTb5fwk6VJMEC17cnA5oLRZ"
                    .parse()
                    .unwrap(),
            }
        )]
    );
    assert_eq!(
        *indexer
            .handler
            .balance_change_swaps
            .get(
                &"d0ebc7d872d5e3ee9281e9492aa5aca606cbc829c7dfc915a168ac75ccc23e7e"
                    .parse::<AccountId>()
                    .unwrap()
            )
            .unwrap(),
        vec![(
            BalanceChangeSwap {
                balance_changes: HashMap::from_iter([
                    ("wrap.near".parse().unwrap(), 78838174273858921161827),
                    (
                        "end.aidols.near".parse().unwrap(),
                        -3696035670585457669556649429,
                    )
                ]),
                pool_swaps: vec![RawPoolSwap {
                    pool: "REF-6031".to_owned(),
                    token_in: "end.aidols.near".parse().unwrap(),
                    token_out: "wrap.near".parse().unwrap(),
                    amount_in: 3696035670585457669556649429,
                    amount_out: 78838174273858921161827,
                    referrer: None,
                },]
            },
            TradeContext {
                trader: "d0ebc7d872d5e3ee9281e9492aa5aca606cbc829c7dfc915a168ac75ccc23e7e"
                    .parse()
                    .unwrap(),
                block_height: 142760528,
                block_timestamp_nanosec: 1743008136820312282,
                transaction_id: "FeEQwTYHWY5iHBUELM7DDBrmoNNaZzWztvmYjXB5cCDD"
                    .parse()
                    .unwrap(),
                receipt_id: "8hPEQfwhxU1zt1grxiLHysTb5fwk6VJMEC17cnA5oLRZ"
                    .parse()
                    .unwrap(),
            },
            None
        )]
    );
}

#[tokio::test]
async fn detects_aidols_buy() {
    let mut indexer = TradeIndexer {
        handler: TestHandler::default(),
        is_testnet: false,
    };

    run_indexer(
        &mut indexer,
        FixtureBlocks,
        options(BlockRange::Range {
            start_inclusive: 176287820,
            end_exclusive: Some(176287830),
        }),
    )
    .await
    .unwrap();

    assert_eq!(
        *indexer
            .handler
            .pool_swaps
            .get(
                &"sneering_enigma.user.intear.near"
                    .parse::<AccountId>()
                    .unwrap()
            )
            .unwrap(),
        vec![(
            RawPoolSwap {
                pool: "AIDOLS-mcg.aidols.near".to_owned(),
                token_in: "wrap.near".parse().unwrap(),
                token_out: "mcg.aidols.near".parse().unwrap(),
                amount_in: 100000000000000000000000,
                amount_out: 106755019637392545617767462252,
                referrer: Some("intear.near".parse().unwrap()),
            },
            TradeContext {
                trader: "sneering_enigma.user.intear.near".parse().unwrap(),
                block_height: 176287824,
                block_timestamp_nanosec: 1765402765744313660,
                transaction_id: "GNsR3C6sbmzgs63btT2WRjpWAenjXcE1W3jkWTSPCdQw"
                    .parse()
                    .unwrap(),
                receipt_id: "FPWA9xYsTCGDaBMaw3X43JUs6Fipn5iqEtngnprNpMkq"
                    .parse()
                    .unwrap(),
            }
        )]
    );
    assert_eq!(
        *indexer
            .handler
            .balance_change_swaps
            .get(
                &"sneering_enigma.user.intear.near"
                    .parse::<AccountId>()
                    .unwrap()
            )
            .unwrap(),
        vec![(
            BalanceChangeSwap {
                balance_changes: HashMap::from_iter([
                    ("wrap.near".parse().unwrap(), -100000000000000000000000),
                    (
                        "mcg.aidols.near".parse().unwrap(),
                        106755019637392545617767462252,
                    )
                ]),
                pool_swaps: vec![RawPoolSwap {
                    pool: "AIDOLS-mcg.aidols.near".to_owned(),
                    token_in: "wrap.near".parse().unwrap(),
                    token_out: "mcg.aidols.near".parse().unwrap(),
                    amount_in: 100000000000000000000000,
                    amount_out: 106755019637392545617767462252,
                    referrer: Some("intear.near".parse().unwrap()),
                }]
            },
            TradeContext {
                trader: "sneering_enigma.user.intear.near".parse().unwrap(),
                block_height: 176287824,
                block_timestamp_nanosec: 1765402765744313660,
                transaction_id: "GNsR3C6sbmzgs63btT2WRjpWAenjXcE1W3jkWTSPCdQw"
                    .parse()
                    .unwrap(),
                receipt_id: "FPWA9xYsTCGDaBMaw3X43JUs6Fipn5iqEtngnprNpMkq"
                    .parse()
                    .unwrap(),
            },
            Some("intear.near".to_string())
        )]
    );
}

#[tokio::test]
async fn detects_aidols_sell() {
    let mut indexer = TradeIndexer {
        handler: TestHandler::default(),
        is_testnet: false,
    };

    run_indexer(
        &mut indexer,
        FixtureBlocks,
        options(BlockRange::Range {
            start_inclusive: 137409038,
            end_exclusive: Some(137409042),
        }),
    )
    .await
    .unwrap();

    assert_eq!(
        *indexer
            .handler
            .pool_swaps
            .get(&"slimedragon.near".parse::<AccountId>().unwrap())
            .unwrap(),
        vec![(
            RawPoolSwap {
                pool: "AIDOLS-ponkeai.aidols.near".to_owned(),
                token_in: "ponkeai.aidols.near".parse().unwrap(),
                token_out: "wrap.near".parse().unwrap(),
                amount_in: 399840063974410235905637744903,
                amount_out: 100000000000000000000001,
                referrer: None,
            },
            TradeContext {
                trader: "slimedragon.near".parse().unwrap(),
                block_height: 137409041,
                block_timestamp_nanosec: 1736938235180073028,
                transaction_id: "HcQJKrS9UHgqvJjMAyJSJvP8odkdky3tdR82mMjnrV6K"
                    .parse()
                    .unwrap(),
                receipt_id: "C7HHJztaC9ngMqMurUJQbbAb3HwtVJSuKcAjrPMM71yd"
                    .parse()
                    .unwrap(),
            }
        )]
    );

    assert_eq!(
        *indexer
            .handler
            .balance_change_swaps
            .get(&"slimedragon.near".parse::<AccountId>().unwrap())
            .unwrap(),
        vec![(
            BalanceChangeSwap {
                balance_changes: HashMap::from_iter([
                    ("wrap.near".parse().unwrap(), 100000000000000000000001),
                    (
                        "ponkeai.aidols.near".parse().unwrap(),
                        -399840063974410235905637744903
                    ),
                ]),
                pool_swaps: vec![RawPoolSwap {
                    pool: "AIDOLS-ponkeai.aidols.near".to_owned(),
                    token_in: "ponkeai.aidols.near".parse().unwrap(),
                    token_out: "wrap.near".parse().unwrap(),
                    amount_in: 399840063974410235905637744903,
                    amount_out: 100000000000000000000001,
                    referrer: None,
                }],
            },
            TradeContext {
                trader: "slimedragon.near".parse().unwrap(),
                block_height: 137409041,
                block_timestamp_nanosec: 1736938235180073028,
                transaction_id: "HcQJKrS9UHgqvJjMAyJSJvP8odkdky3tdR82mMjnrV6K"
                    .parse()
                    .unwrap(),
                receipt_id: "C7HHJztaC9ngMqMurUJQbbAb3HwtVJSuKcAjrPMM71yd"
                    .parse()
                    .unwrap(),
            },
            None
        )]
    );
}

#[tokio::test]
async fn detects_aidols_state_changes() {
    let mut indexer = TradeIndexer {
        handler: TestHandler::default(),
        is_testnet: false,
    };

    run_indexer(
        &mut indexer,
        FixtureBlocks,
        options(BlockRange::Range {
            start_inclusive: 137406979,
            end_exclusive: Some(137406984),
        }),
    )
    .await
    .unwrap();

    assert!(
        indexer.handler.state_changes.contains(&PoolChangeEvent {
            pool_id: "AIDOLS-tganza.aidols.near".to_owned(),
            receipt_id: "ErBeAEQyuWyab7ggYrzEZnPBo1sJA4GnJ6PhiCrMnn9y"
                .parse()
                .unwrap(),
            block_timestamp_nanosec: 1736935882233587330,
            block_height: 137406981,
            pool: PoolType::Aidols(AidolsPool {
                token_id: "tganza.aidols.near".parse().unwrap(),
                token_hold: 1000000000000000000000000000000000,
                wnear_hold: 500000000000000000000000000,
                is_deployed: false,
                is_tradable: true
            })
        })
    );
}

#[tokio::test]
async fn detects_refdcl_trades() {
    let mut indexer = TradeIndexer {
        handler: TestHandler::default(),
        is_testnet: false,
    };

    run_indexer(
        &mut indexer,
        FixtureBlocks,
        options(BlockRange::Range {
            start_inclusive: 143_270_323,
            end_exclusive: Some(143_270_329),
        }),
    )
    .await
    .unwrap();

    assert_eq!(
        *indexer
            .handler
            .pool_swaps
            .get(&"5adcddad84c166d8792684c3ad652803df01fac582526dd5c21903b0b5aafe2d".parse::<AccountId>().unwrap())
            .unwrap(),
        vec![(
            RawPoolSwap {
                pool: "REFDCL-17208628f84f5d6ad33f0da3bbbeb27ffcb398eac501a31bd6ad2011e36133a1|wrap.near|100".to_owned(),
                token_in: "17208628f84f5d6ad33f0da3bbbeb27ffcb398eac501a31bd6ad2011e36133a1".parse().unwrap(),
                token_out: "wrap.near".parse().unwrap(),
                amount_in: 50287157,
                amount_out: 19802185927199304105095477,
                referrer: None,
            },
            TradeContext {
                trader: "5adcddad84c166d8792684c3ad652803df01fac582526dd5c21903b0b5aafe2d".parse().unwrap(),
                block_height: 143270326,
                block_timestamp_nanosec: 1743580488884603339,
                transaction_id: "5SiQzAwvpfu3dBAao3TuaXhwLTFANDQ3GXNryR1aqdFk".parse().unwrap(),
                receipt_id: "8eznv1M9d33sPDHdUnzTCzduTxujuqG4kmUjU5tWJ3pk".parse().unwrap(),
            }
        )]
    );
    assert_eq!(
        *indexer
            .handler
            .balance_change_swaps
            .get(&"5adcddad84c166d8792684c3ad652803df01fac582526dd5c21903b0b5aafe2d".parse::<AccountId>().unwrap())
            .unwrap(),
        vec![(
            BalanceChangeSwap {
                balance_changes: HashMap::from_iter([
                    ("wrap.near".parse().unwrap(), 19802185927199304105095477),
                    (
                        "17208628f84f5d6ad33f0da3bbbeb27ffcb398eac501a31bd6ad2011e36133a1".parse().unwrap(),
                        -50287157
                    )
                ]),
                pool_swaps: vec![RawPoolSwap {
                    pool: "REFDCL-17208628f84f5d6ad33f0da3bbbeb27ffcb398eac501a31bd6ad2011e36133a1|wrap.near|100".to_owned(),
                    token_in: "17208628f84f5d6ad33f0da3bbbeb27ffcb398eac501a31bd6ad2011e36133a1".parse().unwrap(),
                    token_out: "wrap.near".parse().unwrap(),
                    amount_in: 50287157,
                    amount_out: 19802185927199304105095477,
                    referrer: None,
                }]
            },
            TradeContext {
                trader: "5adcddad84c166d8792684c3ad652803df01fac582526dd5c21903b0b5aafe2d".parse().unwrap(),
                block_height: 143270326,
                block_timestamp_nanosec: 1743580488884603339,
                transaction_id: "5SiQzAwvpfu3dBAao3TuaXhwLTFANDQ3GXNryR1aqdFk".parse().unwrap(),
                receipt_id: "8eznv1M9d33sPDHdUnzTCzduTxujuqG4kmUjU5tWJ3pk".parse().unwrap(),
            },
            None
        )]
    );
}

#[tokio::test]
async fn detects_refdcl_swap_by_output_trades() {
    let mut indexer = TradeIndexer {
        handler: TestHandler::default(),
        is_testnet: false,
    };

    run_indexer(
        &mut indexer,
        FixtureBlocks,
        options(BlockRange::Range {
            start_inclusive: 217_682_326,
            end_exclusive: Some(217_682_332),
        }),
    )
    .await
    .unwrap();

    let context = TradeContext {
        trader: "2fe87f7a462303c66fcd1f003a2e7cb3792044360c0becc203dbf719a6f20ba4"
            .parse()
            .unwrap(),
        block_height: 217682328,
        block_timestamp_nanosec: 1790628463557084872,
        transaction_id: "GdgbgsYejmbbcdtHGVoUHK8VJDwjS9vJg4e1BDYB4TA"
            .parse()
            .unwrap(),
        receipt_id: "CrMDvQJv2GA22NqZq4Sat7RmVGrcyrNKDZmAs6WgMUqZ"
            .parse()
            .unwrap(),
    };
    let usdc_to_rhea = RawPoolSwap {
        pool: "REFDCL-17208628f84f5d6ad33f0da3bbbeb27ffcb398eac501a31bd6ad2011e36133a1|token.rhealab.near|100".to_owned(),
        token_in: "17208628f84f5d6ad33f0da3bbbeb27ffcb398eac501a31bd6ad2011e36133a1".parse().unwrap(),
        token_out: "token.rhealab.near".parse().unwrap(),
        amount_in: 649513,
        amount_out: 5000000000001757531,
        referrer: None,
    };
    let wnear_to_usdc = RawPoolSwap {
        pool:
            "REFDCL-17208628f84f5d6ad33f0da3bbbeb27ffcb398eac501a31bd6ad2011e36133a1|wrap.near|100"
                .to_owned(),
        token_in: "wrap.near".parse().unwrap(),
        token_out: "17208628f84f5d6ad33f0da3bbbeb27ffcb398eac501a31bd6ad2011e36133a1"
            .parse()
            .unwrap(),
        amount_in: 135259796188882904388200,
        amount_out: 649513,
        referrer: None,
    };
    assert_eq!(
        *indexer
            .handler
            .pool_swaps
            .get(
                &"2fe87f7a462303c66fcd1f003a2e7cb3792044360c0becc203dbf719a6f20ba4"
                    .parse::<AccountId>()
                    .unwrap()
            )
            .unwrap(),
        vec![
            (usdc_to_rhea.clone(), context.clone()),
            (wnear_to_usdc.clone(), context.clone()),
        ]
    );
    assert_eq!(
        *indexer
            .handler
            .balance_change_swaps
            .get(
                &"2fe87f7a462303c66fcd1f003a2e7cb3792044360c0becc203dbf719a6f20ba4"
                    .parse::<AccountId>()
                    .unwrap()
            )
            .unwrap(),
        vec![(
            BalanceChangeSwap {
                balance_changes: HashMap::from_iter([
                    ("wrap.near".parse().unwrap(), -135259796188882904388200),
                    ("token.rhealab.near".parse().unwrap(), 5000000000001757531),
                ]),
                pool_swaps: vec![usdc_to_rhea, wnear_to_usdc],
            },
            context,
            None
        )]
    );
}

#[tokio::test]
async fn detects_refdcl_pool_state_changes() {
    let mut indexer = TradeIndexer {
        handler: TestHandler::default(),
        is_testnet: false,
    };

    run_indexer(
        &mut indexer,
        FixtureBlocks,
        options(BlockRange::Range {
            start_inclusive: 217_682_328,
            end_exclusive: Some(217_682_329),
        }),
    )
    .await
    .unwrap();

    let receipt_id = "CrMDvQJv2GA22NqZq4Sat7RmVGrcyrNKDZmAs6WgMUqZ"
        .parse()
        .unwrap();
    let changes = indexer
        .handler
        .state_changes
        .into_iter()
        .filter(|change| change.receipt_id == receipt_id)
        .collect::<Vec<_>>();
    assert_eq!(changes.len(), 2);
    assert!(changes.contains(&PoolChangeEvent {
        pool_id: "REFDCL-17208628f84f5d6ad33f0da3bbbeb27ffcb398eac501a31bd6ad2011e36133a1|wrap.near|100".to_owned(),
        receipt_id,
        block_timestamp_nanosec: 1790628463557084872,
        block_height: 217682328,
        pool: PoolType::RefDcl(RefDclPool {
            token_x: "17208628f84f5d6ad33f0da3bbbeb27ffcb398eac501a31bd6ad2011e36133a1".parse().unwrap(),
            token_y: "wrap.near".parse().unwrap(),
            fee: 100,
            point_delta: 1,
            current_point: 398794,
            liquidity: 24866783793139273,
            liquidity_x: 695142455539936,
            total_x: 585708200107,
            total_y: 40209754863927856208440213112,
        }),
    }));
    assert!(changes.contains(&PoolChangeEvent {
        pool_id: "REFDCL-17208628f84f5d6ad33f0da3bbbeb27ffcb398eac501a31bd6ad2011e36133a1|token.rhealab.near|100".to_owned(),
        receipt_id,
        block_timestamp_nanosec: 1790628463557084872,
        block_height: 217682328,
        pool: PoolType::RefDcl(RefDclPool {
            token_x: "17208628f84f5d6ad33f0da3bbbeb27ffcb398eac501a31bd6ad2011e36133a1".parse().unwrap(),
            token_y: "token.rhealab.near".parse().unwrap(),
            fee: 100,
            point_delta: 1,
            current_point: 296720,
            liquidity: 57378952168,
            liquidity_x: 24390381593,
            total_x: 53818377405,
            total_y: 96786234724137964124942,
        }),
    }));
}

#[tokio::test]
async fn detects_refdcl_v1_pool_state_changes() {
    let mut indexer = TradeIndexer {
        handler: TestHandler::default(),
        is_testnet: false,
    };

    run_indexer(
        &mut indexer,
        FixtureBlocks,
        options(BlockRange::Range {
            start_inclusive: 218_324_945,
            end_exclusive: Some(218_324_946),
        }),
    )
    .await
    .unwrap();

    let receipt_id = "7v11eLbTbqFfxCxv7xWFsJMM5BDABeBtFSRoxfbBgSmt"
        .parse()
        .unwrap();
    let changes = indexer
        .handler
        .state_changes
        .into_iter()
        .filter(|change| change.receipt_id == receipt_id)
        .collect::<Vec<_>>();
    assert_eq!(changes.len(), 2);
    assert!(changes.contains(&PoolChangeEvent {
        pool_id: "REFDCL-diarhea.nearlytrade.near|mpoo.nearlytrade.near|10000".to_owned(),
        receipt_id,
        block_timestamp_nanosec: 1791015795198789649,
        block_height: 218324945,
        pool: PoolType::RefDcl(RefDclPool {
            token_x: "diarhea.nearlytrade.near".parse().unwrap(),
            token_y: "mpoo.nearlytrade.near".parse().unwrap(),
            fee: 10000,
            point_delta: 200,
            current_point: 39585,
            liquidity: 4145910796551150066448,
            liquidity_x: 480178860353168996289,
            total_x: 4605053981467535738871006,
            total_y: 601122031937529067913359571,
        }),
    }));
    assert!(changes.contains(&PoolChangeEvent {
        pool_id: "REFDCL-diarhea.nearlytrade.near|token.rhealab.near|10000".to_owned(),
        receipt_id,
        block_timestamp_nanosec: 1791015795198789649,
        block_height: 218324945,
        pool: PoolType::RefDcl(RefDclPool {
            token_x: "diarhea.nearlytrade.near".parse().unwrap(),
            token_y: "token.rhealab.near".parse().unwrap(),
            fee: 10000,
            point_delta: 200,
            current_point: -46218,
            liquidity: 330331921588474755121,
            liquidity_x: 74543450387582000842,
            total_x: 68173817445244611507098472,
            total_y: 618498961193405902040586,
        }),
    }));
}

#[tokio::test]
async fn detects_ref_degen_pool_state_changes() {
    let mut indexer = TradeIndexer {
        handler: TestHandler::default(),
        is_testnet: false,
    };

    run_indexer(
        &mut indexer,
        FixtureBlocks,
        options(BlockRange::Range {
            start_inclusive: 150_611_257,
            end_exclusive: Some(150_611_259),
        }),
    )
    .await
    .unwrap();

    // Rhea DCL pools changed in these blocks too
    let ref_state_changes = indexer
        .handler
        .state_changes
        .into_iter()
        .filter(|change| change.pool_id.starts_with("REF-"))
        .collect::<Vec<_>>();
    assert_eq!(
        ref_state_changes,
        vec![
            PoolChangeEvent {
                pool_id: "REF-5949".to_owned(),
                receipt_id: "FK1PA1PxUgPGuVTjkbAD6y2HUvpZLSHAmhJuXEHzHowN"
                    .parse()
                    .unwrap(),
                block_timestamp_nanosec: 1749623222162246603,
                block_height: 150611258,
                pool: PoolType::Ref(ref_finance_state::Pool::DegenSwapPool(
                    ref_finance_state::DegenSwapPool {
                        token_account_ids: vec![
                            "nbtc.bridge.near".parse().unwrap(),
                            "wrap.near".parse().unwrap()
                        ],
                        token_decimals: vec![8, 24],
                        c_amounts: vec![4642186285073671824501341, 350434995831534383783544203076],
                        volumes: vec![
                            ref_finance_state::SwapVolume {
                                input: 16929762,
                                output: 18260074
                            },
                            ref_finance_state::SwapVolume {
                                input: 5353689043801567558421196948,
                                output: 4948812684957635773598314254
                            }
                        ],
                        total_fee: 30,
                        shares_prefix: vec![2, 61, 23, 0, 0],
                        shares_total_supply: 1445246300131913021202509935799,
                        init_amp_factor: 60,
                        target_amp_factor: 60,
                        init_amp_time: 0,
                        stop_amp_time: 0
                    }
                ))
            },
            PoolChangeEvent {
                pool_id: "REF-5470".to_owned(),
                receipt_id: "GnytSH1oG2HiU3m7WFr6XUWMsVNkagi9hxvVGLMCxQG9"
                    .parse()
                    .unwrap(),
                block_timestamp_nanosec: 1749623222162246603,
                block_height: 150611258,
                pool: PoolType::Ref(ref_finance_state::Pool::SimplePool(
                    ref_finance_state::SimplePool {
                        token_account_ids: vec![
                            "wrap.near".parse().unwrap(),
                            "usdt.tether-token.near".parse().unwrap()
                        ],
                        amounts: vec![63747110087455234309348061106, 167818251621],
                        volumes: vec![
                            ref_finance_state::SwapVolume {
                                input: 10171840847556632003695494413256,
                                output: 49171401369268
                            },
                            ref_finance_state::SwapVolume {
                                input: 49152712420352,
                                output: 10161805147674006933064216166896
                            }
                        ],
                        total_fee: 1,
                        exchange_fee: 0,
                        referral_fee: 0,
                        shares_prefix: vec![2, 94, 21, 0, 0],
                        shares_total_supply: 502826573823564442482190
                    }
                ))
            }
        ]
    );
}

#[tokio::test]
async fn detects_intear_plach_trades() {
    let mut indexer = TradeIndexer {
        handler: TestHandler::default(),
        is_testnet: false,
    };

    run_indexer(
        &mut indexer,
        FixtureBlocks,
        options(BlockRange::Range {
            start_inclusive: 183_810_119,
            end_exclusive: Some(183_810_123),
        }),
    )
    .await
    .unwrap();

    assert_eq!(
        *indexer
            .handler
            .pool_swaps
            .get(&"slimedragon.near".parse::<AccountId>().unwrap())
            .unwrap(),
        vec![(
            RawPoolSwap {
                pool: "INTEARPLACH-0".to_owned(),
                token_in: "jambo-1679.meme-cooking.near".parse().unwrap(),
                token_out: "near".parse().unwrap(),
                amount_in: 30000000000000000,
                amount_out: 80128205128205128205,
                referrer: None,
            },
            TradeContext {
                trader: "slimedragon.near".parse().unwrap(),
                block_height: 183810122,
                block_timestamp_nanosec: 1770042352791768939,
                transaction_id: "FL9mYxVV2Uuo4feSVUN5K1yZu8Y7Rj5j8drsEGFaNZWZ"
                    .parse()
                    .unwrap(),
                receipt_id: "Ax1HV2jKExzV6uLq8spNpJanCnCcSpxLaRxDpZAKpKr4"
                    .parse()
                    .unwrap(),
            }
        )]
    );
    assert_eq!(
        *indexer
            .handler
            .balance_change_swaps
            .get(&"slimedragon.near".parse::<AccountId>().unwrap())
            .unwrap(),
        vec![(
            BalanceChangeSwap {
                balance_changes: HashMap::from_iter([
                    ("near".parse().unwrap(), 80128205128205128205),
                    (
                        "jambo-1679.meme-cooking.near".parse().unwrap(),
                        -30000000000000000
                    )
                ]),
                pool_swaps: vec![RawPoolSwap {
                    pool: "INTEARPLACH-0".to_owned(),
                    token_in: "jambo-1679.meme-cooking.near".parse().unwrap(),
                    token_out: "near".parse().unwrap(),
                    amount_in: 30000000000000000,
                    amount_out: 80128205128205128205,
                    referrer: None,
                }]
            },
            TradeContext {
                trader: "slimedragon.near".parse().unwrap(),
                block_height: 183810122,
                block_timestamp_nanosec: 1770042352791768939,
                transaction_id: "FL9mYxVV2Uuo4feSVUN5K1yZu8Y7Rj5j8drsEGFaNZWZ"
                    .parse()
                    .unwrap(),
                receipt_id: "Ax1HV2jKExzV6uLq8spNpJanCnCcSpxLaRxDpZAKpKr4"
                    .parse()
                    .unwrap(),
            },
            None
        )]
    );
}

#[tokio::test]
async fn detects_intear_plach_pool_state_changes() {
    let mut indexer = TradeIndexer {
        handler: TestHandler::default(),
        is_testnet: false,
    };

    run_indexer(
        &mut indexer,
        FixtureBlocks,
        options(BlockRange::Range {
            start_inclusive: 219_301_500,
            end_exclusive: Some(219_301_511),
        }),
    )
    .await
    .unwrap();

    let launch_pool = |near_balance, launched_balance| PoolChangeEvent {
        pool_id: "INTEARPLACH-260".to_owned(),
        receipt_id: "Gqmb5CrGoYCWxUFMwpzqRsZD2ncLtSs4qLVCLFyrxMhK"
            .parse()
            .unwrap(),
        block_timestamp_nanosec: 1791590831111666828,
        block_height: 219301507,
        pool: PoolType::IntearPlach(IntearPlachPool::LaunchV2 {
            quote_asset: IntearAssetWithBalance {
                asset_id: "near".parse().unwrap(),
                balance: near_balance,
            },
            launched_asset: IntearAssetWithBalance {
                asset_id: "nep141:nero-1.launch-v2.intear.near".parse().unwrap(),
                balance: launched_balance,
            },
            fees: IntearPlachFeeConfiguration {
                receivers: vec![
                    (
                        IntearPlachFeeReceiver::Account("skipkon.near".parse().unwrap()),
                        22200,
                    ),
                    (
                        IntearPlachFeeReceiver::Account("plach.intear.near".parse().unwrap()),
                        1000,
                    ),
                ],
            },
            phantom_liquidity: 300000000000000000000000000,
        }),
    };
    // Launched, then the launcher's first buy
    assert!(indexer.handler.state_changes.contains(&launch_pool(
        300000000000000000000000000,
        1000000000000000000000000000000000
    )));
    assert!(indexer.handler.state_changes.contains(&launch_pool(
        300976800000000000000000000,
        996754567129426587032621783473012
    )));
}

#[tokio::test]
async fn detects_intear_plach_liquidity_add() {
    let mut indexer = TradeIndexer {
        handler: TestHandler::default(),
        is_testnet: false,
    };

    run_indexer(
        &mut indexer,
        FixtureBlocks,
        options(BlockRange::Range {
            start_inclusive: 184_680_178,
            end_exclusive: Some(184_680_182),
        }),
    )
    .await
    .unwrap();

    assert_eq!(indexer.handler.liquidity_pool_events.len(), 1);
    let (context, pool_id, tokens) = &indexer.handler.liquidity_pool_events[0];
    assert_eq!(
        context.trader,
        "slimedragon.near".parse::<AccountId>().unwrap()
    );
    assert_eq!(pool_id, "INTEARPLACH-2");
    assert_eq!(
        tokens,
        &HashMap::from_iter([
            ("near".parse().unwrap(), 500000000000000000000),
            ("wrap.near".parse().unwrap(), 500000000000000000000),
        ])
    );

    assert_eq!(indexer.handler.liquidity_changes.len(), 1);
    let (context, change) = &indexer.handler.liquidity_changes[0];
    assert_eq!(
        context.trader,
        "slimedragon.near".parse::<AccountId>().unwrap()
    );
    assert_eq!(change.pool, "INTEARPLACH-2");
    assert_eq!(change.kind, LiquidityChangeKind::Add);
    // The pool is NEAR against wNEAR, in whichever order the event lists them
    let mut tokens = [change.token_a.as_str(), change.token_b.as_str()];
    tokens.sort();
    assert_eq!(tokens, ["near", "wrap.near"]);
    assert_eq!(
        (change.amount_a, change.amount_b),
        (500000000000000000000, 500000000000000000000)
    );
}

#[tokio::test]
async fn detects_intear_plach_liquidity_remove() {
    let mut indexer = TradeIndexer {
        handler: TestHandler::default(),
        is_testnet: false,
    };

    run_indexer(
        &mut indexer,
        FixtureBlocks,
        options(BlockRange::Range {
            start_inclusive: 184_680_720,
            end_exclusive: Some(184_680_724),
        }),
    )
    .await
    .unwrap();

    assert_eq!(indexer.handler.liquidity_pool_events.len(), 1);
    let (context, pool_id, tokens) = &indexer.handler.liquidity_pool_events[0];
    assert_eq!(
        context.trader,
        "slimedragon.near".parse::<AccountId>().unwrap()
    );
    assert_eq!(pool_id, "INTEARPLACH-2");
    assert_eq!(
        tokens,
        &HashMap::from_iter([
            ("near".parse().unwrap(), -5000500000000000000000000),
            ("wrap.near".parse().unwrap(), -5000500000000000000000000),
        ])
    );

    assert_eq!(indexer.handler.liquidity_changes.len(), 1);
    let (context, change) = &indexer.handler.liquidity_changes[0];
    assert_eq!(
        context.trader,
        "slimedragon.near".parse::<AccountId>().unwrap()
    );
    assert_eq!(change.pool, "INTEARPLACH-2");
    assert_eq!(change.kind, LiquidityChangeKind::Remove);
    // The pool is NEAR against wNEAR, in whichever order the event lists them
    let mut tokens = [change.token_a.as_str(), change.token_b.as_str()];
    tokens.sort();
    assert_eq!(tokens, ["near", "wrap.near"]);
    assert_eq!(
        (change.amount_a, change.amount_b),
        (5000500000000000000000000, 5000500000000000000000000)
    );
}

#[tokio::test]
async fn detects_aggregatedex_trades() {
    let mut indexer = TradeIndexer {
        handler: TestHandler::default(),
        is_testnet: false,
    };

    run_indexer(
        &mut indexer,
        FixtureBlocks,
        options(BlockRange::Range {
            start_inclusive: 216_110_630,
            end_exclusive: Some(216_110_660),
        }),
    )
    .await
    .unwrap();

    assert_eq!(
        *indexer
            .handler
            .pool_swaps
            .get(&"t-rexcoochie.near".parse::<AccountId>().unwrap())
            .unwrap(),
        vec![
            (
                RawPoolSwap {
                    pool: "REFDCL-17208628f84f5d6ad33f0da3bbbeb27ffcb398eac501a31bd6ad2011e36133a1|wrap.near|100".to_owned(),
                    token_in: "17208628f84f5d6ad33f0da3bbbeb27ffcb398eac501a31bd6ad2011e36133a1"
                        .parse()
                        .unwrap(),
                    token_out: "wrap.near".parse().unwrap(),
                    amount_in: 499500000,
                    amount_out: 166180759515527998936891466,
                    referrer: None,
                },
                TradeContext {
                    trader: "t-rexcoochie.near".parse().unwrap(),
                    block_height: 216110641,
                    block_timestamp_nanosec: 1789679462136421800,
                    transaction_id: "5KdukJTMimkGLXFDQuKp71HDyfD1Bky1NBBcpQbh3NSN"
                        .parse()
                        .unwrap(),
                    receipt_id: "5Q6MGzwQDNkbYqRAiAPNbr74kQ9LwNbqhzEZMttfqT84"
                        .parse()
                        .unwrap()
                }
            ),
            (
                RawPoolSwap {
                    pool: "REF-4314".to_owned(),
                    token_in: "wrap.near".parse().unwrap(),
                    token_out: "token.lonkingnearbackto2024.near".parse().unwrap(),
                    amount_in: 166180759515527998936891466,
                    amount_out: 318958630231220771,
                    referrer: Some("onebot.near".parse().unwrap()),
                },
                TradeContext {
                    trader: "t-rexcoochie.near".parse().unwrap(),
                    block_height: 216110645,
                    block_timestamp_nanosec: 1789679464256700728,
                    transaction_id: "5KdukJTMimkGLXFDQuKp71HDyfD1Bky1NBBcpQbh3NSN"
                        .parse()
                        .unwrap(),
                    receipt_id: "FE6ZudQ9cQxGLffUiHdtkfQJgGhKepGNWBRZabUNxKyr"
                        .parse()
                        .unwrap()
                }
            )
        ]
    );
    assert_eq!(
        *indexer
            .handler
            .balance_change_swaps
            .get(&"t-rexcoochie.near".parse::<AccountId>().unwrap())
            .unwrap(),
        vec![
            (
                BalanceChangeSwap {
                    balance_changes: HashMap::from_iter([
                        (
                            "17208628f84f5d6ad33f0da3bbbeb27ffcb398eac501a31bd6ad2011e36133a1"
                                .parse()
                                .unwrap(),
                            -499500000,
                        ),
                        (
                            "wrap.near".parse().unwrap(),
                            166180759515527998936891466,
                        ),
                    ]),
                    pool_swaps: vec![RawPoolSwap {
                        pool: "REFDCL-17208628f84f5d6ad33f0da3bbbeb27ffcb398eac501a31bd6ad2011e36133a1|wrap.near|100".to_owned(),
                        token_in: "17208628f84f5d6ad33f0da3bbbeb27ffcb398eac501a31bd6ad2011e36133a1"
                            .parse()
                            .unwrap(),
                        token_out: "wrap.near".parse().unwrap(),
                        amount_in: 499500000,
                        amount_out: 166180759515527998936891466,
                        referrer: None,
                    }],
                },
                TradeContext {
                    trader: "t-rexcoochie.near".parse().unwrap(),
                    block_height: 216110641,
                    block_timestamp_nanosec: 1789679462136421800,
                    transaction_id: "5KdukJTMimkGLXFDQuKp71HDyfD1Bky1NBBcpQbh3NSN"
                        .parse()
                        .unwrap(),
                    receipt_id: "5Q6MGzwQDNkbYqRAiAPNbr74kQ9LwNbqhzEZMttfqT84"
                        .parse()
                        .unwrap(),
                },
                None,
            ),
            (
                BalanceChangeSwap {
                    balance_changes: HashMap::from_iter([
                        (
                            "wrap.near".parse().unwrap(),
                            -166180759515527998936891466,
                        ),
                        (
                            "token.lonkingnearbackto2024.near".parse().unwrap(),
                            318958630231220771,
                        ),
                    ]),
                    pool_swaps: vec![RawPoolSwap {
                        pool: "REF-4314".to_owned(),
                        token_in: "wrap.near".parse().unwrap(),
                        token_out: "token.lonkingnearbackto2024.near".parse().unwrap(),
                        amount_in: 166180759515527998936891466,
                        amount_out: 318958630231220771,
                        referrer: Some("onebot.near".parse().unwrap()),
                    }],
                },
                TradeContext {
                    trader: "t-rexcoochie.near".parse().unwrap(),
                    block_height: 216110645,
                    block_timestamp_nanosec: 1789679464256700728,
                    transaction_id: "5KdukJTMimkGLXFDQuKp71HDyfD1Bky1NBBcpQbh3NSN"
                        .parse()
                        .unwrap(),
                    receipt_id: "FE6ZudQ9cQxGLffUiHdtkfQJgGhKepGNWBRZabUNxKyr"
                        .parse()
                        .unwrap(),
                },
                Some("onebot.near".to_string()),
            ),
        ]
    );
}

#[tokio::test]
async fn detects_refdcl_liquidity_add() {
    let mut indexer = TradeIndexer {
        handler: TestHandler::default(),
        is_testnet: false,
    };

    run_indexer(
        &mut indexer,
        FixtureBlocks,
        options(BlockRange::Range {
            start_inclusive: 218_422_765,
            end_exclusive: Some(218_422_769),
        }),
    )
    .await
    .unwrap();

    assert_eq!(
        indexer.handler.liquidity_changes,
        vec![(
            TradeContext {
                trader: "blastnearlaunchpad.near".parse().unwrap(),
                block_height: 218422767,
                block_timestamp_nanosec: 1791073228897770058,
                transaction_id: "2hQ63675gGUZGJBFN3A8x1n3cdvCbGZDNcKyy59AJJFX"
                    .parse()
                    .unwrap(),
                receipt_id: "6fHpj8UPoxxc4N2JAcnN5iS2cLRb3uFYXsJyhfJpXgDk"
                    .parse()
                    .unwrap(),
            },
            LiquidityChange {
                pool: "REFDCL-neardoge.blastnearlaunchpad.near|wrap.near|10000".to_owned(),
                kind: LiquidityChangeKind::Add,
                token_a: "neardoge.blastnearlaunchpad.near".parse().unwrap(),
                amount_a: 799999999999999999999995202,
                token_b: "wrap.near".parse().unwrap(),
                amount_b: 0,
            }
        )]
    );
    assert_eq!(
        indexer.handler.liquidity_pool_events,
        vec![(
            indexer.handler.liquidity_changes[0].0.clone(),
            "REFDCL-neardoge.blastnearlaunchpad.near|wrap.near|10000".to_owned(),
            HashMap::from_iter([
                (
                    "neardoge.blastnearlaunchpad.near".parse().unwrap(),
                    799999999999999999999995202
                ),
                ("wrap.near".parse().unwrap(), 0),
            ])
        )]
    );
}

#[tokio::test]
async fn doesnt_detect_refdcl_fee_claims_as_liquidity_remove() {
    let mut indexer = TradeIndexer {
        handler: TestHandler::default(),
        is_testnet: false,
    };

    run_indexer(
        &mut indexer,
        FixtureBlocks,
        options(BlockRange::Range {
            start_inclusive: 218_422_810,
            end_exclusive: Some(218_422_814),
        }),
    )
    .await
    .unwrap();

    assert!(indexer.handler.liquidity_changes.is_empty());
    assert!(indexer.handler.liquidity_pool_events.is_empty());
}

#[tokio::test]
async fn detects_refdcl_liquidity_remove() {
    let mut indexer = TradeIndexer {
        handler: TestHandler::default(),
        is_testnet: false,
    };

    run_indexer(
        &mut indexer,
        FixtureBlocks,
        options(BlockRange::Range {
            start_inclusive: 218_404_295,
            end_exclusive: Some(218_404_299),
        }),
    )
    .await
    .unwrap();

    let context = TradeContext {
        trader: "1837d63fb97186e511371c4fb35d9feeec82f6556b183a413b4e6f2e6d2a9fa4"
            .parse()
            .unwrap(),
        block_height: 218404297,
        block_timestamp_nanosec: 1791062423330047579,
        transaction_id: "3VLhHonTrViMq1CLi8sd7FaPt3BPko2vvbXno4MjkSDU"
            .parse()
            .unwrap(),
        receipt_id: "3NPYgpK5Ean6LFhh4SRuw5ujwHejPHuGGAEVCcuPT9gq"
            .parse()
            .unwrap(),
    };
    assert_eq!(
        indexer.handler.liquidity_changes,
        vec![
            (
                context.clone(),
                LiquidityChange {
                    pool: "REFDCL-wif.dogwifnearhat.near|wrap.near|100".to_owned(),
                    kind: LiquidityChangeKind::Remove,
                    token_a: "wif.dogwifnearhat.near".parse().unwrap(),
                    amount_a: 53088858398723387736317624,
                    token_b: "wrap.near".parse().unwrap(),
                    amount_b: 21808127405011745018483663,
                }
            ),
            (
                context.clone(),
                LiquidityChange {
                    pool: "REFDCL-wif.dogwifnearhat.near|wrap.near|100".to_owned(),
                    kind: LiquidityChangeKind::Remove,
                    token_a: "wif.dogwifnearhat.near".parse().unwrap(),
                    amount_a: 939999999999999999999995622,
                    token_b: "wrap.near".parse().unwrap(),
                    amount_b: 0,
                }
            ),
        ]
    );
    assert_eq!(
        indexer.handler.liquidity_pool_events,
        vec![
            (
                context.clone(),
                "REFDCL-wif.dogwifnearhat.near|wrap.near|100".to_owned(),
                HashMap::from_iter([
                    (
                        "wif.dogwifnearhat.near".parse().unwrap(),
                        -53088858398723387736317624
                    ),
                    ("wrap.near".parse().unwrap(), -21808127405011745018483663),
                ])
            ),
            (
                context,
                "REFDCL-wif.dogwifnearhat.near|wrap.near|100".to_owned(),
                HashMap::from_iter([
                    (
                        "wif.dogwifnearhat.near".parse().unwrap(),
                        -939999999999999999999995622
                    ),
                    ("wrap.near".parse().unwrap(), 0),
                ])
            ),
        ]
    );
}

#[tokio::test]
async fn doesnt_detect_refdcl_limit_orders_as_trades() {
    let mut indexer = TradeIndexer {
        handler: TestHandler::default(),
        is_testnet: false,
    };

    run_indexer(
        &mut indexer,
        FixtureBlocks,
        options(BlockRange::Range {
            start_inclusive: 219_513_928,
            end_exclusive: Some(219_513_933),
        }),
    )
    .await
    .unwrap();

    let trader = "rhealover.near".parse::<AccountId>().unwrap();
    assert_eq!(indexer.handler.pool_swaps.get(&trader), None);
    assert_eq!(indexer.handler.balance_change_swaps.get(&trader), None);
}

#[tokio::test]
async fn detects_intear_plach_launch_buys_as_the_dev() {
    let mut indexer = TradeIndexer {
        handler: TestHandler::default(),
        is_testnet: false,
    };

    run_indexer(
        &mut indexer,
        FixtureBlocks,
        options(BlockRange::Range {
            start_inclusive: 219_301_500,
            end_exclusive: Some(219_301_511),
        }),
    )
    .await
    .unwrap();

    let context = TradeContext {
        trader: "skipkon.near".parse().unwrap(),
        block_height: 219301507,
        block_timestamp_nanosec: 1791590831111666828,
        transaction_id: "BiA1v9xGeR6X4otsuGL3CtsfaH9MmczJndXEjiTWvBzP"
            .parse()
            .unwrap(),
        receipt_id: "Gqmb5CrGoYCWxUFMwpzqRsZD2ncLtSs4qLVCLFyrxMhK"
            .parse()
            .unwrap(),
    };
    let swap = RawPoolSwap {
        pool: "INTEARPLACH-260".to_owned(),
        token_in: "near".parse().unwrap(),
        token_out: "nero-1.launch-v2.intear.near".parse().unwrap(),
        amount_in: 1000000000000000000000000,
        amount_out: 3245432870573412967378216526988,
        referrer: None,
    };
    assert_eq!(
        indexer
            .handler
            .pool_swaps
            .get(&"launch-v2.intear.near".parse::<AccountId>().unwrap()),
        None
    );
    assert_eq!(
        *indexer
            .handler
            .pool_swaps
            .get(&"skipkon.near".parse::<AccountId>().unwrap())
            .unwrap(),
        vec![(swap.clone(), context.clone())]
    );
    assert_eq!(
        *indexer
            .handler
            .balance_change_swaps
            .get(&"skipkon.near".parse::<AccountId>().unwrap())
            .unwrap(),
        vec![(
            BalanceChangeSwap {
                balance_changes: HashMap::from_iter([
                    ("near".parse().unwrap(), -1000000000000000000000000),
                    (
                        "nero-1.launch-v2.intear.near".parse().unwrap(),
                        3245432870573412967378216526988
                    ),
                ]),
                pool_swaps: vec![swap],
            },
            context,
            None
        )]
    );
}

#[tokio::test]
async fn detects_aggregatedex_referrer() {
    let mut indexer = TradeIndexer {
        handler: TestHandler::default(),
        is_testnet: false,
    };

    run_indexer(
        &mut indexer,
        FixtureBlocks,
        options(BlockRange::Range {
            start_inclusive: 219_924_060,
            end_exclusive: Some(219_924_073),
        }),
    )
    .await
    .unwrap();

    let context = TradeContext {
        trader: "drmlt.near".parse().unwrap(),
        block_height: 219924064,
        block_timestamp_nanosec: 1791972139427046421,
        transaction_id: "CeQh8e4xaHdFVBe4xW1UXNi6Z4VRdnVSwmhKcBou4LQA"
            .parse()
            .unwrap(),
        receipt_id: "1VvhwCt6oHChBLw8rQUD6QNGJrUWHcz4upUDq1DoZeU"
            .parse()
            .unwrap(),
    };
    let first_swap = RawPoolSwap {
        pool: "REFDCL-qtc.omft.near|yuvi-6c041e37.qlyphs.near|2000".to_owned(),
        token_in: "yuvi-6c041e37.qlyphs.near".parse().unwrap(),
        token_out: "qtc.omft.near".parse().unwrap(),
        amount_in: 21000,
        amount_out: 716316599150,
        referrer: Some("stardrof1.near".parse().unwrap()),
    };
    let second_swap = RawPoolSwap {
        pool: "REFDCL-qtc.omft.near|wrap.near|10000".to_owned(),
        token_in: "qtc.omft.near".parse().unwrap(),
        token_out: "wrap.near".parse().unwrap(),
        amount_in: 716316599150,
        amount_out: 17455168504293328338263287,
        referrer: Some("stardrof1.near".parse().unwrap()),
    };
    assert_eq!(
        *indexer
            .handler
            .pool_swaps
            .get(&"drmlt.near".parse::<AccountId>().unwrap())
            .unwrap(),
        vec![
            (first_swap.clone(), context.clone()),
            (second_swap.clone(), context.clone()),
        ]
    );
    assert_eq!(
        *indexer
            .handler
            .balance_change_swaps
            .get(&"drmlt.near".parse::<AccountId>().unwrap())
            .unwrap(),
        vec![(
            BalanceChangeSwap {
                balance_changes: HashMap::from_iter([
                    ("yuvi-6c041e37.qlyphs.near".parse().unwrap(), -21000),
                    ("wrap.near".parse().unwrap(), 17455168504293328338263287),
                ]),
                pool_swaps: vec![first_swap, second_swap],
            },
            context,
            Some("stardrof1.near".to_string()),
        )]
    );
}

#[tokio::test]
async fn detects_aggregatedex_app_fee_recipient_as_referrer() {
    // HOT Wallet swap, relayed by 0here.tg: app_fee_recipient intents.tg, no referral
    assert_aggregatedex_referrer(220_395_430, 220_395_450, "maxiapeclub.tg", "intents.tg").await;
    // Meteor swap: app_fee_recipient meteor-fees.near, and Rhea's onebot.near
    assert_aggregatedex_referrer(
        220_403_790,
        220_403_810,
        "nizamobel.near",
        "meteor-fees.near",
    )
    .await;
}

async fn assert_aggregatedex_referrer(
    start_inclusive: BlockHeight,
    end_exclusive: BlockHeight,
    trader: &str,
    referrer: &str,
) {
    let mut indexer = TradeIndexer {
        handler: TestHandler::default(),
        is_testnet: false,
    };

    run_indexer(
        &mut indexer,
        FixtureBlocks,
        options(BlockRange::Range {
            start_inclusive,
            end_exclusive: Some(end_exclusive),
        }),
    )
    .await
    .unwrap();

    let trader = trader.parse::<AccountId>().unwrap();
    let pool_swaps = indexer.handler.pool_swaps.get(&trader).unwrap();
    assert!(!pool_swaps.is_empty());
    assert!(
        pool_swaps
            .iter()
            .all(|(swap, _)| swap.referrer == Some(referrer.parse().unwrap()))
    );
    let balance_change_swaps = indexer.handler.balance_change_swaps.get(&trader).unwrap();
    assert!(!balance_change_swaps.is_empty());
    assert!(
        balance_change_swaps
            .iter()
            .all(|(_, _, swap_referrer)| swap_referrer.as_deref() == Some(referrer))
    );
}

#[tokio::test]
async fn detects_intear_plach_split_route_trades() {
    let mut indexer = TradeIndexer {
        handler: TestHandler::default(),
        is_testnet: false,
    };

    run_indexer(
        &mut indexer,
        FixtureBlocks,
        options(BlockRange::Range {
            start_inclusive: 220_224_540,
            end_exclusive: Some(220_224_543),
        }),
    )
    .await
    .unwrap();

    let trader = "2712cda686dfac2f59675241393d59264f0d4e0df93acd90a0ef05d59c393dd9"
        .parse::<AccountId>()
        .unwrap();
    let context = TradeContext {
        trader: trader.clone(),
        block_height: 220224542,
        block_timestamp_nanosec: 1792154701699439570,
        transaction_id: "Hsxe7ggh6DWGGFoBbbutKLTnzQKFxY3HEFrxfiGiLMt"
            .parse()
            .unwrap(),
        receipt_id: "44FpGN6bT4XH3g4UwbC4woMvVPv4Szu6QBFsX1KJXWxm"
            .parse()
            .unwrap(),
    };
    let swap = |pool: &str, token_in: &str, token_out: &str, amount_in, amount_out| RawPoolSwap {
        pool: pool.to_owned(),
        token_in: token_in.parse().unwrap(),
        token_out: token_out.parse().unwrap(),
        amount_in,
        amount_out,
        referrer: Some("wallet.intear.near".parse().unwrap()),
    };
    let usdc = "17208628f84f5d6ad33f0da3bbbeb27ffcb398eac501a31bd6ad2011e36133a1";
    let swaps = vec![
        swap(
            "INTEARPLACH-274",
            "near",
            "token.intear.near",
            273000000000000000000000000,
            63042234169674744155454111112,
        ),
        swap(
            "INTEARPLACH-85",
            "near",
            usdc,
            24000000000000000000000000,
            123870165,
        ),
        swap(
            "INTEARPLACH-278",
            usdc,
            "token.intear.near",
            123870165,
            5569620158544803717718412813,
        ),
        swap(
            "INTEARPLACH-22",
            "near",
            usdc,
            3000000000000000000000000,
            15566235,
        ),
        swap(
            "INTEARPLACH-278",
            usdc,
            "token.intear.near",
            15566235,
            680834965609734862580834349,
        ),
    ];
    assert_eq!(
        *indexer.handler.pool_swaps.get(&trader).unwrap(),
        swaps
            .iter()
            .map(|swap| (swap.clone(), context.clone()))
            .collect::<Vec<_>>()
    );
    assert_eq!(
        *indexer.handler.balance_change_swaps.get(&trader).unwrap(),
        vec![(
            BalanceChangeSwap {
                balance_changes: HashMap::from_iter([
                    ("near".parse().unwrap(), -300000000000000000000000000),
                    (
                        "token.intear.near".parse().unwrap(),
                        69292689293829282735753358274
                    ),
                ]),
                pool_swaps: swaps,
            },
            context,
            Some("wallet.intear.near".to_string())
        )]
    );
}

#[tokio::test]
async fn detects_intear_qoq_trades() {
    let mut indexer = TradeIndexer {
        handler: TestHandler::default(),
        is_testnet: false,
    };

    run_indexer(
        &mut indexer,
        FixtureBlocks,
        options(BlockRange::Range {
            start_inclusive: 223_607_488,
            end_exclusive: Some(223_607_493),
        }),
    )
    .await
    .unwrap();

    let swap = RawPoolSwap {
        pool: "INTEARQOQ-0".to_owned(),
        token_in: "near".parse().unwrap(),
        token_out: "17208628f84f5d6ad33f0da3bbbeb27ffcb398eac501a31bd6ad2011e36133a1"
            .parse()
            .unwrap(),
        amount_in: 1000000000000000000000000,
        amount_out: 3702635,
        referrer: Some("dex.intear.near".parse().unwrap()),
    };
    let context = TradeContext {
        trader: "slimedragon.near".parse().unwrap(),
        block_height: 223607491,
        block_timestamp_nanosec: 1794135923583386836,
        transaction_id: "9sdvNmX8S6xmLibP7i94ijv3mPFqVKs5KPkRyiXAoteb"
            .parse()
            .unwrap(),
        receipt_id: "HS733CrJehWPKZfS2Xha3BQtbaJn4V9aLq9RvbeiychU"
            .parse()
            .unwrap(),
    };
    assert_eq!(
        *indexer
            .handler
            .pool_swaps
            .get(&"slimedragon.near".parse::<AccountId>().unwrap())
            .unwrap(),
        vec![(swap.clone(), context.clone())]
    );
    assert_eq!(
        *indexer
            .handler
            .balance_change_swaps
            .get(&"slimedragon.near".parse::<AccountId>().unwrap())
            .unwrap(),
        vec![(
            BalanceChangeSwap {
                balance_changes: HashMap::from_iter([
                    ("near".parse().unwrap(), -1000000000000000000000000),
                    (
                        "17208628f84f5d6ad33f0da3bbbeb27ffcb398eac501a31bd6ad2011e36133a1"
                            .parse()
                            .unwrap(),
                        3702635
                    )
                ]),
                pool_swaps: vec![swap],
            },
            context,
            Some("dex.intear.near".to_owned())
        )]
    );
}

#[tokio::test]
async fn detects_intear_qoq_pool_state_changes() {
    let mut indexer = TradeIndexer {
        handler: TestHandler::default(),
        is_testnet: false,
    };

    run_indexer(
        &mut indexer,
        FixtureBlocks,
        options(BlockRange::Range {
            start_inclusive: 223_607_488,
            end_exclusive: Some(223_607_493),
        }),
    )
    .await
    .unwrap();

    assert!(indexer.handler.state_changes.contains(&PoolChangeEvent {
        pool_id: "INTEARQOQ-0".to_owned(),
        receipt_id: "HS733CrJehWPKZfS2Xha3BQtbaJn4V9aLq9RvbeiychU"
            .parse()
            .unwrap(),
        block_timestamp_nanosec: 1794135923583386836,
        block_height: 223607491,
        pool: PoolType::IntearQoq(IntearQoqPool {
            assets: (
                IntearAssetWithBalance {
                    asset_id: "near".parse().unwrap(),
                    balance: 20999500000000000000000000,
                },
                IntearAssetWithBalance {
                    asset_id:
                        "nep141:17208628f84f5d6ad33f0da3bbbeb27ffcb398eac501a31bd6ad2011e36133a1"
                            .parse()
                            .unwrap(),
                    balance: 70297365,
                },
            ),
            decimals: (24, 6),
            amplification: 30,
            rate_source: IntearQoqPoolRateSource::Oracle {
                key: "ed25519:7EK1MhudQrXZBZjvnvvcNXiQ2ByYBkXg8rUhbKL69CGo".to_owned(),
                last_price: 3710834106257699655,
            },
            fee: 500,
            total_shares: 1000000000000000000,
        }),
    }));
}

#[tokio::test]
async fn detects_intear_qoq_liquidity_add() {
    let mut indexer = TradeIndexer {
        handler: TestHandler::default(),
        is_testnet: false,
    };

    run_indexer(
        &mut indexer,
        FixtureBlocks,
        options(BlockRange::Range {
            start_inclusive: 223_603_883,
            end_exclusive: Some(223_603_887),
        }),
    )
    .await
    .unwrap();

    assert_eq!(
        indexer.handler.state_changes,
        vec![PoolChangeEvent {
            pool_id: "INTEARQOQ-0".to_owned(),
            receipt_id: "E2X4qLDPuPuC536aznfPQB1hwoqFKC7456yC8Hkqn96V"
                .parse()
                .unwrap(),
            block_timestamp_nanosec: 1794133871141609166,
            block_height: 223603884,
            pool: PoolType::IntearQoq(IntearQoqPool {
                assets: (
                    IntearAssetWithBalance {
                        asset_id: "near".parse().unwrap(),
                        balance: 20000000000000000000000000,
                    },
                    IntearAssetWithBalance {
                        asset_id:
                            "nep141:17208628f84f5d6ad33f0da3bbbeb27ffcb398eac501a31bd6ad2011e36133a1"
                                .parse()
                                .unwrap(),
                        balance: 74000000,
                    },
                ),
                decimals: (24, 6),
                amplification: 30,
                rate_source: IntearQoqPoolRateSource::Oracle {
                    key: "ed25519:7EK1MhudQrXZBZjvnvvcNXiQ2ByYBkXg8rUhbKL69CGo".to_owned(),
                    last_price: 0,
                },
                fee: 500,
                total_shares: 1000000000000000000,
            }),
        }]
    );

    assert_eq!(indexer.handler.liquidity_pool_events.len(), 1);
    let (context, pool_id, tokens) = &indexer.handler.liquidity_pool_events[0];
    assert_eq!(
        context.trader,
        "slimedragon.near".parse::<AccountId>().unwrap()
    );
    assert_eq!(pool_id, "INTEARQOQ-0");
    assert_eq!(
        tokens,
        &HashMap::from_iter([
            ("near".parse().unwrap(), 20000000000000000000000000),
            (
                "17208628f84f5d6ad33f0da3bbbeb27ffcb398eac501a31bd6ad2011e36133a1"
                    .parse()
                    .unwrap(),
                74000000
            ),
        ])
    );

    assert_eq!(indexer.handler.liquidity_changes.len(), 1);
    let (context, change) = &indexer.handler.liquidity_changes[0];
    assert_eq!(
        context.trader,
        "slimedragon.near".parse::<AccountId>().unwrap()
    );
    assert_eq!(change.pool, "INTEARQOQ-0");
    assert_eq!(change.kind, LiquidityChangeKind::Add);
    assert_eq!(
        (
            change.token_a.as_str(),
            change.amount_a,
            change.token_b.as_str(),
            change.amount_b
        ),
        (
            "near",
            20000000000000000000000000,
            "17208628f84f5d6ad33f0da3bbbeb27ffcb398eac501a31bd6ad2011e36133a1",
            74000000
        )
    );
}

/// Detects with only the receipts, as someone without the transaction trees would
#[derive(Default)]
struct ReceiptsOnlyIndexer {
    events: Vec<ReceiptEvent>,
}

#[async_trait]
impl Indexer for ReceiptsOnlyIndexer {
    type Error = String;

    async fn process_receipt(
        &mut self,
        receipt: &IndexerExecutionOutcomeWithReceipt,
        transaction: &TransactionTree,
        block: &StreamerMessage,
    ) -> Result<(), Self::Error> {
        let receipt = ExecutedReceipt {
            receipt: receipt.clone(),
            block_height: block.block.header.height,
            block_timestamp_nanosec: block.block.header.timestamp_nanosec as u128,
        };
        self.events.extend(receipt_events(
            &receipt,
            transaction.transaction.outcome.execution_outcome.id,
            None,
            false,
        ));
        Ok(())
    }
}

#[tokio::test]
async fn detects_direct_ref_trades_without_transaction_tree() {
    let mut indexer = ReceiptsOnlyIndexer::default();

    run_indexer(
        &mut indexer,
        FixtureBlocks,
        options(BlockRange::Range {
            start_inclusive: 176281650,
            end_exclusive: Some(176281660),
        }),
    )
    .await
    .unwrap();

    let trades = indexer
        .events
        .into_iter()
        .filter(|event| match event {
            ReceiptEvent::PoolSwap { context, .. }
            | ReceiptEvent::BalanceChangeSwap { context, .. } => {
                context.trader == "slimedragon.near"
            }
            ReceiptEvent::Liquidity { .. } | ReceiptEvent::PoolChange(_) => false,
        })
        .collect::<Vec<_>>();
    assert_eq!(
        trades,
        vec![
            ReceiptEvent::PoolSwap {
                context: TradeContext {
                    trader: "slimedragon.near".parse().unwrap(),
                    block_height: 176281654,
                    block_timestamp_nanosec: 1765398885775797408,
                    transaction_id: "DuwK7zJfaArmEvSZ29KsZhRAMyZ9GuMmXtE5BUX4vaHT"
                        .parse()
                        .unwrap(),
                    receipt_id: "B7pQmNfMQ8j6zBYRnzRsUoNw8mkPmDArWz8vff7X7TFS"
                        .parse()
                        .unwrap(),
                },
                swap: RawPoolSwap {
                    pool: "REF-5515".to_owned(),
                    token_in: "wrap.near".parse().unwrap(),
                    token_out: "17208628f84f5d6ad33f0da3bbbeb27ffcb398eac501a31bd6ad2011e36133a1"
                        .parse()
                        .unwrap(),
                    amount_in: 1000000000000000000000000,
                    amount_out: 1833478,
                    referrer: Some("dex-aggregator.intear.near".parse().unwrap()),
                },
            },
            ReceiptEvent::BalanceChangeSwap {
                context: TradeContext {
                    trader: "slimedragon.near".parse().unwrap(),
                    block_height: 176281654,
                    block_timestamp_nanosec: 1765398885775797408,
                    transaction_id: "DuwK7zJfaArmEvSZ29KsZhRAMyZ9GuMmXtE5BUX4vaHT"
                        .parse()
                        .unwrap(),
                    receipt_id: "B7pQmNfMQ8j6zBYRnzRsUoNw8mkPmDArWz8vff7X7TFS"
                        .parse()
                        .unwrap(),
                },
                balance_changes: BalanceChangeSwap::new(vec![RawPoolSwap {
                    pool: "REF-5515".to_owned(),
                    token_in: "wrap.near".parse().unwrap(),
                    token_out: "17208628f84f5d6ad33f0da3bbbeb27ffcb398eac501a31bd6ad2011e36133a1"
                        .parse()
                        .unwrap(),
                    amount_in: 1000000000000000000000000,
                    amount_out: 1833478,
                    referrer: Some("dex-aggregator.intear.near".parse().unwrap()),
                }])
                .unwrap(),
                referrer: Some("dex-aggregator.intear.near".to_string()),
            },
        ]
    );
}

#[tokio::test]
async fn detects_intear_referral_fees_as_paid_by_the_trader() {
    let mut indexer = TradeIndexer {
        handler: TestHandler::default(),
        is_testnet: false,
    };

    run_indexer(
        &mut indexer,
        FixtureBlocks,
        options(BlockRange::Range {
            start_inclusive: 223_703_358,
            end_exclusive: Some(223_703_364),
        }),
    )
    .await
    .unwrap();

    let [(balance_changes, context, referrer)] = indexer
        .handler
        .balance_change_swaps
        .get(&"vespera05.near".parse::<AccountId>().unwrap())
        .unwrap()
        .as_slice()
    else {
        panic!("Expected one trade of vespera05.near");
    };
    // The pools got 1399860000000000000000000000000, and wallet.intear.near and
    // dex-aggregator.intear.near got 112000000000000000000000000 and 28000000000000000000000000
    assert_eq!(
        *balance_changes,
        BalanceChangeSwap {
            balance_changes: HashMap::from_iter([
                (
                    "salty-1.launch-v2.intear.near".parse().unwrap(),
                    -1400000000000000000000000000000
                ),
                ("near".parse().unwrap(), 1561673786768158510659420),
            ]),
            pool_swaps: vec![
                RawPoolSwap {
                    pool: "INTEARPLACH-251".to_owned(),
                    token_in: "salty-1.launch-v2.intear.near".parse().unwrap(),
                    token_out: "token.intear.near".parse().unwrap(),
                    amount_in: 1259874000000000000000000000000,
                    amount_out: 458474816970186009136881522,
                    referrer: Some("wallet.intear.near".parse().unwrap()),
                },
                RawPoolSwap {
                    pool: "INTEARPLACH-274".to_owned(),
                    token_in: "token.intear.near".parse().unwrap(),
                    token_out: "near".parse().unwrap(),
                    amount_in: 458474816970186009136881522,
                    amount_out: 1402220029079473844168948,
                    referrer: Some("wallet.intear.near".parse().unwrap()),
                },
                RawPoolSwap {
                    pool: "INTEARPLACH-283".to_owned(),
                    token_in: "salty-1.launch-v2.intear.near".parse().unwrap(),
                    token_out: "token.intear.near".parse().unwrap(),
                    amount_in: 125987400000000000000000000000,
                    amount_out: 46896014161874135003763097,
                    referrer: Some("wallet.intear.near".parse().unwrap()),
                },
                RawPoolSwap {
                    pool: "INTEARPLACH-274".to_owned(),
                    token_in: "token.intear.near".parse().unwrap(),
                    token_out: "near".parse().unwrap(),
                    amount_in: 46896014161874135003763097,
                    amount_out: 143391731866064782057371,
                    referrer: Some("wallet.intear.near".parse().unwrap()),
                },
                RawPoolSwap {
                    pool: "INTEARPLACH-283".to_owned(),
                    token_in: "salty-1.launch-v2.intear.near".parse().unwrap(),
                    token_out: "token.intear.near".parse().unwrap(),
                    amount_in: 13998600000000000000000000000,
                    amount_out: 5094546783224082346990003,
                    referrer: Some("wallet.intear.near".parse().unwrap()),
                },
                RawPoolSwap {
                    pool: "INTEARPLACH-246".to_owned(),
                    token_in: "token.intear.near".parse().unwrap(),
                    token_out: "near".parse().unwrap(),
                    amount_in: 5094546783224082346990003,
                    amount_out: 16062025822619884433101,
                    referrer: Some("wallet.intear.near".parse().unwrap()),
                },
            ],
        }
    );
    assert_eq!(
        *context,
        TradeContext {
            trader: "vespera05.near".parse().unwrap(),
            block_height: 223703360,
            block_timestamp_nanosec: 1794190919852178610,
            transaction_id: "ChoEn29LyhXfv1Tt5Fd11G4pSAJr61kJadC46ucYjpCc"
                .parse()
                .unwrap(),
            receipt_id: "5wfZWDv5kch2PgvScArA9Qexb9ywuTqgD9eRv4MUSusW"
                .parse()
                .unwrap(),
        }
    );
    assert_eq!(referrer.as_deref(), Some("wallet.intear.near"));
}

#[tokio::test]
async fn detects_intear_quote_improvement_fees_as_paid_by_the_trader() {
    let mut indexer = TradeIndexer {
        handler: TestHandler::default(),
        is_testnet: false,
    };

    run_indexer(
        &mut indexer,
        FixtureBlocks,
        options(BlockRange::Range {
            start_inclusive: 225_311_275,
            end_exclusive: Some(225_311_281),
        }),
    )
    .await
    .unwrap();

    let [(balance_changes, context, referrer)] = indexer
        .handler
        .balance_change_swaps
        .get(&"intear.near".parse::<AccountId>().unwrap())
        .unwrap()
        .as_slice()
    else {
        panic!("Expected one trade of intear.near");
    };
    // The pool gave 29958178667008851343023733, and dex-frontend.intear.near got the
    // 278953044274886677805238 above the quote's 29679225622733964665218495
    assert_eq!(
        *balance_changes,
        BalanceChangeSwap {
            balance_changes: HashMap::from_iter([
                (
                    "token.intear.near".parse().unwrap(),
                    -8888000000000000000000000000
                ),
                ("near".parse().unwrap(), 29679225622733964665218495),
            ]),
            pool_swaps: vec![RawPoolSwap {
                pool: "INTEARPLACH-274".to_owned(),
                token_in: "token.intear.near".parse().unwrap(),
                token_out: "near".parse().unwrap(),
                amount_in: 8888000000000000000000000000,
                amount_out: 29958178667008851343023733,
                referrer: Some("dex.intear.near".parse().unwrap()),
            }],
        }
    );
    assert_eq!(
        *context,
        TradeContext {
            trader: "intear.near".parse().unwrap(),
            block_height: 225311277,
            block_timestamp_nanosec: 1795122438880526288,
            transaction_id: "62jaFSgqjLoZVd21vjG2xeJ6xV2pLmXbCX7uUxdGBQnt"
                .parse()
                .unwrap(),
            receipt_id: "4XbE1z1j5rtXmwDDaSJCSSLAv7ZeUL13ruhf97iPwAAg"
                .parse()
                .unwrap(),
        }
    );
    assert_eq!(referrer.as_deref(), Some("dex.intear.near"));
}
