import type { Event } from "phantasma-sdk-ts";

export const CHAIN_SYNC_TOKEN = "__chain__";

export type RequestCategory = "block" | "metadata";

export interface ParsedTransfer {
  eventIndex: number;
  txHash: string;
  blockHeight: number;
  timestamp: Date;
  tokenSymbol: string;
  chainName: string;
  fromAddress: string;
  toAddress: string;
  amount: string;
  metadata: Record<string, unknown>;
}

export interface ParsedTokenLedgerEvent {
  eventIndex: number;
  txHash: string;
  blockHeight: number;
  timestamp: Date;
  tokenSymbol: string;
  chainName: string;
  address: string;
  relatedAddress: string | null;
  eventKind: "burn" | "mint" | "gas_fee";
  amount: string;
  metadata: Record<string, unknown>;
}

export interface ParsedBalanceTouch {
  eventIndex: number;
  tokenSymbol: string;
  chainName: string;
  address: string;
  reason: "transfer" | "burn" | "mint" | "gas_fee";
}

export interface ParsedBlockResult {
  blockHeight: number;
  transferCount: number;
  tokenSymbols: string[];
  transfers: ParsedTransfer[];
  ledgerEvents: ParsedTokenLedgerEvent[];
  touchedNodePairs: Array<{ address: string; tokenSymbol: string }>;
}

export interface SyncStateRecord {
  tokenSymbol: string;
  lastBlockHeight: number;
  updatedAt: Date | null;
  metadata: Record<string, unknown> | null;
}

export interface GraphNodeRecord {
  address: string;
  tokenSymbol: string;
  balance: string | null;
  balanceNormalized: string | null;
  label: string | null;
  labelType?: string | null;
  labelSource?: string | null;
  labelConfidence?: number | null;
  metadata: Record<string, unknown> | null;
}

export interface GraphEdgeRecord {
  id: string;
  tokenSymbol: string;
  fromAddress: string;
  toAddress: string;
  amount: string | null;
  amountNormalized: string | null;
  txHash: string;
  eventIndex: number;
  metadata: Record<string, unknown> | null;
}

export interface AddressSubgraphResult {
  tokenSymbol: string;
  rootAddress: string;
  depth: number;
  nodes: GraphNodeRecord[];
  edges: GraphEdgeRecord[];
}

export interface PaginatedTransactionsResult {
  page: number;
  pageSize: number;
  total: number;
  nextCursor?: string | null;
  hasMore?: boolean;
  appliedFilters?: Record<string, unknown>;
  items: Array<Record<string, unknown>>;
}

export interface TopHolderRecord {
  address: string;
  tokenSymbol: string;
  netBalance: string;
}

export interface TopHoldersResult {
  tokenSymbol: string;
  limit: number;
  items: TopHolderRecord[];
}

export interface ActivityBucket {
  date: string;
  txCount: number;
  volume: number;
}

export interface AddressActivityResult {
  tokenSymbol: string;
  address: string;
  days: number;
  items: ActivityBucket[];
}

export interface TokenDailyMetricsRecord {
  tokenSymbol: string;
  bucketDate: string;
  holderCount: number;
  newHolderCount: number;
  lostHolderCount: number;
  activeWalletCount: number;
  transactionCount: number;
  transferVolume: number;
  currentSupply: number;
  top10Share: number;
  top50Share: number;
  topWalletShare: number;
  giniCoefficient: number;
  medianTransferAmount: number;
  avgTransferAmount: number;
  gasFeeCount?: number;
  gasFeeVolume?: number;
  mintedAmount?: number;
  burnedAmount?: number;
  netIssuance?: number;
  nakamotoCoefficient?: number;
  hhiIndex?: number;
  updatedAt: Date | null;
}

export interface TokenIssuanceDayRecord {
  bucketDate: string;
  mintedAmount: number;
  burnedAmount: number;
  netIssuance: number;
  mintCount: number;
  burnCount: number;
}

export type TokenHolderBandKey =
  | "shrimp"
  | "fish"
  | "dolphin"
  | "shark"
  | "whale";

export interface TokenHolderBandRecord {
  band: TokenHolderBandKey;
  label: string;
  rangeLabel: string;
  holderCount: number;
  totalBalance: number;
  supplySharePct: number;
}

export type TokenDormancyBandKey =
  | "active_30d"
  | "dormant_30_90d"
  | "dormant_90_180d"
  | "dormant_180_365d"
  | "dormant_365d_plus";

export interface TokenDormancyBandRecord {
  band: TokenDormancyBandKey;
  label: string;
  holderCount: number;
  totalBalance: number;
  supplySharePct: number;
}

export interface TokenVelocityDayRecord {
  bucketDate: string;
  transferVolume: number;
  supply: number;
  velocityPct: number;
  transactionCount: number;
}

export interface TokenHealthAnalyticsRecord {
  tokenSymbol: string;
  days: number;
  trackedSupply: number;
  currentSupply: number;
  untrackedSupply: number;
  supplyCoveragePct: number;
  holderCount: number;
  concentration: {
    nakamotoCoefficient: number | null;
    nakamotoTrackedCoefficient: number;
    supplyBasis: "current_supply" | "tracked_supply";
    hhiIndex: number;
    hhiTier: "low" | "moderate" | "high";
    giniCoefficient: number;
    top10Share: number;
    top50Share: number;
    topWalletShare: number;
  };
  issuance: {
    totalMinted: number;
    totalBurned: number;
    netIssuance: number;
    daily: TokenIssuanceDayRecord[];
  };
  holderBands: TokenHolderBandRecord[];
  dormancy: {
    activeSupplyPct: number;
    dormant90dPlusPct: number;
    bands: TokenDormancyBandRecord[];
  };
  velocity: {
    periodVolume: number;
    periodTurnoverPct: number;
    annualizedVelocity: number;
    avgDailyVelocityPct: number;
    daily: TokenVelocityDayRecord[];
  };
  computedAt: string;
}

export interface TokenDexFlowDayRecord {
  bucketDate: string;
  buyVolume: number;
  sellVolume: number;
  netFlow: number;
  buyCount: number;
  sellCount: number;
  uniqueSwappers: number;
}

export interface TokenExchangeFlowDayRecord {
  bucketDate: string;
  inflowVolume: number;
  outflowVolume: number;
  netFlow: number;
  inflowCount: number;
  outflowCount: number;
}

export interface TokenFlowEntityRecord {
  address: string;
  label: string;
  labelType: string | null;
  category: "dex_pool" | "exchange";
  inflowVolume: number;
  outflowVolume: number;
  netFlow: number;
  txCount: number;
  currentBalance: number;
}

export type TokenWhaleTransferCategory =
  | "dex_buy"
  | "dex_sell"
  | "exchange_inflow"
  | "exchange_outflow"
  | "whale_transfer";

export interface TokenWhaleTransferRecord {
  txHash: string;
  eventIndex: number;
  timestamp: string;
  fromAddress: string;
  fromLabel: string | null;
  fromLabelType: string | null;
  toAddress: string;
  toLabel: string | null;
  toLabelType: string | null;
  amount: number;
  shareOfSupplyPct: number;
  category: TokenWhaleTransferCategory;
}

export interface TokenFlowAnalyticsRecord {
  tokenSymbol: string;
  days: number;
  trackedSupply: number;
  whaleThresholdAmount: number;
  whaleThresholdPct: number;
  dex: {
    poolAddresses: string[];
    totalBuyVolume: number;
    totalSellVolume: number;
    netFlow: number;
    totalBuyCount: number;
    totalSellCount: number;
    uniqueSwappers: number;
    daily: TokenDexFlowDayRecord[];
  };
  exchange: {
    trackedEntityCount: number;
    totalInflowVolume: number;
    totalOutflowVolume: number;
    netFlow: number;
    totalInflowCount: number;
    totalOutflowCount: number;
    daily: TokenExchangeFlowDayRecord[];
  };
  entities: TokenFlowEntityRecord[];
  whaleTransfers: TokenWhaleTransferRecord[];
  computedAt: string;
}

export interface TokenTopMoverRecord {
  tokenSymbol: string;
  address: string;
  label?: string | null;
  labelType?: string | null;
  labelSource?: string | null;
  labelConfidence?: number | null;
  latestDate: string;
  baselineDate: string;
  latestBalance: number;
  baselineBalance: number;
  deltaBalance: number;
  deltaPct: number | null;
}

export interface HolderSearchItem {
  address: string;
  tokenSymbol: string;
  label: string | null;
  labelType: string | null;
  balanceNormalized: string | null;
}

export interface WalletSummaryItem {
  address: string;
  tokenSymbol: string;
  label: string | null;
  labelType: string | null;
  balanceNormalized: string;
  sharePct: number;
  deltaBalance: number | null;
  deltaPct: number | null;
}

export interface TokenHighlightItem {
  kind: "inflow" | "outflow" | "concentration" | "activity";
  title: string;
  detail: string;
  address?: string | null;
}

export interface TokenMetadataRecord {
  tokenSymbol: string;
  name: string | null;
  decimals: number;
  holderCount: number;
  currentSupplyRaw: string;
  currentSupplyNormalized: string;
  maxSupplyRaw: string | null;
  maxSupplyNormalized: string | null;
  flags: Record<string, unknown> | null;
  iconUrl?: string | null;
  metadata: Record<string, unknown> | null;
  updatedAt: Date | null;
}

export interface TokenMetadataUpsertInput {
  tokenSymbol: string;
  name: string | null;
  decimals: number;
  currentSupplyRaw: string;
  currentSupplyNormalized: string;
  maxSupplyRaw: string | null;
  maxSupplyNormalized: string | null;
  flags: Record<string, unknown> | null;
  metadata: Record<string, unknown> | null;
}

export interface TokenEventMatch {
  event: Event;
  eventIndex: number;
  symbol: string;
  value: string;
  chainName: string;
}

export interface TokenOverlapPairRecord {
  tokenSymbol: string;
  sharedHolders: number;
  otherTokenHolders: number;
  baseOverlapPct: number;
  jaccardPct: number;
  sharedBaseBalance: number;
  sharedBaseSupplyPct: number;
}

export interface TokenMultiTokenWhaleRecord {
  address: string;
  label: string | null;
  labelType: string | null;
  baseBalance: number;
  baseSharePct: number;
  tokenCount: number;
  otherTokens: Array<{ tokenSymbol: string; balance: number }>;
}

export interface TokenCentralityNodeRecord {
  address: string;
  label: string | null;
  labelType: string | null;
  balance: number;
  degree: number;
  totalVolume: number;
  twoHopReach: number;
  pageRankScore: number;
  centralityScore: number;
  rank: number;
}

export interface TokenLabelTransitionRecord {
  id: string;
  address: string;
  previousLabel: string | null;
  previousLabelType: string | null;
  newLabel: string | null;
  newLabelType: string | null;
  labelSource: string | null;
  labelConfidence: number | null;
  changedAt: string;
}

export interface TokenNetworkAnalyticsRecord {
  tokenSymbol: string;
  includeContracts: boolean;
  baseHolderCount: number;
  multiTokenHolderCount: number;
  multiTokenSharePct: number;
  overlapPairs: TokenOverlapPairRecord[];
  smartMoneyHolders: TokenMultiTokenWhaleRecord[];
  centrality: {
    totalConnectedNodes: number;
    topNodes: TokenCentralityNodeRecord[];
  };
  labelTransitions: TokenLabelTransitionRecord[];
  computedAt: string;
}

export interface WalletPortfolioHoldingRecord {
  tokenSymbol: string;
  balance: number;
  sharePct: number;
  label: string | null;
  labelType: string | null;
  isCurrentToken: boolean;
}

export interface WalletIntelRecord {
  tokenSymbol: string;
  address: string;
  holdings: WalletPortfolioHoldingRecord[];
  centrality: {
    rank: number | null;
    totalConnectedNodes: number;
    centralityScore: number;
    degree: number;
    totalVolume: number;
    twoHopReach: number;
  } | null;
  labelHistory: TokenLabelTransitionRecord[];
  computedAt: string;
}
