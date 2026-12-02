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
  updatedAt: Date | null;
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
