import type { Request, Response, NextFunction } from "express";
import {
  databasePool,
  getBlockSyncClaimsView,
  getTransactionsPage,
  closeDatabasePool,
  testDatabaseConnection,
  getSyncStates,
  getAvailableTokens,
  getAvailableTokenIconSymbols,
  getTokenMetadata,
  getTokenIcon,
  getAddressSubgraph,
  getAddressConnections,
  getPrecomputedApiView,
  refreshTokenPrecomputedViews,
  findAddressPaths,
  getTopHolders,
  getFullTokenGraph,
  getAddressActivity,
  refreshTokenAnalyticsForDate,
  getTokenDailyMetrics,
  getTokenTopMovers,
  getTokenHealthAnalytics,
  getTokenFlowAnalytics,
  getTokenNetworkAnalytics,
  getWalletIntel,
  getLabeledNodes,
  searchTokenHolders,
  getWalletSummaries,
} from "../database";
import {
  type TokenPriceQuote,
  createTokenPriceService,
  parseCoinGeckoIds,
} from "../priceService";
import {
  type SaturnTradesResult,
  createSaturnTradesService,
  getRecentSaturnOnChainTrades,
  getSaturnOnChainListedTokens,
  parseSaturnPoolAddresses,
} from "../saturnTradesService";
import { apiConfig } from "../phantasma.config";
import { createPhantasmaRpcClient } from "../rpcClient";
import { cacheMiddleware, getCacheStats } from "../responseCache";

type CacheMiddleware = (
  cacheKey: string,
  ttlMs: number,
) => (
  request: Request,
  response: Response,
  next: NextFunction,
) => void | Promise<void>;

export type ApiServerDeps = {
  rpcClient: {
    getBlockHeight: () => Promise<number | string>;
    getAccount: (address: string) => Promise<unknown>;
  };
  cacheMiddlewareImpl: CacheMiddleware;
  closeDatabasePoolImpl: () => Promise<void>;
  testDatabaseConnectionImpl: () => Promise<unknown>;
  getSyncStatesImpl: () => Promise<unknown[]>;
  getBlockSyncClaimsViewImpl: typeof getBlockSyncClaimsView;
  getAvailableTokensImpl: () => Promise<string[]>;
  getTokenMetadataImpl: (tokenSymbol: string) => Promise<unknown>;
  getAddressSubgraphImpl: (
    tokenSymbol: string,
    address: string,
    depth: number,
    edgeLimit: number,
  ) => Promise<unknown>;
  getAddressConnectionsImpl: (
    tokenSymbol: string,
    address: string,
  ) => Promise<unknown[]>;
  getPrecomputedApiViewImpl: (
    viewKey: string,
  ) => Promise<Record<string, unknown> | null>;
  refreshTokenPrecomputedViewsImpl: (tokenSymbol: string) => Promise<void>;
  findAddressPathsImpl: typeof findAddressPaths;
  getTopHoldersImpl: (tokenSymbol: string, limit: number) => Promise<unknown>;
  getFullTokenGraphImpl: (
    tokenSymbol: string,
    options: { includeTopHoldersLimit: number; edgeLimit?: number },
  ) => Promise<unknown>;
  getTransactionsPageImpl: typeof getTransactionsPage;
  getAddressActivityImpl: typeof getAddressActivity;
  refreshTokenAnalyticsForDateImpl: (
    tokenSymbol: string,
    bucketDate?: Date,
  ) => Promise<void>;
  getTokenDailyMetricsImpl: (
    tokenSymbol: string,
    days: number,
  ) => Promise<unknown[]>;
  getTokenTopMoversImpl: (
    tokenSymbol: string,
    windowDays: number,
    limit: number,
  ) => Promise<unknown[]>;
  getTokenHealthAnalyticsImpl?: typeof getTokenHealthAnalytics;
  getTokenFlowAnalyticsImpl?: typeof getTokenFlowAnalytics;
  getTokenNetworkAnalyticsImpl?: typeof getTokenNetworkAnalytics;
  getWalletIntelImpl?: typeof getWalletIntel;
  getLabeledNodesImpl: (options: {
    tokenSymbol?: string;
    label?: string;
    labelType?: string;
    labelSource?: string;
    minConfidence?: number;
    maxConfidence?: number;
    updatedSince?: Date;
    windowDays?: number;
    page: number;
    pageSize: number;
  }) => Promise<unknown>;
  getTokenPriceImpl?: (tokenSymbol: string) => Promise<TokenPriceQuote>;
  getSaturnListedTokensImpl?: () => Promise<string[]>;
  getSaturnTradesImpl?: (options: {
    tokenSymbol?: string;
    limit?: number;
  }) => Promise<SaturnTradesResult>;
  getAvailableTokenIconSymbolsImpl?: () => Promise<string[]>;
  getTokenIconImpl?: (tokenSymbol: string) => Promise<string | null>;
  searchTokenHoldersImpl?: typeof searchTokenHolders;
  getWalletSummariesImpl?: typeof getWalletSummaries;
  getCacheStatsImpl?: typeof getCacheStats;
  getPoolStatsImpl?: () => {
    totalCount: number;
    idleCount: number;
    waitingCount: number;
  };
  rateLimitEnabled?: boolean;
};

export const tokenPriceService = createTokenPriceService({
  saturnxBaseUrl: apiConfig.priceSaturnxBaseUrl,
  saturnxNetwork: apiConfig.priceSaturnxNetwork,
  explorerTokensUrl: apiConfig.priceExplorerTokensUrl,
  coingeckoIds: parseCoinGeckoIds(apiConfig.priceCoingeckoIds),
  freshTtlMs: apiConfig.priceCacheTtlMs,
  staleMaxMs: apiConfig.priceStaleMaxMs,
  saturnListedTokensFallbackImpl: () =>
    getSaturnOnChainListedTokens({
      poolAddresses: parseSaturnPoolAddresses(process.env.SATURN_POOL_ADDRESSES),
    }),
});

export const saturnTradesService = createSaturnTradesService({
  saturnxBaseUrl: apiConfig.priceSaturnxBaseUrl,
  saturnxNetwork: apiConfig.priceSaturnxNetwork,
  onChainFallbackImpl: (opts) =>
    getRecentSaturnOnChainTrades({
      ...opts,
      poolAddresses: parseSaturnPoolAddresses(
        process.env.SATURN_POOL_ADDRESSES,
      ),
    }),
});

export const defaultDeps: ApiServerDeps = {
  rpcClient: createPhantasmaRpcClient(),
  cacheMiddlewareImpl: cacheMiddleware,
  closeDatabasePoolImpl: closeDatabasePool,
  testDatabaseConnectionImpl: testDatabaseConnection,
  getSyncStatesImpl: getSyncStates,
  getBlockSyncClaimsViewImpl: getBlockSyncClaimsView,
  getAvailableTokensImpl: getAvailableTokens,
  getTokenMetadataImpl: getTokenMetadata,
  getAddressSubgraphImpl: getAddressSubgraph,
  getAddressConnectionsImpl: getAddressConnections,
  getPrecomputedApiViewImpl: getPrecomputedApiView,
  refreshTokenPrecomputedViewsImpl: refreshTokenPrecomputedViews,
  findAddressPathsImpl: findAddressPaths,
  getTopHoldersImpl: getTopHolders,
  getFullTokenGraphImpl: getFullTokenGraph,
  getTransactionsPageImpl: getTransactionsPage,
  getAddressActivityImpl: getAddressActivity,
  refreshTokenAnalyticsForDateImpl: refreshTokenAnalyticsForDate,
  getTokenDailyMetricsImpl: getTokenDailyMetrics,
  getTokenTopMoversImpl: getTokenTopMovers,
  getTokenHealthAnalyticsImpl: getTokenHealthAnalytics,
  getTokenFlowAnalyticsImpl: getTokenFlowAnalytics,
  getTokenNetworkAnalyticsImpl: getTokenNetworkAnalytics,
  getWalletIntelImpl: getWalletIntel,
  getLabeledNodesImpl: getLabeledNodes,
  getTokenPriceImpl: tokenPriceService.getQuote,
  getSaturnListedTokensImpl: tokenPriceService.getSaturnListedTokens,
  getSaturnTradesImpl: saturnTradesService.getRecentTrades,
  getAvailableTokenIconSymbolsImpl: getAvailableTokenIconSymbols,
  getTokenIconImpl: getTokenIcon,
  searchTokenHoldersImpl: searchTokenHolders,
  getWalletSummariesImpl: getWalletSummaries,
  getCacheStatsImpl: getCacheStats,
  getPoolStatsImpl: () => ({
    totalCount: databasePool.totalCount,
    idleCount: databasePool.idleCount,
    waitingCount: databasePool.waitingCount,
  }),
};
