import type { Request, Response, Express } from "express";
import { ApiError } from "../http/apiError";
import { handleRouteError, sendSuccess } from "../http/responses";
import type { ApiServerDeps } from "../http/deps";
import {
  clampInt,
  isValidAddress,
  isValidTokenSymbol,
  readPositiveInt,
} from "../http/params";
import type {
  TokenDailyMetricsRecord,
  TokenHighlightItem,
  TokenTopMoverRecord,
} from "../phantasma.types";

function formatCompactAmount(value: number): string {
  const abs = Math.abs(value);
  const sign = value > 0 ? "+" : value < 0 ? "-" : "";
  if (abs >= 1_000_000) return `${sign}${(abs / 1_000_000).toFixed(2)}M`;
  if (abs >= 1_000) return `${sign}${(abs / 1_000).toFixed(1)}K`;
  if (abs >= 1) return `${sign}${abs.toFixed(1)}`;
  return `${sign}${abs.toFixed(3)}`;
}

function resolveMetricSpanDays(
  baselineDate: string | undefined,
  latestDate: string | undefined,
): number {
  if (!baselineDate || !latestDate) return 7;
  const baselineMs = Date.parse(`${String(baselineDate).slice(0, 10)}T00:00:00Z`);
  const latestMs = Date.parse(`${String(latestDate).slice(0, 10)}T00:00:00Z`);
  if (!Number.isFinite(baselineMs) || !Number.isFinite(latestMs)) return 7;
  const diffDays = Math.round((latestMs - baselineMs) / 86_400_000);
  return Number.isFinite(diffDays) && diffDays > 0 ? diffDays : 7;
}

export function registerAnalyticsRoutes(
  app: Express,
  deps: ApiServerDeps,
): void {
  app.post(
    "/analytics/tokens/:tokenSymbol/refresh",
    async (_request: Request, response: Response) => {
      try {
        throw new ApiError(
          403,
          "INVALID_REQUEST",
          "Analytics refresh via POST is disabled",
        );
      } catch (error: unknown) {
        handleRouteError(response, error);
      }
    },
  );

  app.get(
    "/analytics/tokens/:tokenSymbol/timeseries",
    (request: Request, response: Response, next) => {
      const tokenSymbol = String(request.params.tokenSymbol)
        .trim()
        .toUpperCase();
      const days = clampInt(
        readPositiveInt(
          request.query.days ? String(request.query.days) : undefined,
          90,
        ),
        1,
        3650,
      );
      const cacheKey = `analytics-timeseries:${tokenSymbol}:${days}`;
      deps.cacheMiddlewareImpl(cacheKey, 5 * 60 * 1000)(
        request,
        response,
        next,
      );
    },
    async (request: Request, response: Response) => {
      try {
        const tokenSymbol = String(request.params.tokenSymbol)
          .trim()
          .toUpperCase();
        if (!isValidTokenSymbol(tokenSymbol)) {
          throw new ApiError(
            400,
            "TOKEN_SYMBOL_INVALID",
            "tokenSymbol path parameter is invalid",
            { tokenSymbol },
          );
        }

        const days = clampInt(
          readPositiveInt(
            request.query.days ? String(request.query.days) : undefined,
            90,
          ),
          1,
          3650,
        );

        const items = await deps.getTokenDailyMetricsImpl(tokenSymbol, days);
        sendSuccess(request, response, { tokenSymbol, days, items });
      } catch (error: unknown) {
        handleRouteError(response, error);
      }
    },
  );

  app.get(
    "/precomputed/tokens/:tokenSymbol/overview",
    async (request: Request, response: Response) => {
      try {
        const tokenSymbol = String(request.params.tokenSymbol)
          .trim()
          .toUpperCase();
        if (!isValidTokenSymbol(tokenSymbol)) {
          throw new ApiError(
            400,
            "TOKEN_SYMBOL_INVALID",
            "tokenSymbol path parameter is invalid",
            { tokenSymbol },
          );
        }

        const viewKey = `token-overview:${tokenSymbol}`;
        let precomputed = await deps.getPrecomputedApiViewImpl(viewKey);
        if (!precomputed) {
          await deps.refreshTokenPrecomputedViewsImpl(tokenSymbol);
          precomputed = await deps.getPrecomputedApiViewImpl(viewKey);
        }

        sendSuccess(request, response, {
          tokenSymbol,
          source: precomputed ? "precomputed" : "generated",
          overview: precomputed,
        });
      } catch (error: unknown) {
        handleRouteError(response, error);
      }
    },
  );

  app.get(
    "/analytics/tokens/:tokenSymbol/top-movers",
    (request: Request, response: Response, next) => {
      const tokenSymbol = String(request.params.tokenSymbol)
        .trim()
        .toUpperCase();
      const windowDays = clampInt(
        readPositiveInt(
          request.query.windowDays
            ? String(request.query.windowDays)
            : undefined,
          7,
        ),
        1,
        365,
      );
      const limit = clampInt(
        readPositiveInt(
          request.query.limit ? String(request.query.limit) : undefined,
          20,
        ),
        1,
        200,
      );
      const cacheKey = `analytics-top-movers:${tokenSymbol}:${windowDays}:${limit}`;
      deps.cacheMiddlewareImpl(cacheKey, 2 * 60 * 1000)(
        request,
        response,
        next,
      );
    },
    async (request: Request, response: Response) => {
      try {
        const tokenSymbol = String(request.params.tokenSymbol)
          .trim()
          .toUpperCase();
        if (!isValidTokenSymbol(tokenSymbol)) {
          throw new ApiError(
            400,
            "TOKEN_SYMBOL_INVALID",
            "tokenSymbol path parameter is invalid",
            { tokenSymbol },
          );
        }

        const windowDays = clampInt(
          readPositiveInt(
            request.query.windowDays
              ? String(request.query.windowDays)
              : undefined,
            7,
          ),
          1,
          365,
        );
        const limit = clampInt(
          readPositiveInt(
            request.query.limit ? String(request.query.limit) : undefined,
            20,
          ),
          1,
          200,
        );

        const items = await deps.getTokenTopMoversImpl(
          tokenSymbol,
          windowDays,
          limit,
        );
        sendSuccess(request, response, {
          tokenSymbol,
          windowDays,
          limit,
          items,
        });
      } catch (error: unknown) {
        handleRouteError(response, error);
      }
    },
  );

  app.get(
    "/analytics/tokens/:tokenSymbol/health",
    (request: Request, response: Response, next) => {
      const tokenSymbol = String(request.params.tokenSymbol)
        .trim()
        .toUpperCase();
      const days = clampInt(
        readPositiveInt(
          request.query.days ? String(request.query.days) : undefined,
          30,
        ),
        1,
        365,
      );
      const cacheKey = `analytics-health:${tokenSymbol}:${days}`;
      deps.cacheMiddlewareImpl(cacheKey, 5 * 60 * 1000)(
        request,
        response,
        next,
      );
    },
    async (request: Request, response: Response) => {
      try {
        const tokenSymbol = String(request.params.tokenSymbol)
          .trim()
          .toUpperCase();
        if (!isValidTokenSymbol(tokenSymbol)) {
          throw new ApiError(
            400,
            "TOKEN_SYMBOL_INVALID",
            "tokenSymbol path parameter is invalid",
            { tokenSymbol },
          );
        }

        const days = clampInt(
          readPositiveInt(
            request.query.days ? String(request.query.days) : undefined,
            30,
          ),
          1,
          365,
        );
        const health = await (deps.getTokenHealthAnalyticsImpl
          ? deps.getTokenHealthAnalyticsImpl(tokenSymbol, days)
          : Promise.reject(
              new ApiError(
                503,
                "INTERNAL_ERROR",
                "Token health analytics handler is unavailable",
              ),
            ));
        sendSuccess(request, response, health);
      } catch (error: unknown) {
        handleRouteError(response, error);
      }
    },
  );

  app.get(
    "/analytics/tokens/:tokenSymbol/flows",
    (request: Request, response: Response, next) => {
      const tokenSymbol = String(request.params.tokenSymbol)
        .trim()
        .toUpperCase();
      const days = clampInt(
        readPositiveInt(
          request.query.days ? String(request.query.days) : undefined,
          30,
        ),
        1,
        365,
      );
      const limit = clampInt(
        readPositiveInt(
          request.query.limit ? String(request.query.limit) : undefined,
          30,
        ),
        5,
        100,
      );
      const cacheKey = `analytics-flows:${tokenSymbol}:${days}:${limit}`;
      deps.cacheMiddlewareImpl(cacheKey, 3 * 60 * 1000)(
        request,
        response,
        next,
      );
    },
    async (request: Request, response: Response) => {
      try {
        const tokenSymbol = String(request.params.tokenSymbol)
          .trim()
          .toUpperCase();
        if (!isValidTokenSymbol(tokenSymbol)) {
          throw new ApiError(
            400,
            "TOKEN_SYMBOL_INVALID",
            "tokenSymbol path parameter is invalid",
            { tokenSymbol },
          );
        }

        const days = clampInt(
          readPositiveInt(
            request.query.days ? String(request.query.days) : undefined,
            30,
          ),
          1,
          365,
        );
        const limit = clampInt(
          readPositiveInt(
            request.query.limit ? String(request.query.limit) : undefined,
            30,
          ),
          5,
          100,
        );
        const flows = await (deps.getTokenFlowAnalyticsImpl
          ? deps.getTokenFlowAnalyticsImpl(tokenSymbol, days, { limit })
          : Promise.reject(
              new ApiError(
                503,
                "INTERNAL_ERROR",
                "Token flow analytics handler is unavailable",
              ),
            ));
        sendSuccess(request, response, flows);
      } catch (error: unknown) {
        handleRouteError(response, error);
      }
    },
  );

  app.get(
    "/analytics/tokens/:tokenSymbol/network",
    (request: Request, response: Response, next) => {
      const tokenSymbol = String(request.params.tokenSymbol)
        .trim()
        .toUpperCase();
      const includeContracts = ["true", "1"].includes(
        String(request.query.includeContracts ?? "")
          .trim()
          .toLowerCase(),
      );
      const limit = clampInt(
        readPositiveInt(
          request.query.limit ? String(request.query.limit) : undefined,
          15,
        ),
        5,
        50,
      );
      const cacheKey = `analytics-network:${tokenSymbol}:${includeContracts ? "all" : "p2k"}:${limit}`;
      deps.cacheMiddlewareImpl(cacheKey, 5 * 60 * 1000)(
        request,
        response,
        next,
      );
    },
    async (request: Request, response: Response) => {
      try {
        const tokenSymbol = String(request.params.tokenSymbol)
          .trim()
          .toUpperCase();
        if (!isValidTokenSymbol(tokenSymbol)) {
          throw new ApiError(
            400,
            "TOKEN_SYMBOL_INVALID",
            "tokenSymbol path parameter is invalid",
            { tokenSymbol },
          );
        }

        const includeContracts = ["true", "1"].includes(
          String(request.query.includeContracts ?? "")
            .trim()
            .toLowerCase(),
        );
        const limit = clampInt(
          readPositiveInt(
            request.query.limit ? String(request.query.limit) : undefined,
            15,
          ),
          5,
          50,
        );

        const network = await (deps.getTokenNetworkAnalyticsImpl
          ? deps.getTokenNetworkAnalyticsImpl(tokenSymbol, {
              includeContracts,
              limit,
            })
          : Promise.reject(
              new ApiError(
                503,
                "INTERNAL_ERROR",
                "Token network analytics handler is unavailable",
              ),
            ));
        sendSuccess(request, response, network);
      } catch (error: unknown) {
        handleRouteError(response, error);
      }
    },
  );

  app.get(
    "/tokens/:tokenSymbol/wallet-intel/:address",
    (request: Request, response: Response, next) => {
      const tokenSymbol = String(request.params.tokenSymbol)
        .trim()
        .toUpperCase();
      const address = String(request.params.address ?? "").trim();
      const cacheKey = `wallet-intel:${tokenSymbol}:${address}`;
      deps.cacheMiddlewareImpl(cacheKey, 3 * 60 * 1000)(
        request,
        response,
        next,
      );
    },
    async (request: Request, response: Response) => {
      try {
        const tokenSymbol = String(request.params.tokenSymbol)
          .trim()
          .toUpperCase();
        if (!isValidTokenSymbol(tokenSymbol)) {
          throw new ApiError(
            400,
            "TOKEN_SYMBOL_INVALID",
            "tokenSymbol path parameter is invalid",
            { tokenSymbol },
          );
        }

        const address = String(request.params.address ?? "").trim();
        if (!isValidAddress(address)) {
          throw new ApiError(
            400,
            "ADDRESS_INVALID",
            "address path parameter is invalid",
            { address },
          );
        }

        const intel = await (deps.getWalletIntelImpl
          ? deps.getWalletIntelImpl(tokenSymbol, address)
          : Promise.reject(
              new ApiError(
                503,
                "INTERNAL_ERROR",
                "Wallet intel handler is unavailable",
              ),
            ));
        sendSuccess(request, response, intel);
      } catch (error: unknown) {
        handleRouteError(response, error);
      }
    },
  );

  app.get(
    "/analytics/tokens/:tokenSymbol/highlights",
    (request: Request, response: Response, next) => {
      const tokenSymbol = String(request.params.tokenSymbol)
        .trim()
        .toUpperCase();
      const cacheKey = `analytics-highlights:${tokenSymbol}`;
      deps.cacheMiddlewareImpl(cacheKey, 2 * 60 * 1000)(
        request,
        response,
        next,
      );
    },
    async (request: Request, response: Response) => {
      try {
        const tokenSymbol = String(request.params.tokenSymbol)
          .trim()
          .toUpperCase();
        if (!isValidTokenSymbol(tokenSymbol)) {
          throw new ApiError(
            400,
            "TOKEN_SYMBOL_INVALID",
            "tokenSymbol path parameter is invalid",
            { tokenSymbol },
          );
        }

        const [movers24hRaw, metricsRaw, metadata] = await Promise.all([
          deps.getTokenTopMoversImpl(tokenSymbol, 1, 20),
          deps.getTokenDailyMetricsImpl(tokenSymbol, 8),
          deps.getTokenMetadataImpl(tokenSymbol),
        ]);

        const movers24h = (
          Array.isArray(movers24hRaw) ? movers24hRaw : []
        ) as TokenTopMoverRecord[];
        const metrics = (
          Array.isArray(metricsRaw) ? metricsRaw : []
        ) as TokenDailyMetricsRecord[];

        const biggestInflow =
          movers24h
            .filter((mover) => Number(mover.deltaBalance) > 0)
            .sort((a, b) => Number(b.deltaBalance) - Number(a.deltaBalance))[0] ??
          null;
        const biggestOutflow =
          movers24h
            .filter((mover) => Number(mover.deltaBalance) < 0)
            .sort((a, b) => Number(a.deltaBalance) - Number(b.deltaBalance))[0] ??
          null;

        const latestMetric = metrics[metrics.length - 1] ?? null;
        const baselineMetric = metrics.length > 1 ? metrics[0] : null;
        const top10ShareCurrent = latestMetric
          ? Number(latestMetric.top10Share ?? 0)
          : null;
        const top10ShareDelta7d =
          latestMetric && baselineMetric
            ? Number(latestMetric.top10Share ?? 0) -
              Number(baselineMetric.top10Share ?? 0)
            : null;
        const activeWalletCount = latestMetric
          ? Number(latestMetric.activeWalletCount ?? 0)
          : null;

        const highlights: TokenHighlightItem[] = [];
        if (biggestInflow) {
          const identity =
            biggestInflow.label ||
            `${biggestInflow.address.slice(0, 6)}...${biggestInflow.address.slice(-4)}`;
          highlights.push({
            kind: "inflow",
            title: "Largest 24h accumulator",
            detail: `${identity} added ${formatCompactAmount(biggestInflow.deltaBalance)} ${tokenSymbol}`,
            address: biggestInflow.address,
          });
        }
        if (biggestOutflow) {
          const identity =
            biggestOutflow.label ||
            `${biggestOutflow.address.slice(0, 6)}...${biggestOutflow.address.slice(-4)}`;
          highlights.push({
            kind: "outflow",
            title: "Largest 24h outflow",
            detail: `${identity} moved ${formatCompactAmount(biggestOutflow.deltaBalance)} ${tokenSymbol}`,
            address: biggestOutflow.address,
          });
        }
        if (top10ShareCurrent !== null) {
          const spanDays = resolveMetricSpanDays(
            baselineMetric?.bucketDate,
            latestMetric?.bucketDate,
          );
          const deltaLabel =
            top10ShareDelta7d !== null
              ? ` (${top10ShareDelta7d >= 0 ? "+" : ""}${top10ShareDelta7d.toFixed(2)}% over ${spanDays}d)`
              : "";
          highlights.push({
            kind: "concentration",
            title: "Top 10 concentration",
            detail: `Top 10 wallets hold ${top10ShareCurrent.toFixed(1)}% of tracked supply${deltaLabel}`,
          });
        }

        const holderCount = Number(
          (metadata as { holderCount?: unknown } | null)?.holderCount ??
            latestMetric?.holderCount ??
            0,
        );

        sendSuccess(request, response, {
          tokenSymbol,
          holderCount: Number.isFinite(holderCount) ? holderCount : 0,
          activeWalletCount,
          top10ShareCurrent,
          top10ShareDelta7d,
          biggestInflow,
          biggestOutflow,
          highlights,
        });
      } catch (error: unknown) {
        handleRouteError(response, error);
      }
    },
  );
}
