import type { Request, Response, Express } from "express";
import { apiConfig } from "../phantasma.config";
import {
  clampInt,
  isValidAddress,
  isValidTokenSymbol,
  readOptionalIsoDate,
  readOptionalNumber,
  readPageNumber,
  readPositiveInt,
  readStringList,
} from "../http/params";
import { ApiError } from "../http/apiError";
import { handleRouteError, sendSuccess } from "../http/responses";
import { defaultDeps, type ApiServerDeps } from "../http/deps";

export function registerListRoutes(app: Express, deps: ApiServerDeps): void {
  app.get("/transactions", async (request: Request, response: Response) => {
    try {
      const tokenSymbol = request.query.token
        ? String(request.query.token).trim()
        : undefined;
      const address = request.query.address
        ? String(request.query.address).trim()
        : undefined;

      if (tokenSymbol && !isValidTokenSymbol(tokenSymbol)) {
        throw new ApiError(
          400,
          "TOKEN_SYMBOL_INVALID",
          "token query parameter is invalid",
          {
            tokenSymbol,
          },
        );
      }
      if (address && !isValidAddress(address)) {
        throw new ApiError(
          400,
          "ADDRESS_INVALID",
          "address query parameter is invalid",
          {
            address,
          },
        );
      }

      const pageSize = readPositiveInt(
        String(request.query.pageSize ?? ""),
        apiConfig.transactionPageSizeDefault,
      );
      const clampedPageSize = clampInt(
        pageSize,
        1,
        apiConfig.transactionPageSizeMax,
      );
      const page = readPageNumber(request.query.page, clampedPageSize);
      const directionRaw = String(request.query.dir ?? "")
        .trim()
        .toLowerCase();
      const direction =
        directionRaw === "from" || directionRaw === "to"
          ? directionRaw
          : undefined;
      const counterparty = request.query.counterparty
        ? String(request.query.counterparty).trim()
        : undefined;
      const eventKindRaw = String(request.query.eventKind ?? "")
        .trim()
        .toLowerCase();
      let eventKind: "transfer" | "mint" | "burn" | "gas_fee" | undefined;
      if (eventKindRaw && eventKindRaw !== "all") {
        if (
          eventKindRaw === "transfer" ||
          eventKindRaw === "mint" ||
          eventKindRaw === "burn" ||
          eventKindRaw === "gas_fee"
        ) {
          eventKind = eventKindRaw;
        } else {
          throw new ApiError(
            400,
            "EVENT_KIND_INVALID",
            "eventKind query parameter must be transfer, mint, burn, gas_fee, or all",
            { eventKind: request.query.eventKind },
          );
        }
      }
      const includeGasFeesRaw = String(request.query.includeGasFees ?? "")
        .trim()
        .toLowerCase();
      const includeGasFees =
        includeGasFeesRaw === "true" || includeGasFeesRaw === "1";
      const startTime = readOptionalIsoDate(
        request.query.startTime ? String(request.query.startTime) : undefined,
      );
      const endTime = readOptionalIsoDate(
        request.query.endTime ? String(request.query.endTime) : undefined,
      );
      const minAmount = readOptionalNumber(
        request.query.minAmount ? String(request.query.minAmount) : undefined,
      );
      const maxAmount = readOptionalNumber(
        request.query.maxAmount ? String(request.query.maxAmount) : undefined,
      );
      const minUsd = readOptionalNumber(
        request.query.minUsd ? String(request.query.minUsd) : undefined,
      );
      const maxUsd = readOptionalNumber(
        request.query.maxUsd ? String(request.query.maxUsd) : undefined,
      );
      const usdRateNow = readOptionalNumber(
        request.query.usdRateNow ? String(request.query.usdRateNow) : undefined,
      );
      const sortByRaw = String(request.query.sortBy ?? "")
        .trim()
        .toLowerCase();
      const sortBy =
        sortByRaw === "amount" || sortByRaw === "usd" || sortByRaw === "time"
          ? sortByRaw
          : undefined;
      const sortDirRaw = String(request.query.sortDir ?? "")
        .trim()
        .toLowerCase();
      const sortDir =
        sortDirRaw === "asc" || sortDirRaw === "desc" ? sortDirRaw : undefined;
      const fromBlock = request.query.fromBlock
        ? readPositiveInt(String(request.query.fromBlock), 0)
        : undefined;
      const toBlock = request.query.toBlock
        ? readPositiveInt(String(request.query.toBlock), 0)
        : undefined;
      const cursor = request.query.cursor
        ? String(request.query.cursor).trim()
        : undefined;

      if (
        (minAmount !== undefined &&
          maxAmount !== undefined &&
          minAmount > maxAmount) ||
        (minUsd !== undefined && maxUsd !== undefined && minUsd > maxUsd) ||
        (startTime !== undefined &&
          endTime !== undefined &&
          startTime.getTime() > endTime.getTime()) ||
        (fromBlock !== undefined && toBlock !== undefined && fromBlock > toBlock)
      ) {
        throw new ApiError(
          400,
          "FILTER_RANGE_INVALID",
          "Filter minimum bound cannot exceed maximum bound",
          {
            minAmount: minAmount ?? null,
            maxAmount: maxAmount ?? null,
            minUsd: minUsd ?? null,
            maxUsd: maxUsd ?? null,
            startTime: startTime?.toISOString() ?? null,
            endTime: endTime?.toISOString() ?? null,
            fromBlock: fromBlock ?? null,
            toBlock: toBlock ?? null,
          },
        );
      }

      const result = await deps.getTransactionsPageImpl({
        tokenSymbol,
        address,
        fromBlock,
        toBlock,
        direction,
        counterparty,
        eventKind,
        includeGasFees,
        startTime,
        endTime,
        minAmount,
        maxAmount,
        minUsd,
        maxUsd,
        usdRateNow,
        sortBy,
        sortDir,
        page,
        pageSize: clampedPageSize,
        cursor,
      });

      sendSuccess(request, response, result, {
        pagination: {
          page,
          pageSize: clampedPageSize,
          total: Number(result?.total ?? 0),
          ...(result?.nextCursor !== undefined
            ? { nextCursor: result.nextCursor }
            : {}),
          ...(result?.hasMore !== undefined ? { hasMore: result.hasMore } : {}),
        },
      });
    } catch (error: unknown) {
      handleRouteError(response, error);
    }
  });

  app.get("/labels/nodes", async (request: Request, response: Response) => {
    try {
      const tokenSymbol = request.query.tokenSymbol
        ? String(request.query.tokenSymbol).trim()
        : undefined;
      const label = request.query.label
        ? String(request.query.label).trim()
        : undefined;
      const labelType = request.query.labelType
        ? String(request.query.labelType).trim()
        : undefined;
      const labelSource = request.query.labelSource
        ? String(request.query.labelSource).trim()
        : undefined;
      const minConfidence = readOptionalNumber(
        request.query.minConfidence
          ? String(request.query.minConfidence)
          : undefined,
      );
      const maxConfidence = readOptionalNumber(
        request.query.maxConfidence
          ? String(request.query.maxConfidence)
          : undefined,
      );
      const updatedSince = readOptionalIsoDate(
        request.query.updatedSince
          ? String(request.query.updatedSince)
          : undefined,
      );
      const windowDays = readPositiveInt(
        request.query.windowDays ? String(request.query.windowDays) : undefined,
        30,
      );
      const pageSize = clampInt(
        readPositiveInt(String(request.query.pageSize ?? ""), 50),
        1,
        apiConfig.transactionPageSizeMax,
      );
      const excludeNormalRaw = String(request.query.excludeNormal ?? "")
        .trim()
        .toLowerCase();
      const excludeNormal =
        excludeNormalRaw === "true" || excludeNormalRaw === "1"
          ? true
          : undefined;
      const page = readPageNumber(request.query.page, pageSize);

      if (tokenSymbol && !isValidTokenSymbol(tokenSymbol)) {
        throw new ApiError(
          400,
          "TOKEN_SYMBOL_INVALID",
          "tokenSymbol query parameter is invalid",
          { tokenSymbol },
        );
      }

      if (
        minConfidence !== undefined &&
        (minConfidence < 0 || minConfidence > 1)
      ) {
        throw new ApiError(
          400,
          "INVALID_REQUEST",
          "minConfidence must be between 0 and 1",
          { minConfidence },
        );
      }

      if (
        maxConfidence !== undefined &&
        (maxConfidence < 0 || maxConfidence > 1)
      ) {
        throw new ApiError(
          400,
          "INVALID_REQUEST",
          "maxConfidence must be between 0 and 1",
          { maxConfidence },
        );
      }

      if (
        minConfidence !== undefined &&
        maxConfidence !== undefined &&
        minConfidence > maxConfidence
      ) {
        throw new ApiError(
          400,
          "INVALID_REQUEST",
          "minConfidence cannot exceed maxConfidence",
          { minConfidence, maxConfidence },
        );
      }

      const result = await deps.getLabeledNodesImpl({
        tokenSymbol,
        label,
        labelType,
        labelSource,
        minConfidence,
        maxConfidence,
        updatedSince,
        windowDays,
        ...(excludeNormal !== undefined ? { excludeNormal } : {}),
        page,
        pageSize,
      });

      sendSuccess(request, response, result, {
        pagination: {
          page,
          pageSize,
          total: Number((result as { total?: number })?.total ?? 0),
        },
      });
    } catch (error: unknown) {
      handleRouteError(response, error);
    }
  });

  app.get(
    "/search",
    (request: Request, response: Response, next) => {
      const tokenSymbol = String(request.query.token ?? "")
        .trim()
        .toUpperCase();
      const query = String(request.query.q ?? "")
        .trim()
        .toLowerCase();
      const limit = clampInt(
        readPositiveInt(String(request.query.limit ?? ""), 10),
        1,
        25,
      );
      const cacheKey = `search-holders:${tokenSymbol}:${query}:${limit}`;
      deps.cacheMiddlewareImpl(cacheKey, 30_000)(request, response, next);
    },
    async (request: Request, response: Response) => {
      try {
        const tokenSymbol = String(request.query.token ?? "")
          .trim()
          .toUpperCase();
        const query = String(request.query.q ?? "").trim();
        const limit = clampInt(
          readPositiveInt(String(request.query.limit ?? ""), 10),
          1,
          25,
        );

        if (!tokenSymbol) {
          throw new ApiError(
            400,
            "INVALID_REQUEST",
            "token query parameter is required",
            { query: "token" },
          );
        }
        if (!isValidTokenSymbol(tokenSymbol)) {
          throw new ApiError(
            400,
            "TOKEN_SYMBOL_INVALID",
            "token query parameter is invalid",
            { tokenSymbol },
          );
        }
        if (query.length < 2 || query.length > 128) {
          throw new ApiError(
            400,
            "INVALID_REQUEST",
            "q query parameter must be between 2 and 128 characters",
            { queryLength: query.length },
          );
        }

        const searchImpl =
          deps.searchTokenHoldersImpl ?? defaultDeps.searchTokenHoldersImpl!;
        const items = await searchImpl({
          tokenSymbol,
          query,
          limit,
        });

        sendSuccess(request, response, {
          tokenSymbol,
          query,
          limit,
          items,
        });
      } catch (error: unknown) {
        handleRouteError(response, error);
      }
    },
  );

  app.get(
    "/wallets/summary",
    (request: Request, response: Response, next) => {
      const tokenSymbol = String(request.query.token ?? "")
        .trim()
        .toUpperCase();
      const addresses = [
        ...new Set(
          readStringList(
            request.query.addresses ? String(request.query.addresses) : undefined,
          ),
        ),
      ].slice(0, 25);
      const windowDays = clampInt(
        readPositiveInt(String(request.query.windowDays ?? ""), 7),
        1,
        365,
      );
      const cacheKey = `wallets-summary:${tokenSymbol}:${addresses.join(",")}:${windowDays}`;
      deps.cacheMiddlewareImpl(cacheKey, 30_000)(request, response, next);
    },
    async (request: Request, response: Response) => {
      try {
        const tokenSymbol = String(request.query.token ?? "")
          .trim()
          .toUpperCase();
        const addresses = [
          ...new Set(
            readStringList(
              request.query.addresses
                ? String(request.query.addresses)
                : undefined,
            ),
          ),
        ];
        const windowDays = clampInt(
          readPositiveInt(String(request.query.windowDays ?? ""), 7),
          1,
          365,
        );

        if (!tokenSymbol) {
          throw new ApiError(
            400,
            "INVALID_REQUEST",
            "token query parameter is required",
            { query: "token" },
          );
        }
        if (!isValidTokenSymbol(tokenSymbol)) {
          throw new ApiError(
            400,
            "TOKEN_SYMBOL_INVALID",
            "token query parameter is invalid",
            { tokenSymbol },
          );
        }
        if (addresses.length === 0) {
          throw new ApiError(
            400,
            "INVALID_REQUEST",
            "addresses query parameter must contain at least one wallet address",
            { query: "addresses" },
          );
        }
        if (addresses.length > 25) {
          throw new ApiError(
            400,
            "INVALID_REQUEST",
            "addresses query parameter accepts at most 25 unique addresses",
            { received: addresses.length, max: 25 },
          );
        }

        const invalidAddress = addresses.find((addr) => !isValidAddress(addr));
        if (invalidAddress) {
          throw new ApiError(
            400,
            "ADDRESS_INVALID",
            "addresses query parameter contains an invalid wallet address",
            { address: invalidAddress },
          );
        }

        const summaryImpl =
          deps.getWalletSummariesImpl ?? defaultDeps.getWalletSummariesImpl!;
        const items = await summaryImpl({
          tokenSymbol,
          addresses,
          windowDays,
        });

        sendSuccess(request, response, {
          tokenSymbol,
          windowDays,
          items,
        });
      } catch (error: unknown) {
        handleRouteError(response, error);
      }
    },
  );
}
