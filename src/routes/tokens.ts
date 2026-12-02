import type { Request, Response, Express } from "express";
import { handleRouteError, sendSuccess } from "../http/responses";
import {
  type ApiServerDeps,
  saturnTradesService,
  tokenPriceService,
} from "../http/deps";
import {
  clampInt,
  isValidAddress,
  isValidTokenSymbol,
  readPositiveInt,
} from "../http/params";
import { ApiError } from "../http/apiError";
import { SimpleCache } from "../responseCache";
import { parseDataImageUri } from "../db/rowMappers";

const TOKEN_ICON_CACHE_TTL_MS = 60 * 60 * 1000;
const iconCacheByDeps = new WeakMap<
  ApiServerDeps,
  SimpleCache<string | "__none__">
>();

function getTokenIconCache(
  deps: ApiServerDeps,
): SimpleCache<string | "__none__"> {
  let cache = iconCacheByDeps.get(deps);
  if (!cache) {
    cache = new SimpleCache<string | "__none__">(200);
    iconCacheByDeps.set(deps, cache);
  }
  return cache;
}

export function registerTokenRoutes(app: Express, deps: ApiServerDeps): void {
  app.get(
    "/tokens",
    deps.cacheMiddlewareImpl("tokens-list", 10 * 60 * 1000),
    async (_request: Request, response: Response) => {
      try {
        const itemsPromise = deps.getAvailableTokensImpl();
        const iconsPromise = deps.getAvailableTokenIconSymbolsImpl
          ? deps.getAvailableTokenIconSymbolsImpl().catch(() => undefined)
          : Promise.resolve(undefined);
        const saturnPromise = deps.getSaturnListedTokensImpl
          ? deps.getSaturnListedTokensImpl().catch(() => undefined)
          : Promise.resolve(undefined);
        const [items, iconTokens, saturnTokens] = await Promise.all([
          itemsPromise,
          iconsPromise,
          saturnPromise,
        ]);
        const trackedSet = new Set(
          items.map((item) => String(item || "").trim().toUpperCase()),
        );
        const filteredSaturnTokens = Array.isArray(saturnTokens)
          ? [
              ...new Set(
                saturnTokens
                  .map((token) => String(token || "").trim().toUpperCase())
                  .filter((token) => token && trackedSet.has(token)),
              ),
            ]
          : undefined;
        sendSuccess(_request, response, {
          items,
          ...(Array.isArray(iconTokens) ? { iconTokens } : {}),
          ...(Array.isArray(filteredSaturnTokens)
            ? { saturnTokens: filteredSaturnTokens }
            : {}),
        });
      } catch (error: unknown) {
        handleRouteError(response, error);
      }
    },
  );

  app.get(
    "/tokens/:tokenSymbol/icon",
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

        const cache = getTokenIconCache(deps);
        let cached = cache.get(tokenSymbol);
        if (cached === null) {
          const rawIcon = deps.getTokenIconImpl
            ? await deps.getTokenIconImpl(tokenSymbol)
            : null;
          cached = rawIcon || "__none__";
          cache.set(tokenSymbol, cached, TOKEN_ICON_CACHE_TTL_MS);
        }

        if (cached === "__none__") {
          throw new ApiError(
            404,
            "TOKEN_ICON_NOT_FOUND",
            "on-chain token icon not found",
            { tokenSymbol },
          );
        }

        const decoded = parseDataImageUri(cached);
        if (decoded) {
          response.setHeader("Content-Type", decoded.mimeType);
          response.setHeader("Cache-Control", "public, max-age=86400");
          response.setHeader("Cross-Origin-Resource-Policy", "cross-origin");
          response.status(200).send(decoded.buffer);
          return;
        }

        if (/^https:\/\//i.test(cached)) {
          response.setHeader("Cache-Control", "public, max-age=3600");
          response.redirect(302, cached);
          return;
        }

        throw new ApiError(
          404,
          "TOKEN_ICON_NOT_FOUND",
          "on-chain token icon not found",
          { tokenSymbol },
        );
      } catch (error: unknown) {
        handleRouteError(response, error);
      }
    },
  );

  app.get(
    "/tokens/:tokenSymbol/metadata",
    (request: Request, response: Response, next) => {
      const cacheKey = `token-metadata:${String(request.params.tokenSymbol).trim().toUpperCase()}`;
      deps.cacheMiddlewareImpl(cacheKey, 10 * 60 * 1000)(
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
        const metadata = await deps.getTokenMetadataImpl(tokenSymbol);

        if (!metadata) {
          throw new ApiError(
            404,
            "TOKEN_NOT_FOUND",
            "token metadata not found",
            {
              tokenSymbol,
            },
          );
        }

        sendSuccess(request, response, metadata);
      } catch (error: unknown) {
        handleRouteError(response, error);
      }
    },
  );

  app.get(
    "/tokens/:tokenSymbol/top-holders",
    (request: Request, response: Response, next) => {
      const limit = clampInt(
        readPositiveInt(String(request.query.limit ?? ""), 10),
        1,
        100,
      );
      const cacheKey = `top-holders:${String(request.params.tokenSymbol).trim().toUpperCase()}:${limit}`;
      deps.cacheMiddlewareImpl(cacheKey, 5 * 60 * 1000)(
        request,
        response,
        next,
      );
    },
    async (request: Request, response: Response) => {
      const limit = clampInt(
        readPositiveInt(String(request.query.limit ?? ""), 10),
        1,
        100,
      );

      try {
        const tokenSymbol = String(request.params.tokenSymbol).trim();
        if (!isValidTokenSymbol(tokenSymbol)) {
          throw new ApiError(
            400,
            "TOKEN_SYMBOL_INVALID",
            "tokenSymbol path parameter is invalid",
            { tokenSymbol },
          );
        }
        const result = await deps.getTopHoldersImpl(tokenSymbol, limit);
        sendSuccess(request, response, result);
      } catch (error: unknown) {
        handleRouteError(response, error);
      }
    },
  );

  app.get(
    "/tokens/:tokenSymbol/activity/:address",
    (request: Request, response: Response, next) => {
      const tokenSymbol = String(request.params.tokenSymbol)
        .trim()
        .toUpperCase();
      const address = String(request.params.address).trim();
      const days = clampInt(
        readPositiveInt(
          request.query.days ? String(request.query.days) : undefined,
          30,
        ),
        1,
        365,
      );
      const cacheKey = `token-activity:${tokenSymbol}:${address}:${days}`;
      deps.cacheMiddlewareImpl(cacheKey, 2 * 60 * 1000)(
        request,
        response,
        next,
      );
    },
    async (request: Request, response: Response) => {
      try {
        const tokenSymbol = String(request.params.tokenSymbol).trim();
        const address = String(request.params.address).trim();
        const days = Math.min(
          readPositiveInt(
            request.query.days ? String(request.query.days) : undefined,
            30,
          ),
          365,
        );

        if (!tokenSymbol || !address) {
          throw new ApiError(
            400,
            "INVALID_REQUEST",
            "tokenSymbol and address are required",
          );
        }

        if (!isValidTokenSymbol(tokenSymbol)) {
          throw new ApiError(
            400,
            "TOKEN_SYMBOL_INVALID",
            "tokenSymbol path parameter is invalid",
            {
              tokenSymbol,
            },
          );
        }

        if (!isValidAddress(address)) {
          throw new ApiError(
            400,
            "ADDRESS_INVALID",
            "address path parameter is invalid",
            {
              address,
            },
          );
        }

        const items = await deps.getAddressActivityImpl(
          tokenSymbol,
          address,
          days,
        );
        sendSuccess(request, response, { tokenSymbol, address, days, items });
      } catch (error: unknown) {
        handleRouteError(response, error);
      }
    },
  );

  app.get(
    "/prices/:tokenSymbol",
    async (request: Request, response: Response) => {
      try {
        const tokenSymbol = String(request.params.tokenSymbol).trim();
        if (!isValidTokenSymbol(tokenSymbol)) {
          throw new ApiError(
            400,
            "TOKEN_SYMBOL_INVALID",
            "tokenSymbol path parameter is invalid",
            { tokenSymbol },
          );
        }

        const getTokenPrice =
          deps.getTokenPriceImpl ?? tokenPriceService.getQuote;
        const quote = await getTokenPrice(tokenSymbol);
        sendSuccess(request, response, quote, {
          source: quote.source ?? "none",
          stale: quote.stale,
        });
      } catch (error: unknown) {
        handleRouteError(response, error);
      }
    },
  );

  app.get("/saturn/trades", async (request: Request, response: Response) => {
    try {
      const rawToken =
        request.query.token ?? request.query.tokenSymbol ?? "";
      const tokenSymbol = String(rawToken).trim().toUpperCase();
      if (tokenSymbol && !isValidTokenSymbol(tokenSymbol)) {
        throw new ApiError(
          400,
          "TOKEN_SYMBOL_INVALID",
          "token query parameter is invalid",
          { tokenSymbol },
        );
      }

      const limit = clampInt(
        readPositiveInt(String(request.query.limit ?? ""), 20),
        1,
        50,
      );
      const getSaturnTrades =
        deps.getSaturnTradesImpl ?? saturnTradesService.getRecentTrades;
      const result = await getSaturnTrades({
        tokenSymbol: tokenSymbol || undefined,
        limit,
      });

      sendSuccess(request, response, result, {
        source: result.source ?? "none",
      });
    } catch (error: unknown) {
      handleRouteError(response, error);
    }
  });
}
