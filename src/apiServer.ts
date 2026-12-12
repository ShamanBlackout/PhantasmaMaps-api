import express, {
  type Request,
  type Response,
  type NextFunction,
} from "express";
import cors from "cors";
import compression from "compression";
import type { Server } from "http";
import { apiConfig } from "./phantasma.config";
import { type ApiServerDeps, defaultDeps } from "./http/deps";
import { ApiError } from "./http/apiError";
import { getRequestId, handleRouteError } from "./http/responses";
import { createRateLimiter } from "./http/rateLimit";
import { registerSystemRoutes } from "./routes/system";
import { registerTokenRoutes } from "./routes/tokens";
import { registerAddressGraphRoutes } from "./routes/addressGraph";
import { registerTokenGraphRoutes } from "./routes/tokenGraph";
import { registerListRoutes } from "./routes/lists";
import { registerAnalyticsRoutes } from "./routes/analytics";

export type { ApiServerDeps } from "./http/deps";

function readAllowedCorsOrigins(): string[] {
  return String(process.env.PHANTASMA_API_CORS_ORIGINS ?? "")
    .split(",")
    .map((origin) => origin.trim())
    .filter(Boolean);
}

const COUNTRY_HEADER_NAMES = [
  "cf-ipcountry",
  "x-vercel-ip-country",
  "cloudfront-viewer-country",
  "x-country-code",
] as const;

function readDetectedCountryCode(request: Request): string | null {
  for (const headerName of COUNTRY_HEADER_NAMES) {
    const rawValue = request.headers[headerName];
    const normalized = String(
      Array.isArray(rawValue) ? rawValue[0] : (rawValue ?? ""),
    )
      .trim()
      .toUpperCase();
    if (/^[A-Z]{2}$/.test(normalized) && normalized !== "XX" && normalized !== "T1") {
      return normalized;
    }
  }
  return null;
}

export function createApiApp(deps: ApiServerDeps = defaultDeps) {
  const app = express();
  app.disable("x-powered-by");

  const allowedOrigins = readAllowedCorsOrigins();

  app.use(
    cors({
      origin: allowedOrigins.length > 0 ? allowedOrigins : true,
      exposedHeaders: ["X-Request-Id", "X-Detected-Country"],
    }),
  );

  app.use((request: Request, response: Response, next: NextFunction) => {
    const detectedCountry = readDetectedCountryCode(request);
    if (detectedCountry) {
      response.setHeader("X-Detected-Country", detectedCountry);
    }
    response.setHeader("X-Content-Type-Options", "nosniff");
    response.setHeader("Referrer-Policy", "no-referrer");
    response.setHeader("X-Frame-Options", "DENY");
    if (process.env.NODE_ENV === "production") {
      response.setHeader(
        "Strict-Transport-Security",
        "max-age=31536000; includeSubDomains",
      );
    }
    next();
  });

  app.use(
    compression({
      // Only compress responses larger than 1KB; small payloads have negligible gain
      threshold: 1024,
      level: 6,
      memLevel: 8,
    }),
  );

  app.use((request: Request, response: Response, next: NextFunction) => {
    const requestId = getRequestId(request);
    const startedAt = performance.now();
    response.locals.requestId = requestId;
    response.setHeader("X-Request-Id", requestId);

    const isTestProcess =
      process.env.NODE_ENV === "test" ||
      Boolean(process.env.NODE_TEST_CONTEXT) ||
      process.execArgv.some((arg) => arg === "--test") ||
      process.argv.some((arg) => arg === "--test");
    const shouldLogAccess =
      !isTestProcess && process.env.PHANTASMA_API_ACCESS_LOG !== "false";

    if (shouldLogAccess) {
      response.on("finish", () => {
        const latencyMs = Number((performance.now() - startedAt).toFixed(2));
        const cacheStatus = response.getHeader("X-Cache") ?? null;
        console.info(
          JSON.stringify({
            level: response.statusCode >= 500 ? "error" : "info",
            event: "api_request",
            timestamp: new Date().toISOString(),
            requestId,
            method: request.method,
            path: request.path,
            status: response.statusCode,
            latencyMs,
            cacheStatus,
          }),
        );
      });
    }

    next();
  });

  const isTestProcess =
    process.env.NODE_ENV === "test" ||
    Boolean(process.env.NODE_TEST_CONTEXT) ||
    process.execArgv.some((arg) => arg === "--test") ||
    process.argv.some((arg) => arg === "--test");
  const rateLimitActive =
    deps.rateLimitEnabled ?? (apiConfig.rateLimitEnabled && !isTestProcess);

  if (rateLimitActive) {
    const standardLimiter = createRateLimiter({
      windowMs: apiConfig.rateLimitWindowMs,
      maxRequests: apiConfig.rateLimitStandardMax,
      keyPrefix: "standard",
      skip: (request) =>
        request.path === "/live" || request.path === "/health",
    });
    const heavyLimiter = createRateLimiter({
      windowMs: apiConfig.rateLimitWindowMs,
      maxRequests: apiConfig.rateLimitHeavyMax,
      keyPrefix: "heavy",
    });

    app.use(standardLimiter);
    app.use("/trace/paths", heavyLimiter);
    app.use("/graph/token/:tokenSymbol/max", heavyLimiter);
    app.use("/transactions", heavyLimiter);
  }

  registerSystemRoutes(app, deps);
  registerTokenRoutes(app, deps);
  registerAddressGraphRoutes(app, deps);
  registerTokenGraphRoutes(app, deps);
  registerListRoutes(app, deps);
  registerAnalyticsRoutes(app, deps);

  app.use((request: Request, response: Response) => {
    handleRouteError(
      response,
      new ApiError(
        404,
        "INVALID_REQUEST",
        `Route not found: ${request.method} ${request.path}`,
        { method: request.method, path: request.path },
      ),
    );
  });

  app.use(
    (
      error: unknown,
      _request: Request,
      response: Response,
      _next: NextFunction,
    ) => {
      handleRouteError(response, error);
    },
  );

  return app;
}

// Keep below Docker's default 10s stop grace period.
const SHUTDOWN_DRAIN_TIMEOUT_MS = 8_000;

export function startApiServer(deps: ApiServerDeps = defaultDeps): {
  app: ReturnType<typeof createApiApp>;
  server: Server;
  shutdown: () => Promise<void>;
} {
  if (
    process.env.NODE_ENV === "production" &&
    readAllowedCorsOrigins().length === 0
  ) {
    console.warn(
      "PHANTASMA_API_CORS_ORIGINS is not set: any website can call this API from a browser. " +
        "Set it to the frontend origin(s), e.g. https://example.com.",
    );
  }

  const app = createApiApp(deps);
  const server = app.listen(apiConfig.port, () => {
    console.log(`API server listening on port ${apiConfig.port}`);
  });
  server.keepAliveTimeout = 65_000;
  server.headersTimeout = 66_000;
  server.requestTimeout = 75_000;

  let shutdownPromise: Promise<void> | null = null;
  const shutdown = (): Promise<void> => {
    if (!shutdownPromise) {
      shutdownPromise = (async () => {
        // Drain in-flight requests before closing the pools they depend on.
        await new Promise<void>((resolve) => {
          const forceCloseTimer = setTimeout(
            () => server.closeAllConnections(),
            SHUTDOWN_DRAIN_TIMEOUT_MS,
          );
          forceCloseTimer.unref();
          server.close(() => {
            clearTimeout(forceCloseTimer);
            resolve();
          });
          server.closeIdleConnections();
        });
        await deps.closeDatabasePoolImpl();
      })();
    }

    return shutdownPromise;
  };

  return {
    app,
    server,
    shutdown,
  };
}
