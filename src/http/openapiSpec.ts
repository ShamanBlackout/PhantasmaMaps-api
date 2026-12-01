/**
 * Canonical OpenAPI 3.1.0 specification served at GET /openapi.json covering
 * all live PhantasmaMaps API endpoints, envelopes, and parameters.
 */
export const OPENAPI_SPEC = {
  openapi: "3.1.0",
  info: {
    title: "Phantasma Maps API",
    version: "1.1.0",
    description:
      "Blockchain indexing, wallet graph, path tracing, analytics, and search API for Phantasma Maps.",
  },
  paths: {
    "/live": {
      get: {
        tags: ["System"],
        summary: "Database-free process liveness probe",
        responses: { "200": { description: "Process is alive" } },
      },
    },
    "/health": {
      get: {
        tags: ["System"],
        summary: "Readiness probe including database, pool, and cache stats",
        responses: {
          "200": { description: "Healthy" },
          "503": { description: "Degraded" },
        },
      },
    },
    "/sync-status": {
      get: {
        tags: ["Sync"],
        summary: "Get token and chain head sync progress",
        responses: { "200": { description: "OK" } },
      },
    },
    "/sync-claims": {
      get: {
        tags: ["Sync"],
        summary: "Get block sync worker claim states",
        responses: { "200": { description: "OK" } },
      },
    },
    "/openapi.json": {
      get: {
        tags: ["System"],
        summary: "Get OpenAPI 3.1 specification",
        responses: { "200": { description: "OK" } },
      },
    },
    "/tokens": {
      get: {
        tags: ["Tokens"],
        summary: "List tracked token symbols",
        responses: { "200": { description: "OK" } },
      },
    },
    "/tokens/{tokenSymbol}/metadata": {
      get: {
        tags: ["Tokens"],
        summary: "Get metadata for a token symbol",
        responses: {
          "200": { description: "OK" },
          "404": { description: "Token not found" },
        },
      },
    },
    "/tokens/{tokenSymbol}/top-holders": {
      get: {
        tags: ["Tokens"],
        summary: "Get top holders for a token symbol",
        responses: { "200": { description: "OK" } },
      },
    },
    "/tokens/{tokenSymbol}/activity/{address}": {
      get: {
        tags: ["Tokens"],
        summary: "Get daily transaction activity timeline for an address",
        responses: { "200": { description: "OK" } },
      },
    },
    "/prices/{tokenSymbol}": {
      get: {
        tags: ["Tokens"],
        summary: "Get latest USD price and 24h change for a token",
        responses: { "200": { description: "OK" } },
      },
    },
    "/graph/token/{tokenSymbol}": {
      get: {
        tags: ["Graph"],
        summary: "Get token-wide holder graph",
        responses: { "200": { description: "OK" } },
      },
    },
    "/graph/token/{tokenSymbol}/max": {
      get: {
        tags: ["Graph"],
        summary: "Get full uncapped token graph",
        responses: { "200": { description: "OK" } },
      },
    },
    "/graph/token/{tokenSymbol}/staged": {
      get: {
        tags: ["Graph"],
        summary: "Get staged token graph payload",
        responses: { "200": { description: "OK" } },
      },
    },
    "/graph/address/{address}": {
      get: {
        tags: ["Graph"],
        summary: "Get address-focused subgraph",
        responses: { "200": { description: "OK" } },
      },
    },
    "/graph/address/{address}/staged": {
      get: {
        tags: ["Graph"],
        summary: "Get staged address subgraph payload",
        responses: { "200": { description: "OK" } },
      },
    },
    "/connections/address/{address}": {
      get: {
        tags: ["Connections"],
        summary: "Get precomputed counterparties for an address",
        responses: { "200": { description: "OK" } },
      },
    },
    "/trace/paths": {
      get: {
        tags: ["Connections"],
        summary: "Search directed transfer paths between two wallet addresses",
        responses: { "200": { description: "OK" } },
      },
    },
    "/transactions": {
      get: {
        tags: ["Transactions"],
        summary: "Get paginated and filtered transactions (page or cursor mode)",
        responses: { "200": { description: "OK" } },
      },
    },
    "/labels/nodes": {
      get: {
        tags: ["Labels"],
        summary: "Query labeled wallets and behavioral score metadata",
        responses: { "200": { description: "OK" } },
      },
    },
    "/search": {
      get: {
        tags: ["Search"],
        summary: "Search tracked token holders by address or label",
        responses: { "200": { description: "OK" } },
      },
    },
    "/wallets/summary": {
      get: {
        tags: ["Wallets"],
        summary: "Get batch balance, share, label, and delta summary for watched addresses",
        responses: { "200": { description: "OK" } },
      },
    },
    "/analytics/tokens/{tokenSymbol}/timeseries": {
      get: {
        tags: ["Analytics"],
        summary: "Get daily concentration, supply, and transfer metrics",
        responses: { "200": { description: "OK" } },
      },
    },
    "/analytics/tokens/{tokenSymbol}/top-movers": {
      get: {
        tags: ["Analytics"],
        summary: "Get top balance movers with optional wallet labels",
        responses: { "200": { description: "OK" } },
      },
    },
    "/analytics/tokens/{tokenSymbol}/highlights": {
      get: {
        tags: ["Analytics"],
        summary: "Get concise narrative highlights for live insight surfaces",
        responses: { "200": { description: "OK" } },
      },
    },
    "/precomputed/tokens/{tokenSymbol}/overview": {
      get: {
        tags: ["Analytics"],
        summary: "Get precomputed token analytics overview",
        responses: { "200": { description: "OK" } },
      },
    },
  },
} as const;
