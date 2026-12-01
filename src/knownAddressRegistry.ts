export interface KnownAddressEntry {
  label: string;
  labelType: string;
  labelSource: "known_registry";
  confidence: number;
  tokenSymbols?: string[];
}

const SMART_CONTRACT_PATTERN = /^S[a-zA-Z0-9]{20,}$/;
const USER_WALLET_PATTERN = /^P[a-zA-Z0-9]{20,}$/;

/**
 * Built-in deterministic registry for well-known Phantasma chain addresses.
 * Environment overrides via KNOWN_ADDRESS_LABELS_JSON take precedence.
 */
export const BUILTIN_KNOWN_ADDRESSES: Record<string, KnownAddressEntry> = {
  S1111111111111111111111111111111111: {
    label: "Null / Burn Address",
    labelType: "burn",
    labelSource: "known_registry",
    confidence: 1,
  },
};

let cachedEnvRaw: string | undefined;
let cachedEnvMap: Map<string, KnownAddressEntry> = new Map();

function loadEnvKnownAddresses(): Map<string, KnownAddressEntry> {
  const raw = process.env.KNOWN_ADDRESS_LABELS_JSON;
  if (raw === cachedEnvRaw) {
    return cachedEnvMap;
  }

  cachedEnvRaw = raw;
  const parsedMap = new Map<string, KnownAddressEntry>();

  if (!raw || !raw.trim()) {
    cachedEnvMap = parsedMap;
    return cachedEnvMap;
  }

  try {
    const decoded = JSON.parse(raw) as unknown;
    if (decoded && typeof decoded === "object" && !Array.isArray(decoded)) {
      for (const [address, entry] of Object.entries(
        decoded as Record<string, unknown>,
      )) {
        const cleanAddr = String(address || "").trim();
        if (!cleanAddr || !entry || typeof entry !== "object") continue;

        const record = entry as Record<string, unknown>;
        const label = String(record.label ?? "").trim();
        const labelType = String(record.labelType ?? "known_registry")
          .trim()
          .toLowerCase();
        if (!label) continue;

        const confidenceRaw = Number(record.confidence);
        const confidence = Number.isFinite(confidenceRaw)
          ? Math.max(0, Math.min(1, confidenceRaw))
          : 0.99;

        const tokenSymbols = Array.isArray(record.tokenSymbols)
          ? record.tokenSymbols
              .map((s) => String(s || "").trim().toUpperCase())
              .filter(Boolean)
          : undefined;

        parsedMap.set(cleanAddr, {
          label,
          labelType: labelType || "known_registry",
          labelSource: "known_registry",
          confidence,
          ...(tokenSymbols && tokenSymbols.length > 0 ? { tokenSymbols } : {}),
        });
      }
    }
  } catch {
    // Ignore malformed KNOWN_ADDRESS_LABELS_JSON so labeling never crashes.
  }

  cachedEnvMap = parsedMap;
  return cachedEnvMap;
}

export function isSmartContractAddress(address: string | null | undefined): boolean {
  return SMART_CONTRACT_PATTERN.test(String(address || "").trim());
}

export function isUserWalletAddress(address: string | null | undefined): boolean {
  return USER_WALLET_PATTERN.test(String(address || "").trim());
}

export function resolveKnownAddressLabel(
  address: string | null | undefined,
  tokenSymbol?: string | null,
): KnownAddressEntry | null {
  const cleanAddress = String(address || "").trim();
  if (!cleanAddress) return null;

  const cleanToken = tokenSymbol
    ? String(tokenSymbol).trim().toUpperCase()
    : null;

  const envEntry = loadEnvKnownAddresses().get(cleanAddress);
  const candidate = envEntry ?? BUILTIN_KNOWN_ADDRESSES[cleanAddress] ?? null;
  if (!candidate) return null;

  if (
    cleanToken &&
    Array.isArray(candidate.tokenSymbols) &&
    candidate.tokenSymbols.length > 0 &&
    !candidate.tokenSymbols.includes(cleanToken)
  ) {
    return null;
  }

  return candidate;
}
