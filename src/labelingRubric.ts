export const DEFAULT_LABEL_SOURCE = "heuristic_rubric_v2";
export const DEFAULT_LABEL_VERSION = "label-rubric-v3";
export const LEGACY_LABEL_SOURCES = ["heuristic_rubric_v1"] as const;
export const PROTECTED_LABEL_SOURCES = [
  "manual",
  "known_registry",
  "verified",
] as const;

export type CandidateCode =
  | "hub"
  | "vault"
  | "whale_accumulator"
  | "whale_distributor"
  | "distributor"
  | "hub_receiver"
  | "active_trader"
  | "accumulator"
  | "high_inbound_activity"
  | "high_outbound_activity"
  | "smart_contract"
  | "normal";

interface LabelDefinition {
  label: string;
  labelType: string;
  baseConfidence: number;
}

// `label` is user-facing (rendered as the wallet name); `labelType` is the stable machine code.
export const LABEL_DEFINITIONS: Record<CandidateCode, LabelDefinition> = {
  hub: { label: "Hub", labelType: "hub", baseConfidence: 0.9 },
  vault: {
    label: "Vault / Treasury",
    labelType: "vault",
    baseConfidence: 0.88,
  },
  whale_accumulator: {
    label: "Whale Accumulator",
    labelType: "whale_accumulator",
    baseConfidence: 0.88,
  },
  whale_distributor: {
    label: "Whale Distributor",
    labelType: "whale_distributor",
    baseConfidence: 0.88,
  },
  distributor: {
    label: "Distributor",
    labelType: "distributor",
    baseConfidence: 0.86,
  },
  hub_receiver: {
    label: "Hub Receiver",
    labelType: "receiver",
    baseConfidence: 0.86,
  },
  active_trader: {
    label: "Active Trader",
    labelType: "trader",
    baseConfidence: 0.84,
  },
  accumulator: {
    label: "Accumulator",
    labelType: "accumulator",
    baseConfidence: 0.82,
  },
  high_inbound_activity: {
    label: "High Inbound Activity",
    labelType: "inbound_activity",
    baseConfidence: 0.78,
  },
  high_outbound_activity: {
    label: "High Outbound Activity",
    labelType: "outbound_activity",
    baseConfidence: 0.78,
  },
  smart_contract: {
    label: "Smart Contract",
    labelType: "contract",
    baseConfidence: 0.95,
  },
  normal: { label: "Normal", labelType: "normal", baseConfidence: 0.35 },
};

export interface LabelingMetrics {
  inTxCount: number;
  outTxCount: number;
  inUniqueCounterparties: number;
  outUniqueCounterparties: number;
  inVolume: number;
  outVolume: number;
  inPercentRank: number;
  outPercentRank: number;
  inZScoreLog: number | null;
  outZScoreLog: number | null;
  inMadScoreLog: number | null;
  outMadScoreLog: number | null;
  highInbound: boolean;
  highOutbound: boolean;
  highInCounterparties: boolean;
  highOutCounterparties: boolean;
  balanceNormalized?: number;
  supplySharePct?: number;
  isContract?: boolean;
}

export interface RubricGuards {
  // Percentile/z-score flags are meaningless when a token has only a handful of wallets.
  minPopulation: number;
  minDirectionalTx: number;
  minCounterparties: number;
}

export const DEFAULT_RUBRIC_GUARDS: RubricGuards = {
  minPopulation: 10,
  minDirectionalTx: 3,
  minCounterparties: 2,
};

const HUB_MAX_VOLUME_IMBALANCE = 0.35;
const VAULT_MIN_SUPPLY_SHARE_PCT = 2;
const WHALE_MIN_SUPPLY_SHARE_PCT = 1;

function clamp(value: number, min: number, max: number): number {
  return Math.max(min, Math.min(max, value));
}

export function classifyCandidate(
  metrics: LabelingMetrics,
  populationSize: number,
  guards: RubricGuards = DEFAULT_RUBRIC_GUARDS,
): CandidateCode {
  if (populationSize < guards.minPopulation) {
    return metrics.isContract ? "smart_contract" : "normal";
  }

  const inboundActive =
    metrics.highInbound && metrics.inTxCount >= guards.minDirectionalTx;
  const outboundActive =
    metrics.highOutbound && metrics.outTxCount >= guards.minDirectionalTx;
  const inboundSpread =
    metrics.highInCounterparties &&
    metrics.inUniqueCounterparties >= guards.minCounterparties;
  const outboundSpread =
    metrics.highOutCounterparties &&
    metrics.outUniqueCounterparties >= guards.minCounterparties;

  const maxVolume = Math.max(metrics.inVolume, metrics.outVolume);
  const balancedVolume =
    metrics.inVolume > 0 &&
    metrics.outVolume > 0 &&
    Math.abs(metrics.inVolume - metrics.outVolume) / maxVolume <=
      HUB_MAX_VOLUME_IMBALANCE;

  const supplySharePct = Math.max(0, Number(metrics.supplySharePct ?? 0) || 0);
  const inRatio =
    metrics.outVolume > 0
      ? metrics.inVolume / metrics.outVolume
      : metrics.inVolume > 0
        ? Infinity
        : 0;
  const outRatio =
    metrics.inVolume > 0
      ? metrics.outVolume / metrics.inVolume
      : metrics.outVolume > 0
        ? Infinity
        : 0;

  if (
    inboundActive &&
    outboundActive &&
    inboundSpread &&
    outboundSpread &&
    balancedVolume
  ) {
    return "hub";
  }

  if (
    supplySharePct >= VAULT_MIN_SUPPLY_SHARE_PCT &&
    (metrics.outTxCount <= 2 ||
      (metrics.inVolume > 0 && metrics.outVolume <= metrics.inVolume * 0.15))
  ) {
    return "vault";
  }

  if (
    supplySharePct >= WHALE_MIN_SUPPLY_SHARE_PCT &&
    metrics.inTxCount >= guards.minDirectionalTx &&
    inRatio >= 1.5
  ) {
    return "whale_accumulator";
  }

  if (
    supplySharePct >= WHALE_MIN_SUPPLY_SHARE_PCT &&
    metrics.outTxCount >= guards.minDirectionalTx &&
    outRatio >= 1.5
  ) {
    return "whale_distributor";
  }

  if (outboundActive && outboundSpread) return "distributor";
  if (inboundActive && inboundSpread) return "hub_receiver";
  if (inboundActive && outboundActive && balancedVolume) {
    return "active_trader";
  }
  if (inboundActive && !outboundActive && inRatio >= 2.5) {
    return "accumulator";
  }
  if (inboundActive) return "high_inbound_activity";
  if (outboundActive) return "high_outbound_activity";
  if (metrics.isContract) return "smart_contract";
  return "normal";
}

export function computeLabelConfidence(
  code: CandidateCode,
  metrics: LabelingMetrics,
  populationSize: number,
): number {
  if (code === "smart_contract") {
    return LABEL_DEFINITIONS.smart_contract.baseConfidence;
  }

  let confidence = LABEL_DEFINITIONS[code].baseConfidence;

  const inMad = metrics.inMadScoreLog ?? 0;
  const outMad = metrics.outMadScoreLog ?? 0;
  const inZ = metrics.inZScoreLog ?? 0;
  const outZ = metrics.outZScoreLog ?? 0;

  if (Math.max(inMad, outMad) >= 3) confidence += 0.05;
  if (Math.max(inZ, outZ) >= 2) confidence += 0.03;
  if (Math.max(metrics.inPercentRank, metrics.outPercentRank) >= 0.99) {
    confidence += 0.03;
  }
  if (metrics.highInbound && metrics.highOutbound) confidence += 0.02;

  if (
    (code === "vault" ||
      code === "whale_accumulator" ||
      code === "whale_distributor") &&
    (metrics.supplySharePct ?? 0) >= 5
  ) {
    confidence += 0.04;
  }

  confidence = Math.min(confidence, 0.99);

  // Small token populations produce unstable percentile/robust-score thresholds.
  if (populationSize < 30) confidence -= 0.08;
  else if (populationSize < 100) confidence -= 0.03;

  return clamp(Number(confidence.toFixed(4)), 0, 0.99);
}

export function toDisplayLabel(code: CandidateCode): string {
  return LABEL_DEFINITIONS[code].label;
}

export function toLabelType(code: CandidateCode): string {
  return LABEL_DEFINITIONS[code].labelType;
}

export function isPathTerminalLabel(
  labelType: string | null | undefined,
  label: string | null | undefined,
): boolean {
  const normalizedType = String(labelType || "").trim().toLowerCase();
  const normalizedLabel = String(label || "")
    .trim()
    .toLowerCase()
    .replace(/[\s-]+/g, "_");

  return [normalizedType, normalizedLabel].some(
    (value) =>
      value.includes("hub") ||
      value === "receiver" ||
      value.includes("high_inbound") ||
      value.includes("high_outbound") ||
      value === "inbound_activity" ||
      value === "outbound_activity",
  );
}
