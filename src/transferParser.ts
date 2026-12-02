import {
  PhantasmaTS,
  type Block,
  type Event,
  type TransactionData,
} from "phantasma-sdk-ts";
import { syncConfig } from "./phantasma.config";
import type {
  ParsedBalanceTouch,
  ParsedBlockResult,
  ParsedTransfer,
  ParsedTokenLedgerEvent,
  TokenEventMatch,
} from "./phantasma.types";

function normalizeState(state: string | undefined): string {
  return (state ?? "").toLowerCase();
}

function getTimestamp(tx: TransactionData, block: Block): Date {
  const timestampSeconds = Number(tx.timestamp ?? block.timestamp ?? 0);
  return new Date(timestampSeconds * 1000);
}

function resolveBlockHeight(
  block: Block,
  fallbackBlockHeight?: number,
): number {
  const parsedBlockHeight = Number(block.height ?? fallbackBlockHeight ?? 0);

  if (!Number.isInteger(parsedBlockHeight) || parsedBlockHeight < 1) {
    throw new Error(
      `Invalid block height ${parsedBlockHeight}: blocks start at 1`,
    );
  }

  return parsedBlockHeight;
}

function isTokenMovementEvent(event: Event): boolean {
  const kind = event.kind.toLowerCase();
  return kind === "tokensend" || kind === "tokenreceive";
}

function isTokenSupplyEvent(event: Event): boolean {
  const kind = event.kind.toLowerCase();
  return kind === "tokenburn" || kind === "tokenmint";
}

function toBaseUnitString(value: unknown): string | null {
  if (typeof value === "bigint") {
    return value > 0n ? value.toString() : null;
  }
  if (typeof value === "number") {
    if (!Number.isSafeInteger(value) || value <= 0) return null;
    return String(value);
  }
  if (typeof value === "string") {
    const trimmed = value.trim();
    return /^[1-9][0-9]*$/.test(trimmed) ? trimmed : null;
  }
  return null;
}

/**
 * Extracts per-payer GasPayment candidate base-unit amounts from a transaction
 * so matching KCAL TokenBurn events can be classified as gas fees rather than
 * voluntary token burns.
 */
export function extractGasPaymentAmounts(
  tx: TransactionData,
): Map<string, Set<string>[]> {
  const byPayer = new Map<string, Set<string>[]>();
  const txEvents = tx.events ?? [];

  for (const event of txEvents) {
    if (String(event.kind ?? "").toLowerCase() !== "gaspayment") {
      continue;
    }

    const payer = String(event.address ?? tx.gasPayer ?? "").trim();
    if (!payer) {
      continue;
    }

    const candidates = new Set<string>();
    try {
      const decoded = PhantasmaTS.getGasEventData(event.data);
      const amountStr = toBaseUnitString(decoded?.amount);
      if (amountStr) {
        candidates.add(amountStr);
        const priceStr = toBaseUnitString(decoded?.price);
        if (priceStr && priceStr !== "1") {
          candidates.add((BigInt(amountStr) * BigInt(priceStr)).toString());
        }
      }
    } catch {
      const fallbackFee = toBaseUnitString(tx.fee);
      if (fallbackFee) {
        candidates.add(fallbackFee);
      }
    }

    if (candidates.size > 0) {
      const queue = byPayer.get(payer) ?? [];
      queue.push(candidates);
      byPayer.set(payer, queue);
    }
  }

  return byPayer;
}

export function consumeMatchingGasPayment(
  gasPaymentsByAddress: Map<string, Set<string>[]>,
  address: string,
  rawAmount: string,
): boolean {
  const queue = gasPaymentsByAddress.get(address);
  if (!queue || queue.length === 0) {
    return false;
  }

  const normalizedAmount = String(rawAmount ?? "").trim();
  const matchIndex = queue.findIndex((candidates) =>
    candidates.has(normalizedAmount),
  );
  if (matchIndex === -1) {
    return false;
  }

  queue.splice(matchIndex, 1);
  return true;
}

function decodeTokenEvent(
  event: Event,
  eventIndex: number,
): TokenEventMatch | null {
  try {
    const decoded = PhantasmaTS.getTokenEventData(event.data);
    return {
      event,
      eventIndex,
      symbol: decoded.symbol,
      value: decoded.value,
      chainName: decoded.chainName,
    };
  } catch {
    return null;
  }
}

function buildTransferMetadata(
  tx: TransactionData,
  sendEvent: TokenEventMatch,
  receiveEvent: TokenEventMatch,
): Record<string, unknown> {
  const metadata: Record<string, unknown> = {
    sender: tx.sender,
    gasPayer: tx.gasPayer,
    state: tx.state,
    contract: receiveEvent.event.contract,
    eventKinds: [sendEvent.event.kind, receiveEvent.event.kind],
  };

  if (syncConfig.captureRawEvents) {
    metadata.rawEvents = [sendEvent.event, receiveEvent.event];
  }

  return metadata;
}

const IGNORED_DUST_PING_PONG_PAIRS: ReadonlyArray<{
  tokenSymbol: string;
  rawAmount: string;
  addresses: ReadonlySet<string>;
}> = [
  {
    tokenSymbol: "KCAL",
    rawAmount: "500000", // 0.00005 KCAL
    addresses: new Set([
      "P2KCeb65Fa8Rhfjjfroh5iA4K6jTEqKuYWfe8LnpeYBEx26",
      "P2KFindrbe7eu3Z3CJdXh7CYwmfcobLtF38P5qvqLSJrcLK",
    ]),
  },
];

/**
 * Excludes repetitive dust ping-pong transfers between specific bot pairs
 * without suppressing regular transfers or unrelated wallet traffic.
 */
export function isIgnoredDustPingPongTransfer(transfer: {
  tokenSymbol: string;
  fromAddress: string;
  toAddress: string;
  amount: string;
}): boolean {
  const tokenSymbol = String(transfer.tokenSymbol ?? "")
    .trim()
    .toUpperCase();
  const fromAddress = String(transfer.fromAddress ?? "").trim();
  const toAddress = String(transfer.toAddress ?? "").trim();
  const rawAmount = String(transfer.amount ?? "").trim();

  if (!fromAddress || !toAddress || fromAddress === toAddress) {
    return false;
  }

  return IGNORED_DUST_PING_PONG_PAIRS.some(
    (rule) =>
      rule.tokenSymbol === tokenSymbol &&
      rule.rawAmount === rawAmount &&
      rule.addresses.has(fromAddress) &&
      rule.addresses.has(toAddress),
  );
}

function pairTransferEvents(tx: TransactionData): ParsedTransfer[] {
  const transfers: ParsedTransfer[] = [];
  const pendingSends = new Map<string, TokenEventMatch[]>();
  const txEvents = tx.events ?? [];

  for (const [eventIndex, event] of txEvents.entries()) {
    if (!isTokenMovementEvent(event)) {
      continue;
    }

    const decodedEvent = decodeTokenEvent(event, eventIndex);

    if (!decodedEvent) {
      continue;
    }

    const key = [
      decodedEvent.symbol,
      decodedEvent.value,
      decodedEvent.chainName,
    ].join(":");
    const kind = event.kind.toLowerCase();

    if (kind === "tokensend") {
      const existing = pendingSends.get(key) ?? [];
      existing.push(decodedEvent);
      pendingSends.set(key, existing);
      continue;
    }

    const matchingSend = pendingSends.get(key)?.shift();

    if (!matchingSend) {
      continue;
    }

    if (
      isIgnoredDustPingPongTransfer({
        tokenSymbol: decodedEvent.symbol,
        fromAddress: matchingSend.event.address,
        toAddress: decodedEvent.event.address,
        amount: decodedEvent.value,
      })
    ) {
      continue;
    }

    const timestampSeconds = Number(tx.timestamp ?? 0);
    transfers.push({
      eventIndex: decodedEvent.eventIndex,
      txHash: tx.hash,
      blockHeight: Number(tx.blockHeight ?? 0),
      timestamp: new Date(timestampSeconds * 1000),
      tokenSymbol: decodedEvent.symbol,
      chainName: decodedEvent.chainName,
      fromAddress: matchingSend.event.address,
      toAddress: decodedEvent.event.address,
      amount: decodedEvent.value,
      metadata: buildTransferMetadata(tx, matchingSend, decodedEvent),
    });
  }

  return transfers;
}

function collectBalanceTouches(tx: TransactionData): ParsedBalanceTouch[] {
  const touches = new Map<string, ParsedBalanceTouch>();

  for (const transfer of pairTransferEvents(tx)) {
    for (const address of [transfer.fromAddress, transfer.toAddress]) {
      const key = `${transfer.tokenSymbol}:${address}:transfer`;
      if (!touches.has(key)) {
        touches.set(key, {
          eventIndex: transfer.eventIndex,
          tokenSymbol: transfer.tokenSymbol,
          chainName: transfer.chainName,
          address,
          reason: "transfer",
        });
      }
    }
  }

  const txEvents = tx.events ?? [];
  const gasPaymentsByAddress = extractGasPaymentAmounts(tx);

  for (const [eventIndex, event] of txEvents.entries()) {
    if (!isTokenSupplyEvent(event)) {
      continue;
    }

    const decodedEvent = decodeTokenEvent(event, eventIndex);
    if (!decodedEvent) {
      continue;
    }

    const address = String(event.address ?? "").trim();

    if (!address) {
      continue;
    }

    const isBurn = event.kind.toLowerCase() === "tokenburn";
    const isGasFee =
      isBurn &&
      decodedEvent.symbol.toUpperCase() === "KCAL" &&
      consumeMatchingGasPayment(
        gasPaymentsByAddress,
        address,
        decodedEvent.value,
      );
    const reason: ParsedBalanceTouch["reason"] = isGasFee
      ? "gas_fee"
      : isBurn
        ? "burn"
        : "mint";

    const key = `${decodedEvent.symbol}:${address}:${reason}`;
    if (!touches.has(key)) {
      touches.set(key, {
        eventIndex,
        tokenSymbol: decodedEvent.symbol,
        chainName: decodedEvent.chainName,
        address,
        reason,
      });
    }
  }

  return [...touches.values()];
}

function collectLedgerEvents(tx: TransactionData): ParsedTokenLedgerEvent[] {
  const ledgerEvents: ParsedTokenLedgerEvent[] = [];
  const txEvents = tx.events ?? [];
  const gasPaymentsByAddress = extractGasPaymentAmounts(tx);

  for (const [eventIndex, event] of txEvents.entries()) {
    if (!isTokenSupplyEvent(event)) {
      continue;
    }

    const decodedEvent = decodeTokenEvent(event, eventIndex);
    if (!decodedEvent) {
      continue;
    }

    const address = String(event.address ?? "").trim();
    if (!address) {
      continue;
    }

    const timestampSeconds = Number(tx.timestamp ?? 0);
    const isBurn = event.kind.toLowerCase() === "tokenburn";
    const isGasFee =
      isBurn &&
      decodedEvent.symbol.toUpperCase() === "KCAL" &&
      consumeMatchingGasPayment(
        gasPaymentsByAddress,
        address,
        decodedEvent.value,
      );
    const eventKind: ParsedTokenLedgerEvent["eventKind"] = isGasFee
      ? "gas_fee"
      : isBurn
        ? "burn"
        : "mint";

    ledgerEvents.push({
      eventIndex,
      txHash: tx.hash,
      blockHeight: Number(tx.blockHeight ?? 0),
      timestamp: new Date(timestampSeconds * 1000),
      tokenSymbol: decodedEvent.symbol,
      chainName: decodedEvent.chainName,
      address,
      relatedAddress: isGasFee
        ? "gas"
        : String(event.contract ?? "").trim() || null,
      eventKind,
      amount: decodedEvent.value,
      metadata: {
        sender: tx.sender,
        gasPayer: tx.gasPayer,
        state: tx.state,
        contract: event.contract,
        eventKinds: [event.kind],
        ...(isGasFee ? { gasFee: true } : {}),
        ...(syncConfig.captureRawEvents ? { rawEvents: [event] } : {}),
      },
    });
  }

  return ledgerEvents;
}

function collectTouchedNodePairs(
  touches: ParsedBalanceTouch[],
): Array<{ address: string; tokenSymbol: string }> {
  const pairs = new Map<string, { address: string; tokenSymbol: string }>();

  for (const touch of touches) {
    const address = String(touch.address ?? "").trim();

    if (!address) {
      continue;
    }

    const key = `${touch.tokenSymbol}:${address}`;
    if (!pairs.has(key)) {
      pairs.set(key, {
        address,
        tokenSymbol: touch.tokenSymbol,
      });
    }
  }

  return [...pairs.values()];
}

export function extractTransfersFromBlock(
  block: Block,
  fallbackBlockHeight?: number,
): ParsedBlockResult {
  const resolvedBlockHeight = resolveBlockHeight(block, fallbackBlockHeight);
  const transfers: ParsedTransfer[] = [];
  const ledgerEvents: ParsedTokenLedgerEvent[] = [];
  const balanceTouches: ParsedBalanceTouch[] = [];

  for (const tx of block.txs ?? []) {
    if (normalizeState(tx.state) === "fault") {
      continue;
    }

    const txTransfers = pairTransferEvents(tx);
    const txLedgerEvents = collectLedgerEvents(tx);
    const txTouches = collectBalanceTouches(tx);

    for (const transfer of txTransfers) {
      transfers.push({
        ...transfer,
        blockHeight: resolvedBlockHeight,
        timestamp: getTimestamp(tx, block),
      });
    }

    for (const touch of txTouches) {
      balanceTouches.push(touch);
    }

    for (const ledgerEvent of txLedgerEvents) {
      ledgerEvents.push({
        ...ledgerEvent,
        blockHeight: resolvedBlockHeight,
        timestamp: getTimestamp(tx, block),
      });
    }
  }

  const touchedNodePairs = collectTouchedNodePairs(balanceTouches);
  const tokenSymbols = [
    ...new Set(balanceTouches.map((touch) => touch.tokenSymbol)),
  ];

  return {
    blockHeight: resolvedBlockHeight,
    transferCount: transfers.length,
    tokenSymbols,
    transfers,
    ledgerEvents,
    touchedNodePairs,
  };
}
