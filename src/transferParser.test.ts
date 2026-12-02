import test from "node:test";
import assert from "node:assert/strict";
import type { Block } from "phantasma-sdk-ts";
import {
  extractTransfersFromBlock,
  isIgnoredDustPingPongTransfer,
} from "./transferParser";

test("extractTransfersFromBlock classifies KCAL gas fee burns separately from transfers", () => {
  // TokenBurn: KCAL (500000), TokenSend/Receive: SOUL (100000000)
  // GasPayment: raw amount=500000 matches TokenBurn.value
  const hexEncodeInt = (n: bigint) => {
    const bytes: number[] = [];
    let v = n;
    while (v > 0n) {
      bytes.push(Number(v & 0xffn));
      v >>= 8n;
    }
    return bytes;
  };
  const encodeTokenData = (symbol: string, value: bigint, chain = "main") => {
    const symBytes = [...Buffer.from(symbol, "utf8")];
    const valBytes = hexEncodeInt(value);
    const chainBytes = [...Buffer.from(chain, "utf8")];
    return Buffer.from([
      symBytes.length,
      ...symBytes,
      valBytes.length,
      ...valBytes,
      chainBytes.length,
      ...chainBytes,
    ])
      .toString("hex")
      .toUpperCase();
  };
  const encodeGasData = (amount: bigint, price = 1n, endAmount = 0n) => {
    // PhantasmaTS.getGasEventData expects:
    // byte len (address string/bytes length prefix), bytes, varint price, varint amount, varint endAmount
    const addrHex = "02000D6E4079E36703EBD37C00722F5891D28B0E2811DC114B129215123ADCCE3605";
    const addrBuf = Buffer.from(addrHex, "hex");
    const encVarInt = (v: bigint): number[] => {
      if (v === 0n) return [0];
      const b = hexEncodeInt(v);
      return [b.length, ...b];
    };
    return Buffer.concat([
      Buffer.from([addrBuf.length]),
      addrBuf,
      Buffer.from(encVarInt(price)),
      Buffer.from(encVarInt(amount)),
      Buffer.from(encVarInt(endAmount)),
    ])
      .toString("hex")
      .toUpperCase();
  };

  const payer = "P2K8mNxHvT3qAaBpFsuWcY9JeGKd4kQ7Rmj6CiDyEF";
  const recipient = "P2Kd4TsHvN8wMqBbCpRsuY3K7Je5FXZ9kQ6Lmj4WXyz";

  const block = {
    height: "9324132",
    timestamp: 1700000000,
    txs: [
      {
        hash: "TX_GAS_PLUS_TRANSFER",
        state: "Halt",
        sender: payer,
        gasPayer: payer,
        fee: "168510000",
        timestamp: 1700000000,
        blockHeight: "9324132",
        events: [
          {
            kind: "GasEscrow",
            address: payer,
            contract: "gas",
            data: encodeGasData(210000000n),
          },
          {
            kind: "TokenBurn",
            address: payer,
            contract: "token",
            data: encodeTokenData("KCAL", 168510000n),
          },
          {
            kind: "TokenBurn",
            address: payer,
            contract: "token",
            data: encodeTokenData("KCAL", 500000000n),
          },
          {
            kind: "TokenBurn",
            address: payer,
            contract: "token",
            data: encodeTokenData("SOUL", 100000000n),
          },
          {
            kind: "TokenSend",
            address: payer,
            contract: "token",
            data: encodeTokenData("KCAL", 500000n),
          },
          {
            kind: "TokenReceive",
            address: recipient,
            contract: "token",
            data: encodeTokenData("KCAL", 500000n),
          },
          {
            kind: "GasPayment",
            address: payer,
            contract: "gas",
            data: encodeGasData(168510000n),
          },
        ],
      },
    ],
  } as unknown as Block;

  const parsed = extractTransfersFromBlock(block);
  assert.equal(parsed.transfers.length, 1);
  assert.equal(parsed.transfers[0].tokenSymbol, "KCAL");
  assert.equal(parsed.transfers[0].amount, "500000");

  assert.equal(parsed.ledgerEvents.length, 3);
  const [gasBurn, voluntaryKcalBurn, soulBurn] = parsed.ledgerEvents;

  assert.equal(gasBurn.tokenSymbol, "KCAL");
  assert.equal(gasBurn.eventKind, "gas_fee");
  assert.equal(gasBurn.relatedAddress, "gas");
  assert.equal(gasBurn.amount, "168510000");

  assert.equal(voluntaryKcalBurn.tokenSymbol, "KCAL");
  assert.equal(voluntaryKcalBurn.eventKind, "burn");
  assert.equal(voluntaryKcalBurn.amount, "500000000");

  assert.equal(soulBurn.tokenSymbol, "SOUL");
  assert.equal(soulBurn.eventKind, "burn");
});

test("extractTransfersFromBlock filters 0.00005 KCAL ping-pong transfers while preserving normal transfers", () => {
  const botA = "P2KCeb65Fa8Rhfjjfroh5iA4K6jTEqKuYWfe8LnpeYBEx26";
  const botB = "P2KFindrbe7eu3Z3CJdXh7CYwmfcobLtF38P5qvqLSJrcLK";
  const thirdWallet = "P2Kd4TsHvN8wMqBbCpRsuY3K7Je5FXZ9kQ6Lmj4WXyz";

  const hexEncodeInt = (n: bigint) => {
    const bytes: number[] = [];
    let v = n;
    while (v > 0n) {
      bytes.push(Number(v & 0xffn));
      v >>= 8n;
    }
    return bytes;
  };
  const encodeTokenData = (symbol: string, value: bigint, chain = "main") => {
    const symBytes = [...Buffer.from(symbol, "utf8")];
    const valBytes = hexEncodeInt(value);
    const chainBytes = [...Buffer.from(chain, "utf8")];
    return Buffer.from([
      symBytes.length,
      ...symBytes,
      valBytes.length,
      ...valBytes,
      chainBytes.length,
      ...chainBytes,
    ])
      .toString("hex")
      .toUpperCase();
  };
  const encodeGasData = (amount: bigint, price = 1n, endAmount = 0n) => {
    const addrHex =
      "02000D6E4079E36703EBD37C00722F5891D28B0E2811DC114B129215123ADCCE3605";
    const addrBuf = Buffer.from(addrHex, "hex");
    const encVarInt = (v: bigint): number[] => {
      if (v === 0n) return [0];
      const b = hexEncodeInt(v);
      return [b.length, ...b];
    };
    return Buffer.concat([
      Buffer.from([addrBuf.length]),
      addrBuf,
      Buffer.from(encVarInt(price)),
      Buffer.from(encVarInt(amount)),
      Buffer.from(encVarInt(endAmount)),
    ])
      .toString("hex")
      .toUpperCase();
  };

  assert.equal(
    isIgnoredDustPingPongTransfer({
      tokenSymbol: "KCAL",
      fromAddress: botA,
      toAddress: botB,
      amount: "500000",
    }),
    true,
  );
  assert.equal(
    isIgnoredDustPingPongTransfer({
      tokenSymbol: "KCAL",
      fromAddress: botA,
      toAddress: botB,
      amount: "10000000000",
    }),
    false,
  );
  assert.equal(
    isIgnoredDustPingPongTransfer({
      tokenSymbol: "KCAL",
      fromAddress: botA,
      toAddress: thirdWallet,
      amount: "500000",
    }),
    false,
  );

  const block = {
    height: "9324133",
    timestamp: 1700000010,
    txs: [
      {
        hash: "TX_PING_PONG_ONLY",
        state: "Halt",
        sender: botA,
        gasPayer: botA,
        fee: "168510000",
        timestamp: 1700000010,
        blockHeight: "9324133",
        events: [
          {
            kind: "TokenBurn",
            address: botA,
            contract: "token",
            data: encodeTokenData("KCAL", 168510000n),
          },
          {
            kind: "TokenSend",
            address: botA,
            contract: "token",
            data: encodeTokenData("KCAL", 500000n),
          },
          {
            kind: "TokenReceive",
            address: botB,
            contract: "token",
            data: encodeTokenData("KCAL", 500000n),
          },
          {
            kind: "TokenSend",
            address: botA,
            contract: "token",
            data: encodeTokenData("KCAL", 10000000000n),
          },
          {
            kind: "TokenReceive",
            address: botB,
            contract: "token",
            data: encodeTokenData("KCAL", 10000000000n),
          },
          {
            kind: "TokenSend",
            address: botA,
            contract: "token",
            data: encodeTokenData("KCAL", 500000n),
          },
          {
            kind: "TokenReceive",
            address: thirdWallet,
            contract: "token",
            data: encodeTokenData("KCAL", 500000n),
          },
          {
            kind: "GasPayment",
            address: botA,
            contract: "gas",
            data: encodeGasData(168510000n),
          },
        ],
      },
    ],
  } as unknown as Block;

  const parsed = extractTransfersFromBlock(block);
  assert.equal(parsed.transfers.length, 2);
  assert.equal(parsed.transfers[0].toAddress, botB);
  assert.equal(parsed.transfers[0].amount, "10000000000");
  assert.equal(parsed.transfers[1].toAddress, thirdWallet);
  assert.equal(parsed.transfers[1].amount, "500000");
  assert.equal(parsed.ledgerEvents.length, 1);
  assert.equal(parsed.ledgerEvents[0].eventKind, "gas_fee");
});
