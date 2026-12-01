import test from "node:test";
import assert from "node:assert/strict";
import {
  enumerateDirectedPaths,
  rankTracePaths,
  selectRankingCandidates,
  tracePairKey,
  type DirectedTraceEdge,
} from "./tracePathSearch";

const edge = (
  fromAddress: string,
  toAddress: string,
  weight = 1,
): DirectedTraceEdge => ({ fromAddress, toAddress, weight });

test("only follows transfers in their sending direction", () => {
  const result = enumerateDirectedPaths({
    fromAddress: "S",
    toAddress: "T",
    maxHops: 4,
    maxPaths: 10,
    // B links S and T only through transfers flowing the wrong way.
    edges: [edge("S", "A"), edge("A", "T"), edge("B", "S"), edge("T", "B")],
  });

  assert.deepEqual(result, { paths: [["S", "A", "T"]], truncated: false });
});

test("paths end at the destination, never revisit wallets and come shortest first", () => {
  const result = enumerateDirectedPaths({
    fromAddress: "S",
    toAddress: "T",
    maxHops: 6,
    maxPaths: 10,
    edges: [
      edge("S", "T"),
      edge("S", "A"),
      edge("A", "T"),
      edge("T", "A"),
      edge("A", "B"),
      edge("B", "A"),
      edge("B", "T"),
      edge("B", "S"),
      edge("A", "A"),
    ],
  });

  assert.deepEqual(result.paths, [
    ["S", "T"],
    ["S", "A", "T"],
    ["S", "A", "B", "T"],
  ]);
  assert.equal(result.truncated, false);
});

test("respects maxHops and reports no path when none is short enough", () => {
  const edges = [edge("S", "A"), edge("A", "B"), edge("B", "T")];

  assert.deepEqual(
    enumerateDirectedPaths({ fromAddress: "S", toAddress: "T", maxHops: 2, maxPaths: 10, edges }),
    { paths: [], truncated: false },
  );
  assert.deepEqual(
    enumerateDirectedPaths({ fromAddress: "S", toAddress: "T", maxHops: 3, maxPaths: 10, edges }).paths,
    [["S", "A", "B", "T"]],
  );
});

test("flags truncation only when more paths exist than the candidate or step budget allows", () => {
  const edges = ["A", "B", "C"].flatMap((middle) => [
    edge("S", middle),
    edge(middle, "T"),
  ]);
  const base = { fromAddress: "S", toAddress: "T", maxHops: 3, edges };

  const capped = enumerateDirectedPaths({ ...base, maxPaths: 2 });
  assert.equal(capped.paths.length, 2);
  assert.equal(capped.truncated, true);

  const exact = enumerateDirectedPaths({ ...base, maxPaths: 3 });
  assert.equal(exact.paths.length, 3);
  assert.equal(exact.truncated, false);

  const stepLimited = enumerateDirectedPaths({ ...base, maxPaths: 10, maxSteps: 2 });
  assert.equal(stepLimited.truncated, true);
  assert.ok(stepLimited.paths.length < 3);
});

test("ranking keeps short paths first, then prefers the largest bottleneck volume", () => {
  const stats = new Map(
    [
      ["S", "T", 0.5],
      ["S", "A", 100],
      ["A", "T", 1],
      ["S", "B", 10],
      ["B", "T", 10],
    ].map(([from, to, totalVolume]) => [
      tracePairKey(String(from), String(to)),
      { totalVolume: Number(totalVolume), transactionCount: 1, transactionCountCapped: false },
    ]),
  );

  const ranked = rankTracePaths(
    [
      ["S", "A", "T"],
      ["S", "B", "T"],
      ["S", "T"],
    ],
    stats,
  );

  assert.deepEqual(
    ranked.map(({ nodePath, bottleneckVolume, totalVolume }) => ({
      nodePath,
      bottleneckVolume,
      totalVolume,
    })),
    [
      { nodePath: ["S", "T"], bottleneckVolume: 0.5, totalVolume: 0.5 },
      { nodePath: ["S", "B", "T"], bottleneckVolume: 10, totalVolume: 20 },
      { nodePath: ["S", "A", "T"], bottleneckVolume: 1, totalVolume: 101 },
    ],
  );
});

test("ranking candidates include every path of the cut-off hop count", () => {
  const paths = [["S", "T"], ["S", "A", "T"], ["S", "B", "T"], ["S", "A", "B", "T"]];

  assert.deepEqual(selectRankingCandidates(paths, 2), paths.slice(0, 3));
  assert.deepEqual(selectRankingCandidates(paths, 10), paths);
});

test("enumerateDirectedPaths enforces maxDurationMs wall-clock budget", () => {
  const nodes = Array.from({ length: 12 }, (_, i) => `N${i}`);
  const edges: Array<{ fromAddress: string; toAddress: string }> = [];
  for (let i = 0; i < nodes.length - 1; i += 1) {
    for (let j = i + 1; j < nodes.length; j += 1) {
      edges.push(edge(nodes[i], nodes[j]));
    }
  }

  const originalNow = performance.now;
  let calls = 0;
  performance.now = () => {
    calls += 1;
    // Exceed budget after the 2048-step check fires.
    return calls > 1 ? 500 : 0;
  };

  try {
    const result = enumerateDirectedPaths({
      fromAddress: "N0",
      toAddress: "N11",
      maxHops: 11,
      maxPaths: 10000,
      maxSteps: 10_000_000,
      maxDurationMs: 10,
      edges,
    });
    assert.equal(result.truncated, true);
  } finally {
    performance.now = originalNow;
  }
});
