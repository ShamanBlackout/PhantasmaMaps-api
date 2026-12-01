// Pure (DB-free) helpers for directed Source -> Destination path search.

export type DirectedTraceEdge = {
  fromAddress: string;
  toAddress: string;
  // Ordering hint only: higher weights are explored first.
  weight?: number;
};

export type TracePairStats = {
  totalVolume: number;
  transactionCount: number;
  transactionCountCapped: boolean;
};

export type RankedTracePath = {
  nodePath: string[];
  hopCount: number;
  totalVolume: number;
  bottleneckVolume: number;
};

export type TracePathHopTransaction = {
  txHash: string;
  eventIndex: number;
  amount: number;
  timestamp: string | null;
  blockHeight: number;
};

export type TracePathHop = TracePairStats & {
  fromAddress: string;
  toAddress: string;
  transactions: TracePathHopTransaction[];
};

export type TracePathItem = RankedTracePath & {
  hops: TracePathHop[];
};

export type TracePathSearchResult = {
  items: TracePathItem[];
  totalPaths: number;
  truncated: boolean;
};

export function tracePairKey(fromAddress: string, toAddress: string): string {
  return `${fromAddress}->${toAddress}`;
}

export function listPathHops(
  nodePath: readonly string[],
): Array<{ fromAddress: string; toAddress: string }> {
  const hops: Array<{ fromAddress: string; toAddress: string }> = [];
  for (let index = 0; index + 1 < nodePath.length; index += 1) {
    hops.push({ fromAddress: nodePath[index], toAddress: nodePath[index + 1] });
  }
  return hops;
}

function buildOutgoingAdjacency(
  edges: Iterable<DirectedTraceEdge>,
): Map<string, string[]> {
  const weighted = new Map<string, Map<string, number>>();
  for (const edge of edges) {
    const fromAddress = edge.fromAddress;
    const toAddress = edge.toAddress;
    if (!fromAddress || !toAddress || fromAddress === toAddress) continue;

    let targets = weighted.get(fromAddress);
    if (!targets) {
      targets = new Map<string, number>();
      weighted.set(fromAddress, targets);
    }
    const weight = Number(edge.weight) || 0;
    targets.set(toAddress, Math.max(targets.get(toAddress) ?? 0, weight));
  }

  const adjacency = new Map<string, string[]>();
  for (const [fromAddress, targets] of weighted) {
    adjacency.set(
      fromAddress,
      [...targets.entries()]
        .sort(
          (left, right) =>
            right[1] - left[1] || (left[0] < right[0] ? -1 : left[0] > right[0] ? 1 : 0),
        )
        .map(([toAddress]) => toAddress),
    );
  }
  return adjacency;
}

// Shortest number of hops from each address to the destination without
// passing through the source. Used as an admissible pruning bound.
function computeDistancesToDestination(
  adjacency: Map<string, string[]>,
  fromAddress: string,
  toAddress: string,
): Map<string, number> {
  const incoming = new Map<string, string[]>();
  for (const [source, targets] of adjacency) {
    for (const target of targets) {
      let sources = incoming.get(target);
      if (!sources) {
        sources = [];
        incoming.set(target, sources);
      }
      sources.push(source);
    }
  }

  const distances = new Map<string, number>([[toAddress, 0]]);
  let frontier = [toAddress];
  let depth = 0;
  while (frontier.length > 0) {
    depth += 1;
    const next: string[] = [];
    for (const address of frontier) {
      if (address === fromAddress) continue;
      for (const predecessor of incoming.get(address) ?? []) {
        if (distances.has(predecessor)) continue;
        distances.set(predecessor, depth);
        next.push(predecessor);
      }
    }
    frontier = next;
  }
  return distances;
}

/**
 * Enumerates simple directed paths that start at `fromAddress` and end at
 * `toAddress`, shortest first (iterative deepening). Only edges in their
 * transfer direction are followed, no wallet is visited twice, and the
 * destination only ever appears as the final node.
 */
export function enumerateDirectedPaths(options: {
  fromAddress: string;
  toAddress: string;
  maxHops: number;
  maxPaths: number;
  maxSteps?: number;
  maxDurationMs?: number;
  edges: Iterable<DirectedTraceEdge>;
}): { paths: string[][]; truncated: boolean } {
  const { fromAddress, toAddress } = options;
  const maxHops = Math.max(1, Math.floor(options.maxHops));
  const maxPaths = Math.max(1, Math.floor(options.maxPaths));
  const maxSteps = Math.max(1, Math.floor(options.maxSteps ?? 2_000_000));
  const maxDurationMs =
    options.maxDurationMs !== undefined
      ? Math.max(1, Number(options.maxDurationMs))
      : 250;
  const startedAt = performance.now();

  if (!fromAddress || !toAddress || fromAddress === toAddress) {
    return { paths: [], truncated: false };
  }

  const adjacency = buildOutgoingAdjacency(options.edges);
  const distances = computeDistancesToDestination(
    adjacency,
    fromAddress,
    toAddress,
  );
  const shortest = distances.get(fromAddress);
  if (shortest === undefined || shortest > maxHops) {
    return { paths: [], truncated: false };
  }

  const paths: string[][] = [];
  const path = [fromAddress];
  const onPath = new Set<string>(path);
  let steps = 0;
  let stopped = false;
  let truncated = false;

  const visit = (address: string, depth: number, length: number): void => {
    for (const next of adjacency.get(address) ?? []) {
      steps += 1;
      if (steps > maxSteps) {
        stopped = true;
        truncated = true;
        return;
      }
      if ((steps & 2047) === 0 && performance.now() - startedAt > maxDurationMs) {
        stopped = true;
        truncated = true;
        return;
      }

      if (next === toAddress) {
        if (depth + 1 !== length) continue;
        if (paths.length >= maxPaths) {
          stopped = true;
          truncated = true;
          return;
        }
        paths.push([...path, toAddress]);
        continue;
      }

      if (onPath.has(next)) continue;
      const remaining = distances.get(next);
      if (remaining === undefined || depth + 1 + remaining > length) continue;

      path.push(next);
      onPath.add(next);
      visit(next, depth + 1, length);
      onPath.delete(next);
      path.pop();
      if (stopped) return;
    }
  };

  for (let length = shortest; length <= maxHops && !stopped; length += 1) {
    visit(fromAddress, 0, length);
  }

  return { paths, truncated };
}

/**
 * Paths are produced shortest first and ranking is by hop count first, so
 * only paths up to the hop count at which `pathLimit` is reached can make
 * the final list.
 */
export function selectRankingCandidates(
  paths: readonly string[][],
  pathLimit: number,
): string[][] {
  if (paths.length <= pathLimit) return [...paths];
  const cutoffHops = paths[pathLimit - 1].length - 1;
  return paths.filter((nodePath) => nodePath.length - 1 <= cutoffHops);
}

export function rankTracePaths(
  paths: readonly string[][],
  pairStats: ReadonlyMap<string, TracePairStats>,
): RankedTracePath[] {
  return paths
    .map((nodePath) => {
      const volumes = listPathHops(nodePath).map(
        (hop) =>
          pairStats.get(tracePairKey(hop.fromAddress, hop.toAddress))
            ?.totalVolume ?? 0,
      );
      return {
        nodePath: [...nodePath],
        hopCount: volumes.length,
        totalVolume: volumes.reduce((sum, volume) => sum + volume, 0),
        bottleneckVolume: volumes.length > 0 ? Math.min(...volumes) : 0,
      };
    })
    .sort((left, right) => {
      if (left.hopCount !== right.hopCount) {
        return left.hopCount - right.hopCount;
      }
      if (left.bottleneckVolume !== right.bottleneckVolume) {
        return right.bottleneckVolume - left.bottleneckVolume;
      }
      if (left.totalVolume !== right.totalVolume) {
        return right.totalVolume - left.totalVolume;
      }
      const leftKey = left.nodePath.join(">");
      const rightKey = right.nodePath.join(">");
      return leftKey < rightKey ? -1 : leftKey > rightKey ? 1 : 0;
    });
}
