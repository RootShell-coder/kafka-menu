import type { ConsumerGroupRow, GroupOffsetRow } from "../api/types";

interface LagSample { at: number; lag: number; }
interface OffsetSample { current: number; lag: number; unchangedSince: number; seenAt: number; }

const lagHistory = new Map<string, LagSample[]>();
const offsetHistory = new Map<string, OffsetSample>();
const maximumSamples = 24;

export function recordConsumerGroupLag(clusterID: string, groups: ConsumerGroupRow[]): void {
  const now = Date.now();
  for (const group of groups) {
    if (!group.lag_available) continue;
    const key = resourceKey(clusterID, group.group_id);
    const samples = lagHistory.get(key) ?? [];
    if (samples.at(-1) && now - samples.at(-1)!.at < 2000) continue;
    samples.push({ at: now, lag: group.total_lag });
    lagHistory.set(key, samples.slice(-maximumSamples));
  }
}

export function recordConsumerGroupOffsets(clusterID: string, groupID: string, offsets: GroupOffsetRow[]): void {
  const now = Date.now();
  for (const offset of offsets) {
    const key = offsetKey(clusterID, groupID, offset);
    const previous = offsetHistory.get(key);
    offsetHistory.set(key, {
      current: offset.current,
      lag: offset.lag,
      unchangedSince: previous?.current === offset.current ? previous.unchangedSince : now,
      seenAt: now,
    });
  }
}

export function consumerGroupLagTimeline(clusterID: string, groupID: string): string {
  const samples = lagHistory.get(resourceKey(clusterID, groupID)) ?? [];
  if (!samples.length) return "No confirmed samples";
  const values = samples.map((sample) => sample.lag);
  const max = Math.max(...values, 1);
  const bars = "▁▂▃▄▅▆▇█";
  const chart = values.map((value) => bars[Math.min(bars.length - 1, Math.round((value / max) * (bars.length - 1)))]).join("");
  const ageSeconds = Math.max(0, Math.round((Date.now() - samples.at(-1)!.at) / 1000));
  return `${chart}  ${values.at(-1)} now; ${samples.length} session samples; ${ageSeconds}s ago`;
}

export function stalledConsumerGroupPartitions(clusterID: string, groupID: string, offsets: GroupOffsetRow[]): string {
  const now = Date.now();
  const stalled = offsets.filter((offset) => {
    const sample = offsetHistory.get(offsetKey(clusterID, groupID, offset));
    return sample && sample.lag > 0 && now - sample.unchangedSince >= 10_000 && now - sample.seenAt < 120_000;
  });
  if (!stalled.length) return "None confirmed (requires two samples over at least 10 seconds)";
  return stalled.map((offset) => `${offset.topic}:${offset.partition} lag ${offset.lag}`).join(", ");
}

function resourceKey(clusterID: string, groupID: string): string { return `${clusterID}\u0000${groupID}`; }
function offsetKey(clusterID: string, groupID: string, offset: GroupOffsetRow): string { return `${resourceKey(clusterID, groupID)}\u0000${offset.topic}\u0000${offset.partition}`; }
