import type { ConsumerGroupRow } from "../api/types";
import { state } from "./state";
import { recordConsumerGroupLag } from "./consumer-group-insights";

export function applyConsumerGroupSnapshot(groups: ConsumerGroupRow[]): void {
  if (!state.data) return;
  recordConsumerGroupLag(state.data.active_cluster.id, groups);
  const current = state.data.consumer_groups ?? [];
  preserveConfirmedLag(current, groups);
  const selectedDetail = current.find((group) => group.group_id === state.selectedGroup);
  if (selectedDetail?.member_details) {
    const replacement = groups.find((group) => group.group_id === selectedDetail.group_id);
    if (replacement) preserveLoadedDetail(replacement, selectedDetail);
  }
  state.data.consumer_groups = groups;
  if (!groups.some((group) => group.group_id === state.selectedGroup)) {
    state.selectedGroup = groups[0]?.group_id ?? null;
  }
}

export function preserveConfirmedLag(current: ConsumerGroupRow[], incoming: ConsumerGroupRow[]): void {
  const previous = new Map(current.map((group) => [group.group_id, group]));
  for (const group of incoming) {
    const prior = previous.get(group.group_id);
    if (!group.lag_available && prior?.lag_available) {
      group.lag_available = true;
      group.lag_stale = true;
      group.offset_count = prior.offset_count;
      group.total_lag = prior.total_lag;
    } else if (group.lag_available) {
      group.lag_stale = false;
    }
  }
}

function preserveLoadedDetail(target: ConsumerGroupRow, source: ConsumerGroupRow): void {
  target.coordinator_id = source.coordinator_id;
  target.coordinator_address = source.coordinator_address;
  target.member_details = source.member_details;
  target.members_truncated = source.members_truncated;
}
