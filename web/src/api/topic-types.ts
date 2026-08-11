export interface TopicRow { name: string; partitions: number; replication_factor: number; internal: boolean; cleanup_policy: string; retention: string; }
export interface TopicDetailRow { name: string; internal: boolean; partitions: PartitionRow[]; configs: Record<string, string>; config_entries: TopicConfigRow[]; }
export interface PartitionRow { id: number; leader: number; leader_epoch: number; replicas: number[]; isr: number[]; offline_replicas: number[]; oldest: number; newest: number; }
export interface TopicConfigRow { name: string; value?: string; source: string; readonly: boolean; default: boolean; sensitive: boolean; }
