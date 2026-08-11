export interface CapabilityState {
  can_read: boolean;
  can_write: boolean;
  can_manage_clusters: boolean;
  can_view_audit: boolean;
  write_reason: string;
}

export interface NavigationItem {
  group: string;
  key: string;
  label: string;
  active: boolean;
}

export interface Metric {
  label: string;
  value: string;
  detail: string;
}

export interface APIStrategy {
  mode: string;
  primary: string;
  browser: string;
  streaming: string[];
  notes: string[];
}
