package httpapi

import "time"

type ClusterListResponse struct {
	ServerTime             time.Time    `json:"server_time"`
	Clusters               []ClusterRow `json:"clusters"`
	Total                  int          `json:"total"`
	SupportedKafkaVersions []string     `json:"supported_kafka_versions"`
}
type ClusterResponse struct {
	ServerTime time.Time  `json:"server_time"`
	Cluster    ClusterRow `json:"cluster"`
}
type ClusterTLSMaterialsResponse struct {
	ServerTime    time.Time `json:"server_time"`
	CARef         string    `json:"ca_ref"`
	ClientCertRef string    `json:"client_cert_ref"`
	ClientKeyRef  string    `json:"client_key_ref"`
}
type ClusterKerberosSettingsResponse struct {
	ServerTime        time.Time `json:"server_time"`
	KerberosService   string    `json:"kerberos_service"`
	KerberosRealm     string    `json:"kerberos_realm"`
	KerberosConfigRef string    `json:"kerberos_config_ref"`
	KerberosAuthType  string    `json:"kerberos_auth_type"`
	KerberosKeytabRef string    `json:"kerberos_keytab_ref"`
	KerberosCCacheRef string    `json:"kerberos_ccache_ref"`
}
type ClusterExportResponse struct {
	ServerTime time.Time    `json:"server_time"`
	Clusters   []ClusterRow `json:"clusters"`
	Total      int          `json:"total"`
}
type ClusterImportResponse struct {
	ServerTime time.Time `json:"server_time"`
	Imported   int       `json:"imported"`
}
type CertificateMaterialListResponse struct {
	ServerTime time.Time                `json:"server_time"`
	Materials  []CertificateMaterialRow `json:"materials"`
	Total      int                      `json:"total"`
}
type CertificateMaterialResponse struct {
	ServerTime time.Time              `json:"server_time"`
	Material   CertificateMaterialRow `json:"material"`
}
type CertificateMaterialRow struct {
	ID             string    `json:"id"`
	Kind           string    `json:"kind"`
	ReferenceCount int       `json:"reference_count"`
	CreatedAt      time.Time `json:"created_at,omitempty"`
	UpdatedAt      time.Time `json:"updated_at,omitempty"`
}
type KerberosMaterialListResponse struct {
	ServerTime time.Time             `json:"server_time"`
	Materials  []KerberosMaterialRow `json:"materials"`
	Total      int                   `json:"total"`
}
type KerberosMaterialResponse struct {
	ServerTime time.Time           `json:"server_time"`
	Material   KerberosMaterialRow `json:"material"`
}
type KerberosMaterialRow struct {
	ID             string    `json:"id"`
	Kind           string    `json:"kind"`
	ReferenceCount int       `json:"reference_count"`
	CreatedAt      time.Time `json:"created_at,omitempty"`
	UpdatedAt      time.Time `json:"updated_at,omitempty"`
}
type ClusterTestResponse struct {
	ServerTime   time.Time `json:"server_time"`
	Success      bool      `json:"success"`
	ErrorMessage string    `json:"error_message,omitempty"`
	Overview     []Metric  `json:"overview,omitempty"`
}
type SettingsResponse struct {
	ServerTime time.Time       `json:"server_time"`
	Sections   []SettingsGroup `json:"sections"`
	Total      int             `json:"total"`
}
type SettingsGroup struct {
	Name string       `json:"name"`
	Rows []SettingRow `json:"rows"`
}
type SettingRow struct {
	Key    string `json:"key"`
	Value  string `json:"value"`
	Detail string `json:"detail"`
}
type CapabilityCatalogResponse struct {
	ServerTime   time.Time       `json:"server_time"`
	Capabilities []CapabilityRow `json:"capabilities"`
	Total        int             `json:"total"`
}
type GroupsResponse struct {
	ServerTime time.Time  `json:"server_time"`
	Groups     []GroupRow `json:"groups"`
	Total      int        `json:"total"`
}
type RolesResponse struct {
	ServerTime time.Time `json:"server_time"`
	Roles      []RoleRow `json:"roles"`
	Total      int       `json:"total"`
}
type RoleResponse struct {
	ServerTime time.Time `json:"server_time"`
	Role       RoleRow   `json:"role"`
}
type RoleUsageResponse struct {
	ServerTime time.Time `json:"server_time"`
	Role       RoleRow   `json:"role"`
	RoleSetIDs []string  `json:"role_set_ids"`
	Total      int       `json:"total"`
}
type RoleRow struct {
	ID          string          `json:"id"`
	Name        string          `json:"name"`
	Description string          `json:"description"`
	Kind        string          `json:"kind"`
	ReadOnly    bool            `json:"readonly"`
	Version     int             `json:"version"`
	ArchivedAt  string          `json:"archived_at,omitempty"`
	Permissions []PermissionRow `json:"permissions"`
}
type PermissionRow struct {
	Resource string `json:"resource"`
	Action   string `json:"action"`
}
type RoleBindingRow struct {
	RoleID           string   `json:"role_id"`
	ClusterPatterns  []string `json:"cluster_patterns,omitempty"`
	ResourcePatterns []string `json:"resource_patterns,omitempty"`
}
type GroupResponse struct {
	ServerTime time.Time `json:"server_time"`
	Group      GroupRow  `json:"group"`
}
type IdentityPrincipalListResponse struct {
	ServerTime    time.Time              `json:"server_time"`
	Principals    []IdentityPrincipalRow `json:"principals"`
	Total         int                    `json:"total"`
	NextPageToken string                 `json:"next_page_token,omitempty"`
}
type IdentityPrincipalRow struct {
	Source         string    `json:"source"`
	ID             string    `json:"id"`
	Username       string    `json:"username,omitempty"`
	Email          string    `json:"email,omitempty"`
	CreatedAt      time.Time `json:"created_at,omitempty"`
	LastSeenAt     time.Time `json:"last_seen_at,omitempty"`
	SuspendedAt    time.Time `json:"suspended_at,omitempty"`
	ActiveSessions int       `json:"active_sessions"`
	GroupIDs       []string  `json:"group_ids"`
}
type EffectiveAccessResponse struct {
	ServerTime   time.Time                    `json:"server_time"`
	Principal    PrincipalRow                 `json:"principal"`
	Group        GroupRow                     `json:"group"`
	Capabilities []EffectiveCapabilityRow     `json:"capabilities"`
	Cluster      EffectiveAccessClusterPolicy `json:"cluster"`
	Total        int                          `json:"total"`
}
type RootSessionRequest struct {
	Password string `json:"password"`
}

type RootPasswordRotationRequest struct {
	CurrentPassword string `json:"current_password"`
	NewPassword     string `json:"new_password"`
}
type RootSessionResponse struct {
	ServerTime        time.Time    `json:"server_time"`
	Available         bool         `json:"available"`
	Authenticated     bool         `json:"authenticated"`
	RotationAvailable bool         `json:"rotation_available"`
	Principal         PrincipalRow `json:"principal,omitempty"`
	Group             GroupRow     `json:"group,omitempty"`
	ExpiresAt         time.Time    `json:"expires_at,omitempty"`
}
type OIDCSessionResponse struct {
	ServerTime    time.Time    `json:"server_time"`
	Available     bool         `json:"available"`
	Authenticated bool         `json:"authenticated"`
	Assigned      bool         `json:"assigned"`
	Principal     PrincipalRow `json:"principal,omitempty"`
	Username      string       `json:"username,omitempty"`
	Group         GroupRow     `json:"group,omitempty"`
	ExpiresAt     time.Time    `json:"expires_at,omitempty"`
	LoginURL      string       `json:"login_url,omitempty"`
	LogoutURL     string       `json:"logout_url,omitempty"`
}
type CapabilityRow struct {
	Name                    string `json:"name"`
	Description             string `json:"description"`
	RequiresWritableCluster bool   `json:"requires_writable_cluster"`
	Dangerous               bool   `json:"dangerous"`
	Resource                string `json:"resource"`
	Action                  string `json:"action"`
	Category                string `json:"category"`
	ResourceLabel           string `json:"resource_label"`
	ActionLabel             string `json:"action_label"`
}
type GroupRow struct {
	ID           string               `json:"id"`
	Name         string               `json:"name"`
	Description  string               `json:"description"`
	Kind         string               `json:"kind"`
	OwnerSource  string               `json:"owner_source"`
	OwnerID      string               `json:"owner_id"`
	ReadOnly     bool                 `json:"readonly"`
	LocalOnly    bool                 `json:"local_only"`
	Version      int                  `json:"version"`
	Capabilities []CapabilityGrantRow `json:"capabilities"`
	RoleBindings []RoleBindingRow     `json:"role_bindings"`
}
type CapabilityGrantRow struct {
	Capability            string   `json:"capability"`
	ClusterIDs            []string `json:"cluster_ids,omitempty"`
	TopicPatterns         []string `json:"topic_patterns,omitempty"`
	ConsumerGroupPatterns []string `json:"consumer_group_patterns,omitempty"`
	SchemaSubjectPatterns []string `json:"schema_subject_patterns,omitempty"`
	KSQLDBObjectPatterns  []string `json:"ksqldb_object_patterns,omitempty"`
}
type PrincipalRow struct {
	ID     string `json:"id"`
	Source string `json:"source"`
}
type EffectiveCapabilityRow struct {
	Name    string `json:"name"`
	Granted bool   `json:"granted"`
	Allowed bool   `json:"allowed"`
	Code    string `json:"code,omitempty"`
	Reason  string `json:"reason,omitempty"`
}
type EffectiveAccessClusterPolicy struct {
	ID              string `json:"id"`
	Name            string `json:"name"`
	ReadOnly        bool   `json:"readonly"`
	CredentialsMode string `json:"credentials_mode"`
}
