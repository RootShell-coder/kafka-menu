package httpapi

import (
	"strings"
	"time"
)

type principalFilter struct {
	Text, Access, Status, RoleSet, ClusterID, Provider, Seen string
}

func parsePrincipalFilter(value string) principalFilter {
	filter := principalFilter{}
	text := make([]string, 0)
	for _, term := range strings.Fields(strings.ToLower(value)) {
		key, field, found := strings.Cut(term, ":")
		if !found {
			text = append(text, term)
			continue
		}
		switch key {
		case "access":
			filter.Access = field
		case "status":
			filter.Status = field
		case "role_set", "roleset":
			filter.RoleSet = field
		case "cluster":
			filter.ClusterID = field
		case "provider":
			filter.Provider = field
		case "seen":
			filter.Seen = field
		default:
			text = append(text, term)
		}
	}
	filter.Text = strings.Join(text, " ")
	return filter
}

func principalMatchesFilter(row IdentityPrincipalRow, filter principalFilter, groupTerms map[string]string, clusterMembers map[string]struct{}, now time.Time) bool {
	if filter.Access == "assigned" && len(row.GroupIDs) == 0 || filter.Access == "unassigned" && len(row.GroupIDs) != 0 {
		return false
	}
	suspended := !row.SuspendedAt.IsZero()
	if filter.Status == "active" && suspended || filter.Status == "suspended" && !suspended {
		return false
	}
	if filter.Provider != "" && !strings.Contains(strings.ToLower(row.Source), filter.Provider) {
		return false
	}
	if filter.ClusterID != "" {
		if _, ok := clusterMembers[row.Source+"\x00"+row.ID]; !ok {
			return false
		}
	}
	if filter.RoleSet != "" && !principalHasMatchingRoleSet(row, filter.RoleSet, groupTerms) {
		return false
	}
	if !principalSeenMatches(row.LastSeenAt, filter.Seen, now) {
		return false
	}
	if filter.Text == "" {
		return true
	}
	for _, value := range []string{row.Email, row.Username, row.Source, row.ID, strings.Join(row.GroupIDs, " ")} {
		if strings.Contains(strings.ToLower(value), filter.Text) {
			return true
		}
	}
	return principalHasMatchingRoleSet(row, filter.Text, groupTerms)
}

func principalHasMatchingRoleSet(row IdentityPrincipalRow, term string, groupTerms map[string]string) bool {
	for _, groupID := range row.GroupIDs {
		if strings.Contains(strings.ToLower(groupID+" "+groupTerms[groupID]), term) {
			return true
		}
	}
	return false
}

func principalSeenMatches(lastSeen time.Time, filter string, now time.Time) bool {
	if filter == "" {
		return true
	}
	if filter == "never" {
		return lastSeen.IsZero()
	}
	if lastSeen.IsZero() {
		return false
	}
	durations := map[string]time.Duration{"24h": 24 * time.Hour, "7d": 7 * 24 * time.Hour, "30d": 30 * 24 * time.Hour}
	duration, ok := durations[filter]
	return !ok || !lastSeen.Before(now.Add(-duration))
}
