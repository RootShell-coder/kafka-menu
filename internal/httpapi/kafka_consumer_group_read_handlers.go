package httpapi

import (
	"context"
	"encoding/hex"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"time"

	"github.com/RootShell-coder/kafka-menu/internal/kafka"
)

func (s Server) handleConsumerGroups(w http.ResponseWriter, r *http.Request) {
	if !allowReadMethod(w, r) {
		return
	}
	response := ConsumerGroupsResponse{ServerTime: time.Now().UTC()}
	if !s.requireKafka(w, &response.ErrorMessage) {
		writeJSON(w, http.StatusOK, response)
		return
	}
	topic := strings.TrimSpace(r.URL.Query().Get("topic"))
	listRequest, textFilter := consumerGroupListRequest(r, topic)
	query, ok := parseListQuery(w, listRequest, map[string]struct{}{"group": {}, "state": {}, "protocol": {}, "members": {}}, fieldSet("group_id", "state", "protocol_type", "protocol", "members", "total_lag", "lag_available", "offset_count"), "group")
	if !ok {
		return
	}
	ctx, cancel := query.context(r.Context())
	defer cancel()
	groups, err := s.kafka.ListConsumerGroups(ctx, s.activeCluster(ctx).Kafka)
	if err != nil {
		response.ErrorMessage = err.Error()
		writeJSON(w, http.StatusOK, response)
		return
	}
	rows := consumerGroupRows(groups)
	if topic != "" {
		rows, err = s.filterConsumerGroupsByTopic(ctx, rows, topic)
		if err != nil {
			response.ErrorMessage = "Filter consumer groups by topic failed"
			writeJSON(w, http.StatusOK, response)
			return
		}
	}
	rows = filterConsumerGroupRows(rows, textFilter)
	sort.SliceStable(rows, func(i, j int) bool {
		var less bool
		switch query.Sort {
		case "state":
			less = rows[i].State < rows[j].State
		case "protocol":
			less = rows[i].Protocol < rows[j].Protocol
		case "members":
			less = rows[i].Members < rows[j].Members
		default:
			less = rows[i].GroupID < rows[j].GroupID
		}
		if query.Desc {
			return !less && !consumerGroupRowsEqual(rows[i], rows[j], query.Sort)
		}
		return less
	})
	response.Groups, response.Total, response.NextPageToken = pageSlice(rows, query)
	if len(response.Groups) > 0 {
		summaries, lagErr := s.consumerGroupLagSummaries(ctx, response.Groups)
		if lagErr != nil {
			response.LagError = "Consumer group lag is temporarily unavailable"
		} else {
			for index := range response.Groups {
				summary := summaries[response.Groups[index].GroupID]
				response.Groups[index].LagAvailable = summary.Available
				response.Groups[index].OffsetCount = summary.OffsetCount
				response.Groups[index].TotalLag = summary.TotalLag
			}
		}
	}
	writeListJSON(w, http.StatusOK, response, "groups", query)
}

func consumerGroupListRequest(r *http.Request, topic string) (*http.Request, string) {
	textFilter := strings.ToLower(strings.TrimSpace(r.URL.Query().Get("filter")))
	if topic == "" {
		return r, textFilter
	}
	clone := r.Clone(r.Context())
	clonedURL := *r.URL
	values := clonedURL.Query()
	values.Set("filter", "topic:"+hex.EncodeToString([]byte(topic))+";filter:"+textFilter)
	clonedURL.RawQuery = values.Encode()
	clone.URL = &clonedURL
	return clone, textFilter
}

func (s Server) filterConsumerGroupsByTopic(ctx context.Context, rows []ConsumerGroupRow, topic string) ([]ConsumerGroupRow, error) {
	matched := make(map[string]struct{})
	for start := 0; start < len(rows); start += 100 {
		end := min(start+100, len(rows))
		groups := make([]string, 0, end-start)
		for _, row := range rows[start:end] {
			groups = append(groups, row.GroupID)
		}
		offsets, err := s.kafka.ListConsumerGroupOffsetsBatch(ctx, s.activeCluster(ctx).Kafka, groups)
		if err != nil {
			return nil, err
		}
		for groupID, groupOffsets := range offsets {
			for _, offset := range groupOffsets {
				if offset.Topic == topic {
					matched[groupID] = struct{}{}
					break
				}
			}
		}
	}
	filtered := make([]ConsumerGroupRow, 0, len(matched))
	for _, row := range rows {
		if _, ok := matched[row.GroupID]; ok {
			filtered = append(filtered, row)
		}
	}
	return filtered, nil
}

func (s Server) consumerGroupLagSummaries(ctx context.Context, rows []ConsumerGroupRow) (map[string]kafka.ConsumerGroupLagSummary, error) {
	result := make(map[string]kafka.ConsumerGroupLagSummary, len(rows))
	cfg := s.activeCluster(ctx).Kafka
	for start := 0; start < len(rows); start += 100 {
		end := start + 100
		if end > len(rows) {
			end = len(rows)
		}
		groups := make([]string, 0, end-start)
		for _, row := range rows[start:end] {
			groups = append(groups, row.GroupID)
		}
		offsets, err := s.kafka.ListConsumerGroupOffsetsBatch(ctx, cfg, groups)
		if err != nil {
			return nil, err
		}
		for group, summary := range kafka.SummarizeConsumerGroupOffsets(groups, offsets) {
			result[group] = summary
		}
	}
	return result, nil
}

func filterConsumerGroupRows(rows []ConsumerGroupRow, filter string) []ConsumerGroupRow {
	if filter == "" {
		return rows
	}
	filtered := make([]ConsumerGroupRow, 0, len(rows))
	for _, row := range rows {
		if strings.Contains(strings.ToLower(strings.Join([]string{row.GroupID, row.State, row.ProtocolType, row.Protocol}, "\x00")), filter) {
			filtered = append(filtered, row)
		}
	}
	return filtered
}

func consumerGroupRowsEqual(left, right ConsumerGroupRow, field string) bool {
	switch field {
	case "state":
		return left.State == right.State
	case "protocol":
		return left.Protocol == right.Protocol
	case "members":
		return left.Members == right.Members
	default:
		return left.GroupID == right.GroupID
	}
}

func (s Server) handleConsumerGroupPath(w http.ResponseWriter, r *http.Request) {
	if s.handleConsumerGroupMutationPath(w, r) {
		return
	}
	if !allowReadMethod(w, r) {
		return
	}
	path := strings.TrimPrefix(r.URL.Path, "/api/v1/consumer-groups/")
	parts := strings.Split(strings.Trim(path, "/"), "/")
	if len(parts) < 1 || len(parts) > 2 || len(parts) == 2 && parts[1] != "offsets" {
		writeAPIError(w, http.StatusNotFound, "not_found", "consumer group API path was not found")
		return
	}
	groupID, err := url.PathUnescape(parts[0])
	if err != nil || strings.TrimSpace(groupID) == "" {
		writeAPIError(w, http.StatusBadRequest, "invalid_path", "consumer group id is required")
		return
	}
	if len(parts) == 1 {
		response := ConsumerGroupDetailResponse{ServerTime: time.Now().UTC()}
		if !s.requireKafka(w, &response.ErrorMessage) {
			writeJSON(w, http.StatusOK, response)
			return
		}
		detail, err := s.kafka.DescribeConsumerGroup(r.Context(), s.activeCluster(r.Context()).Kafka, groupID)
		if err != nil {
			response.ErrorMessage = err.Error()
			writeJSON(w, http.StatusOK, response)
			return
		}
		response.Group = consumerGroupDetailRow(detail)
		writeJSON(w, http.StatusOK, response)
		return
	}
	response := GroupOffsetsResponse{ServerTime: time.Now().UTC()}
	if !s.requireKafka(w, &response.ErrorMessage) {
		writeJSON(w, http.StatusOK, response)
		return
	}
	query, ok := parseListQuery(w, r, map[string]struct{}{"topic": {}, "partition": {}, "current": {}, "lag": {}}, fieldSet("group_id", "topic", "partition", "current", "log_end", "lag", "metadata", "error_message"), "topic")
	if !ok {
		return
	}
	ctx, cancel := query.context(r.Context())
	defer cancel()
	offsets, err := s.kafka.ListConsumerGroupOffsets(ctx, s.activeCluster(ctx).Kafka, groupID)
	if err != nil {
		response.ErrorMessage = err.Error()
		writeJSON(w, http.StatusOK, response)
		return
	}
	rows := groupOffsetRows(offsets)
	if query.Filter != "" {
		filtered := rows[:0]
		for _, row := range rows {
			if strings.Contains(strings.ToLower(row.Topic), query.Filter) {
				filtered = append(filtered, row)
			}
		}
		rows = filtered
	}
	sort.SliceStable(rows, func(i, j int) bool {
		comparison := 0
		switch query.Sort {
		case "partition":
			comparison = int(rows[i].Partition - rows[j].Partition)
		case "current":
			if rows[i].Current < rows[j].Current {
				comparison = -1
			} else if rows[i].Current > rows[j].Current {
				comparison = 1
			}
		case "lag":
			if rows[i].Lag < rows[j].Lag {
				comparison = -1
			} else if rows[i].Lag > rows[j].Lag {
				comparison = 1
			}
		default:
			comparison = strings.Compare(rows[i].Topic, rows[j].Topic)
			if comparison == 0 {
				comparison = int(rows[i].Partition - rows[j].Partition)
			}
		}
		if query.Desc {
			return comparison > 0
		}
		return comparison < 0
	})
	response.Offsets, response.Total, response.NextPageToken = pageSlice(rows, query)
	writeListJSON(w, http.StatusOK, response, "offsets", query)
}
