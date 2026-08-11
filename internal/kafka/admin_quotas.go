package kafka

import (
	"github.com/IBM/sarama"
	"sort"
	"strings"
)

func (a saramaAdmin) ListClientQuotas() ([]ClientQuota, error) {
	entries, err := a.admin.DescribeClientQuotas(nil, false)
	if err != nil {
		return nil, err
	}

	result := make([]ClientQuota, 0)
	for _, entry := range entries {
		components := quotaComponentsFromSarama(entry.Entity)
		entity := formatClientQuotaEntity(components)
		keys := make([]string, 0, len(entry.Values))
		for key := range entry.Values {
			keys = append(keys, key)
		}
		sort.Strings(keys)
		for _, key := range keys {
			result = append(result, ClientQuota{
				Entity: entity, Components: append([]ClientQuotaEntityComponent(nil), components...), ConfigKey: key, Value: entry.Values[key],
			})
		}
	}
	sort.Slice(result, func(i, j int) bool {
		if result[i].Entity != result[j].Entity {
			return result[i].Entity < result[j].Entity
		}
		return result[i].ConfigKey < result[j].ConfigKey
	})
	return result, nil
}

func (a saramaAdmin) AlterClientQuota(request AlterClientQuotaRequest) error {
	entity, err := saramaQuotaEntity(request)
	if err != nil {
		return err
	}
	op := sarama.ClientQuotasOp{
		Key:    strings.TrimSpace(request.ConfigKey),
		Value:  request.Value,
		Remove: request.Remove,
	}
	return a.admin.AlterClientQuotas(entity, op, request.ValidateOnly)
}

func quotaComponentsFromSarama(components []sarama.QuotaEntityComponent) []ClientQuotaEntityComponent {
	result := make([]ClientQuotaEntityComponent, 0, len(components))
	for _, component := range components {
		mapped := ClientQuotaEntityComponent{Type: string(component.EntityType), Match: "exact", Name: component.Name}
		if component.MatchType == sarama.QuotaMatchDefault || strings.TrimSpace(component.Name) == "" {
			mapped.Match = "default"
			mapped.Name = ""
		}
		result = append(result, mapped)
	}
	sort.Slice(result, func(i, j int) bool { return result[i].Type < result[j].Type })
	return result
}

func saramaQuotaEntity(request AlterClientQuotaRequest) ([]sarama.QuotaEntityComponent, error) {
	result := make([]sarama.QuotaEntityComponent, 0, len(request.Entity))
	for _, component := range request.Entity {
		result = append(result, newQuotaEntityComponent(sarama.QuotaEntityType(strings.TrimSpace(component.Type)), component.Match, component.Name))
	}
	return result, nil
}

func newQuotaEntityComponent(entityType sarama.QuotaEntityType, match, entityName string) sarama.QuotaEntityComponent {
	component := sarama.QuotaEntityComponent{EntityType: entityType}
	if strings.EqualFold(strings.TrimSpace(match), "default") {
		component.MatchType = sarama.QuotaMatchDefault
		return component
	}
	component.MatchType = sarama.QuotaMatchExact
	component.Name = strings.TrimSpace(entityName)
	return component
}
