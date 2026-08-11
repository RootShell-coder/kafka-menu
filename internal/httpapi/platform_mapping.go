package httpapi

import (
	"github.com/RootShell-coder/kafka-menu/internal/ksqldb"
	"github.com/RootShell-coder/kafka-menu/internal/schemaregistry"
)

func schemaSubjectRows(subjects []schemaregistry.Subject) []SchemaSubjectRow {
	rows := make([]SchemaSubjectRow, 0, len(subjects))
	for _, subject := range subjects {
		rows = append(rows, SchemaSubjectRow{Name: subject.Name})
	}
	return rows
}

func schemaRow(schema schemaregistry.Schema) SchemaRow {
	references := make([]SchemaReferenceRow, 0, len(schema.References))
	for _, reference := range schema.References {
		references = append(references, SchemaReferenceRow{Name: reference.Name, Subject: reference.Subject, Version: reference.Version})
	}
	return SchemaRow{
		Subject:    schema.Subject,
		Version:    schema.Version,
		ID:         schema.ID,
		SchemaType: schema.SchemaType,
		Schema:     schema.Schema,
		References: references,
		Metadata:   schema.Metadata,
		RuleSet:    schema.RuleSet,
	}
}

func ksqlInfoRow(info ksqldb.ServerInfo) KSQLInfoRow {
	return KSQLInfoRow{
		Version:        info.Version,
		KafkaClusterID: info.KafkaClusterID,
		ServiceID:      info.ServiceID,
		ServerStatus:   info.ServerStatus,
	}
}

func ksqlObjectRows(objects []ksqldb.Object) []KSQLObjectRow {
	rows := make([]KSQLObjectRow, 0, len(objects))
	for _, object := range objects {
		rows = append(rows, KSQLObjectRow{
			Kind:        object.Kind,
			Name:        object.Name,
			Topic:       object.Topic,
			KeyFormat:   object.KeyFormat,
			ValueFormat: object.ValueFormat,
			Status:      object.Status,
			Partitions:  object.Partitions,
			Replicas:    object.Replicas,
		})
	}
	return rows
}

func ksqlDetailRow(detail ksqldb.Detail) KSQLDetailRow {
	rows := make([]KSQLPropertyRow, 0, len(detail.Rows))
	for _, row := range detail.Rows {
		rows = append(rows, KSQLPropertyRow{Name: row.Name, Value: row.Value})
	}
	return KSQLDetailRow{Title: detail.Title, Rows: rows, Text: detail.Text}
}

func ksqlQueryResult(result ksqldb.QueryResult) KSQLQueryResult {
	return KSQLQueryResult{
		Columns: append([]string(nil), result.Columns...),
		Rows:    append([][]any(nil), result.Rows...),
		Raw:     append([]byte(nil), result.Raw...),
	}
}
