package httpapi

import "github.com/RootShell-coder/kafka-menu/internal/storage"

func kerberosMaterialRows(materials []storage.KerberosMaterial) []KerberosMaterialRow {
	rows := make([]KerberosMaterialRow, 0, len(materials))
	for _, material := range materials {
		rows = append(rows, KerberosMaterialRow{ID: material.ID, Kind: material.Kind, ReferenceCount: material.ReferenceCount, CreatedAt: material.CreatedAt, UpdatedAt: material.UpdatedAt})
	}
	return rows
}
