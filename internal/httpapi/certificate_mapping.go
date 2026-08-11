package httpapi

import "github.com/RootShell-coder/kafka-menu/internal/storage"

func certificateMaterialRows(materials []storage.CertificateMaterial) []CertificateMaterialRow {
	rows := make([]CertificateMaterialRow, 0, len(materials))
	for _, material := range materials {
		rows = append(rows, CertificateMaterialRow{
			ID:             material.ID,
			Kind:           material.Kind,
			ReferenceCount: material.ReferenceCount,
			CreatedAt:      material.CreatedAt,
			UpdatedAt:      material.UpdatedAt,
		})
	}
	return rows
}
