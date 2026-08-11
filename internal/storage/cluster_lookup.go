package storage

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
)

func getCluster(ctx context.Context, query sqlQueryExecutor, id string) (Cluster, error) {
	row := query.QueryRowContext(ctx, fmt.Sprintf(`
SELECT `+clusterSelectColumns+`
FROM clusters WHERE id = %s
`, placeholder(1)), id)
	cluster, err := scanCluster(row)
	if err == sql.ErrNoRows {
		return Cluster{}, ErrNotFound
	}
	return cluster, err
}

func firstEnabledCluster(ctx context.Context, query sqlQueryExecutor, preferredID string) (Cluster, error) {
	if preferredID != "" {
		if cluster, err := getCluster(ctx, query, preferredID); err == nil && cluster.Enabled {
			return cluster, nil
		} else if err != nil && !errors.Is(err, ErrNotFound) {
			return Cluster{}, err
		}
	}
	row := query.QueryRowContext(ctx, `
SELECT `+clusterSelectColumns+`
FROM clusters WHERE enabled = true ORDER BY created_at, id COLLATE "C" LIMIT 1
`)
	cluster, err := scanCluster(row)
	if err == sql.ErrNoRows {
		return Cluster{}, ErrNotFound
	}
	return cluster, err
}
