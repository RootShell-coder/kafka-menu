package httpapi

import "sort"

func pagePrincipalRows(rows []IdentityPrincipalRow, query listQuery) ([]IdentityPrincipalRow, int, string) {
	sort.SliceStable(rows, func(i, j int) bool {
		left, right := principalCursorKey(rows[i], query.Sort), principalCursorKey(rows[j], query.Sort)
		if query.Desc {
			return left > right
		}
		return left < right
	})
	total := len(rows)
	start := 0
	if query.After != "" {
		start = sort.Search(len(rows), func(index int) bool {
			key := principalCursorKey(rows[index], query.Sort)
			if query.Desc {
				return key < query.After
			}
			return key > query.After
		})
	} else if query.Offset > 0 {
		// Accept version 1 cursors during a rolling deployment.
		start = query.Offset
	}
	if start >= total {
		return []IdentityPrincipalRow{}, total, ""
	}
	end := start + query.PageSize
	if end > total {
		end = total
	}
	next := ""
	if end < total {
		next = encodeKeysetListCursor(principalCursorKey(rows[end-1], query.Sort), query)
	}
	return rows[start:end], total, next
}

func principalCursorKey(row IdentityPrincipalRow, sortField string) string {
	return principalSortValue(row, sortField) + "\x00" + row.Source + "\x00" + row.ID
}
