package storage

import (
	"fmt"
	"strings"
)

func placeholder(index int) string {
	return fmt.Sprintf("$%d", index)
}

func caseInsensitiveOrder(column string) string {
	return "LOWER(" + column + "), " + column
}

func placeholders(count int) string {
	values := make([]string, count)
	for i := range values {
		values[i] = placeholder(i + 1)
	}
	return strings.Join(values, ", ")
}
