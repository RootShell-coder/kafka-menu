package storage

import (
	"strconv"
	"time"
)

func dbBool(value any) bool {
	switch v := value.(type) {
	case bool:
		return v
	case int:
		return v != 0
	case int64:
		return v != 0
	case []byte:
		return string(v) == "1" || string(v) == "true"
	case string:
		parsed, err := strconv.ParseBool(v)
		if err == nil {
			return parsed
		}
		return v == "1"
	default:
		return false
	}
}

func parseDBTime(value any) time.Time {
	switch v := value.(type) {
	case time.Time:
		return v.UTC()
	case []byte:
		return parseDBTimeString(string(v))
	case string:
		return parseDBTimeString(v)
	default:
		return time.Time{}
	}
}

func parseDBTimeString(value string) time.Time {
	parsed, err := time.Parse(time.RFC3339Nano, value)
	if err != nil {
		return time.Time{}
	}
	return parsed
}

func dbTimeValue(value time.Time) string {
	return value.UTC().Format(time.RFC3339Nano)
}

func dbTimeNow() string {
	return dbTimeValue(time.Now())
}
