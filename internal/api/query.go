package api

import (
	"net/http"
	"strconv"
	"strings"
)

func intQuery(r *http.Request, key string, def int) int {
	raw := r.URL.Query().Get(key)
	if raw == "" {
		return def
	}
	v, err := strconv.Atoi(raw)
	if err != nil {
		return def
	}
	return v
}

// parseOffset accepts "earliest", "latest" or a non-negative literal offset.
func parseOffset(raw string, earliest, latest int64) (int64, error) {
	raw = strings.TrimSpace(raw)
	switch raw {
	case "", "earliest":
		return earliest, nil
	case "latest":
		return latest, nil
	default:
		v, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || v < 0 {
			return 0, strconv.ErrSyntax
		}
		return v, nil
	}
}
