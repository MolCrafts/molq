package protocol

import "encoding/json"

// Int reads a whole JSON number, however it was decoded.
func Int(value any) (int, bool) {
	switch item := value.(type) {
	case int:
		return item, true
	case int64:
		return int(item), true
	case float64:
		if item != float64(int(item)) {
			return 0, false
		}
		return int(item), true
	case json.Number:
		number, err := item.Int64()
		return int(number), err == nil
	default:
		return 0, false
	}
}

// Transient reports that the same call may succeed later: the target or its
// Scheduler is out of reach or busy. Any other error would come back.
func Transient(err error) bool {
	failure, ok := err.(*Error)
	if !ok {
		return false
	}
	switch failure.Kind {
	case "TRANSPORT_UNAVAILABLE", "SCHEDULER_UNAVAILABLE", "STATE_BUSY", "CONNECTION_TIMEOUT", "OUTCOME_UNKNOWN":
		return true
	}
	return false
}
