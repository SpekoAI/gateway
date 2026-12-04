package telemetryid

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
)

var processKey = []byte(rand.Text())

// Anonymous replaces an input identifier with an opaque, process-local one.
// The namespace prevents linking IDs from different parts of the telemetry.
func Anonymous(prefix, id string) string {
	mac := hmac.New(sha256.New, processKey)
	_, _ = mac.Write([]byte(prefix + "\x00" + id))
	return prefix + "_" + hex.EncodeToString(mac.Sum(nil)[:16])
}
