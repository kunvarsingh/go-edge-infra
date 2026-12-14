package dispatcher

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strconv"
	"strings"
	"time"
)

// SignPayload creates a Stripe-style HMAC-SHA256 header value: "t=<unix>,v1=<hex>".
func SignPayload(secret []byte, ts time.Time, payload []byte) string {
	timestamp := strconv.FormatInt(ts.Unix(), 10)
	mac := hmac.New(sha256.New, secret)
	mac.Write([]byte(timestamp))
	mac.Write([]byte("."))
	mac.Write(payload)
	sig := hex.EncodeToString(mac.Sum(nil))
	return fmt.Sprintf("t=%s,v1=%s", timestamp, sig)
}

// VerifySignature validates a webhook signature header within maxAge tolerance.
func VerifySignature(secret []byte, header string, payload []byte, now time.Time, maxAge time.Duration) bool {
	var tsStr, v1Hex string
	for _, part := range strings.Split(header, ",") {
		part = strings.TrimSpace(part)
		if strings.HasPrefix(part, "t=") {
			tsStr = strings.TrimPrefix(part, "t=")
		} else if strings.HasPrefix(part, "v1=") {
			v1Hex = strings.TrimPrefix(part, "v1=")
		}
	}
	if tsStr == "" || v1Hex == "" {
		return false
	}
	tsUnix, err := strconv.ParseInt(tsStr, 10, 64)
	if err != nil {
		return false
	}
	if maxAge > 0 {
		diff := now.Sub(time.Unix(tsUnix, 0))
		if diff < 0 {
			diff = -diff
		}
		if diff > maxAge {
			return false
		}
	}
	provided, err := hex.DecodeString(v1Hex)
	if err != nil {
		return false
	}
	mac := hmac.New(sha256.New, secret)
	mac.Write([]byte(tsStr))
	mac.Write([]byte("."))
	mac.Write(payload)
	expected := mac.Sum(nil)
	return hmac.Equal(expected, provided)
}
