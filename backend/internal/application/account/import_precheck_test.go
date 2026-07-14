package account

import "testing"

func TestIsPlausibleSSOToken(t *testing.T) {
	good := []string{
		"abcdefghijklmnopqrstuvwxyz012345",
		"sso=abcdefghijklmnopqrstuvwxyz012345",
		"abcdefghijklmnopqrstuvwxyz012345; Path=/",
	}
	for _, value := range good {
		if !isPlausibleSSOToken(value) {
			t.Fatalf("expected good token: %q", value)
		}
	}
	bad := []string{"", "short", "null", "undefined", "sso=", "abc defghijklmnopqrstuvwxyz", "sso=null"}
	for _, value := range bad {
		if isPlausibleSSOToken(value) {
			t.Fatalf("expected bad token: %q", value)
		}
	}
}
