package provider

import (
	"fmt"
	"testing"
)

func TestIsRateLimited(t *testing.T) {
	if !IsRateLimited(ErrRateLimited) {
		t.Fatal("ErrRateLimited")
	}
	if !IsRateLimited(fmt.Errorf("wrap: %w", ErrRateLimited)) {
		t.Fatal("wrapped")
	}
	if !IsRateLimited(fmt.Errorf("upstream HTTP 429")) {
		t.Fatal("http 429 text")
	}
	if IsRateLimited(fmt.Errorf("unauthorized")) {
		t.Fatal("false positive")
	}
}
