package main

import (
	"maps"
	"testing"
)

func TestProviderLimits(t *testing.T) {
	if m, err := providerLimits(" anthropic=4, gemini=2"); err != nil || !maps.Equal(m, map[string]int{"anthropic": 4, "gemini": 2}) {
		t.Fatalf("got %v %v", m, err)
	}
	if m, err := providerLimits(""); err != nil || m != nil {
		t.Fatalf("empty: %v %v", m, err)
	}
	for _, bad := range []string{"anthropic", "anthropic=0", "=3", "a=x"} {
		if _, err := providerLimits(bad); err == nil {
			t.Errorf("%q: want an error", bad)
		}
	}
}
