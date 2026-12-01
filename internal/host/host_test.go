package host

import "testing"

func TestSanitizeReplacesOtherCharacters(t *testing.T) {
	if got := sanitize("My Host/1"); got != "My-Host-1" {
		t.Fatalf("sanitize: got %q", got)
	}
}

func TestNameUsesHostname(t *testing.T) {
	t.Setenv("HOSTNAME", " pod.example ")
	if got := Name(); got != "pod.example" {
		t.Fatalf("Name: got %q", got)
	}
}
