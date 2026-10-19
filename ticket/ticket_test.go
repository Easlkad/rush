package ticket

import (
	"strings"
	"testing"
)

func TestCodes(t *testing.T) {
	if _, err := New("short"); err == nil {
		t.Fatal("a short secret was taken")
	}
	s, _ := New(strings.Repeat("k", 32))
	other, _ := New(strings.Repeat("o", 32))
	code := s.Code("ord_abc.A1")
	if id, ok := s.Parse(code); !ok || id != "ord_abc.A1" {
		t.Fatalf("parse %q: %q %v", code, id, ok)
	}
	if id, ok := s.Parse(" " + strings.ToLower(code) + "\n"); ok {
		// The ID is case sensitive; only the MAC is not.
		t.Fatalf("a lowercased ID parsed: %q", id)
	}
	id, mac, _ := strings.Cut(code, "~")
	if got, ok := s.Parse(" " + id + "~" + strings.ToLower(mac) + "\n"); !ok || got != id {
		t.Fatalf("a typed-in code did not parse: %q %v", got, ok)
	}
	for _, forged := range []string{
		"", "~", code[:len(code)-1], code + "A", "ord_abc.A2~" + mac, other.Code("ord_abc.A1"), "ord_abc.A1",
	} {
		if _, ok := s.Parse(forged); ok {
			t.Errorf("forged %q parsed", forged)
		}
	}
}
