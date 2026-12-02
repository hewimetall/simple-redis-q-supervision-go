package slots

import (
	"os"
	"path/filepath"
	"testing"
)

func TestWipeAndReset(t *testing.T) {
	dir := t.TempDir()
	for _, name := range []string{"gauge_liveall_0.db", "counter_0.db", "keep.txt", "gauge_liveall_1.db"} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	n, err := ResetGauges(dir, 0)
	if err != nil {
		t.Fatal(err)
	}
	if n != 1 {
		t.Fatalf("reset removed %d", n)
	}
	if _, err := os.Stat(filepath.Join(dir, "gauge_liveall_1.db")); err != nil {
		t.Fatal(err)
	}
	n, err = WipeDB(dir)
	if err != nil {
		t.Fatal(err)
	}
	if n != 2 {
		t.Fatalf("wipe removed %d", n)
	}
	if _, err := os.Stat(filepath.Join(dir, "keep.txt")); err != nil {
		t.Fatal(err)
	}
}
