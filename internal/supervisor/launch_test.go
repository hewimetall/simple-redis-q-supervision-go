package supervisor

import (
	"os"
	"path/filepath"
	"testing"
)

func TestPythonLibFromPyvenv(t *testing.T) {
	root := t.TempDir()
	baseLib := filepath.Join(root, "base", "lib")
	decoy := filepath.Join(root, "base", "lib64")
	if err := os.MkdirAll(baseLib, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(decoy, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(baseLib, "libpython3.12.so.1.0"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(decoy, "libpython3.11.so.1.0"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	binDir := filepath.Join(root, "venv", "bin")
	if err := os.MkdirAll(binDir, 0o755); err != nil {
		t.Fatal(err)
	}
	bin := filepath.Join(binDir, "agent-worker.bin")
	if err := os.WriteFile(bin, []byte("#!/bin/sh\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	cfg := "home = " + filepath.Join(root, "base", "bin") + "\nversion = 3.12.3\n"
	if err := os.WriteFile(filepath.Join(root, "venv", "pyvenv.cfg"), []byte(cfg), 0o644); err != nil {
		t.Fatal(err)
	}
	env := PythonLibraryEnv([]string{"LD_LIBRARY_PATH=/already"}, bin)
	got, ok := EnvValue(env, "LD_LIBRARY_PATH")
	want := baseLib + ":/already"
	if !ok || got != want {
		t.Fatalf("LD_LIBRARY_PATH=%q, want %q", got, want)
	}
	plain := PythonLibraryEnv(nil, filepath.Join(t.TempDir(), "no-such"))
	if _, ok := EnvValue(plain, "LD_LIBRARY_PATH"); ok {
		t.Fatal("missing pyvenv.cfg must leave the path alone")
	}
}

func TestPythonLibWithoutVersion(t *testing.T) {
	root := t.TempDir()
	lib := filepath.Join(root, "base", "lib64")
	if err := os.MkdirAll(lib, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(lib, "libpython3.13.so"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(root, "base", "bin"), 0o755); err != nil {
		t.Fatal(err)
	}
	binDir := filepath.Join(root, "venv", "bin")
	if err := os.MkdirAll(binDir, 0o755); err != nil {
		t.Fatal(err)
	}
	bin := filepath.Join(binDir, "agent-worker.bin")
	if err := os.WriteFile(bin, []byte("x"), 0o755); err != nil {
		t.Fatal(err)
	}
	cfg := "home = " + filepath.Join(root, "base", "bin") + "\n"
	if err := os.WriteFile(filepath.Join(root, "venv", "pyvenv.cfg"), []byte(cfg), 0o644); err != nil {
		t.Fatal(err)
	}
	env := PythonLibraryEnv(nil, bin)
	got, ok := EnvValue(env, "LD_LIBRARY_PATH")
	if !ok || got != lib {
		t.Fatalf("LD_LIBRARY_PATH=%q, want %q", got, lib)
	}
}
