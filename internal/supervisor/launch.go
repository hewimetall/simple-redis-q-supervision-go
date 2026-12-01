package supervisor

import (
	"os"
	"path/filepath"
	"strings"
)

// PythonLibraryEnv prepends the base interpreter lib directory to
// LD_LIBRARY_PATH. The shell launcher installed as agent-worker does this
// before exec of agent-worker.bin; a direct exec of the ELF in a uv venv
// cannot find libpython3.X.so.1.0. Missing pyvenv.cfg leaves the environment
// unchanged. info, admin, metrics, and worker children all go through here.
func PythonLibraryEnv(env []string, bin string) []string {
	dir, ok := pythonLibDir(bin)
	if !ok {
		return env
	}
	current, _ := EnvValue(env, "LD_LIBRARY_PATH")
	if current == "" {
		return setEnv(env, "LD_LIBRARY_PATH", dir)
	}
	return setEnv(env, "LD_LIBRARY_PATH", dir+":"+current)
}

func pythonLibDir(bin string) (string, bool) {
	resolved := bin
	if real, err := filepath.EvalSymlinks(bin); err == nil {
		resolved = real
	}
	cfgPath := filepath.Join(filepath.Dir(resolved), "..", "pyvenv.cfg")
	text, err := os.ReadFile(cfgPath)
	if err != nil {
		return "", false
	}
	home := cfgField(string(text), "home")
	if home == "" {
		return "", false
	}
	base := filepath.Clean(filepath.Join(home, ".."))
	if real, err := filepath.EvalSymlinks(base); err == nil {
		base = real
	}
	want := pythonMinor(cfgField(string(text), "version"))
	for _, dir := range []string{filepath.Join(base, "lib"), filepath.Join(base, "lib64")} {
		if want != "" {
			if regularFile(filepath.Join(dir, "libpython"+want+".so.1.0")) || regularFile(filepath.Join(dir, "libpython"+want+".so")) {
				return dir, true
			}
			continue
		}
		matches, err := filepath.Glob(filepath.Join(dir, "libpython3.*.so*"))
		if err != nil {
			continue
		}
		for _, match := range matches {
			if regularFile(match) {
				return dir, true
			}
		}
	}
	return "", false
}

func pythonMinor(version string) string {
	version = strings.TrimSpace(version)
	if version == "" {
		return ""
	}
	parts := strings.Split(version, ".")
	if len(parts) < 2 || parts[0] == "" || parts[1] == "" {
		return ""
	}
	return parts[0] + "." + parts[1]
}

func cfgField(text, key string) string {
	for _, line := range strings.Split(text, "\n") {
		line = strings.TrimSpace(line)
		if !strings.HasPrefix(line, key) {
			continue
		}
		rest := strings.TrimSpace(line[len(key):])
		if !strings.HasPrefix(rest, "=") {
			continue
		}
		return strings.TrimSpace(rest[1:])
	}
	return ""
}

func regularFile(path string) bool {
	info, err := os.Stat(path)
	return err == nil && info.Mode().IsRegular()
}
