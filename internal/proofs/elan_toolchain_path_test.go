package proofs

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"testing"
)

func TestElanToolchainDirName(t *testing.T) {
	tests := []struct {
		name   string
		spec   string
		want   string
		wantOK bool
	}{
		{
			name:   "pinned_lean4_rc",
			spec:   "leanprover/lean4:v4.22.0-rc2",
			want:   "leanprover--lean4---v4.22.0-rc2",
			wantOK: true,
		},
		{
			name:   "trimmed_ascii_whitespace",
			spec:   "  \t\v\fleanprover/lean4:v4.22.0-rc2 \r\n\v\f",
			want:   "leanprover--lean4---v4.22.0-rc2",
			wantOK: true,
		},
		{
			name:   "simple_channel",
			spec:   "stable",
			want:   "stable",
			wantOK: true,
		},
		{
			name:   "empty",
			spec:   "",
			wantOK: false,
		},
		{
			name:   "whitespace_only",
			spec:   "   \t\r\n ",
			wantOK: false,
		},
		{
			name:   "internal_space",
			spec:   "leanprover/lean4 :v4.22.0-rc2",
			wantOK: false,
		},
		{
			name:   "internal_tab",
			spec:   "leanprover/lean4\tv4.22.0-rc2",
			wantOK: false,
		},
		{
			name:   "internal_newline",
			spec:   "leanprover/lean4:v4.22.0-rc2\nleanprover/lean4:v4.23.0",
			wantOK: false,
		},
		{
			name:   "dotdot_prefix",
			spec:   "../escape",
			wantOK: false,
		},
		{
			name:   "dotdot_embedded",
			spec:   "leanprover/..:v4.22.0-rc2",
			wantOK: false,
		},
		{
			name:   "dot_only",
			spec:   ".",
			wantOK: false,
		},
		{
			name:   "backslash",
			spec:   `leanprover\lean4:v4.22.0-rc2`,
			wantOK: false,
		},
		{
			name:   "nul_byte",
			spec:   "leanprover/lean4:v4.22.0\x00rc2",
			wantOK: false,
		},
		{
			name:   "trailing_nbsp",
			spec:   "leanprover/lean4:v4.22.0-rc2\u00a0",
			wantOK: false,
		},
		{
			name:   "leading_nbsp",
			spec:   "\u00a0leanprover/lean4:v4.22.0-rc2",
			wantOK: false,
		},
		{
			name:   "non_ascii_utf8",
			spec:   "leanprover/lean4:v4.22.0-é",
			wantOK: false,
		},
		{
			name:   "ascii_control_char",
			spec:   "leanprover/lean4:v4.22.0\x07",
			wantOK: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := elanToolchainDirName(tc.spec)
			if ok != tc.wantOK || got != tc.want {
				t.Fatalf("elanToolchainDirName(%q) = (%q, %v), want (%q, %v)", tc.spec, got, ok, tc.want, tc.wantOK)
			}
		})
	}
}

func TestFindLakeBinary_ElanCachedToolchainFallback(t *testing.T) {
	if runtime.GOOS != "windows" && isExecutableFile("/opt/homebrew/bin/lake") {
		t.Skip("/opt/homebrew/bin/lake exists on host and takes precedence over cached toolchain fallback")
	}

	lakeExe, leanExe := "lake", "lean"
	if runtime.GOOS == "windows" {
		lakeExe, leanExe = "lake.exe", "lean.exe"
	}

	writeFile := func(t *testing.T, path string, mode os.FileMode) {
		t.Helper()
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatalf("mkdir %s: %v", filepath.Dir(path), err)
		}
		if err := os.WriteFile(path, []byte("#!/bin/sh\n"), mode); err != nil {
			t.Fatalf("write %s: %v", path, err)
		}
	}

	setupHomeAndProofs := func(t *testing.T, toolchainSpec string) (fakeHome, proofsDir, cachedBin string) {
		t.Helper()
		fakeHome = t.TempDir()
		proofsDir = t.TempDir()
		t.Setenv("HOME", fakeHome)
		t.Setenv("USERPROFILE", fakeHome)
		t.Setenv("PATH", "")
		if toolchainSpec != "" {
			if err := os.WriteFile(filepath.Join(proofsDir, "lean-toolchain"), []byte(toolchainSpec), 0o644); err != nil {
				t.Fatalf("write lean-toolchain: %v", err)
			}
		}
		cachedBin = filepath.Join(fakeHome, ".elan", "toolchains", "leanprover--lean4---v4.22.0-rc2", "bin")
		return fakeHome, proofsDir, cachedBin
	}

	t.Run("fallback_when_elan_bin_absent", func(t *testing.T) {
		_, proofsDir, cachedBin := setupHomeAndProofs(t, "leanprover/lean4:v4.22.0-rc2\n")
		wantLake := filepath.Join(cachedBin, lakeExe)
		writeFile(t, wantLake, 0o755)
		writeFile(t, filepath.Join(cachedBin, leanExe), 0o755)

		if got := findLakeBinary(proofsDir); got != wantLake {
			t.Fatalf("findLakeBinary(%q) = %q, want %q", proofsDir, got, wantLake)
		}
	})

	t.Run("symlink_to_regular_executable_accepted", func(t *testing.T) {
		if runtime.GOOS == "windows" {
			t.Skip("symlink creation may require elevated privileges on Windows")
		}
		_, proofsDir, cachedBin := setupHomeAndProofs(t, "leanprover/lean4:v4.22.0-rc2\n")
		targetDir := t.TempDir()
		realLake := filepath.Join(targetDir, "real-lake")
		realLean := filepath.Join(targetDir, "real-lean")
		writeFile(t, realLake, 0o755)
		writeFile(t, realLean, 0o755)
		if err := os.MkdirAll(cachedBin, 0o755); err != nil {
			t.Fatal(err)
		}
		linkLake := filepath.Join(cachedBin, lakeExe)
		linkLean := filepath.Join(cachedBin, leanExe)
		if err := os.Symlink(realLake, linkLake); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(realLean, linkLean); err != nil {
			t.Fatal(err)
		}

		if got := findLakeBinary(proofsDir); got != linkLake {
			t.Fatalf("findLakeBinary(%q) = %q, want symlink %q", proofsDir, got, linkLake)
		}
	})

	t.Run("requires_sibling_lean", func(t *testing.T) {
		_, proofsDir, cachedBin := setupHomeAndProofs(t, "leanprover/lean4:v4.22.0-rc2\n")
		writeFile(t, filepath.Join(cachedBin, lakeExe), 0o755)

		if got := findLakeBinary(proofsDir); got != "" {
			t.Fatalf("findLakeBinary(%q) = %q, want empty when sibling lean is missing", proofsDir, got)
		}
	})

	t.Run("rejects_directories_and_non_executables", func(t *testing.T) {
		_, proofsDir, cachedBin := setupHomeAndProofs(t, "leanprover/lean4:v4.22.0-rc2\n")
		if err := os.MkdirAll(filepath.Join(cachedBin, lakeExe), 0o755); err != nil {
			t.Fatal(err)
		}
		writeFile(t, filepath.Join(cachedBin, leanExe), 0o755)
		if got := findLakeBinary(proofsDir); got != "" {
			t.Fatalf("findLakeBinary(%q) = %q, want empty when lake is a directory", proofsDir, got)
		}

		if runtime.GOOS != "windows" {
			_, proofsDir2, cachedBin2 := setupHomeAndProofs(t, "leanprover/lean4:v4.22.0-rc2\n")
			writeFile(t, filepath.Join(cachedBin2, lakeExe), 0o644)
			writeFile(t, filepath.Join(cachedBin2, leanExe), 0o755)
			if got := findLakeBinary(proofsDir2); got != "" {
				t.Fatalf("findLakeBinary(%q) = %q, want empty when lake is non-executable", proofsDir2, got)
			}

			_, proofsDir3, cachedBin3 := setupHomeAndProofs(t, "leanprover/lean4:v4.22.0-rc2\n")
			writeFile(t, filepath.Join(cachedBin3, lakeExe), 0o755)
			writeFile(t, filepath.Join(cachedBin3, leanExe), 0o644)
			if got := findLakeBinary(proofsDir3); got != "" {
				t.Fatalf("findLakeBinary(%q) = %q, want empty when sibling lean is non-executable", proofsDir3, got)
			}
		}
	})

	t.Run("prefers_elan_bin_over_cached_toolchain", func(t *testing.T) {
		fakeHome, proofsDir, cachedBin := setupHomeAndProofs(t, "leanprover/lean4:v4.22.0-rc2\n")
		writeFile(t, filepath.Join(cachedBin, lakeExe), 0o755)
		writeFile(t, filepath.Join(cachedBin, leanExe), 0o755)
		elanBinLake := filepath.Join(fakeHome, ".elan", "bin", lakeExe)
		writeFile(t, elanBinLake, 0o755)

		if got := findLakeBinary(proofsDir); got != elanBinLake {
			t.Fatalf("findLakeBinary(%q) = %q, want $HOME/.elan/bin %q", proofsDir, got, elanBinLake)
		}
	})

	t.Run("prefers_PATH_over_elan_bin_and_cache", func(t *testing.T) {
		fakeHome, proofsDir, cachedBin := setupHomeAndProofs(t, "leanprover/lean4:v4.22.0-rc2\n")
		writeFile(t, filepath.Join(cachedBin, lakeExe), 0o755)
		writeFile(t, filepath.Join(cachedBin, leanExe), 0o755)
		writeFile(t, filepath.Join(fakeHome, ".elan", "bin", lakeExe), 0o755)

		pathBinDir := t.TempDir()
		pathLake := filepath.Join(pathBinDir, lakeExe)
		writeFile(t, pathLake, 0o755)
		t.Setenv("PATH", pathBinDir)

		if got := findLakeBinary(proofsDir); got != pathLake {
			t.Fatalf("findLakeBinary(%q) = %q, want PATH binary %q", proofsDir, got, pathLake)
		}
	})

	t.Run("missing_or_invalid_toolchain_fails_closed", func(t *testing.T) {
		_, proofsDir, cachedBin := setupHomeAndProofs(t, "")
		writeFile(t, filepath.Join(cachedBin, lakeExe), 0o755)
		writeFile(t, filepath.Join(cachedBin, leanExe), 0o755)
		if got := findLakeBinary(proofsDir); got != "" {
			t.Fatalf("expected empty when lean-toolchain missing, got %q", got)
		}
		if got := findLakeBinary(""); got != "" {
			t.Fatalf("expected empty when proofsDir empty, got %q", got)
		}

		_, badProofsDir, cachedBin2 := setupHomeAndProofs(t, "../escape\n")
		writeFile(t, filepath.Join(cachedBin2, lakeExe), 0o755)
		writeFile(t, filepath.Join(cachedBin2, leanExe), 0o755)
		if got := findLakeBinary(badProofsDir); got != "" {
			t.Fatalf("expected empty when lean-toolchain invalid, got %q", got)
		}

		fakeHome3, nbspProofsDir, cachedBin3 := setupHomeAndProofs(t, "leanprover/lean4:v4.22.0-rc2\u00a0\n")
		writeFile(t, filepath.Join(cachedBin3, lakeExe), 0o755)
		writeFile(t, filepath.Join(cachedBin3, leanExe), 0o755)
		nbspBin := filepath.Join(fakeHome3, ".elan", "toolchains", "leanprover--lean4---v4.22.0-rc2\u00a0", "bin")
		writeFile(t, filepath.Join(nbspBin, lakeExe), 0o755)
		writeFile(t, filepath.Join(nbspBin, leanExe), 0o755)
		if got := findLakeBinary(nbspProofsDir); got != "" {
			t.Fatalf("expected empty when lean-toolchain contains U+00A0, got %q", got)
		}
	})
}

func TestEnvWithPrependedPathDir(t *testing.T) {
	sep := string(os.PathListSeparator)
	dir := filepath.Join(t.TempDir(), "elan", "bin")
	cleanDir := filepath.Clean(dir)

	t.Run("clones_and_prepends_existing_path", func(t *testing.T) {
		orig := []string{"FOO=bar", "PATH=/usr/bin" + sep + "/bin", "BAZ=qux"}
		origCopy := append([]string(nil), orig...)

		got := envWithPrependedPathDir(orig, dir+string(os.PathSeparator))
		if !reflect.DeepEqual(orig, origCopy) {
			t.Fatalf("baseEnv mutated: got %v, want %v", orig, origCopy)
		}
		want := []string{"FOO=bar", "PATH=" + cleanDir + sep + "/usr/bin" + sep + "/bin", "BAZ=qux"}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("envWithPrependedPathDir = %v, want %v", got, want)
		}
	})

	t.Run("empty_path_has_no_trailing_separator", func(t *testing.T) {
		orig := []string{"FOO=1", "PATH="}
		got := envWithPrependedPathDir(orig, dir)
		want := []string{"FOO=1", "PATH=" + cleanDir}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("envWithPrependedPathDir = %v, want %v", got, want)
		}
		if strings.HasSuffix(got[1], sep) {
			t.Fatalf("PATH must not end with path list separator: %q", got[1])
		}
	})

	t.Run("missing_path_appends_path", func(t *testing.T) {
		orig := []string{"FOO=1", "BAR=2"}
		got := envWithPrependedPathDir(orig, dir)
		want := []string{"FOO=1", "BAR=2", "PATH=" + cleanDir}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("envWithPrependedPathDir = %v, want %v", got, want)
		}
	})

	t.Run("already_present_dir_is_not_duplicated", func(t *testing.T) {
		existing := "/usr/bin" + sep + dir + string(os.PathSeparator)
		orig := []string{"FOO=1", "PATH=" + existing}
		got := envWithPrependedPathDir(orig, cleanDir)
		want := []string{"FOO=1", "PATH=" + existing}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("envWithPrependedPathDir = %v, want %v", got, want)
		}
	})

	t.Run("deduplicates_duplicate_path_entries_in_place", func(t *testing.T) {
		orig := []string{"FOO=1", "PATH=/stale", "BAR=2", "PATH=/effective"}
		got := envWithPrependedPathDir(orig, dir)
		want := []string{"FOO=1", "PATH=" + cleanDir + sep + "/effective", "BAR=2"}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("envWithPrependedPathDir = %v, want %v", got, want)
		}
	})

	t.Run("empty_dir_returns_cloned_env", func(t *testing.T) {
		orig := []string{"FOO=1", "PATH=/usr/bin"}
		got := envWithPrependedPathDir(orig, "")
		if !reflect.DeepEqual(got, orig) {
			t.Fatalf("envWithPrependedPathDir empty dir = %v, want %v", got, orig)
		}
		got[0] = "MUTATED=1"
		if orig[0] != "FOO=1" {
			t.Fatalf("expected cloned slice, modifying result mutated orig")
		}
	})
}

func createHermeticSysBin(t *testing.T) string {
	t.Helper()
	sysBin := t.TempDir()
	for _, tool := range []string{"dirname", "tr"} {
		p, err := exec.LookPath(tool)
		if err != nil {
			t.Skipf("required POSIX utility %q not available: %v", tool, err)
		}
		if err := os.Symlink(p, filepath.Join(sysBin, tool)); err != nil {
			t.Fatalf("symlink %q into hermetic sysbin: %v", tool, err)
		}
	}
	pythonStub := "#!/bin/sh\necho \"unexpected python3 invocation in resolver test\" >&2\nexit 99\n"
	if err := os.WriteFile(filepath.Join(sysBin, "python3"), []byte(pythonStub), 0o755); err != nil {
		t.Fatalf("write hermetic python3 stub: %v", err)
	}
	return sysBin
}

func TestVerifyShResolvesCachedElanToolchainWithoutElanBin(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("verify.sh requires bash")
	}
	bashPath, err := exec.LookPath("bash")
	if err != nil {
		t.Skipf("bash not available: %v", err)
	}
	repoRoot, err := findRepoRoot()
	if err != nil {
		t.Fatalf("locate repo root: %v", err)
	}
	verifyBytes, err := os.ReadFile(filepath.Join(repoRoot, "internal", "proofs", "verify.sh"))
	if err != nil {
		t.Fatalf("read verify.sh: %v", err)
	}
	sysBin := createHermeticSysBin(t)

	setupVerifyDir := func(t *testing.T, toolchainContent string) string {
		t.Helper()
		dir := t.TempDir()
		verifyPath := filepath.Join(dir, "verify.sh")
		if err := os.WriteFile(verifyPath, verifyBytes, 0o755); err != nil {
			t.Fatalf("write verify.sh copy: %v", err)
		}
		if toolchainContent != "" {
			if err := os.WriteFile(filepath.Join(dir, "lean-toolchain"), []byte(toolchainContent), 0o644); err != nil {
				t.Fatalf("write lean-toolchain: %v", err)
			}
		}
		return verifyPath
	}

	writeFakeBin := func(t *testing.T, path, content string, mode os.FileMode) {
		t.Helper()
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatalf("mkdir %s: %v", filepath.Dir(path), err)
		}
		if err := os.WriteFile(path, []byte(content), mode); err != nil {
			t.Fatalf("write %s: %v", path, err)
		}
	}

	t.Run("resolves_cached_toolchain_without_elan_bin", func(t *testing.T) {
		verifyPath := setupVerifyDir(t, "leanprover/lean4:v4.22.0-rc2\n")
		fakeHome := t.TempDir()
		markerPath := filepath.Join(t.TempDir(), "lake_invoked.txt")
		cachedBin := filepath.Join(fakeHome, ".elan", "toolchains", "leanprover--lean4---v4.22.0-rc2", "bin")

		writeFakeBin(t, filepath.Join(cachedBin, "lean"), "#!/bin/sh\necho 'Lean (version 4.22.0-rc2, x86_64-unknown-linux-gnu, commit deadbeef, Release)'\n", 0o755)
		writeFakeBin(t, filepath.Join(cachedBin, "lake"), "#!/bin/sh\nprintf '%s\\n' \"$*\" > \""+markerPath+"\"\nexit 42\n", 0o755)

		cmd := exec.Command(bashPath, verifyPath)
		cmd.Env = []string{
			"HOME=" + fakeHome,
			"PATH=" + sysBin,
		}
		out, err := cmd.CombinedOutput()
		var exitErr *exec.ExitError
		if !errors.As(err, &exitErr) || exitErr.ExitCode() != 42 {
			t.Fatalf("expected verify.sh to resolve cached lean/lake and hit fake lake exit 42, got err=%v\noutput:\n%s", err, string(out))
		}
		if !strings.Contains(string(out), "Checking pinned Lean toolchain (leanprover/lean4:v4.22.0-rc2)") {
			t.Fatalf("expected pinned toolchain check output, got:\n%s", string(out))
		}
		gotMarker, readErr := os.ReadFile(markerPath)
		if readErr != nil {
			t.Fatalf("expected fake lake marker file to be written: %v", readErr)
		}
		if strings.TrimSpace(string(gotMarker)) != "build" {
			t.Fatalf("expected fake lake to be invoked with 'build', got %q", strings.TrimSpace(string(gotMarker)))
		}
	})

	t.Run("prefers_elan_bin_when_present", func(t *testing.T) {
		verifyPath := setupVerifyDir(t, "leanprover/lean4:v4.22.0-rc2\n")
		fakeHome := t.TempDir()
		markerPath := filepath.Join(t.TempDir(), "lake_source.txt")
		elanBin := filepath.Join(fakeHome, ".elan", "bin")
		cachedBin := filepath.Join(fakeHome, ".elan", "toolchains", "leanprover--lean4---v4.22.0-rc2", "bin")

		writeFakeBin(t, filepath.Join(elanBin, "lean"), "#!/bin/sh\necho 'Lean (version 4.22.0-rc2, elan-bin)'\n", 0o755)
		writeFakeBin(t, filepath.Join(elanBin, "lake"), "#!/bin/sh\necho elan-bin > \""+markerPath+"\"\nexit 43\n", 0o755)
		writeFakeBin(t, filepath.Join(cachedBin, "lean"), "#!/bin/sh\necho 'Lean (version 4.22.0-rc2, cached)'\n", 0o755)
		writeFakeBin(t, filepath.Join(cachedBin, "lake"), "#!/bin/sh\necho cached > \""+markerPath+"\"\nexit 42\n", 0o755)

		cmd := exec.Command(bashPath, verifyPath)
		cmd.Env = []string{
			"HOME=" + fakeHome,
			"PATH=" + sysBin,
		}
		out, err := cmd.CombinedOutput()
		var exitErr *exec.ExitError
		if !errors.As(err, &exitErr) || exitErr.ExitCode() != 43 {
			t.Fatalf("expected verify.sh to prefer ~/.elan/bin (exit 43), got err=%v\noutput:\n%s", err, string(out))
		}
		gotMarker, readErr := os.ReadFile(markerPath)
		if readErr != nil || strings.TrimSpace(string(gotMarker)) != "elan-bin" {
			t.Fatalf("expected elan-bin marker, got %q (err=%v)", strings.TrimSpace(string(gotMarker)), readErr)
		}
	})

	t.Run("unset_home_is_set_u_safe_and_fails_closed", func(t *testing.T) {
		verifyPath := setupVerifyDir(t, "leanprover/lean4:v4.22.0-rc2\n")
		cmd := exec.Command(bashPath, verifyPath)
		cmd.Env = []string{"PATH=" + sysBin}
		out, err := cmd.CombinedOutput()
		if err == nil {
			t.Fatalf("expected verify.sh to fail when HOME is unset and lean/lake are absent")
		}
		if strings.Contains(string(out), "unbound variable") {
			t.Fatalf("verify.sh failed with set -u unbound variable error:\n%s", string(out))
		}
		if !strings.Contains(string(out), "ERROR: lean/lake not found on PATH") {
			t.Fatalf("expected fail-closed lean/lake error, got:\n%s", string(out))
		}
	})

	t.Run("rejects_directory_and_non_executable_candidates", func(t *testing.T) {
		verifyPath := setupVerifyDir(t, "leanprover/lean4:v4.22.0-rc2\n")
		fakeHome := t.TempDir()
		cachedBin := filepath.Join(fakeHome, ".elan", "toolchains", "leanprover--lean4---v4.22.0-rc2", "bin")
		if err := os.MkdirAll(filepath.Join(cachedBin, "lean"), 0o755); err != nil {
			t.Fatal(err)
		}
		writeFakeBin(t, filepath.Join(cachedBin, "lake"), "#!/bin/sh\nexit 42\n", 0o644)

		cmd := exec.Command(bashPath, verifyPath)
		cmd.Env = []string{
			"HOME=" + fakeHome,
			"PATH=" + sysBin,
		}
		out, err := cmd.CombinedOutput()
		if err == nil {
			t.Fatalf("expected verify.sh to fail when cached lean is a directory and lake is non-executable")
		}
		if !strings.Contains(string(out), "ERROR: lean/lake not found on PATH") {
			t.Fatalf("expected fail-closed lean/lake error, got:\n%s", string(out))
		}
	})

	t.Run("requires_both_lean_and_lake_in_cached_bin", func(t *testing.T) {
		verifyPath := setupVerifyDir(t, "leanprover/lean4:v4.22.0-rc2\n")
		fakeHome := t.TempDir()
		cachedBin := filepath.Join(fakeHome, ".elan", "toolchains", "leanprover--lean4---v4.22.0-rc2", "bin")
		writeFakeBin(t, filepath.Join(cachedBin, "lake"), "#!/bin/sh\nexit 42\n", 0o755)

		cmd := exec.Command(bashPath, verifyPath)
		cmd.Env = []string{
			"HOME=" + fakeHome,
			"PATH=" + sysBin,
		}
		out, err := cmd.CombinedOutput()
		if err == nil {
			t.Fatalf("expected verify.sh to fail when cached lean is missing")
		}
		if !strings.Contains(string(out), "ERROR: lean/lake not found on PATH") {
			t.Fatalf("expected fail-closed lean/lake error, got:\n%s", string(out))
		}
	})

	t.Run("invalid_toolchain_spec_fails_closed", func(t *testing.T) {
		for _, tc := range []struct {
			name        string
			spec        string
			plantedDirs []string // relative to $HOME/.elan
		}{
			{
				name: "dotdot_escape",
				spec: "../escape\n",
				plantedDirs: []string{
					filepath.Join("toolchains", "..--escape", "bin"),
					filepath.Join("escape", "bin"),
				},
			},
			{
				name: "internal_space",
				spec: "leanprover/lean4 :v4.22.0-rc2\n",
				plantedDirs: []string{
					filepath.Join("toolchains", "leanprover--lean4 ---v4.22.0-rc2", "bin"),
					filepath.Join("toolchains", "leanprover--lean4---v4.22.0-rc2", "bin"),
				},
			},
			{
				name: "backslash",
				spec: "leanprover\\lean4:v4.22.0-rc2\n",
				plantedDirs: []string{
					filepath.Join("toolchains", "leanprover\\lean4---v4.22.0-rc2", "bin"),
				},
			},
			{
				name: "dot_only",
				spec: ".\n",
				plantedDirs: []string{
					filepath.Join("toolchains", "bin"),
				},
			},
			{
				name: "whitespace_only",
				spec: "   \n",
				plantedDirs: []string{
					filepath.Join("toolchains", "bin"),
					filepath.Join("toolchains", "   ", "bin"),
				},
			},
			{
				name: "trailing_nbsp",
				spec: "leanprover/lean4:v4.22.0-rc2\u00a0\n",
				plantedDirs: []string{
					filepath.Join("toolchains", "leanprover--lean4---v4.22.0-rc2", "bin"),
					filepath.Join("toolchains", "leanprover--lean4---v4.22.0-rc2\u00a0", "bin"),
				},
			},
			{
				name: "trailing_nbsp_no_newline",
				spec: "leanprover/lean4:v4.22.0-rc2\u00a0",
				plantedDirs: []string{
					filepath.Join("toolchains", "leanprover--lean4---v4.22.0-rc2", "bin"),
					filepath.Join("toolchains", "leanprover--lean4---v4.22.0-rc2\u00a0", "bin"),
				},
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				verifyPath := setupVerifyDir(t, tc.spec)
				fakeHome := t.TempDir()
				markerPath := filepath.Join(t.TempDir(), "ran_marker")
				for _, relDir := range tc.plantedDirs {
					binDir := filepath.Join(fakeHome, ".elan", relDir)
					writeFakeBin(t, filepath.Join(binDir, "lean"), "#!/bin/sh\necho lean > \""+markerPath+"\"\necho 'Lean (version 4.22.0-rc2, planted)'\n", 0o755)
					writeFakeBin(t, filepath.Join(binDir, "lake"), "#!/bin/sh\necho lake > \""+markerPath+"\"\nexit 42\n", 0o755)
				}

				cmd := exec.Command(bashPath, verifyPath)
				cmd.Env = []string{
					"HOME=" + fakeHome,
					"PATH=" + sysBin,
				}
				out, err := cmd.CombinedOutput()
				var exitErr *exec.ExitError
				if !errors.As(err, &exitErr) || exitErr.ExitCode() != 1 {
					t.Fatalf("expected verify.sh exit code 1 for invalid toolchain spec %q, got err=%v\noutput:\n%s", tc.spec, err, string(out))
				}
				if !strings.Contains(string(out), "ERROR: lean/lake not found on PATH") {
					t.Fatalf("expected fail-closed lean/lake error for %q, got:\n%s", tc.spec, string(out))
				}
				if _, statErr := os.Stat(markerPath); !os.IsNotExist(statErr) {
					t.Fatalf("planted toolchain executable must not run for invalid spec %q (marker stat err=%v)\noutput:\n%s", tc.spec, statErr, string(out))
				}
			})
		}
	})

	t.Run("non_ascii_nbsp_toolchain_pin_rejected_even_when_elan_bin_present", func(t *testing.T) {
		verifyPath := setupVerifyDir(t, "leanprover/lean4:v4.22.0-rc2\u00a0\n")
		fakeHome := t.TempDir()
		markerPath := filepath.Join(t.TempDir(), "elan_ran_marker")
		elanBin := filepath.Join(fakeHome, ".elan", "bin")

		writeFakeBin(t, filepath.Join(elanBin, "lean"), "#!/bin/sh\necho lean > \""+markerPath+"\"\necho 'Lean (version 4.22.0-rc2, elan-bin)'\n", 0o755)
		writeFakeBin(t, filepath.Join(elanBin, "lake"), "#!/bin/sh\necho lake > \""+markerPath+"\"\nexit 43\n", 0o755)

		cmd := exec.Command(bashPath, verifyPath)
		cmd.Env = []string{
			"HOME=" + fakeHome,
			"PATH=" + sysBin,
		}
		out, err := cmd.CombinedOutput()
		var exitErr *exec.ExitError
		if !errors.As(err, &exitErr) || exitErr.ExitCode() != 1 {
			t.Fatalf("expected verify.sh exit code 1 for U+00A0 pin, got err=%v\noutput:\n%s", err, string(out))
		}
		if !strings.Contains(string(out), "contains invalid toolchain spec") {
			t.Fatalf("expected invalid toolchain spec error for U+00A0 pin, got:\n%s", string(out))
		}
		if _, statErr := os.Stat(markerPath); !os.IsNotExist(statErr) {
			t.Fatalf("lean/lake must not run when lean-toolchain contains U+00A0 (marker stat err=%v)\noutput:\n%s", statErr, string(out))
		}
	})

	t.Run("nul_byte_in_toolchain_pin_never_executes_cached_binaries", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			spec string
		}{
			{name: "embedded_nul", spec: "leanprover/\x00lean4:v4.22.0-rc2\n"},
			{name: "trailing_nul", spec: "leanprover/lean4:v4.22.0-rc2\x00"},
			{name: "leading_nul", spec: "\x00leanprover/lean4:v4.22.0-rc2\n"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				verifyPath := setupVerifyDir(t, tc.spec)
				fakeHome := t.TempDir()
				markerPath := filepath.Join(t.TempDir(), "ran_marker")
				cachedBin := filepath.Join(fakeHome, ".elan", "toolchains", "leanprover--lean4---v4.22.0-rc2", "bin")

				writeFakeBin(t, filepath.Join(cachedBin, "lean"), "#!/bin/sh\necho lean > \""+markerPath+"\"\necho 'Lean (version 4.22.0-rc2, cached)'\n", 0o755)
				writeFakeBin(t, filepath.Join(cachedBin, "lake"), "#!/bin/sh\necho lake > \""+markerPath+"\"\nexit 42\n", 0o755)

				cmd := exec.Command(bashPath, verifyPath)
				cmd.Env = []string{
					"HOME=" + fakeHome,
					"PATH=" + sysBin,
				}
				out, err := cmd.CombinedOutput()
				var exitErr *exec.ExitError
				if !errors.As(err, &exitErr) || exitErr.ExitCode() != 1 {
					t.Fatalf("expected verify.sh exit code 1 for %q, got err=%v\noutput:\n%s", tc.spec, err, string(out))
				}
				if !strings.Contains(string(out), "ERROR: lean/lake not found on PATH") {
					t.Fatalf("expected fail-closed lean/lake error for %q, got:\n%s", tc.spec, string(out))
				}
				if _, statErr := os.Stat(markerPath); !errors.Is(statErr, os.ErrNotExist) {
					t.Fatalf("cached toolchain executable must not run for NUL-containing pin %q (marker stat err=%v)\noutput:\n%s", tc.spec, statErr, string(out))
				}
			})
		}
	})

	t.Run("nul_byte_in_toolchain_pin_rejected_even_when_elan_bin_present", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			spec string
		}{
			{name: "embedded_nul", spec: "leanprover/\x00lean4:v4.22.0-rc2\n"},
			{name: "trailing_nul", spec: "leanprover/lean4:v4.22.0-rc2\x00"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				verifyPath := setupVerifyDir(t, tc.spec)
				fakeHome := t.TempDir()
				markerPath := filepath.Join(t.TempDir(), "elan_ran_marker")
				elanBin := filepath.Join(fakeHome, ".elan", "bin")

				writeFakeBin(t, filepath.Join(elanBin, "lean"), "#!/bin/sh\necho lean > \""+markerPath+"\"\necho 'Lean (version 4.22.0-rc2, elan-bin)'\n", 0o755)
				writeFakeBin(t, filepath.Join(elanBin, "lake"), "#!/bin/sh\necho lake > \""+markerPath+"\"\nexit 43\n", 0o755)

				cmd := exec.Command(bashPath, verifyPath)
				cmd.Env = []string{
					"HOME=" + fakeHome,
					"PATH=" + sysBin,
				}
				out, err := cmd.CombinedOutput()
				var exitErr *exec.ExitError
				if !errors.As(err, &exitErr) || exitErr.ExitCode() != 1 {
					t.Fatalf("expected verify.sh exit code 1 for %q, got err=%v\noutput:\n%s", tc.spec, err, string(out))
				}
				if !strings.Contains(string(out), "contains invalid NUL byte") {
					t.Fatalf("expected invalid NUL byte error for %q, got:\n%s", tc.spec, string(out))
				}
				if _, statErr := os.Stat(markerPath); !errors.Is(statErr, os.ErrNotExist) {
					t.Fatalf("lean/lake must not run when lean-toolchain contains NUL byte %q (marker stat err=%v)\noutput:\n%s", tc.spec, statErr, string(out))
				}
			})
		}
	})
}
