package proofs

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"
)

const (
	// EnvLeanOracle overrides the path to the treedb-lean-oracle binary.
	EnvLeanOracle = "TREEDB_LEAN_ORACLE"
	// EnvRequireLeanOracle makes OpenOracle fail closed (t.Fatal, never skip)
	// if the Lean oracle binary is missing or fails the ping handshake.
	EnvRequireLeanOracle = "TREEDB_REQUIRE_LEAN_ORACLE"
	// EnvUpdateLeanVectors causes CheckOrUpdateVectors to regenerate golden
	// vector files from the live Lean oracle.
	EnvUpdateLeanVectors = "TREEDB_UPDATE_LEAN_VECTORS"

	// OracleProtocolVersion is the expected protocol identifier returned by ping.
	OracleProtocolVersion = "treedb-lean-oracle/v1"

	// MaxGoldenVectorFileSize caps committed golden vector fixtures at 64 KiB.
	MaxGoldenVectorFileSize = 64 * 1024

	defaultRequestTimeout = 10 * time.Second
	closeGraceTimeout     = 2 * time.Second
)

// OracleRequest is a single NDJSON request line sent to treedb-lean-oracle.
type OracleRequest struct {
	ID      uint64          `json:"id"`
	Domain  string          `json:"domain"`
	Op      string          `json:"op"`
	Payload json.RawMessage `json:"payload"`
}

// OracleResponse is a single NDJSON response line returned by treedb-lean-oracle.
type OracleResponse struct {
	ID     uint64          `json:"id"`
	OK     bool            `json:"ok"`
	Result json.RawMessage `json:"result,omitempty"`
	Error  string          `json:"error,omitempty"`
}

// PingResult is the payload returned by the built-in "ping" domain.
type PingResult struct {
	Protocol    string `json:"protocol"`
	LeanVersion string `json:"lean_version"`
}

type readLineResult struct {
	line []byte
	err  error
}

// OracleClient manages a persistent treedb-lean-oracle child process over
// stdin/stdout NDJSON pipes with deterministic, leak-free teardown.
type OracleClient struct {
	binPath string
	cmd     *exec.Cmd
	stdin   io.WriteCloser
	stdout  io.ReadCloser
	stderr  bytes.Buffer

	respCh chan readLineResult
	wg     sync.WaitGroup

	mu      sync.Mutex
	closed  bool
	nextID  atomic.Uint64
	timeout time.Duration
}

// GoldenVector represents a single input/expected differential test vector.
type GoldenVector struct {
	Name     string          `json:"name"`
	Op       string          `json:"op"`
	Input    json.RawMessage `json:"input"`
	Expected json.RawMessage `json:"expected,omitempty"`
}

// GoldenVectorFile is the on-disk schema for internal/proofs/testdata/<domain>_vectors.json.
type GoldenVectorFile struct {
	Domain  string         `json:"domain"`
	Vectors []GoldenVector `json:"vectors"`
}

func envBool(name string) bool {
	v := strings.TrimSpace(os.Getenv(name))
	return v == "1" || strings.EqualFold(v, "true")
}

// ShouldUpdateVectors reports whether TREEDB_UPDATE_LEAN_VECTORS is enabled
// using the same boolean parser as CheckOrUpdateVectorsAt.
func ShouldUpdateVectors() bool {
	return envBool(EnvUpdateLeanVectors)
}

// findRepoRoot locates the repository root containing go.mod.
func findRepoRoot() (string, error) {
	if _, file, _, ok := runtime.Caller(0); ok && filepath.IsAbs(file) {
		// oracle_bridge.go lives at <repoRoot>/internal/proofs/oracle_bridge.go
		candidate := filepath.Clean(filepath.Join(filepath.Dir(file), "..", ".."))
		if _, err := os.Stat(filepath.Join(candidate, "go.mod")); err == nil {
			return candidate, nil
		}
	}
	dir, err := os.Getwd()
	if err != nil {
		return "", err
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir, nil
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return "", errors.New("could not locate repository root (go.mod not found)")
		}
		dir = parent
	}
}

// ResolveOracleBinary returns the configured or auto-detected path to
// treedb-lean-oracle and whether the file currently exists.
func ResolveOracleBinary() (path string, exists bool) {
	if explicit := strings.TrimSpace(os.Getenv(EnvLeanOracle)); explicit != "" {
		if abs, err := filepath.Abs(explicit); err == nil {
			explicit = abs
		}
		info, err := os.Stat(explicit)
		return explicit, err == nil && !info.IsDir()
	}
	root, err := findRepoRoot()
	if err != nil {
		return "", false
	}
	candidate := filepath.Join(root, "internal", "proofs", ".lake", "build", "bin", "treedb-lean-oracle")
	if runtime.GOOS == "windows" {
		candidate += ".exe"
	}
	info, err := os.Stat(candidate)
	return candidate, err == nil && !info.IsDir()
}

// OpenOracle starts a persistent treedb-lean-oracle process, verifies the "ping"
// handshake, and registers deterministic teardown via t.Cleanup.
//
// When TREEDB_REQUIRE_LEAN_ORACLE=1, missing binaries or handshake failures
// call t.Fatalf (fail-closed, never skip). When unset and the binary is absent,
// OpenOracle logs an explicit notice and returns nil for zero-Lean golden-vector
// fallback.
func OpenOracle(t testing.TB) *OracleClient {
	t.Helper()

	required := envBool(EnvRequireLeanOracle)
	binPath, exists := ResolveOracleBinary()
	if !exists {
		if required {
			t.Fatalf("%s=1: Lean oracle binary not found at %q (build with ./internal/proofs/verify.sh)", EnvRequireLeanOracle, binPath)
		}
		t.Logf("Lean oracle binary absent (%q) and %s unset; using zero-Lean golden-vector fallback", binPath, EnvRequireLeanOracle)
		return nil
	}

	client, err := OpenOracleAt(binPath)
	if err != nil {
		if required {
			t.Fatalf("%s=1: failed to start Lean oracle %q: %v", EnvRequireLeanOracle, binPath, err)
		}
		t.Fatalf("Lean oracle binary found at %q but failed to start: %v", binPath, err)
	}

	ping, err := client.Ping()
	if err != nil {
		_ = client.Close()
		if required {
			t.Fatalf("%s=1: Lean oracle ping handshake failed (%q): %v", EnvRequireLeanOracle, binPath, err)
		}
		t.Fatalf("Lean oracle ping handshake failed (%q): %v", binPath, err)
	}
	if ping.Protocol != OracleProtocolVersion {
		_ = client.Close()
		t.Fatalf("Lean oracle protocol mismatch: got %q, want %q", ping.Protocol, OracleProtocolVersion)
	}

	t.Cleanup(func() {
		_ = client.Close()
	})
	return client
}

// OpenOracleAt launches the specified treedb-lean-oracle executable directly.
func OpenOracleAt(binPath string) (*OracleClient, error) {
	cmd := exec.Command(binPath)
	cmd.WaitDelay = closeGraceTimeout
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, fmt.Errorf("create stdin pipe: %w", err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		_ = stdin.Close()
		return nil, fmt.Errorf("create stdout pipe: %w", err)
	}

	c := &OracleClient{
		binPath: binPath,
		cmd:     cmd,
		stdin:   stdin,
		stdout:  stdout,
		respCh:  make(chan readLineResult, 1),
		timeout: defaultRequestTimeout,
	}
	cmd.Stderr = &c.stderr

	if err := cmd.Start(); err != nil {
		_ = stdin.Close()
		_ = stdout.Close()
		return nil, fmt.Errorf("start %q: %w", binPath, err)
	}

	c.wg.Add(1)
	go c.readLoop()
	return c, nil
}

func (c *OracleClient) readLoop() {
	defer c.wg.Done()
	defer close(c.respCh)

	reader := bufio.NewReader(c.stdout)
	for {
		line, err := reader.ReadBytes('\n')
		if len(line) > 0 {
			c.respCh <- readLineResult{line: bytes.TrimRight(line, "\r\n")}
		}
		if err != nil {
			if !errors.Is(err, io.EOF) {
				c.respCh <- readLineResult{err: err}
			}
			return
		}
	}
}

// SetTimeout configures the per-request timeout for subsequent calls.
func (c *OracleClient) SetTimeout(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if d > 0 {
		c.timeout = d
	}
}

// Ping verifies liveness and protocol compatibility with treedb-lean-oracle.
func (c *OracleClient) Ping() (PingResult, error) {
	raw, err := c.CallRaw("ping", "", json.RawMessage(`{}`))
	if err != nil {
		return PingResult{}, err
	}
	var res PingResult
	if err := json.Unmarshal(raw, &res); err != nil {
		return PingResult{}, fmt.Errorf("decode ping result: %w", err)
	}
	return res, nil
}

// Call marshals payload as JSON and invokes domain/op on the Lean oracle.
func (c *OracleClient) Call(domain, op string, payload any) (json.RawMessage, error) {
	var rawPayload json.RawMessage
	if payload == nil {
		rawPayload = json.RawMessage("null")
	} else {
		b, err := json.Marshal(payload)
		if err != nil {
			return nil, fmt.Errorf("marshal oracle payload: %w", err)
		}
		rawPayload = b
	}
	return c.CallRaw(domain, op, rawPayload)
}

// CallRaw invokes domain/op with a pre-encoded JSON payload.
func (c *OracleClient) CallRaw(domain, op string, payload json.RawMessage) (json.RawMessage, error) {
	if len(bytes.TrimSpace(payload)) == 0 {
		payload = json.RawMessage("null")
	}
	id := c.nextID.Add(1)
	req := OracleRequest{
		ID:      id,
		Domain:  domain,
		Op:      op,
		Payload: payload,
	}
	line, err := json.Marshal(req)
	if err != nil {
		return nil, fmt.Errorf("marshal oracle request: %w", err)
	}

	resp, err := c.sendRawLine(line)
	if err != nil {
		return nil, err
	}
	if resp.ID != id {
		return nil, fmt.Errorf("oracle response id mismatch: got %d, want %d", resp.ID, id)
	}
	if !resp.OK {
		return nil, fmt.Errorf("lean oracle error (domain=%s op=%s): %s", domain, op, resp.Error)
	}
	if len(bytes.TrimSpace(resp.Result)) == 0 {
		return nil, fmt.Errorf("lean oracle response missing required 'result' field (domain=%s op=%s)", domain, op)
	}
	return resp.Result, nil
}

// sendRawLine writes a single NDJSON line and reads the corresponding response,
// enforcing c.timeout across both stdin.Write and response read.
func (c *OracleClient) sendRawLine(line []byte) (OracleResponse, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.closed {
		return OracleResponse{}, errors.New("lean oracle client is closed")
	}

	timeout := c.timeout
	if timeout <= 0 {
		timeout = defaultRequestTimeout
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()

	payload := append(bytes.Clone(line), '\n')
	writeDone := make(chan error, 1)
	go func() {
		_, err := c.stdin.Write(payload)
		writeDone <- err
	}()

	select {
	case err := <-writeDone:
		if err != nil {
			_ = c.closeLocked(true)
			return OracleResponse{}, fmt.Errorf("write oracle request: %w", err)
		}
	case <-timer.C:
		_ = c.closeLocked(true)
		<-writeDone
		return OracleResponse{}, fmt.Errorf("lean oracle request write timed out after %v", timeout)
	}

	select {
	case res, ok := <-c.respCh:
		if !ok {
			_ = c.closeLocked(false)
			stderrMsg := strings.TrimSpace(c.stderr.String())
			if stderrMsg != "" {
				return OracleResponse{}, fmt.Errorf("lean oracle closed stdout unexpectedly (stderr: %s)", stderrMsg)
			}
			return OracleResponse{}, errors.New("lean oracle closed stdout unexpectedly")
		}
		if res.err != nil {
			_ = c.closeLocked(true)
			return OracleResponse{}, fmt.Errorf("read oracle response: %w", res.err)
		}
		var resp OracleResponse
		if err := json.Unmarshal(res.line, &resp); err != nil {
			return OracleResponse{}, fmt.Errorf("decode oracle response %q: %w", string(res.line), err)
		}
		return resp, nil
	case <-timer.C:
		_ = c.closeLocked(true)
		return OracleResponse{}, fmt.Errorf("lean oracle request timed out after %v", timeout)
	}
}

// Close closes stdin, waits for treedb-lean-oracle to exit (killing after a
// short grace period if needed), and joins all helper goroutines before returning.
func (c *OracleClient) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.closeLocked(false)
}

func (c *OracleClient) closeLocked(forceKill bool) error {
	if c.closed {
		return nil
	}
	c.closed = true

	// Closing stdin signals clean EOF to treedb-lean-oracle.
	_ = c.stdin.Close()

	// Drain respCh concurrently while waiting for the child process to exit so
	// readLoop can never block on sending a final line before cmd.Wait closes stdout.
	drainDone := make(chan struct{})
	go func() {
		defer close(drainDone)
		for range c.respCh {
		}
	}()

	if forceKill && c.cmd.Process != nil {
		_ = c.cmd.Process.Kill()
	}

	waitDone := make(chan error, 1)
	go func() {
		waitDone <- c.cmd.Wait()
	}()

	var waitErr error
	if forceKill {
		waitErr = <-waitDone
	} else {
		timer := time.NewTimer(closeGraceTimeout)
		select {
		case waitErr = <-waitDone:
			timer.Stop()
		case <-timer.C:
			if c.cmd.Process != nil {
				_ = c.cmd.Process.Kill()
			}
			waitErr = <-waitDone
		}
	}

	c.wg.Wait()
	<-drainDone
	return waitErr
}

// DefaultVectorsPath returns internal/proofs/testdata/<domain>_vectors.json.
func DefaultVectorsPath(domain string) (string, error) {
	root, err := findRepoRoot()
	if err != nil {
		return "", err
	}
	return filepath.Join(root, "internal", "proofs", "testdata", domain+"_vectors.json"), nil
}

// LoadVectorFile loads and verifies golden vectors at
// internal/proofs/testdata/<domain>_vectors.json in read-only mode.
//
// Unlike CheckOrUpdateVectors, LoadVectorFile never writes to disk even when
// TREEDB_UPDATE_LEAN_VECTORS=1, allowing domain packages to consume shared
// vector files without racing or requiring seed definitions. When client is
// non-nil, every loaded vector is still verified against the live Lean oracle.
func LoadVectorFile(t testing.TB, client *OracleClient, domain string) []GoldenVector {
	t.Helper()
	path, err := DefaultVectorsPath(domain)
	if err != nil {
		t.Fatalf("resolve golden vector path for domain %q: %v", domain, err)
	}
	return LoadVectorFileAt(t, client, path, domain)
}

// LoadVectorFileAt is the path-explicit read-only form of LoadVectorFile.
func LoadVectorFileAt(t testing.TB, client *OracleClient, path, domain string) []GoldenVector {
	t.Helper()
	return loadAndVerifyVectorsAt(t, client, path, domain, nil)
}

// CheckOrUpdateVectors loads and verifies golden vectors at
// internal/proofs/testdata/<domain>_vectors.json.
//
// When TREEDB_UPDATE_LEAN_VECTORS=1, it recomputes expected outputs from the
// live Lean oracle and writes deterministic JSON to disk. Otherwise, when client
// is non-nil (live Lean oracle active), it recomputes EVERY golden vector
// through the live Lean oracle and fails immediately on any mismatch.
func CheckOrUpdateVectors(t testing.TB, client *OracleClient, domain string, seedVectors []GoldenVector) []GoldenVector {
	t.Helper()
	path, err := DefaultVectorsPath(domain)
	if err != nil {
		t.Fatalf("resolve golden vector path for domain %q: %v", domain, err)
	}
	return CheckOrUpdateVectorsAt(t, client, path, domain, seedVectors)
}

// CheckOrUpdateVectorsAt is the path-explicit form of CheckOrUpdateVectors.
func CheckOrUpdateVectorsAt(t testing.TB, client *OracleClient, path, domain string, seedVectors []GoldenVector) []GoldenVector {
	t.Helper()

	if envBool(EnvUpdateLeanVectors) {
		if client == nil {
			t.Fatalf("%s=1 requires a live Lean oracle client", EnvUpdateLeanVectors)
		}
		if len(seedVectors) == 0 {
			t.Fatalf("%s=1: cannot regenerate golden vectors for %q with empty seedVectors", EnvUpdateLeanVectors, domain)
		}
		updated := make([]GoldenVector, 0, len(seedVectors))
		for _, v := range seedVectors {
			canonIn, err := canonicalJSON(v.Input)
			if err != nil {
				t.Fatalf("canonicalize input for vector %q: %v", v.Name, err)
			}
			got, err := client.CallRaw(domain, v.Op, canonIn)
			if err != nil {
				t.Fatalf("update vector %q (domain=%s op=%s): %v", v.Name, domain, v.Op, err)
			}
			canonOut, err := canonicalJSON(got)
			if err != nil {
				t.Fatalf("canonicalize output for vector %q: %v", v.Name, err)
			}
			updated = append(updated, GoldenVector{
				Name:     v.Name,
				Op:       v.Op,
				Input:    canonIn,
				Expected: canonOut,
			})
		}
		fileData := GoldenVectorFile{
			Domain:  domain,
			Vectors: updated,
		}
		encoded, err := json.MarshalIndent(fileData, "", "  ")
		if err != nil {
			t.Fatalf("marshal golden vector file %q: %v", path, err)
		}
		encoded = append(encoded, '\n')
		if len(encoded) > MaxGoldenVectorFileSize {
			t.Fatalf("regenerated golden vector file %q size %d exceeds %d byte cap", path, len(encoded), MaxGoldenVectorFileSize)
		}
		if err := writeFileAtomic(path, encoded, 0o644); err != nil {
			t.Fatalf("write golden vector file %q: %v", path, err)
		}
		return updated
	}

	return loadAndVerifyVectorsAt(t, client, path, domain, seedVectors)
}

func writeFileAtomic(path string, data []byte, perm os.FileMode) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, ".vectors-*.tmp")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()
	if err := tmp.Chmod(perm); err != nil {
		_ = tmp.Close()
		return err
	}
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, path); err != nil {
		return err
	}
	cleanup = false
	return nil
}

func loadAndVerifyVectorsAt(t testing.TB, client *OracleClient, path, domain string, seedVectors []GoldenVector) []GoldenVector {
	t.Helper()

	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read golden vector file %q: %v", path, err)
	}
	if err := rejectDuplicateVectorSchemaKeys(raw); err != nil {
		t.Fatalf("invalid golden vector file %q: %v", path, err)
	}
	var fileData GoldenVectorFile
	if err := json.Unmarshal(raw, &fileData); err != nil {
		t.Fatalf("decode golden vector file %q: %v", path, err)
	}
	if fileData.Domain != domain {
		t.Fatalf("golden vector file %q domain mismatch: got %q, want %q", path, fileData.Domain, domain)
	}
	if len(fileData.Vectors) == 0 {
		t.Fatalf("golden vector file %q contains no vectors", path)
	}

	for _, v := range fileData.Vectors {
		if len(bytes.TrimSpace(v.Expected)) == 0 {
			t.Fatalf("golden vector %q in %q is missing required 'expected' field", v.Name, path)
		}
		if _, err := canonicalJSON(v.Input); err != nil {
			t.Fatalf("invalid golden vector input for %q in %q: %v", v.Name, path, err)
		}
		if _, err := canonicalJSON(v.Expected); err != nil {
			t.Fatalf("invalid golden vector expected output for %q in %q: %v", v.Name, path, err)
		}
	}

	if len(seedVectors) > 0 {
		if len(fileData.Vectors) != len(seedVectors) {
			t.Fatalf("golden vector file %q vector count mismatch: got %d, want %d (regenerate with %s=1)",
				path, len(fileData.Vectors), len(seedVectors), EnvUpdateLeanVectors)
		}
		for i, seed := range seedVectors {
			got := fileData.Vectors[i]
			if got.Name != seed.Name || got.Op != seed.Op {
				t.Fatalf("golden vector file %q drift at index %d: got (name=%q op=%q), want (name=%q op=%q)",
					path, i, got.Name, got.Op, seed.Name, seed.Op)
			}
			gotIn, err := canonicalJSON(got.Input)
			if err != nil {
				t.Fatalf("canonicalize golden input for vector %q: %v", got.Name, err)
			}
			seedIn, err := canonicalJSON(seed.Input)
			if err != nil {
				t.Fatalf("canonicalize seed input for vector %q: %v", seed.Name, err)
			}
			if !bytes.Equal(gotIn, seedIn) {
				t.Fatalf("golden vector file %q input drift for %q:\n  file: %s\n  seed: %s",
					path, seed.Name, string(gotIn), string(seedIn))
			}
		}
	}

	if client != nil {
		for _, v := range fileData.Vectors {
			got, err := client.CallRaw(domain, v.Op, v.Input)
			if err != nil {
				t.Fatalf("live Lean oracle verification failed for vector %q (domain=%s op=%s): %v", v.Name, domain, v.Op, err)
			}
			gotCanon, err := canonicalJSON(got)
			if err != nil {
				t.Fatalf("canonicalize live Lean output for vector %q: %v", v.Name, err)
			}
			expCanon, err := canonicalJSON(v.Expected)
			if err != nil {
				t.Fatalf("canonicalize expected output for vector %q: %v", v.Name, err)
			}
			if !bytes.Equal(gotCanon, expCanon) {
				t.Fatalf("golden vector drift for %q (domain=%s op=%s):\n  expected: %s\n  live lean: %s",
					v.Name, domain, v.Op, string(expCanon), string(gotCanon))
			}
		}
	}

	return fileData.Vectors
}

// rejectDuplicateVectorSchemaKeys checks a GoldenVectorFile JSON document,
// using Unicode case-folding (matching encoding/json struct field matching) on
// the outer GoldenVectorFile and GoldenVector objects (object depth 0 and 1)
// while keeping exact case-sensitive duplicate checks inside input/expected
// payload objects (depth >= 2).
func rejectDuplicateVectorSchemaKeys(raw []byte) error {
	return rejectDuplicateJSONKeysWithFoldDepth(raw, 2)
}

func rejectDuplicateJSONKeysCaseInsensitive(raw []byte) error {
	return rejectDuplicateJSONKeysWithFoldDepth(raw, -1)
}

func rejectDuplicateJSONKeysWithFoldDepth(raw []byte, foldObjectDepth int) error {
	if !utf8.Valid(raw) {
		return errors.New("invalid UTF-8 in JSON")
	}
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return errors.New("empty JSON document")
	}
	if err := rejectUnpairedJSONSurrogates(trimmed); err != nil {
		return err
	}
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.UseNumber()
	if _, err := decodeJSONValueNoDupKeys(dec, foldObjectDepth); err != nil {
		return err
	}
	if _, err := dec.Token(); err != io.EOF {
		if err == nil {
			return errors.New("trailing tokens after JSON value")
		}
		return err
	}
	return nil
}

func canonicalJSON(raw []byte) (json.RawMessage, error) {
	if !utf8.Valid(raw) {
		return nil, errors.New("invalid UTF-8 in JSON")
	}
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return json.RawMessage("null"), nil
	}
	if err := rejectUnpairedJSONSurrogates(trimmed); err != nil {
		return nil, err
	}
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.UseNumber()
	v, err := decodeJSONValueNoDupKeys(dec, 0)
	if err != nil {
		return nil, err
	}
	if _, err := dec.Token(); err != io.EOF {
		if err == nil {
			return nil, errors.New("trailing tokens after JSON value")
		}
		return nil, err
	}
	b, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	return json.RawMessage(b), nil
}

func rejectUnpairedJSONSurrogates(raw []byte) error {
	inStr := false
	for i := 0; i < len(raw); i++ {
		c := raw[i]
		if !inStr {
			if c == '"' {
				inStr = true
			}
			continue
		}
		if c == '"' {
			inStr = false
			continue
		}
		if c != '\\' {
			continue
		}
		if i+1 >= len(raw) {
			return errors.New("unterminated escape sequence in JSON string")
		}
		i++
		if raw[i] != 'u' {
			continue
		}
		code, ok := parseHex4Bytes(raw, i+1)
		if !ok {
			return errors.New("invalid \\uXXXX escape in JSON string")
		}
		i += 4
		if code >= 0xD800 && code <= 0xDBFF {
			if i+6 >= len(raw) || raw[i+1] != '\\' || raw[i+2] != 'u' {
				return errors.New("unpaired high UTF-16 surrogate in JSON string")
			}
			lo, ok := parseHex4Bytes(raw, i+3)
			if !ok || lo < 0xDC00 || lo > 0xDFFF {
				return errors.New("invalid low UTF-16 surrogate after high surrogate in JSON string")
			}
			i += 6
		} else if code >= 0xDC00 && code <= 0xDFFF {
			return errors.New("unpaired low UTF-16 surrogate in JSON string")
		}
	}
	return nil
}

func parseHex4Bytes(b []byte, start int) (uint16, bool) {
	if start+4 > len(b) {
		return 0, false
	}
	var v uint16
	for j := 0; j < 4; j++ {
		c := b[start+j]
		var d uint16
		switch {
		case c >= '0' && c <= '9':
			d = uint16(c - '0')
		case c >= 'a' && c <= 'f':
			d = uint16(c-'a') + 10
		case c >= 'A' && c <= 'F':
			d = uint16(c-'A') + 10
		default:
			return 0, false
		}
		v = (v << 4) | d
	}
	return v, true
}

func decodeJSONValueNoDupKeys(dec *json.Decoder, foldObjectDepth int) (any, error) {
	tok, err := dec.Token()
	if err != nil {
		return nil, err
	}
	delim, ok := tok.(json.Delim)
	if !ok {
		return tok, nil
	}
	switch delim {
	case '{':
		obj := make(map[string]any)
		foldHere := foldObjectDepth < 0 || foldObjectDepth > 0
		nextDepth := foldObjectDepth
		if foldObjectDepth > 0 {
			nextDepth = foldObjectDepth - 1
		}
		var seenKeys []string
		for dec.More() {
			keyTok, err := dec.Token()
			if err != nil {
				return nil, err
			}
			key, ok := keyTok.(string)
			if !ok {
				return nil, fmt.Errorf("expected string object key, got %T", keyTok)
			}
			if _, exists := obj[key]; exists {
				return nil, fmt.Errorf("duplicate JSON object key %q", key)
			}
			if foldHere {
				for _, prev := range seenKeys {
					if strings.EqualFold(key, prev) {
						return nil, fmt.Errorf("case-insensitive duplicate JSON object key %q (collides with %q)", key, prev)
					}
				}
				seenKeys = append(seenKeys, key)
			}
			val, err := decodeJSONValueNoDupKeys(dec, nextDepth)
			if err != nil {
				return nil, err
			}
			obj[key] = val
		}
		endTok, err := dec.Token()
		if err != nil {
			return nil, err
		}
		if endTok != json.Delim('}') {
			return nil, fmt.Errorf("expected '}' closing object, got %v", endTok)
		}
		return obj, nil
	case '[':
		arr := make([]any, 0)
		for dec.More() {
			elem, err := decodeJSONValueNoDupKeys(dec, foldObjectDepth)
			if err != nil {
				return nil, err
			}
			arr = append(arr, elem)
		}
		endTok, err := dec.Token()
		if err != nil {
			return nil, err
		}
		if endTok != json.Delim(']') {
			return nil, fmt.Errorf("expected ']' closing array, got %v", endTok)
		}
		return arr, nil
	default:
		return nil, fmt.Errorf("unexpected JSON delimiter %q", delim)
	}
}
