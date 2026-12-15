package proofs

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
)

// Shrink deterministically minimizes a failing counterexample using greedy
// first-improvement search over candidate reductions produced by nextCandidates.
//
// At each step (up to maxSteps; <= 0 means unbounded), nextCandidates(current)
// is evaluated in order and the first candidate satisfying stillFails is adopted.
func Shrink[T any](initial T, nextCandidates func(T) []T, stillFails func(T) bool, maxSteps int) (minimal T, steps int) {
	current := initial
	if nextCandidates == nil || stillFails == nil {
		return current, 0
	}

	for maxSteps <= 0 || steps < maxSteps {
		candidates := nextCandidates(current)
		advanced := false
		for _, cand := range candidates {
			if stillFails(cand) {
				current = cand
				steps++
				advanced = true
				break
			}
		}
		if !advanced {
			break
		}
	}
	return current, steps
}

// FormatCounterexampleScaffold renders a deterministic counterexample report
// containing:
//  1. A minimal JSON vector capturing input, Lean oracle result, and Go result
//  2. A copy-pasteable Go regression test snippet
//  3. A Lean 4 theorem obligation stub (`theorem counterexample_<domain>_<hash>`)
func FormatCounterexampleScaffold(domain, op string, inputJSON, leanJSON, goJSON []byte) string {
	normInput := compactJSONOrString(inputJSON)
	normLean := compactJSONOrString(leanJSON)
	normGo := compactJSONOrString(goJSON)

	sum := sha256.Sum256([]byte(domain + "\n" + op + "\n" + normInput))
	shortHash := hex.EncodeToString(sum[:6])

	leanIdent := sanitizeIdentifier(domain)
	goIdent := toCamelIdentifier(domain)

	vectorObj := struct {
		Domain     string          `json:"domain"`
		Op         string          `json:"op"`
		Input      json.RawMessage `json:"input"`
		LeanResult json.RawMessage `json:"lean_result"`
		GoResult   json.RawMessage `json:"go_result"`
	}{
		Domain:     domain,
		Op:         op,
		Input:      json.RawMessage(normInput),
		LeanResult: json.RawMessage(normLean),
		GoResult:   json.RawMessage(normGo),
	}
	vectorBytes, _ := json.MarshalIndent(vectorObj, "", "  ")

	var sb strings.Builder
	fmt.Fprintf(&sb, "=== Minimal Counterexample Scaffold (%s / %s, hash=%s) ===\n", domain, op, shortHash)
	sb.WriteString("\n--- 1. Minimal JSON Vector ---\n")
	sb.Write(vectorBytes)
	sb.WriteString("\n\n--- 2. Go Regression Test Snippet ---\n")
	fmt.Fprintf(&sb, "func TestRegression_%s_%s(t *testing.T) {\n", goIdent, shortHash)
	fmt.Fprintf(&sb, "\tclient := proofs.OpenOracle(t)\n")
	fmt.Fprintf(&sb, "\tinput := json.RawMessage(%q)\n", normInput)
	fmt.Fprintf(&sb, "\tif client != nil {\n")
	fmt.Fprintf(&sb, "\t\tgotLean, err := client.CallRaw(%q, %q, input)\n", domain, op)
	fmt.Fprintf(&sb, "\t\tif err != nil {\n")
	fmt.Fprintf(&sb, "\t\t\tt.Fatalf(\"lean oracle call failed: %%v\", err)\n")
	fmt.Fprintf(&sb, "\t\t}\n")
	fmt.Fprintf(&sb, "\t\t_ = gotLean // compare against Go implementation output\n")
	fmt.Fprintf(&sb, "\t}\n")
	sb.WriteString("}\n")
	sb.WriteString("\n--- 3. Lean Theorem Obligation Stub ---\n")
	fmt.Fprintf(&sb, "-- Minimal counterexample for domain=%q op=%q\n", domain, op)
	fmt.Fprintf(&sb, "-- input: %s\n", normInput)
	fmt.Fprintf(&sb, "-- lean:  %s\n", normLean)
	fmt.Fprintf(&sb, "-- go:    %s\n", normGo)
	fmt.Fprintf(&sb, "theorem counterexample_%s_%s : True := by\n", leanIdent, shortHash)
	fmt.Fprintf(&sb, "  -- Replace True with the violated property over the minimized input above.\n")
	fmt.Fprintf(&sb, "  trivial\n")
	return sb.String()
}

func compactJSONOrString(raw []byte) string {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return "null"
	}
	var buf bytes.Buffer
	if err := json.Compact(&buf, trimmed); err == nil {
		return buf.String()
	}
	quoted, _ := json.Marshal(string(trimmed))
	return string(quoted)
}

func sanitizeIdentifier(s string) string {
	var sb strings.Builder
	for _, r := range s {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9', r == '_':
			sb.WriteRune(r)
		default:
			sb.WriteByte('_')
		}
	}
	out := strings.Trim(sb.String(), "_")
	if out == "" {
		return "unknown"
	}
	return out
}

func toCamelIdentifier(s string) string {
	parts := strings.FieldsFunc(s, func(r rune) bool {
		return !((r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9'))
	})
	if len(parts) == 0 {
		return "Unknown"
	}
	var sb strings.Builder
	for _, p := range parts {
		if len(p) == 0 {
			continue
		}
		sb.WriteString(strings.ToUpper(p[:1]))
		if len(p) > 1 {
			sb.WriteString(p[1:])
		}
	}
	return sb.String()
}
