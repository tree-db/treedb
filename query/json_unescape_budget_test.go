package query

import (
	"errors"
	"strings"
	"testing"

	"github.com/buger/jsonparser"
)

func TestExtractLiteralJSONKeys_UnescapeBudget(t *testing.T) {
	t.Run("main_path_tight_arena_returns_oom", func(t *testing.T) {
		doc := []byte(`{"inner":"{\"k\":\"` + strings.Repeat(`\\\"a`, 32) + `\"}"}`)
		tight := NewByteArena(32)
		defer tight.Release()

		if _, err := extractLiteralJSONKeys(doc, []string{"inner", "k"}, tight, true); !errors.Is(err, ErrMemoryLimitExceeded) {
			t.Fatalf("err = %v, want ErrMemoryLimitExceeded", err)
		}

		roomy := NewByteArena(4096)
		defer roomy.Release()
		got, err := extractLiteralJSONKeys(doc, []string{"inner", "k"}, roomy, true)
		if err != nil {
			t.Fatalf("roomy extractLiteralJSONKeys: %v", err)
		}
		want := strings.Repeat(`"a`, 32)
		if got.Kind != KindString || string(got.Bytes) != want {
			t.Fatalf("got = (%v, %q), want (KindString, %q)", got.Kind, got.Bytes, want)
		}
	})

	t.Run("combined_bracket_fallback_tight_arena_returns_oom", func(t *testing.T) {
		doc := []byte(`{"arr":"[\"hello\\nworld\",\"` + strings.Repeat(`\\x`, 24) + `\"]"}`)
		tight := NewByteArena(16)
		defer tight.Release()

		if _, err := extractLiteralJSONKeys(doc, []string{"arr[0]"}, tight, true); !errors.Is(err, ErrMemoryLimitExceeded) {
			t.Fatalf("err = %v, want ErrMemoryLimitExceeded", err)
		}

		roomy := NewByteArena(4096)
		defer roomy.Release()
		got, err := extractLiteralJSONKeys(doc, []string{"arr[0]"}, roomy, true)
		if err != nil {
			t.Fatalf("roomy combined-bracket extractLiteralJSONKeys: %v", err)
		}
		if got.Kind != KindString || string(got.Bytes) != "hello\nworld" {
			t.Fatalf("got = (%v, %q), want (KindString, %q)", got.Kind, got.Bytes, "hello\nworld")
		}
	})

	t.Run("shared_budget_hook_rejects_unescape", func(t *testing.T) {
		doc := []byte(`{"inner":"{\"k\":\"v\"}"}`)
		arena := NewByteArena(0)
		defer arena.Release()
		if err := arena.SetBudgetHooks(func(int64) bool { return false }, func(int64) {}); err != nil {
			t.Fatalf("SetBudgetHooks: %v", err)
		}
		if _, err := extractLiteralJSONKeys(doc, []string{"inner", "k"}, arena, true); !errors.Is(err, ErrMemoryLimitExceeded) {
			t.Fatalf("err = %v, want ErrMemoryLimitExceeded", err)
		}
	})

	t.Run("malformed_escape_still_returns_null", func(t *testing.T) {
		doc := []byte(`{"inner":"bad\qescape"}`)
		arena := NewByteArena(1024)
		defer arena.Release()
		got, err := extractLiteralJSONKeys(doc, []string{"inner", "k"}, arena, true)
		if err != nil {
			t.Fatalf("unexpected err: %v", err)
		}
		if got.Kind != KindNull {
			t.Fatalf("got.Kind = %v, want KindNull", got.Kind)
		}
	})
}

func TestParseJSONParserValueOpts_EscapedStringBudget(t *testing.T) {
	escaped := []byte(`hello\n` + strings.Repeat(`\"world`, 16))

	t.Run("tight_arena_returns_oom_before_unescape", func(t *testing.T) {
		tight := NewByteArena(int64(len(escaped) - 1))
		defer tight.Release()
		if _, err := parseJSONParserValue(escaped, jsonparser.String, tight); !errors.Is(err, ErrMemoryLimitExceeded) {
			t.Fatalf("err = %v, want ErrMemoryLimitExceeded", err)
		}
	})

	t.Run("exact_arena_budget_succeeds_without_double_charge", func(t *testing.T) {
		exact := NewByteArena(int64(len(escaped)))
		defer exact.Release()
		got, err := parseJSONParserValue(escaped, jsonparser.String, exact)
		if err != nil {
			t.Fatalf("parseJSONParserValue exact budget: %v", err)
		}
		want := "hello\n" + strings.Repeat(`"world`, 16)
		if got.Kind != KindString || string(got.Bytes) != want {
			t.Fatalf("got = (%v, %q), want (KindString, %q)", got.Kind, got.Bytes, want)
		}
		if exact.AllocatedBytes() > int64(len(escaped)) {
			t.Fatalf("AllocatedBytes = %d, exceeds exact cap %d", exact.AllocatedBytes(), len(escaped))
		}
	})

	t.Run("shared_budget_hook_rejects_unescape", func(t *testing.T) {
		arena := NewByteArena(0)
		defer arena.Release()
		if err := arena.SetBudgetHooks(func(int64) bool { return false }, func(int64) {}); err != nil {
			t.Fatalf("SetBudgetHooks: %v", err)
		}
		if _, err := parseJSONParserValue(escaped, jsonparser.String, arena); !errors.Is(err, ErrMemoryLimitExceeded) {
			t.Fatalf("err = %v, want ErrMemoryLimitExceeded", err)
		}
	})

	t.Run("unescaped_string_zero_alloc_under_tiny_budget", func(t *testing.T) {
		tiny := NewByteArena(1)
		defer tiny.Release()
		plain := []byte("plain-no-escapes")
		got, err := parseJSONParserValue(plain, jsonparser.String, tiny)
		if err != nil {
			t.Fatalf("plain string err: %v", err)
		}
		if got.Kind != KindString || string(got.Bytes) != string(plain) {
			t.Fatalf("got = (%v, %q), want %q", got.Kind, got.Bytes, plain)
		}
	})

	t.Run("malformed_escape_falls_back_to_raw", func(t *testing.T) {
		arena := NewByteArena(1024)
		defer arena.Release()
		bad := []byte(`bad\qescape`)
		got, err := parseJSONParserValue(bad, jsonparser.String, arena)
		if err != nil {
			t.Fatalf("malformed escape err: %v", err)
		}
		if got.Kind != KindString || string(got.Bytes) != string(bad) {
			t.Fatalf("got = (%v, %q), want raw %q", got.Kind, got.Bytes, bad)
		}
	})
}
