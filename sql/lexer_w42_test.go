package sql

import (
	"errors"
	"strings"
	"testing"
)

func TestW42_SkipWhitespaceAndCommentsAllBytes(t *testing.T) {
	for b := 0; b <= 0xFF; b++ {
		c := byte(b)
		src := string([]byte{c, 'x'})
		l := NewLexer(src)
		if err := l.skipWhitespaceAndComments(); err != nil {
			t.Fatalf("byte 0x%02x unexpected error: %v", c, err)
		}
		wantSkipped := c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == '\f'
		wantPos := 0
		if wantSkipped {
			wantPos = 1
		}
		if l.pos != wantPos {
			t.Fatalf("byte 0x%02x: pos=%d want %d (wantSkipped=%v)", c, l.pos, wantPos, wantSkipped)
		}
	}
}

func TestW42_LexerSkipWhitespaceAndCommentsParity(t *testing.T) {
	t.Run("whitespace_and_comments", func(t *testing.T) {
		src := " \t\n\r\f-- line comment\n/* block * comment */ 0,1,2,3,4,5,6,7,8,9 ( - / ) /* tail */ -- eof"
		l := NewLexer(src)
		want := []struct {
			kind TokenKind
			raw  string
		}{
			{TokInt, "0"}, {TokComma, ","},
			{TokInt, "1"}, {TokComma, ","},
			{TokInt, "2"}, {TokComma, ","},
			{TokInt, "3"}, {TokComma, ","},
			{TokInt, "4"}, {TokComma, ","},
			{TokInt, "5"}, {TokComma, ","},
			{TokInt, "6"}, {TokComma, ","},
			{TokInt, "7"}, {TokComma, ","},
			{TokInt, "8"}, {TokComma, ","},
			{TokInt, "9"},
			{TokLParen, "("},
			{TokMinus, "-"},
			{TokSlash, "/"},
			{TokRParen, ")"},
			{TokEOF, ""},
		}
		for i, w := range want {
			tok := l.Next()
			if tok.Kind != w.kind || tok.Raw != w.raw {
				t.Fatalf("token[%d]: got (%v, %q) at pos %d, want (%v, %q)", i, tok.Kind, tok.Raw, tok.Pos, w.kind, w.raw)
			}
		}
	})

	t.Run("vertical_tab_not_skipped", func(t *testing.T) {
		l := NewLexer("\v1")
		tok := l.Next()
		if tok.Kind != TokError {
			t.Fatalf("expected TokError for vertical tab, got (%v, %q) at pos %d", tok.Kind, tok.Raw, tok.Pos)
		}
		if tok.Pos != 0 {
			t.Fatalf("expected vertical tab error at pos 0, got %d", tok.Pos)
		}
	})

	t.Run("unterminated_block_comment", func(t *testing.T) {
		src := "  /* never closed"
		l := NewLexer(src)
		err := l.skipWhitespaceAndComments()
		if err == nil {
			t.Fatal("expected error for unterminated block comment")
		}
		if !errors.Is(err, ErrSyntax) || !strings.Contains(err.Error(), "unterminated block comment at offset 2") {
			t.Fatalf("unexpected error: %v", err)
		}

		l2 := NewLexer(src)
		tok := l2.Next()
		if tok.Kind != TokError || !strings.Contains(tok.Raw, "unterminated block comment at offset 2") {
			t.Fatalf("unexpected token: (%v, %q)", tok.Kind, tok.Raw)
		}
	})

	t.Run("standalone_dash_and_slash", func(t *testing.T) {
		for _, tc := range []struct {
			src  string
			kind TokenKind
			raw  string
		}{
			{"-", TokMinus, "-"},
			{"-1", TokMinus, "-"},
			{"/", TokSlash, "/"},
			{"/1", TokSlash, "/"},
		} {
			l := NewLexer(tc.src)
			tok := l.Next()
			if tok.Kind != tc.kind || tok.Raw != tc.raw {
				t.Fatalf("src=%q: got (%v, %q), want (%v, %q)", tc.src, tok.Kind, tok.Raw, tc.kind, tc.raw)
			}
		}
	})
}
