package sql

import (
	"fmt"
	"strings"

	"treedb.dev/query"
)

func evalParseIdent(args []query.Value) (query.Value, error) {
	if len(args) < 1 || len(args) > 2 {
		return query.Value{}, fmt.Errorf("%w: PARSE_IDENT requires 1 or 2 arguments", ErrSyntax)
	}
	if args[0].IsNullOrMissing() {
		return query.NullValue(), nil
	}
	strictMode := true
	if len(args) == 2 {
		if args[1].IsNullOrMissing() {
			return query.NullValue(), nil
		}
		var err error
		strictMode, err = pgCatalogArgAsBool(args[1])
		if err != nil {
			return query.Value{}, schemaErr("22P02", "%s", err.Error())
		}
	}
	if args[0].Kind != query.KindString {
		return query.Value{}, schemaErr("22P02", "parse_ident expects text argument, got %s", args[0].Kind)
	}

	parts, err := parsePGIdentString(args[0].AsString(), strictMode)
	if err != nil {
		return query.Value{}, err
	}
	elems := make([]query.Value, len(parts))
	for i, part := range parts {
		elems[i] = query.StringValue(part)
	}
	return query.ArrayValue(elems), nil
}

const maxParseIdentParts = 1024

// parsePGIdentString splits a PostgreSQL qualified identifier string into its
// constituent identifier names, matching PostgreSQL's parse_ident(text, bool)
// semantics:
//   - Unquoted segments fold ASCII uppercase letters to lowercase.
//   - Double-quoted segments preserve case and unescape doubled quotes ("" -> ").
//   - Empty quoted identifiers, unterminated quotes, empty inputs, leading or
//     trailing dots, and consecutive dots fail with SQLSTATE 22023.
//   - When strictMode is true, trailing characters after a valid identifier
//     list fail with SQLSTATE 22023; when false, parsing stops cleanly.
func parsePGIdentString(input string, strictMode bool) ([]string, error) {
	n := len(input)
	i := 0
	var parts []string

	for {
		for i < n && isPGIdentSpace(input[i]) {
			i++
		}
		if i >= n {
			return nil, schemaErr("22023", "string is not a valid identifier: %q", input)
		}

		var ident string
		if input[i] == '"' {
			i++ // skip opening quote
			var b strings.Builder
			closed := false
			for i < n {
				ch := input[i]
				if ch == '"' {
					if i+1 < n && input[i+1] == '"' {
						b.WriteByte('"')
						i += 2
						continue
					}
					i++ // skip closing quote
					closed = true
					break
				}
				b.WriteByte(ch)
				i++
			}
			if !closed {
				return nil, schemaErr("22023", "string is not a valid identifier: %q", input)
			}
			ident = b.String()
			if len(ident) == 0 {
				return nil, schemaErr("22023", "string is not a valid identifier: %q", input)
			}
		} else {
			start := i
			var b strings.Builder
			for i < n && isPGUnquotedIdentChar(input[i], i == start) {
				b.WriteByte(asciiToLower(input[i]))
				i++
			}
			if i == start {
				return nil, schemaErr("22023", "string is not a valid identifier: %q", input)
			}
			ident = b.String()
		}

		if len(parts) >= maxParseIdentParts {
			return nil, schemaErr("54000", "parse_ident exceeded maximum component count (%d)", maxParseIdentParts)
		}
		parts = append(parts, ident)

		for i < n && isPGIdentSpace(input[i]) {
			i++
		}
		if i >= n {
			return parts, nil
		}
		if input[i] == '.' {
			i++
			continue
		}
		if strictMode {
			return nil, schemaErr("22023", "string is not a valid identifier: %q", input)
		}
		return parts, nil
	}
}

func isPGIdentSpace(b byte) bool {
	return b == ' ' || b == '\t' || b == '\n' || b == '\r' || b == '\v' || b == '\f'
}

func isPGUnquotedIdentChar(b byte, first bool) bool {
	if b >= 0x80 {
		return true
	}
	if (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z') || b == '_' {
		return true
	}
	if !first && ((b >= '0' && b <= '9') || b == '$') {
		return true
	}
	return false
}

func asciiToLower(b byte) byte {
	if b >= 'A' && b <= 'Z' {
		return b + ('a' - 'A')
	}
	return b
}
