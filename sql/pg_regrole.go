package sql

import (
	"context"
	"fmt"
	"strings"

	"treedb.dev/query"
)

const (
	pgDefaultRoleName = "postgres"
	pgDefaultRoleOID  = int64(10)
)

// evalToRegRole implements PostgreSQL's to_regrole(text) -> regrole/oid.
// It is STRICT (returns NULL on NULL input) and returns SQL NULL (not an
// error) when the role does not exist.
func evalToRegRole(ctx context.Context, args []query.Value) (query.Value, error) {
	if len(args) != 1 {
		return query.Value{}, schemaErr("42883", "to_regrole(text) requires 1 argument")
	}
	if args[0].IsNullOrMissing() {
		return query.NullValue(), nil
	}
	if args[0].Kind != query.KindString {
		return query.Value{}, fmt.Errorf("%w: invalid input syntax for type regrole: got %s", ErrSyntax, args[0].Kind)
	}
	name, ok := parseRegRoleName(args[0].AsString())
	if !ok {
		return query.NullValue(), nil
	}
	if name == pgDefaultRoleName {
		return query.Int64Value(pgDefaultRoleOID), nil
	}
	if conn := catalogConn(ctx); conn != nil && conn.connector != nil {
		if oid, exists := conn.connector.roles.lookupOID(name); exists {
			return query.Int64Value(int64(oid)), nil
		}
	}
	return query.NullValue(), nil
}

// parseRegRoleName parses a single SQL role identifier from text, unquoting
// double-quoted identifiers (with "" unescaping) and validating/ASCII-folding
// unquoted identifiers to lower case.
func parseRegRoleName(raw string) (string, bool) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return "", false
	}
	if s[0] == '"' {
		var b strings.Builder
		b.Grow(len(s))
		i := 1
		closed := false
		for i < len(s) {
			if s[i] == '"' {
				if i+1 < len(s) && s[i+1] == '"' {
					b.WriteByte('"')
					i += 2
					continue
				}
				closed = true
				i++
				break
			}
			b.WriteByte(s[i])
			i++
		}
		if !closed || strings.TrimSpace(s[i:]) != "" || b.Len() == 0 {
			return "", false
		}
		return b.String(), true
	}
	if !isValidUnquotedRoleIdent(s) {
		return "", false
	}
	return foldASCIILower(s), true
}

func isValidUnquotedRoleIdent(s string) bool {
	if s == "" {
		return false
	}
	b0 := s[0]
	if !((b0 >= 'a' && b0 <= 'z') || (b0 >= 'A' && b0 <= 'Z') || b0 == '_' || b0 >= 0x80) {
		return false
	}
	for i := 1; i < len(s); i++ {
		c := s[i]
		if !((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_' || c == '$' || c >= 0x80) {
			return false
		}
	}
	return true
}

func foldASCIILower(s string) string {
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c >= 'A' && c <= 'Z' {
			c += 'a' - 'A'
		}
		if b.Len() == 0 && c == s[i] {
			continue
		}
		if b.Len() == 0 {
			b.Grow(len(s))
			b.WriteString(s[:i])
		}
		b.WriteByte(c)
	}
	if b.Len() == 0 {
		return s
	}
	return b.String()
}
