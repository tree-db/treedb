package sql

import (
	"context"
	"fmt"
	"hash/fnv"
	"strings"

	"treedb.dev/query"
)

const pgDefaultRoleName = "postgres"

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
		return query.Int64Value(regRoleOID(name)), nil
	}
	if conn := catalogConn(ctx); conn != nil && conn.connector != nil && conn.connector.roles.exists(name) {
		return query.Int64Value(regRoleOID(name)), nil
	}
	return query.NullValue(), nil
}

// parseRegRoleName parses a single SQL role identifier from text, unquoting
// double-quoted identifiers (with "" unescaping) and ASCII-folding unquoted
// identifiers to lower case.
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
	return foldASCIILower(s), true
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

// regRoleOID returns a stable, deterministic non-zero OID for a role name.
// The built-in default role "postgres" uses PostgreSQL's bootstrap OID (10).
func regRoleOID(name string) int64 {
	if name == pgDefaultRoleName {
		return 10
	}
	h := fnv.New32a()
	_, _ = h.Write([]byte(name))
	return int64(16384 + (h.Sum32() % 0x7fff0000))
}
