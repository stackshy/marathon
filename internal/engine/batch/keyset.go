// Package batch implements keyset-paginated batch walking of a target table.
// Keyset pagination (WHERE cursor > $last ORDER BY cursor LIMIT n) stays fast
// at any table size, unlike OFFSET which degrades linearly.
package batch

import (
	"context"
	"database/sql"
	"fmt"
	"regexp"
	"strings"
)

var identRe = regexp.MustCompile(`^[a-zA-Z_][a-zA-Z0-9_]*$`)

// ValidColumn reports whether s is a safe, plain SQL identifier.
func ValidColumn(s string) bool {
	return identRe.MatchString(s)
}

// ValidTable accepts "table" or "schema.table".
func ValidTable(s string) bool {
	parts := strings.Split(s, ".")
	if len(parts) > 2 {
		return false
	}

	for _, p := range parts {
		if !identRe.MatchString(p) {
			return false
		}
	}

	return true
}

// QuoteTable safely quotes a validated Postgres table identifier ("table" or
// "schema.table"). For dialect-aware quoting use Dialect.QuoteTable.
func QuoteTable(s string) string { return Postgres.quoteTable(s) }

// Source describes where and how to walk rows on the target database.
type Source struct {
	Table        string
	CursorColumn string
	Filter       string // optional raw WHERE fragment, ANDed in (task authors are trusted operators of their own DB)
	Dialect      Dialect
}

// Bounds is one batch of work: all rows with Lo <= cursor <= Hi (inclusive).
// Keys holds the individual cursor values, enabling per-row fallback when a
// whole-batch operation fails (quarantine).
type Bounds struct {
	Lo    any
	Hi    any
	Keys  []any
	Count int
}

// Querier is the subset of *sql.DB the fetcher needs.
type Querier interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
}

// FetchQuery builds the keyset query for the next batch of cursor keys.
// When after is nil (first batch) there is no lower-bound predicate.
func FetchQuery(src Source, hasAfter bool, limit int) string {
	col := src.Dialect.quoteIdent(src.CursorColumn)

	var conds []string
	if hasAfter {
		conds = append(conds, col+" > "+src.Dialect.afterPlaceholder())
	}

	if f := strings.TrimSpace(src.Filter); f != "" {
		conds = append(conds, "("+f+")")
	}

	q := fmt.Sprintf("SELECT %s FROM %s", col, src.Dialect.quoteTable(src.Table))
	if len(conds) > 0 {
		q += " WHERE " + strings.Join(conds, " AND ")
	}

	return fmt.Sprintf("%s ORDER BY %s ASC LIMIT %d", q, col, limit)
}

// CountQuery builds the total-row-count query used once at run start.
func CountQuery(src Source) string {
	q := "SELECT count(*) FROM " + src.Dialect.quoteTable(src.Table)
	if f := strings.TrimSpace(src.Filter); f != "" {
		q += " WHERE (" + f + ")"
	}

	return q
}

// MinMaxQuery builds the "SELECT min(cursor), max(cursor)" query used to plan
// fleet leases over an integer key space.
func MinMaxQuery(src Source) string {
	col := src.Dialect.quoteIdent(src.CursorColumn)

	q := fmt.Sprintf("SELECT min(%s), max(%s) FROM %s", col, col, src.Dialect.quoteTable(src.Table))
	if f := strings.TrimSpace(src.Filter); f != "" {
		q += " WHERE (" + f + ")"
	}

	return q
}

// NextBounds fetches the next batch's cursor keys and returns their inclusive
// bounds. Count == 0 means the walk is complete.
func NextBounds(ctx context.Context, q Querier, src Source, after any, limit int) (Bounds, error) {
	query := FetchQuery(src, after != nil, limit)

	var args []any
	if after != nil {
		args = append(args, after)
	}

	rows, err := q.QueryContext(ctx, query, args...)
	if err != nil {
		return Bounds{}, fmt.Errorf("fetch batch keys: %w", err)
	}
	defer rows.Close()

	var b Bounds

	for rows.Next() {
		var k any
		if err := rows.Scan(&k); err != nil {
			return Bounds{}, fmt.Errorf("scan cursor key: %w", err)
		}

		k = Normalize(k)
		if b.Count == 0 {
			b.Lo = k
		}

		b.Hi = k
		b.Keys = append(b.Keys, k)
		b.Count++
	}

	if err := rows.Err(); err != nil {
		return Bounds{}, fmt.Errorf("iterate cursor keys: %w", err)
	}

	return b, nil
}
