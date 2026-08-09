package batch

import "strings"

// Dialect captures the small set of SQL differences MARATHON needs to walk a
// table on either Postgres or MySQL: identifier quoting and the bound-parameter
// placeholder style. The zero value is Postgres, so existing callers that don't
// set a dialect keep working unchanged.
type Dialect int

const (
	Postgres Dialect = iota
	MySQL
)

// DialectFor maps a task's target_driver string to a Dialect (default Postgres).
func DialectFor(driver string) Dialect {
	if strings.EqualFold(strings.TrimSpace(driver), "mysql") {
		return MySQL
	}

	return Postgres
}

// DriverName is the database/sql driver name to open with.
func (d Dialect) DriverName() string {
	if d == MySQL {
		return "mysql"
	}

	return "pgx"
}

// String is the canonical task-facing name.
func (d Dialect) String() string {
	if d == MySQL {
		return "mysql"
	}

	return "postgres"
}

// quoteIdent quotes a single identifier: "x" on Postgres, `x` on MySQL.
func (d Dialect) quoteIdent(s string) string {
	if d == MySQL {
		return "`" + s + "`"
	}

	return `"` + s + `"`
}

// quoteTable quotes "table" or "schema.table".
func (d Dialect) quoteTable(s string) string {
	parts := strings.Split(s, ".")
	for i, p := range parts {
		parts[i] = d.quoteIdent(p)
	}

	return strings.Join(parts, ".")
}

// afterPlaceholder is the bound-parameter token for the keyset lower bound:
// "$1" on Postgres, "?" on MySQL.
func (d Dialect) afterPlaceholder() string {
	if d == MySQL {
		return "?"
	}

	return "$1"
}

// QuoteIdent exposes dialect-aware identifier quoting to other packages.
func (d Dialect) QuoteIdent(s string) string { return d.quoteIdent(s) }

// QuoteTable exposes dialect-aware table quoting to other packages.
func (d Dialect) QuoteTable(s string) string { return d.quoteTable(s) }
