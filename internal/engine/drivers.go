package engine

// Registering the target-database drivers here (once) makes them available to
// every sql.Open in the binary, regardless of which package calls it.
import (
	_ "github.com/go-sql-driver/mysql" // "mysql"
	_ "github.com/jackc/pgx/v5/stdlib" // "pgx"
)
