package models

import "time"

// Connection is a saved, named database connection. The DSN is encrypted at
// rest and never returned by the API — only the metadata is exposed.
type Connection struct {
	ID        int64     `json:"id"`
	Name      string    `json:"name"`
	Driver    string    `json:"driver"` // "postgres" | "mysql"
	CreatedAt time.Time `json:"created_at"`
}
