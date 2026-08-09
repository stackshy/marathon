package batch

import "testing"

func TestDialectFor(t *testing.T) {
	if DialectFor("mysql") != MySQL {
		t.Error("DialectFor(mysql) != MySQL")
	}

	if DialectFor("MySQL") != MySQL {
		t.Error("DialectFor should be case-insensitive")
	}

	for _, s := range []string{"postgres", "", "pgx", "anything"} {
		if DialectFor(s) != Postgres {
			t.Errorf("DialectFor(%q) != Postgres", s)
		}
	}
}

func TestDialectQueries(t *testing.T) {
	pg := Source{Table: "public.users", CursorColumn: "id", Dialect: Postgres}
	my := Source{Table: "public.users", CursorColumn: "id", Dialect: MySQL}

	cases := []struct {
		name, got, want string
	}{
		{"pg fetch after", FetchQuery(pg, true, 100),
			`SELECT "id" FROM "public"."users" WHERE "id" > $1 ORDER BY "id" ASC LIMIT 100`},
		{"my fetch after", FetchQuery(my, true, 100),
			"SELECT `id` FROM `public`.`users` WHERE `id` > ? ORDER BY `id` ASC LIMIT 100"},
		{"pg fetch first", FetchQuery(pg, false, 10),
			`SELECT "id" FROM "public"."users" ORDER BY "id" ASC LIMIT 10`},
		{"my count", CountQuery(my), "SELECT count(*) FROM `public`.`users`"},
		{"pg minmax", MinMaxQuery(pg), `SELECT min("id"), max("id") FROM "public"."users"`},
		{"my minmax", MinMaxQuery(my), "SELECT min(`id`), max(`id`) FROM `public`.`users`"},
	}
	for _, c := range cases {
		if c.got != c.want {
			t.Errorf("%s:\n got %s\nwant %s", c.name, c.got, c.want)
		}
	}
}

func TestDialectDriverName(t *testing.T) {
	if Postgres.DriverName() != "pgx" {
		t.Errorf("Postgres driver = %q, want pgx", Postgres.DriverName())
	}

	if MySQL.DriverName() != "mysql" {
		t.Errorf("MySQL driver = %q, want mysql", MySQL.DriverName())
	}
}
