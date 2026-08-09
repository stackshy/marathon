package batch

import (
	"testing"
	"time"
)

func TestValidIdentifiers(t *testing.T) {
	valid := []string{"users", "Users_2", "_private", "public.users"}
	for _, s := range valid {
		if !ValidTable(s) {
			t.Errorf("ValidTable(%q) = false, want true", s)
		}
	}

	invalid := []string{"", "users; DROP TABLE x", "a.b.c", `us"ers`, "1users", "users--", "a b"}
	for _, s := range invalid {
		if ValidTable(s) {
			t.Errorf("ValidTable(%q) = true, want false", s)
		}
	}

	if ValidColumn("public.id") {
		t.Error("ValidColumn should reject qualified names")
	}

	if !ValidColumn("id") {
		t.Error("ValidColumn(id) = false, want true")
	}
}

func TestFetchQuery(t *testing.T) {
	src := Source{Table: "public.users", CursorColumn: "id"}

	got := FetchQuery(src, false, 500)
	want := `SELECT "id" FROM "public"."users" ORDER BY "id" ASC LIMIT 500`

	if got != want {
		t.Errorf("first batch:\n got %s\nwant %s", got, want)
	}

	got = FetchQuery(src, true, 500)
	want = `SELECT "id" FROM "public"."users" WHERE "id" > $1 ORDER BY "id" ASC LIMIT 500`

	if got != want {
		t.Errorf("subsequent batch:\n got %s\nwant %s", got, want)
	}

	src.Filter = "full_name IS NULL"

	got = FetchQuery(src, true, 10)
	want = `SELECT "id" FROM "public"."users" WHERE "id" > $1 AND (full_name IS NULL) ORDER BY "id" ASC LIMIT 10`

	if got != want {
		t.Errorf("filtered batch:\n got %s\nwant %s", got, want)
	}
}

func TestCountQuery(t *testing.T) {
	got := CountQuery(Source{Table: "users", CursorColumn: "id", Filter: "x > 1"})
	want := `SELECT count(*) FROM "users" WHERE (x > 1)`

	if got != want {
		t.Errorf("CountQuery = %s, want %s", got, want)
	}
}

func TestCursorRoundTrip(t *testing.T) {
	ts := time.Date(2026, 8, 8, 12, 0, 0, 123456789, time.UTC)

	cases := []any{int64(42), "user-uuid-abc", 3.14159, ts}
	for _, v := range cases {
		enc, err := Encode(v)
		if err != nil {
			t.Fatalf("Encode(%v): %v", v, err)
		}

		dec, err := Decode(enc)
		if err != nil {
			t.Fatalf("Decode(%q): %v", enc, err)
		}

		if tv, ok := v.(time.Time); ok {
			if !tv.Equal(dec.(time.Time)) {
				t.Errorf("time round trip: got %v, want %v", dec, tv)
			}

			continue
		}

		if dec != v {
			t.Errorf("round trip %v (%T): got %v (%T)", v, v, dec, dec)
		}
	}
}

func TestCursorNormalize(t *testing.T) {
	enc, err := Encode(int32(7))
	if err != nil {
		t.Fatalf("Encode(int32): %v", err)
	}

	if enc != "i:7" {
		t.Errorf("Encode(int32(7)) = %q, want i:7", enc)
	}

	enc, err = Encode([]byte("abc"))
	if err != nil {
		t.Fatalf("Encode([]byte): %v", err)
	}

	if enc != "s:abc" {
		t.Errorf("Encode([]byte) = %q, want s:abc", enc)
	}

	if _, err := Encode(struct{}{}); err == nil {
		t.Error("Encode(struct{}) should fail")
	}

	if _, err := Decode("junk"); err == nil {
		t.Error("Decode(junk) should fail")
	}

	// A string cursor containing ':' must survive (only first ':' splits).
	enc, _ = Encode("a:b:c")
	dec, err := Decode(enc)
	if err != nil || dec != "a:b:c" {
		t.Errorf("colon string round trip: got %v, %v", dec, err)
	}
}
