package store

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func openTemp(t *testing.T) *Store {
	t.Helper()
	st, err := Open(context.Background(), filepath.Join(t.TempDir(), "test.db"), "NORMAL")
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { st.Close() })
	return st
}

func TestWALModeAndCRUD(t *testing.T) {
	st := openTemp(t)
	ctx := context.Background()

	res, err := st.Query(ctx, "PRAGMA journal_mode", nil, 10, 0)
	if err != nil || len(res.Rows) != 1 || res.Rows[0][0] != "wal" {
		t.Fatalf("journal_mode = %v, %v", res, err)
	}
	if _, err := st.Exec(ctx, "CREATE TABLE items(id INTEGER PRIMARY KEY, name TEXT, qty INTEGER)", nil); err != nil {
		t.Fatalf("create: %v", err)
	}
	er, err := st.Exec(ctx, "INSERT INTO items(name, qty) VALUES(?, ?)", []any{"apple", int64(3)})
	if err != nil || er.RowsAffected != 1 || er.LastInsertID != 1 {
		t.Fatalf("insert = %+v, %v", er, err)
	}
	q, err := st.Query(ctx, "SELECT name, qty FROM items WHERE qty > ?", []any{int64(1)}, 10, 0)
	if err != nil || len(q.Rows) != 1 || q.Rows[0][0] != "apple" || q.Rows[0][1] != int64(3) {
		t.Fatalf("query = %+v, %v", q, err)
	}
}

func TestBatchAtomicRollback(t *testing.T) {
	st := openTemp(t)
	ctx := context.Background()
	if _, err := st.Exec(ctx, "CREATE TABLE u(id INTEGER PRIMARY KEY)", nil); err != nil {
		t.Fatal(err)
	}
	_, err := st.Batch(ctx, []Statement{
		{SQL: "INSERT INTO u(id) VALUES(1)"},
		{SQL: "INSERT INTO u(id) VALUES(1)"}, // duplicate PK aborts batch
	})
	if err == nil {
		t.Fatal("expected batch to fail")
	}
	var be *BatchError
	if !asBatchError(err, &be) || be.Index != 1 {
		t.Fatalf("error %T %v: want BatchError index 1", err, err)
	}
	q, err := st.Query(ctx, "SELECT COUNT(*) FROM u", nil, 10, 0)
	if err != nil || q.Rows[0][0] != int64(0) {
		t.Fatalf("rows after rollback = %+v, %v (want 0)", q, err)
	}
	// Successful batch commits all.
	res, err := st.Batch(ctx, []Statement{
		{SQL: "INSERT INTO u(id) VALUES(1)"},
		{SQL: "INSERT INTO u(id) VALUES(2)"},
	})
	if err != nil || len(res) != 2 {
		t.Fatalf("good batch = %v, %v", res, err)
	}
}

func asBatchError(err error, target **BatchError) bool {
	for err != nil {
		if be, ok := err.(*BatchError); ok {
			*target = be
			return true
		}
		u, ok := err.(interface{ Unwrap() error })
		if !ok {
			return false
		}
		err = u.Unwrap()
	}
	return false
}

func TestSnapshot(t *testing.T) {
	st := openTemp(t)
	ctx := context.Background()
	if _, err := st.Exec(ctx, "CREATE TABLE s(x)", nil); err != nil {
		t.Fatal(err)
	}
	if _, err := st.Exec(ctx, "INSERT INTO s VALUES(42)", nil); err != nil {
		t.Fatal(err)
	}
	dest := filepath.Join(t.TempDir(), "snap.db")
	if err := st.Snapshot(ctx, dest); err != nil {
		t.Fatalf("snapshot: %v", err)
	}
	if err := IntegrityCheck(dest); err != nil {
		t.Fatalf("integrity: %v", err)
	}
	st2, err := Open(ctx, dest, "NORMAL")
	if err != nil {
		t.Fatal(err)
	}
	defer st2.Close()
	q, err := st2.Query(ctx, "SELECT x FROM s", nil, 10, 0)
	if err != nil || q.Rows[0][0] != int64(42) {
		t.Fatalf("snapshot rows = %+v, %v", q, err)
	}
}

func TestInvalidSynchronous(t *testing.T) {
	if _, err := Open(context.Background(), filepath.Join(t.TempDir(), "x.db"), "OFF"); err == nil {
		t.Fatal("expected OFF synchronous mode to be rejected")
	}
}

func TestStatementValidation(t *testing.T) {
	st := openTemp(t)
	ctx := context.Background()
	if _, err := st.Exec(ctx, "CREATE TABLE v(id INTEGER PRIMARY KEY)", nil); err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		name string
		run  func() error
	}{
		{"query insert", func() error { _, err := st.Query(ctx, "INSERT INTO v VALUES(1)", nil, 10, 0); return err }},
		{"query WITH..INSERT", func() error {
			_, err := st.Query(ctx, "WITH x AS (SELECT 1) INSERT INTO v VALUES(1)", nil, 10, 0)
			return err
		}},
		{"exec BEGIN", func() error { _, err := st.Exec(ctx, "BEGIN", nil); return err }},
		{"exec COMMIT", func() error { _, err := st.Exec(ctx, "commit", nil); return err }},
		{"exec multi", func() error {
			_, err := st.Exec(ctx, "INSERT INTO v VALUES(1); INSERT INTO v VALUES(2)", nil)
			return err
		}},
		{"empty", func() error { _, err := st.Exec(ctx, "  ", nil); return err }},
		{"pragma synchronous setter", func() error {
			_, err := st.Exec(ctx, "PRAGMA synchronous=OFF", nil)
			return err
		}},
		{"pragma journal_mode setter via query", func() error {
			_, err := st.Query(ctx, "PRAGMA journal_mode=DELETE", nil, 10, 0)
			return err
		}},
		{"pragma synchronous quoted setter", func() error {
			_, err := st.Exec(ctx, `PRAGMA "synchronous"(OFF)`, nil)
			return err
		}},
		{"pragma foreign_keys backtick setter", func() error {
			_, err := st.Exec(ctx, "PRAGMA `foreign_keys`(0)", nil)
			return err
		}},
		{"pragma journal_mode bracket setter via query", func() error {
			_, err := st.Query(ctx, "PRAGMA [journal_mode]=DELETE", nil, 10, 0)
			return err
		}},
		{"pragma schema-qualified quoted setter", func() error {
			_, err := st.Exec(ctx, `PRAGMA main."synchronous"=OFF`, nil)
			return err
		}},
	}
	for _, tc := range cases {
		err := tc.run()
		var ve *ValidationError
		if err == nil || !errorsAs(err, &ve) {
			t.Fatalf("%s: err = %v, want ValidationError", tc.name, err)
		}
	}
	// Keyword-looking text inside string literals must not trip validation.
	if _, err := st.Exec(ctx, "INSERT INTO v VALUES(9) -- COMMIT; BEGIN\n", nil); err != nil {
		t.Fatalf("comment suffix should be fine: %v", err)
	}
	// A CREATE TRIGGER body with internal semicolons is one statement.
	if _, err := st.Exec(ctx, "CREATE TABLE log(id INTEGER)", nil); err != nil {
		t.Fatal(err)
	}
	trg := "CREATE TRIGGER trg AFTER INSERT ON v BEGIN INSERT INTO log VALUES(NEW.id); END"
	if _, err := st.Exec(ctx, trg, nil); err != nil {
		t.Fatalf("create trigger: %v", err)
	}
	if _, err := st.Exec(ctx, "INSERT INTO v VALUES(10)", nil); err != nil {
		t.Fatal(err)
	}
	q, err := st.Query(ctx, "SELECT COUNT(*) FROM log", nil, 10, 0)
	if err != nil || q.Rows[0][0] != int64(1) {
		t.Fatalf("trigger did not fire: %+v, %v", q, err)
	}
}

func errorsAs(err error, target **ValidationError) bool {
	for err != nil {
		if ve, ok := err.(*ValidationError); ok {
			*target = ve
			return true
		}
		u, ok := err.(interface{ Unwrap() error })
		if !ok {
			return false
		}
		err = u.Unwrap()
	}
	return false
}

func TestBatchRejectsCommitAndPreservesAtomicity(t *testing.T) {
	st := openTemp(t)
	ctx := context.Background()
	if _, err := st.Exec(ctx, "CREATE TABLE b(id INTEGER PRIMARY KEY)", nil); err != nil {
		t.Fatal(err)
	}
	_, err := st.Batch(ctx, []Statement{
		{SQL: "INSERT INTO b VALUES(1)"},
		{SQL: "COMMIT"},
		{SQL: "INSERT INTO b VALUES(2)"},
	})
	var be *BatchError
	if err == nil || !asBatchError(err, &be) || be.Index != 1 {
		t.Fatalf("err = %v, want BatchError index 1", err)
	}
	q, err := st.Query(ctx, "SELECT COUNT(*) FROM b", nil, 10, 0)
	if err != nil || q.Rows[0][0] != int64(0) {
		t.Fatalf("rows = %+v, want none committed", q)
	}
}

func TestLastInsertIDOnlyForInserts(t *testing.T) {
	st := openTemp(t)
	ctx := context.Background()
	if _, err := st.Exec(ctx, "CREATE TABLE l(id INTEGER PRIMARY KEY, v TEXT)", nil); err != nil {
		t.Fatal(err)
	}
	er, err := st.Exec(ctx, "INSERT INTO l(v) VALUES('a')", nil)
	if err != nil || er.LastInsertID != 1 {
		t.Fatalf("insert = %+v, %v", er, err)
	}
	er, err = st.Exec(ctx, "UPDATE l SET v='b' WHERE id=1", nil)
	if err != nil || er.RowsAffected != 1 || er.LastInsertID != 0 {
		t.Fatalf("update = %+v, %v (want last_insert_id 0)", er, err)
	}
	er, err = st.Exec(ctx, "INSERT INTO l(v) VALUES('c')", nil)
	if err != nil || er.LastInsertID != 2 {
		t.Fatalf("second insert = %+v, %v", er, err)
	}
	res, err := st.Batch(ctx, []Statement{
		{SQL: "UPDATE l SET v='d' WHERE id=2"},
		{SQL: "INSERT INTO l(v) VALUES('e')"},
	})
	if err != nil || res[0].LastInsertID != 0 || res[1].LastInsertID != 3 {
		t.Fatalf("batch results = %+v, %v", res, err)
	}
}

func TestQueryByteCapTruncates(t *testing.T) {
	st := openTemp(t)
	ctx := context.Background()
	q, err := st.Query(ctx, "SELECT hex(randomblob(500))", nil, 100, 64)
	if err != nil {
		t.Fatal(err)
	}
	if !q.Truncated {
		t.Fatalf("expected truncated=true for oversized first row, got %+v", q)
	}
	q, err = st.Query(ctx, "SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3", nil, 100, 0)
	if err != nil || len(q.Rows) != 3 || q.Truncated {
		t.Fatalf("unlimited query = %+v, %v", q, err)
	}
	// Non-finite REALs surface as strings instead of breaking JSON encoding.
	q, err = st.Query(ctx, "SELECT 9e999", nil, 10, 0)
	if err != nil || len(q.Rows) != 1 || q.Rows[0][0] != "Inf" {
		t.Fatalf("Inf query = %+v, %v", q, err)
	}
}

func TestSweepStaleTemps(t *testing.T) {
	dir := t.TempDir()
	old := filepath.Join(dir, ".liteserve-snapshot-old.db")
	fresh := filepath.Join(dir, ".liteserve-snapshot-new.db")
	if err := os.WriteFile(old, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(fresh, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	past := time.Now().Add(-48 * time.Hour)
	if err := os.Chtimes(old, past, past); err != nil {
		t.Fatal(err)
	}
	st, err := Open(context.Background(), filepath.Join(dir, "test.db"), "NORMAL")
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	if _, err := os.Stat(old); !os.IsNotExist(err) {
		t.Fatalf("stale temp not swept, stat err = %v", err)
	}
	if _, err := os.Stat(fresh); err != nil {
		t.Fatalf("fresh temp wrongly swept: %v", err)
	}
}
