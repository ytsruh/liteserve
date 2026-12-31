package store

import (
	"context"
	"path/filepath"
	"testing"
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

	res, err := st.Query(ctx, "PRAGMA journal_mode", nil, 10)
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
	q, err := st.Query(ctx, "SELECT name, qty FROM items WHERE qty > ?", []any{int64(1)}, 10)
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
	q, err := st.Query(ctx, "SELECT COUNT(*) FROM u", nil, 10)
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
	q, err := st2.Query(ctx, "SELECT x FROM s", nil, 10)
	if err != nil || q.Rows[0][0] != int64(42) {
		t.Fatalf("snapshot rows = %+v, %v", q, err)
	}
}

func TestInvalidSynchronous(t *testing.T) {
	if _, err := Open(context.Background(), filepath.Join(t.TempDir(), "x.db"), "OFF"); err == nil {
		t.Fatal("expected OFF synchronous mode to be rejected")
	}
}
