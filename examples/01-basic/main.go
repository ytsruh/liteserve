// Command basic is the smallest useful LiteServe program: a plain Go
// application talking to a running LiteServe server through the standard
// database/sql driver (github.com/ytsruh/liteserve/pkg).
//
// Start a server first (see examples/README.md), then:
//
//	go run ./examples/01-basic
//
// Configuration comes from flags seeded from the environment:
//
//	LITESERVE_URL    base URL of the server (default http://127.0.0.1:8080)
//	LITESERVE_TOKEN  bearer token (default "change-me", for local demos)
//
// The program is safe to re-run: it drops its table at the start.
package main

import (
	"context"
	"database/sql"
	"flag"
	"fmt"
	"os"
	"time"

	lsdriver "github.com/ytsruh/liteserve/pkg"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "basic:", err)
		os.Exit(1)
	}
}

func run() error {
	url := flag.String("url", envOr("LITESERVE_URL", "http://127.0.0.1:8080"),
		"LiteServe base URL (env LITESERVE_URL)")
	token := flag.String("token", envOr("LITESERVE_TOKEN", "change-me"),
		"bearer token (env LITESERVE_TOKEN)")
	flag.Parse()

	// NewConnector takes the token separately, so the DSN/token string
	// never has to be built, logged or leaked. (sql.Open("liteserve",
	// "liteserve://host:port?token=…") works too — see pkg docs.)
	db := sql.OpenDB(lsdriver.NewConnector(*url, *token, nil))
	defer db.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	fmt.Printf("connecting to liteserve at %s\n", *url)
	if err := db.PingContext(ctx); err != nil {
		return fmt.Errorf("ping: %w", err)
	}

	// Fresh start so re-runs don't collide with previous ones.
	for _, stmt := range []string{
		`DROP TABLE IF EXISTS notes`,
		`CREATE TABLE notes(id INTEGER PRIMARY KEY, body TEXT NOT NULL)`,
	} {
		if _, err := db.ExecContext(ctx, stmt); err != nil {
			return fmt.Errorf("%q: %w", stmt, err)
		}
	}
	fmt.Println("created table notes")

	// A writable transaction buffers its Exec calls and flushes them as
	// one atomic batch on Commit (LiteServe has no server-side sessions).
	// Note Exec inside a transaction returns a placeholder 0/0 result —
	// real ids/row counts are only known at commit time, so we don't use
	// them here. Query inside a writable transaction errors by design.
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin: %w", err)
	}
	for _, body := range []string{"buy milk", "write docs"} {
		if _, err := tx.ExecContext(ctx, `INSERT INTO notes(body) VALUES (?)`, body); err != nil {
			tx.Rollback()
			return fmt.Errorf("buffer insert %q: %w", body, err)
		}
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit: %w", err)
	}
	fmt.Println("inserted 2 notes in one transaction")

	// Outside a transaction, INSERT … RETURNING returns the new row.
	var id int64
	var body string
	err = db.QueryRowContext(ctx,
		`INSERT INTO notes(body) VALUES (?) RETURNING id, body`, "sent via RETURNING").
		Scan(&id, &body)
	if err != nil {
		return fmt.Errorf("insert returning: %w", err)
	}
	fmt.Printf("insert returning: id=%d body=%q\n", id, body)

	// Update one row and read it back through RETURNING too.
	err = db.QueryRowContext(ctx,
		`UPDATE notes SET body = body || '!' WHERE id = ? RETURNING body`, 1).
		Scan(&body)
	if err != nil {
		return fmt.Errorf("update returning: %w", err)
	}
	fmt.Printf("updated note 1: %q\n", body)

	rows, err := db.QueryContext(ctx, `SELECT id, body FROM notes ORDER BY id`)
	if err != nil {
		return fmt.Errorf("select: %w", err)
	}
	defer rows.Close()
	fmt.Println("notes now:")
	for rows.Next() {
		var nid int64
		var nbody string
		if err := rows.Scan(&nid, &nbody); err != nil {
			return fmt.Errorf("scan: %w", err)
		}
		fmt.Printf("  %d: %s\n", nid, nbody)
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("iterate: %w", err)
	}

	res, err := db.ExecContext(ctx, `DELETE FROM notes WHERE body = ?`, "write docs")
	if err != nil {
		return fmt.Errorf("delete: %w", err)
	}
	if n, err := res.RowsAffected(); err != nil || n != 1 {
		return fmt.Errorf("delete rows affected = %d, %v; want 1", n, err)
	}
	fmt.Println("deleted \"write docs\"")

	var remaining int
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM notes`).Scan(&remaining); err != nil {
		return fmt.Errorf("count: %w", err)
	}
	if remaining != 2 {
		return fmt.Errorf("count = %d, want 2", remaining)
	}
	fmt.Printf("basic OK: %d notes remaining\n", remaining)
	return nil
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
