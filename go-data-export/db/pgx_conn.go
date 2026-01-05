package db

import (
	"context"
	"fmt"
	"os"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/joho/godotenv"
)

var (
    Conn *pgx.Conn
)

// Init initializes the PostgreSQL connection using pgx
func Init(ctx context.Context) error {
    _ = godotenv.Load(".env")

    dsn := os.Getenv("DATABASE_URL") // e.g., postgres://user:pass@host:port/dbname
    if dsn == "" {
        return fmt.Errorf("DATABASE_URL not set")
    }

    var err error
    Conn, err = pgx.Connect(ctx, dsn)
    if err != nil {
        return fmt.Errorf("failed to connect to DB: %w", err)
    }

    // Optional: ping to validate connection
    ctxPing, cancel := context.WithTimeout(ctx, 5*time.Second)
    defer cancel()
    if err := Conn.Ping(ctxPing); err != nil {
        return fmt.Errorf("DB ping failed: %w", err)
    }

    return nil
}

// Close closes the database connection
func Close(ctx context.Context) error {
    if Conn != nil {
        return Conn.Close(ctx)
    }
    return nil
}

// GetPgConn returns the underlying PgConn for low-level copy primitives
func GetPgConn() *pgconn.PgConn {
    return Conn.PgConn()
}
