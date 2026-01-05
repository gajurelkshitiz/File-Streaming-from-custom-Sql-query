package handler

import (
	"context"
	"fmt"
	"log"
	"net/http"
	"strings"
	"time"

	"github.com/gajurelkshitiz/go-data-export/db"
)

// sanitizeQuery ensures only a SELECT query is allowed
func sanitizeQuery(query string) (string, error) {
    trimmed := strings.TrimSpace(strings.ToLower(query))
    if !strings.HasPrefix(trimmed, "select") {
        return "", fmt.Errorf("only SELECT queries are allowed")
    }
    return query, nil
}

// ExportCSVHandler streams the SQL query result as CSV
func ExportCSVHandler(w http.ResponseWriter, r *http.Request) {
    ctx := r.Context()

    // Extend timeout for long-running exports
    ctx, cancel := context.WithTimeout(ctx, 15*time.Minute)
    defer cancel()

    query := r.URL.Query().Get("query")
    if query == "" {
        http.Error(w, "query parameter required", http.StatusBadRequest)
        return
    }

    safeQuery, err := sanitizeQuery(query)
    if err != nil {
        http.Error(w, "invalid query: "+err.Error(), http.StatusBadRequest)
        return
    }

    // Wrap query in COPY TO STDOUT CSV
    copySQL := fmt.Sprintf("COPY (%s) TO STDOUT WITH CSV HEADER", safeQuery)

    // Set HTTP headers for file download
    w.Header().Set("Content-Type", "text/csv")
    w.Header().Set("Content-Disposition", `attachment; filename="export.csv"`)

    pgxConn := db.Conn // *pgx.Conn
    if pgxConn == nil {
        http.Error(w, "database connection not initialized", http.StatusInternalServerError)
        return
    }

    // Stream directly from PostgreSQL to HTTP response
    n, err := pgxConn.PgConn().CopyTo(ctx, w, copySQL)
    if err != nil {
        log.Printf("Error streaming CSV: %v", err)
        // Cannot write http.Error because headers may be flushed
        return
    }

    log.Printf("Exported %d bytes", n)
}
