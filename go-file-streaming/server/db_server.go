package main

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"log"
	"net"

	pb "github.com/gajurelkshitiz/go-file-streaming/proto"
	_ "github.com/lib/pq"
	"google.golang.org/grpc"
)

const (
    dbConnStr = "postgres://postgres:kshitizgajurel@localhost:5432/stream_db?sslmode=disable"
    grpcPort  = ":50052"
)

// dbServer implements pb.DBServiceServer
type dbServer struct {
    pb.UnimplementedDBServiceServer
    db *sql.DB
}

func (s *dbServer) StreamQuery(req *pb.QueryRequest, stream pb.DBService_StreamQueryServer) error {
    ctx := stream.Context()
    log.Printf("Received query: %s", req.GetQuery())

    rows, err := s.db.QueryContext(ctx, req.GetQuery())
    if err != nil {
        return fmt.Errorf("query error: %v", err)
    }
    defer rows.Close()

    cols, err := rows.Columns()
    if err != nil {
        return fmt.Errorf("cannot get columns: %v", err)
    }

    // Stream rows
    for rows.Next() {
        // Create a slice of interface{} to hold column values
        values := make([]interface{}, len(cols))
        valuePtrs := make([]interface{}, len(cols))
        for i := range values {
            valuePtrs[i] = &values[i]
        }

        if err := rows.Scan(valuePtrs...); err != nil {
            return fmt.Errorf("scan error: %v", err)
        }

        // Convert row to map[string]interface{} for JSON
        rowMap := make(map[string]interface{})
        for i, col := range cols {
            val := values[i]
            if b, ok := val.([]byte); ok {
                rowMap[col] = string(b) // convert []byte to string
            } else {
                rowMap[col] = val
            }
        }

        rowJSON, err := json.Marshal(rowMap)
        if err != nil {
            return fmt.Errorf("json marshal error: %v", err)
        }

        // Send the row
        if err := stream.Send(&pb.QueryRow{JsonRow: string(rowJSON)}); err != nil {
            return fmt.Errorf("stream send error: %v", err)
        }

        // Check context cancellation
        if ctx.Err() != nil {
            log.Println("Stream canceled by client")
            return ctx.Err()
        }
    }

    log.Println("Query streaming finished")
    return rows.Err()
}

func (s *dbServer) StreamInsert(stream pb.DBService_StreamInsertServer) error {
    ctx := stream.Context()
    log.Println("Receiving insert stream from client")
    
    var rowsInserted int32 = 0
    var tableName string
    
    for {
        row, err := stream.Recv()
        if err != nil {
            // End of stream
            log.Printf("Insert stream finished. Total rows inserted: %d", rowsInserted)
            return stream.SendAndClose(&pb.InsertResponse{
                RowsInserted: rowsInserted,
                Message: fmt.Sprintf("Successfully inserted %d rows into table %s", rowsInserted, tableName),
            })
        }
        
        // Parse JSON to extract column names and values
        var rowData map[string]interface{}
        if err := json.Unmarshal([]byte(row.GetJsonRow()), &rowData); err != nil {
            log.Printf("JSON parse error: %v", err)
            continue
        }
        
        tableName = row.GetTableName()
        
        // Build dynamic INSERT query
        cols := make([]string, 0, len(rowData))
        placeholders := make([]string, 0, len(rowData))
        values := make([]interface{}, 0, len(rowData))
        
        i := 1
        for col, val := range rowData {
            cols = append(cols, col)
            placeholders = append(placeholders, fmt.Sprintf("$%d", i))
            values = append(values, val)
            i++
        }
        
        query := fmt.Sprintf("INSERT INTO %s (%s) VALUES (%s)",
            tableName,
            fmt.Sprintf("%v", cols)[1:len(cols)+1], // Remove []
            fmt.Sprintf("%v", placeholders)[1:len(placeholders)+1])
        
        // Clean up the column names formatting
        query = fmt.Sprintf("INSERT INTO %s (%s) VALUES (%s)",
            tableName,
            joinStrings(cols, ", "),
            joinStrings(placeholders, ", "))
        
        // Execute insert
        _, err = s.db.ExecContext(ctx, query, values...)
        if err != nil {
            log.Printf("Insert error: %v (query: %s)", err, query)
            continue
        }
        
        rowsInserted++
        
        // Check context cancellation
        if ctx.Err() != nil {
            log.Println("Insert stream canceled by client")
            return ctx.Err()
        }
    }
}

// Helper function to join strings
func joinStrings(strs []string, sep string) string {
    if len(strs) == 0 {
        return ""
    }
    result := strs[0]
    for i := 1; i < len(strs); i++ {
        result += sep + strs[i]
    }
    return result
}

func main() {
    // Connect to database
    db, err := sql.Open("postgres", dbConnStr)
    if err != nil {
        log.Fatalf("Failed to connect to DB: %v", err)
    }
    defer db.Close()

    // Ping to ensure connection is alive
    if err := db.Ping(); err != nil {
        log.Fatalf("DB ping failed: %v", err)
    }
    log.Println("Connected to database")

    lis, err := net.Listen("tcp", grpcPort)
    if err != nil {
        log.Fatalf("Failed to listen: %v", err)
    }

    grpcServer := grpc.NewServer()
    pb.RegisterDBServiceServer(grpcServer, &dbServer{db: db})

    log.Printf("gRPC DB server listening on %s", grpcPort)
    if err := grpcServer.Serve(lis); err != nil {
        log.Fatalf("Failed to serve gRPC: %v", err)
    }
}
