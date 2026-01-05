package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"time"

	pb "github.com/gajurelkshitiz/go-file-streaming/proto"
	"google.golang.org/grpc"
)

const (
    grpcAddr = "localhost:50052"
)

func main() {
    conn, err := grpc.Dial(grpcAddr, grpc.WithInsecure(), grpc.WithBlock())
    if err != nil {
        log.Fatalf("Failed to connect: %v", err)
    }
    defer conn.Close()

    client := pb.NewDBServiceClient(conn)

    // First, stream query results from server
    query := "SELECT * FROM orders;"
    ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
    defer cancel()

    stream, err := client.StreamQuery(ctx, &pb.QueryRequest{Query: query})
    if err != nil {
        log.Fatalf("Error calling StreamQuery: %v", err)
    }

    log.Println("Receiving data from server...")
    var receivedRows []map[string]interface{}
    
    for {
        row, err := stream.Recv()
        if err != nil {
            log.Println("Stream finished")
            break
        }

        // Parse JSON back to map
        var rowMap map[string]interface{}
        if err := json.Unmarshal([]byte(row.GetJsonRow()), &rowMap); err != nil {
            log.Printf("JSON parse error: %v", err)
            continue
        }

        fmt.Println(rowMap)
        receivedRows = append(receivedRows, rowMap)
    }

    // Now, send data back to server to insert into a table
    log.Println("\nSending data back to server...")
    insertCtx, insertCancel := context.WithTimeout(context.Background(), 30*time.Second)
    defer insertCancel()

    insertStream, err := client.StreamInsert(insertCtx)
    if err != nil {
        log.Fatalf("Error calling StreamInsert: %v", err)
    }

    // Send each row back (you can modify this to insert into a different table)
    tableName := "orders_copy" // Change this to your target table
    for _, rowData := range receivedRows {
        rowJSON, err := json.Marshal(rowData)
        if err != nil {
            log.Printf("Error marshaling row: %v", err)
            continue
        }

        if err := insertStream.Send(&pb.InsertRow{
            TableName: tableName,
            JsonRow:   string(rowJSON),
        }); err != nil {
            log.Fatalf("Error sending row: %v", err)
        }
    }

    // Close the stream and get response
    resp, err := insertStream.CloseAndRecv()
    if err != nil {
        log.Fatalf("Error closing stream: %v", err)
    }

    log.Printf("Insert complete: %s", resp.GetMessage())
    log.Printf("Total rows inserted: %d", resp.GetRowsInserted())
}
