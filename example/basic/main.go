package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"math"
	"time"

	solodb "github.com/phillarmonic/SoloDB"
)

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	// Open database with SyncBatch durability
	db, err := solodb.Open(solodb.Options{
		Path:       "app.solo",
		Durability: solodb.SyncBatch,
	})
	if err != nil {
		return fmt.Errorf("failed to open database: %w", err)
	}
	defer func() { _ = db.Close() }()

	fmt.Println("✨ SoloDB - Single-file embedded key-value store")
	fmt.Println()

	// No expiration (recommended default)
	noExpire := time.Unix(math.MaxInt64, 0)

	// Store different types
	fmt.Println("📝 Storing values...")

	// Int64
	if err = db.SetInt("user:count", 42, noExpire); err != nil {
		return fmt.Errorf("SetInt failed: %w", err)
	}
	fmt.Println("  ✓ Stored int64: user:count = 42")

	// Float64
	if err = db.SetFloat("pi", 3.14159, noExpire); err != nil {
		return fmt.Errorf("SetFloat failed: %w", err)
	}
	fmt.Println("  ✓ Stored float64: pi = 3.14159")

	// Bool
	if err = db.SetBool("feature:enabled", true, noExpire); err != nil {
		return fmt.Errorf("SetBool failed: %w", err)
	}
	fmt.Println("  ✓ Stored bool: feature:enabled = true")

	// String
	if err = db.SetString("greeting", "Hello, SoloDB!", noExpire); err != nil {
		return fmt.Errorf("SetString failed: %w", err)
	}
	fmt.Println("  ✓ Stored string: greeting = 'Hello, SoloDB!'")

	// JSON
	user := map[string]any{
		"name":  "Alice",
		"email": "alice@example.com",
		"age":   30,
	}
	userJSON, err := json.Marshal(user)
	if err != nil {
		return fmt.Errorf("marshal failed: %w", err)
	}
	if err = db.SetJSON("user:alice", userJSON, noExpire); err != nil {
		return fmt.Errorf("SetJSON failed: %w", err)
	}
	fmt.Println("  ✓ Stored JSON: user:alice")

	// With expiration (expires in 1 hour)
	sessionExpiry := time.Now().Add(1 * time.Hour)
	if err = db.SetString("session:abc123", "active", sessionExpiry); err != nil {
		return fmt.Errorf("SetString failed: %w", err)
	}
	fmt.Printf("  ✓ Stored session with 1-hour expiry\n")

	fmt.Println()
	fmt.Println("📖 Reading values...")

	// Read back values
	count, _ := db.GetInt("user:count")
	fmt.Printf("  user:count = %d\n", count)

	pi, _ := db.GetFloat("pi")
	fmt.Printf("  pi = %f\n", pi)

	enabled, _ := db.GetBool("feature:enabled")
	fmt.Printf("  feature:enabled = %v\n", enabled)

	greeting, _ := db.GetString("greeting")
	fmt.Printf("  greeting = '%s'\n", greeting)

	userJSONRead, _ := db.GetJSON("user:alice")
	var userRead map[string]any
	if err = json.Unmarshal(userJSONRead, &userRead); err != nil {
		return fmt.Errorf("unmarshal failed: %w", err)
	}
	fmt.Printf("  user:alice = %v\n", userRead)

	fmt.Println()
	fmt.Println("📊 Database statistics:")
	stats := db.Stats()
	fmt.Printf("  File size: %d bytes\n", stats.FileBytes)
	fmt.Printf("  Keys: %d\n", stats.Keys)
	fmt.Printf("  Live records: %d\n", stats.LiveRecords)
	fmt.Printf("  Last compacted: %s\n", time.Unix(stats.LastCompactedUnix, 0).Format(time.RFC3339))

	fmt.Println()
	fmt.Println("🗑️  Deleting a key...")
	if err = db.Delete("user:count"); err != nil {
		return fmt.Errorf("delete failed: %w", err)
	}
	fmt.Println("  ✓ Deleted user:count")

	// Try to read deleted key
	_, err = db.GetInt("user:count")
	if errors.Is(err, solodb.ErrNotFound) {
		fmt.Println("  ✓ Confirmed: key not found after deletion")
	}

	fmt.Println()
	fmt.Println("✅ Example completed successfully!")
	fmt.Println()
	fmt.Println("Note: Open() compacts the database once at least half of it is garbage")
	return nil
}
