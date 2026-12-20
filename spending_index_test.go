package agents

import (
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

func TestLedgerConcurrentDuplicateAdmission(t *testing.T) {
	t.Parallel()
	for _, ledger := range []*Ledger{NewLedger(), new(Ledger)} {
		var wait sync.WaitGroup
		receipts := make(chan bool, 32)
		for i := 0; i < cap(receipts); i++ {
			wait.Add(1)
			go func() {
				defer wait.Done()
				inserted, err := ledger.record(Spending{TaskID: "same"})
				if inserted && err != nil || !inserted && (err == nil || err.Error() != "duplicate spending task same") {
					t.Errorf("receipt %v, error %v", inserted, err)
				}
				receipts <- inserted
			}()
		}
		wait.Wait()
		close(receipts)
		insertions := 0
		for inserted := range receipts {
			if inserted {
				insertions++
			}
		}
		if insertions != 1 || len(ledger.Entries()) != 1 {
			t.Fatalf("insertions %d, rows %v", insertions, ledger.Entries())
		}
	}
}

func TestLedgerIndexedReopenAndValidationOrder(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "ledger.jsonl")
	// Opening repairs the missing final newline without changing row order.
	if err := os.WriteFile(path, []byte("{\"taskId\":\"first\"}\n{\"taskId\":\"last\"}"), 0600); err != nil {
		t.Fatal(err)
	}
	ledger, err := OpenLedger(path)
	if err != nil {
		t.Fatal(err)
	}
	defer ledger.Close()
	for _, id := range []string{"first", "last"} {
		if inserted, err := ledger.record(Spending{TaskID: id}); inserted || err == nil || err.Error() != "duplicate spending task "+id {
			t.Fatalf("reopened %q: inserted %v, error %v", id, inserted, err)
		}
	}
	if inserted, err := ledger.record(Spending{TaskID: "first", KnownEstimatedUSD: math.NaN()}); inserted || err == nil || err.Error() != "invalid spending amount" {
		t.Fatalf("invalid duplicate: inserted %v, error %v", inserted, err)
	}
	if err := ledger.Record(Spending{TaskID: "new"}); err != nil {
		t.Fatal(err)
	}
	if err := ledger.Close(); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"first", "closed"} {
		if inserted, err := ledger.record(Spending{TaskID: id}); inserted || err == nil || err.Error() != "ledger is closed" {
			t.Fatalf("closed %q: inserted %v, error %v", id, inserted, err)
		}
	}
	loaded, err := OpenLedger(path)
	if err != nil {
		t.Fatal(err)
	}
	defer loaded.Close()
	rows := loaded.Entries()
	if len(rows) != 3 || rows[0].TaskID != "first" || rows[1].TaskID != "last" || rows[2].TaskID != "new" {
		t.Fatal(rows)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Count(string(data), "\n") != 3 {
		t.Fatalf("unexpected JSON lines: %s", data)
	}
	if err := os.WriteFile(path, append(data, []byte("{\"taskId\":\"first\"}\n")...), 0600); err != nil {
		t.Fatal(err)
	}
	if invalid, err := OpenLedger(path); err == nil {
		invalid.Close()
		t.Fatal("accepted duplicate rows on reopen")
	}
}

func TestLedgerFailedPersistenceReservesTaskIDs(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "ledger.jsonl")
	ledger, err := OpenLedger(path)
	if err != nil {
		t.Fatal(err)
	}
	defer ledger.Close()
	if err := ledger.file.Close(); err != nil {
		t.Fatal(err)
	}
	var firstErr error
	for _, id := range []string{"failed-write", "latched-error"} {
		inserted, err := ledger.record(Spending{TaskID: id})
		if !inserted || err == nil {
			t.Fatalf("%q: inserted %v, error %v", id, inserted, err)
		}
		if firstErr == nil {
			firstErr = err
		} else if err != firstErr {
			t.Fatalf("lost latched error: %v, want %v", err, firstErr)
		}
		if inserted, err := ledger.record(Spending{TaskID: id}); inserted || err == nil || err.Error() != "duplicate spending task "+id {
			t.Fatalf("duplicate %q: inserted %v, error %v", id, inserted, err)
		}
	}
	rows := ledger.Entries()
	if len(rows) != 2 || rows[0].TaskID != "failed-write" || rows[1].TaskID != "latched-error" || ledger.Summary("").Tasks != 2 {
		t.Fatal(rows)
	}
	if data, err := os.ReadFile(path); err != nil || len(data) != 0 {
		t.Fatalf("appended after failure: %q, %v", data, err)
	}
}

func TestLedgerIndexUsesStoredTaskID(t *testing.T) {
	t.Parallel()
	for _, failWrite := range []bool{false, true} {
		t.Run(fmt.Sprintf("persistenceFailure=%v", failWrite), func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "ledger.jsonl")
			ledger, err := OpenLedger(path)
			if err != nil {
				t.Fatal(err)
			}
			defer ledger.Close()
			if failWrite {
				if err := ledger.file.Close(); err != nil {
					t.Fatal(err)
				}
			}
			// JSON storage and the owned row replace invalid UTF-8 with U+FFFD.
			inserted, err := ledger.record(Spending{TaskID: "\xff"})
			if !inserted || (err != nil) != failWrite {
				t.Fatalf("first insertion: receipt %v, error %v", inserted, err)
			}
			if inserted, err := ledger.record(Spending{TaskID: "\ufffd"}); inserted || err == nil || err.Error() != "duplicate spending task \ufffd" {
				t.Fatalf("stored duplicate: receipt %v, error %v", inserted, err)
			}
			if rows := ledger.Entries(); len(rows) != 1 || rows[0].TaskID != "\ufffd" {
				t.Fatal(rows)
			}
			if failWrite {
				return
			}
			if err := ledger.Close(); err != nil {
				t.Fatal(err)
			}
			loaded, err := OpenLedger(path)
			if err != nil {
				t.Fatal(err)
			}
			defer loaded.Close()
			if inserted, err := loaded.record(Spending{TaskID: "\ufffd"}); inserted || err == nil || err.Error() != "duplicate spending task \ufffd" {
				t.Fatalf("reopened duplicate: receipt %v, error %v", inserted, err)
			}
		})
	}
}

// Each operation inserts a fixed batch; retained history setup is untimed.
func BenchmarkLedgerRecordRetained(b *testing.B) {
	for _, retained := range []int{0, 64, 1024, 16384} {
		b.Run(fmt.Sprint(retained), func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				b.StopTimer()
				ledger := NewLedger()
				for row := 0; row < retained; row++ {
					if err := ledger.Record(Spending{TaskID: fmt.Sprint(row)}); err != nil {
						b.Fatal(err)
					}
				}
				b.StartTimer()
				for row := 0; row < 128; row++ {
					if err := ledger.Record(Spending{TaskID: fmt.Sprint(retained + row)}); err != nil {
						b.Fatal(err)
					}
				}
			}
		})
	}
}
