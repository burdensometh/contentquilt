package readpath

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"
)

// ReceiptSink receives a fully assembled read receipt. Implementations must be
// safe for concurrent use. A sink failure is recorded on the returned receipt
// (SinkError) and must never turn a successfully assembled read into a failure.
type ReceiptSink interface {
	WriteReceipt(Receipt) error
}

// ReceiptSinkFunc adapts a function to a ReceiptSink.
type ReceiptSinkFunc func(Receipt) error

func (f ReceiptSinkFunc) WriteReceipt(receipt Receipt) error { return f(receipt) }

// MemoryReceiptSink keeps receipts in process. It is intended for tests and
// small control loops; SetError injects a durable-write failure.
type MemoryReceiptSink struct {
	mu       sync.Mutex
	receipts []Receipt
	err      error
}

func NewMemoryReceiptSink() *MemoryReceiptSink { return &MemoryReceiptSink{} }

// SetError makes every subsequent WriteReceipt return err; pass nil to clear.
func (m *MemoryReceiptSink) SetError(err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.err = err
}

func (m *MemoryReceiptSink) WriteReceipt(receipt Receipt) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.err != nil {
		return m.err
	}
	m.receipts = append(m.receipts, receipt)
	return nil
}

// Receipts returns a copy of every recorded receipt in write order.
func (m *MemoryReceiptSink) Receipts() []Receipt {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]Receipt(nil), m.receipts...)
}

// Len reports the number of recorded receipts.
func (m *MemoryReceiptSink) Len() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.receipts)
}

// StoredReceipt pairs a journal file path with its decoded receipt.
type StoredReceipt struct {
	Path    string  `json:"path"`
	Receipt Receipt `json:"receipt"`
}

// FileReceiptJournal persists one JSON receipt per file under
// <dir>/pending. Consumed receipts are moved to <dir>/consumed so the audit
// loop processes each durable receipt once; re-verification at consume time
// makes repeated processing safe.
type FileReceiptJournal struct {
	dir string
	mu  sync.Mutex
	seq uint64
}

func NewFileReceiptJournal(dir string) (*FileReceiptJournal, error) {
	if dir == "" {
		return nil, errors.New("empty receipt journal directory")
	}
	for _, sub := range []string{"pending", "consumed"} {
		if err := os.MkdirAll(filepath.Join(dir, sub), 0o755); err != nil {
			return nil, fmt.Errorf("create receipt journal %s: %w", sub, err)
		}
	}
	return &FileReceiptJournal{dir: dir}, nil
}

// Dir returns the journal root.
func (j *FileReceiptJournal) Dir() string         { return j.dir }
func (j *FileReceiptJournal) PendingDir() string  { return filepath.Join(j.dir, "pending") }
func (j *FileReceiptJournal) ConsumedDir() string { return filepath.Join(j.dir, "consumed") }

// WriteReceipt implements ReceiptSink with an atomic JSON file.
func (j *FileReceiptJournal) WriteReceipt(receipt Receipt) error {
	j.mu.Lock()
	j.seq++
	seq := j.seq
	j.mu.Unlock()

	if receipt.RecordedAt.IsZero() {
		receipt.RecordedAt = time.Now().UTC()
	}
	if receipt.ReceiptID == "" {
		receipt.ReceiptID = fmt.Sprintf("%s-%06d", receipt.RecordedAt.Format("20060102T150405.000000000"), seq)
	}
	data, err := json.MarshalIndent(receipt, "", "  ")
	if err != nil {
		return err
	}
	name := fmt.Sprintf("receipt-%s-%06d.json", receipt.RecordedAt.Format("20060102T150405.000000000"), seq)
	return writeJournalFile(filepath.Join(j.PendingDir(), name), data)
}

// Pending returns all unconsumed receipts sorted by file path.
func (j *FileReceiptJournal) Pending() ([]StoredReceipt, error) {
	entries, err := os.ReadDir(j.PendingDir())
	if err != nil {
		return nil, fmt.Errorf("read pending receipts: %w", err)
	}
	pending := make([]StoredReceipt, 0, len(entries))
	for _, entry := range entries {
		if entry.IsDir() || filepath.Ext(entry.Name()) != ".json" {
			continue
		}
		path := filepath.Join(j.PendingDir(), entry.Name())
		data, err := os.ReadFile(path)
		if err != nil {
			return nil, fmt.Errorf("read receipt %s: %w", entry.Name(), err)
		}
		var receipt Receipt
		if err := json.Unmarshal(data, &receipt); err != nil {
			return nil, fmt.Errorf("decode receipt %s: %w", entry.Name(), err)
		}
		pending = append(pending, StoredReceipt{Path: path, Receipt: receipt})
	}
	sort.Slice(pending, func(i, j int) bool { return pending[i].Path < pending[j].Path })
	return pending, nil
}

// Ack moves a pending receipt file into the consumed directory. Ack is
// idempotent: an already-archived path is reported as success.
func (j *FileReceiptJournal) Ack(path string) error {
	if !filepath.IsAbs(path) {
		path = filepath.Join(j.PendingDir(), filepath.Base(path))
	}
	if err := os.MkdirAll(j.ConsumedDir(), 0o755); err != nil {
		return err
	}
	destination := filepath.Join(j.ConsumedDir(), filepath.Base(path))
	if err := os.Rename(path, destination); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("archive receipt %s: %w", filepath.Base(path), err)
	}
	return nil
}

// Consumed lists archived receipt file names (diagnostics).
func (j *FileReceiptJournal) Consumed() ([]string, error) {
	entries, err := os.ReadDir(j.ConsumedDir())
	if err != nil {
		return nil, err
	}
	names := make([]string, 0, len(entries))
	for _, entry := range entries {
		if !entry.IsDir() && filepath.Ext(entry.Name()) == ".json" {
			names = append(names, entry.Name())
		}
	}
	sort.Strings(names)
	return names, nil
}

func writeJournalFile(final string, data []byte) error {
	dir := filepath.Dir(final)
	temporary, err := os.CreateTemp(dir, ".receipt-*.tmp")
	if err != nil {
		return err
	}
	name := temporary.Name()
	defer os.Remove(name)
	if _, err := temporary.Write(data); err != nil {
		_ = temporary.Close()
		return err
	}
	if err := temporary.Sync(); err != nil {
		_ = temporary.Close()
		return err
	}
	if err := temporary.Close(); err != nil {
		return err
	}
	return os.Rename(name, final)
}
