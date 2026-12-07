package main

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"testing"

	"contentquilt"
	"contentquilt/blockstore"
	"contentquilt/chunker"
	"contentquilt/history"
)

func TestAgentX03_ImportHistoryCLIEndToEnd(t *testing.T) {
	repoDir := t.TempDir()
	listPath := filepath.Join(t.TempDir(), "history-list.json")

	payload := bytes.Repeat([]byte("cli-import-e2e-payload/"), 300)
	profile := chunker.Config{Algorithm: chunker.FixedV1, Min: 64, Average: 128, Max: 512}
	chunks, err := chunker.SplitBytes(payload, profile)
	if err != nil {
		t.Fatal(err)
	}
	doc := history.Document{Format: history.FormatV1, ImportID: "cli-list-id", SourceKey: "cli-source", ChunkProfile: profile}
	for _, chunk := range chunks {
		encoded, id := blockstore.EncodeV1(chunk.Data)
		doc.Chunks = append(doc.Chunks, history.Block{
			Ordinal:       chunk.Ordinal,
			Offset:        chunk.Offset,
			Length:        int64(len(chunk.Data)),
			BlockID:       id,
			Encoding:      history.EncodingCQB1,
			EncodedBase64: base64.StdEncoding.EncodeToString(encoded),
		})
	}
	listBytes, err := json.MarshalIndent(doc, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(listPath, listBytes, 0o644); err != nil {
		t.Fatal(err)
	}

	firstOutput := agentX03CaptureStdout(t, func() {
		if runErr := run([]string{"import-history", "-repo", repoDir, "-key", "cli-replica", "-list", listPath}); runErr != nil {
			t.Fatalf("first CLI import: %v", runErr)
		}
	})
	var first contentquilt.ImportHistoryReceipt
	if err := json.Unmarshal(firstOutput, &first); err != nil {
		t.Fatalf("decode first receipt: %v\noutput=%s", err, firstOutput)
	}
	if first.Generation == "" || first.Chunks != len(chunks) || first.Idempotent {
		t.Fatalf("unexpected first receipt: %+v", first)
	}

	repo, err := contentquilt.Open(repoDir, contentquilt.DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	handle, err := repo.OpenObject("cli-replica", "")
	if err != nil {
		t.Fatalf("open CLI-imported replica: %v", err)
	}
	got, _, err := handle.ReadAll()
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatal("CLI-imported replica bytes differ")
	}

	// Repeat through the same CLI command returns the original generation.
	secondOutput := agentX03CaptureStdout(t, func() {
		if runErr := run([]string{"import", "-repo", repoDir, "-key", "cli-replica", "-list", listPath}); runErr != nil {
			t.Fatalf("repeat CLI import: %v", runErr)
		}
	})
	var second contentquilt.ImportHistoryReceipt
	if err := json.Unmarshal(secondOutput, &second); err != nil {
		t.Fatalf("decode repeat receipt: %v\noutput=%s", err, secondOutput)
	}
	if !second.Idempotent || second.Generation != first.Generation {
		t.Fatalf("repeat CLI import did not return original generation: first=%s second=%+v", first.Generation, second)
	}

	// The CLI surface also accepts the shipped CQB1 sample wrapper directly.
	sampleOutput := agentX03CaptureStdout(t, func() {
		if runErr := run([]string{"import-history", "-repo", repoDir, "-key", "sample-via-cli",
			"-manifest", filepath.Join("..", "..", "samples", "v1-block.sample.json")}); runErr != nil {
			t.Fatalf("sample CLI import: %v", runErr)
		}
	})
	var sampleReceipt contentquilt.ImportHistoryReceipt
	if err := json.Unmarshal(sampleOutput, &sampleReceipt); err != nil {
		t.Fatalf("decode sample receipt: %v\noutput=%s", err, sampleOutput)
	}
	if sampleReceipt.Chunks != 1 || sampleReceipt.Bytes != 37 {
		t.Fatalf("unexpected sample CLI receipt: %+v", sampleReceipt)
	}
}

func agentX03CaptureStdout(t *testing.T, fn func()) []byte {
	t.Helper()
	original := os.Stdout
	reader, writer, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	os.Stdout = writer
	defer func() {
		os.Stdout = original
		_ = writer.Close()
		_ = reader.Close()
	}()
	fn()
	_ = writer.Close()
	output, err := io.ReadAll(reader)
	if err != nil {
		t.Fatal(err)
	}
	return output
}
