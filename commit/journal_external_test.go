package commit_test

import (
	"errors"
	"path/filepath"
	"testing"
	"time"

	"contentquilt/commit"
	"contentquilt/manifest"
)

func TestJournalSaveLoadListAndToken(t *testing.T) {
	dir := t.TempDir()
	now := time.Unix(1700000000, 0).UTC()
	j, err := commit.Open(filepath.Join(dir, "commits"), func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	rec := commit.Record{
		ID:        "derived-0123456789abcdef",
		Kind:      commit.KindPut,
		Key:       "k",
		State:     commit.StatePrepared,
		New:       manifest.Object{FormatVersion: 2, Key: "k", Generation: "gen1"},
		CreatedAt: now,
	}
	if err := j.Save(rec); err != nil {
		t.Fatal(err)
	}
	loaded, err := j.Load("derived-0123456789abcdef")
	if err != nil {
		t.Fatal(err)
	}
	if loaded.State != commit.StatePrepared || loaded.New.Generation != "gen1" {
		t.Fatalf("bad record: %+v", loaded)
	}
	if !loaded.UpdatedAt.Equal(now) {
		t.Fatalf("updated at not stamped: %v", loaded.UpdatedAt)
	}
	if _, err := j.Load("missing"); !errors.Is(err, commit.ErrNotFound) {
		t.Fatalf("want ErrNotFound, got %v", err)
	}
	records, err := j.List()
	if err != nil || len(records) != 1 || records[0].ID != rec.ID {
		t.Fatalf("list = %+v err=%v", records, err)
	}

	// Weird ids are tokenized so no path separator can escape the journal dir.
	weird := "../escape/id"
	if got := commit.Token(weird); got == weird || got == "" {
		t.Fatalf("token did not encode weird id: %q", got)
	}
	weirdRec := commit.Record{ID: weird, Kind: commit.KindDelete, Key: "k", State: commit.StateDone}
	if err := j.Save(weirdRec); err != nil {
		t.Fatal(err)
	}
	if _, err := j.Load(weird); err != nil {
		t.Fatalf("weird id round trip: %v", err)
	}
	records, _ = j.List()
	if len(records) != 2 {
		t.Fatalf("want 2 records, got %d", len(records))
	}
}

func TestJournalSaveIsAtomicOverwrite(t *testing.T) {
	j, err := commit.Open(t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	rec := commit.Record{ID: "c1", Key: "k", State: commit.StatePrepared}
	if err := j.Save(rec); err != nil {
		t.Fatal(err)
	}
	rec.State = commit.StateDone
	if err := j.Save(rec); err != nil {
		t.Fatal(err)
	}
	got, err := j.Load("c1")
	if err != nil {
		t.Fatal(err)
	}
	if got.State != commit.StateDone {
		t.Fatalf("overwrite did not persist: %s", got.State)
	}
}
