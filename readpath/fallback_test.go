package readpath

import (
	"bytes"
	"testing"
	"time"

	"contentquilt/blockstore"
	"contentquilt/chunker"
	"contentquilt/manifest"
)

type stubSource struct {
	name string
	data map[blockstore.ID][]byte
	err  map[blockstore.ID]error
}

func (s *stubSource) Name() string { return s.name }

func (s *stubSource) Get(id blockstore.ID) ([]byte, error) {
	if err, ok := s.err[id]; ok {
		return nil, err
	}
	if data, ok := s.data[id]; ok {
		return append([]byte(nil), data...), nil
	}
	return nil, blockstore.ErrMissing
}

type staticCatalog struct{ object manifest.Object }

func (c staticCatalog) Get(key string, generation manifest.Generation) (manifest.Object, error) {
	return c.object, nil
}

func buildReader(t *testing.T, object manifest.Object, sources ...Source) *Reader {
	t.Helper()
	reader, err := New(staticCatalog{object}, sources, nil)
	if err != nil {
		t.Fatal(err)
	}
	return reader
}

func singleBlockObject(t *testing.T, data []byte) manifest.Object {
	t.Helper()
	config := chunker.Config{Algorithm: chunker.GearV2, Min: 64, Average: 128, Max: 512, Seed: 42}
	object, err := manifest.NewObject("key", "", config, []manifest.ChunkRef{{
		Ordinal: 0, Offset: 0, Length: int64(len(data)), BlockID: blockstore.Sum(data),
	}}, time.Unix(1, 0))
	if err != nil {
		t.Fatal(err)
	}
	return object
}

func TestFallbackSwitchesOnInterchangeableCorruption(t *testing.T) {
	data := bytes.Repeat([]byte("fallback-ok/"), 100)
	id := blockstore.Sum(data)
	object := singleBlockObject(t, data)
	primary := &stubSource{name: "loose", err: map[blockstore.ID]error{id: blockstore.ErrCorruptStored}}
	alternate := &stubSource{name: "pack:backup", data: map[blockstore.ID][]byte{id: data}}
	handle, err := buildReader(t, object, primary, alternate).Open("key", "")
	if err != nil {
		t.Fatal(err)
	}
	got, receipt, err := handle.ReadAll()
	if err != nil || !bytes.Equal(got, data) {
		t.Fatalf("fallback read failed: %v", err)
	}
	if len(receipt.Attempts) != 2 || receipt.Attempts[1].Source != "pack:backup" || !receipt.Attempts[1].Success {
		t.Fatalf("unexpected receipt: %+v", receipt.Attempts)
	}
}

func TestUnknownEncodingDoesNotSilentlyFallBack(t *testing.T) {
	data := bytes.Repeat([]byte("future-format/"), 100)
	id := blockstore.Sum(data)
	object := singleBlockObject(t, data)
	primary := &stubSource{name: "loose", err: map[blockstore.ID]error{id: blockstore.ErrUnsupported}}
	alternate := &stubSource{name: "pack:backup", data: map[blockstore.ID][]byte{id: data}}
	handle, err := buildReader(t, object, primary, alternate).Open("key", "")
	if err != nil {
		t.Fatal(err)
	}
	if _, receipt, err := handle.ReadAll(); err == nil {
		t.Fatal("unknown encoding was hidden by a replica read")
	} else if len(receipt.Attempts) != 1 {
		t.Fatalf("reader should stop at unknown encoding, attempts=%+v", receipt.Attempts)
	}
}

func TestUnknownEncodingOnSecondSourceAlsoStops(t *testing.T) {
	data := bytes.Repeat([]byte("future-replica/"), 100)
	id := blockstore.Sum(data)
	object := singleBlockObject(t, data)
	primary := &stubSource{name: "loose", err: map[blockstore.ID]error{id: blockstore.ErrMissing}}
	alternate := &stubSource{name: "pack:backup", err: map[blockstore.ID]error{id: blockstore.ErrUnsupported}}
	rest := &stubSource{name: "pack:third", data: map[blockstore.ID][]byte{id: data}}
	handle, err := buildReader(t, object, primary, alternate, rest).Open("key", "")
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := handle.ReadAll(); err == nil {
		t.Fatal("unknown encoding on an alternate should stop the chain")
	}
}

func TestSourceSetSameFallbackPolicy(t *testing.T) {
	data := []byte("set-policy")
	id := blockstore.Sum(data)
	set, err := NewSourceSet(
		&stubSource{name: "loose", err: map[blockstore.ID]error{id: blockstore.ErrMissing}},
		&stubSource{name: "pack", data: map[blockstore.ID][]byte{id: data}},
	)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := set.Get(id); err != nil || !bytes.Equal(got, data) {
		t.Fatalf("interchangeable missing should fall back: %v", err)
	}
	future, err := NewSourceSet(
		&stubSource{name: "loose", err: map[blockstore.ID]error{id: blockstore.ErrUnsupported}},
		&stubSource{name: "pack", data: map[blockstore.ID][]byte{id: data}},
	)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := future.Get(id); err == nil {
		t.Fatal("unknown encoding must not be masked by SourceSet")
	}
}
