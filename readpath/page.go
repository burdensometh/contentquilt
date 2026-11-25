package readpath

import (
	"errors"
	"fmt"

	"contentquilt/blockstore"
	"contentquilt/manifest"
)

// Page maps an object byte range to exact immutable block spans.
type Page struct {
	Generation manifest.Generation `json:"generation"`
	Offset     int64               `json:"offset"`
	Length     int64               `json:"length"`
	Spans      []Span              `json:"spans"`
}

type Span struct {
	BlockID    blockstore.ID `json:"block_id"`
	BlockStart int64         `json:"block_start"`
	BlockEnd   int64         `json:"block_end"`
	OutputAt   int64         `json:"output_at"`
}

func BuildPage(object manifest.Object, offset, length int64) (Page, error) {
	if object.Deleted {
		return Page{}, errors.New("cannot page a tombstone")
	}
	if offset < 0 || length < 0 || offset > object.Length || length > object.Length-offset {
		return Page{}, errors.New("invalid page range")
	}
	page := Page{Generation: object.Generation, Offset: offset, Length: length}
	end := offset + length
	for _, ref := range object.Chunks {
		refEnd := ref.Offset + ref.Length
		if refEnd <= offset || ref.Offset >= end {
			continue
		}
		start := max64(offset, ref.Offset)
		stop := min64(end, refEnd)
		page.Spans = append(page.Spans, Span{BlockID: ref.BlockID, BlockStart: start - ref.Offset, BlockEnd: stop - ref.Offset, OutputAt: start - offset})
	}
	var covered int64
	for _, span := range page.Spans {
		if span.OutputAt != covered || span.BlockEnd <= span.BlockStart {
			return Page{}, fmt.Errorf("non-contiguous object page")
		}
		covered += span.BlockEnd - span.BlockStart
	}
	if covered != length {
		return Page{}, errors.New("object page does not cover requested range")
	}
	return page, nil
}
