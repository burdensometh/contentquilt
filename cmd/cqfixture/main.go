// cqfixture invokes the historical writer so representative samples are reproducible.
package main

import (
	"encoding/base64"
	"encoding/json"
	"flag"
	"fmt"
	"os"

	"contentquilt/blockstore"
)

func main() {
	text := flag.String("text", "representative contentquilt v1 block\n", "plaintext fixture")
	raw := flag.Bool("raw", false, "write raw CQB1 bytes")
	flag.Parse()
	encoded, id := blockstore.EncodeV1([]byte(*text))
	if *raw {
		if _, err := os.Stdout.Write(encoded); err != nil {
			panic(err)
		}
		return
	}
	value := struct {
		Format        string        `json:"format"`
		Generator     string        `json:"generator"`
		Plaintext     string        `json:"plaintext"`
		BlockID       blockstore.ID `json:"block_id"`
		EncodedBase64 string        `json:"encoded_base64"`
	}{"CQB1", "go run ./cmd/cqfixture", *text, id, base64.StdEncoding.EncodeToString(encoded)}
	b, err := json.MarshalIndent(value, "", "  ")
	if err != nil {
		panic(err)
	}
	fmt.Println(string(b))
}
