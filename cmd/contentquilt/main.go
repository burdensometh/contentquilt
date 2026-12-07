package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"time"

	"contentquilt"
	"contentquilt/manifest"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(args []string) error {
	if len(args) == 0 {
		return usage()
	}
	switch args[0] {
	case "put":
		return put(args[1:])
	case "get":
		return get(args[1:])
	case "download":
		return download(args[1:])
	case "stat":
		return stat(args[1:])
	case "delete":
		return deleteObject(args[1:])
	case "gc":
		return gc(args[1:])
	case "pack":
		return pack(args[1:])
	default:
		return usage()
	}
}

func usage() error {
	return errors.New("usage: contentquilt <put|get|download|stat|delete|gc|pack> [options]")
}

func openRepository(root string) (*contentquilt.Repository, error) {
	return contentquilt.Open(root, contentquilt.DefaultOptions())
}

func put(args []string) error {
	set := flag.NewFlagSet("put", flag.ContinueOnError)
	root := set.String("repo", "", "repository path")
	key := set.String("key", "", "object key")
	inputPath := set.String("input", "-", "input file or -")
	expected := set.String("expected", "", "expected current generation")
	missing := set.Bool("missing", false, "require missing key")
	if err := set.Parse(args); err != nil {
		return err
	}
	if *root == "" || *key == "" {
		return errors.New("put requires -repo and -key")
	}
	var input io.Reader = os.Stdin
	var file *os.File
	var err error
	if *inputPath != "-" {
		file, err = os.Open(*inputPath)
		if err != nil {
			return err
		}
		defer file.Close()
		input = file
	}
	repo, err := openRepository(*root)
	if err != nil {
		return err
	}
	receipt, err := repo.Put(*key, input, contentquilt.PutOptions{ExpectedCurrent: manifest.Generation(*expected), RequireMissing: *missing})
	if err != nil {
		return err
	}
	return printJSON(receipt)
}

func get(args []string) error {
	set := flag.NewFlagSet("get", flag.ContinueOnError)
	root := set.String("repo", "", "repository path")
	key := set.String("key", "", "object key")
	generation := set.String("generation", "", "object generation")
	output := set.String("output", "-", "output file or -")
	offset := set.Int64("offset", 0, "range start")
	length := set.Int64("length", -1, "range length")
	if err := set.Parse(args); err != nil {
		return err
	}
	repo, err := openRepository(*root)
	if err != nil {
		return err
	}
	handle, err := repo.OpenObject(*key, manifest.Generation(*generation))
	if err != nil {
		return err
	}
	if *length < 0 {
		*length = handle.Object().Length - *offset
	}
	if *output == "-" {
		data, _, err := handle.ReadRange(*offset, *length)
		if err != nil {
			return err
		}
		_, err = os.Stdout.Write(data)
		return err
	}
	_, err = handle.WriteFileAtomic(*output, *offset, *length)
	return err
}

// download implements the generation-admitted, lease-pinned logical range
// download: the recorded -generation must still be the current pointer
// generation or the request is rejected and -output is left untouched.
func download(args []string) error {
	set := flag.NewFlagSet("download", flag.ContinueOnError)
	root := set.String("repo", "", "repository path")
	key := set.String("key", "", "object key")
	generation := set.String("generation", "", "generation recorded before download")
	output := set.String("output", "", "destination file")
	offset := set.Int64("offset", 0, "range start in object logical bytes")
	length := set.Int64("length", -1, "range length in logical bytes; -1 means to end")
	leaseID := set.String("lease-id", "", "durable read lease id (generated when empty)")
	ttl := set.Duration("ttl", time.Hour, "read lease TTL")
	if err := set.Parse(args); err != nil {
		return err
	}
	if *root == "" || *key == "" || *generation == "" || *output == "" {
		return errors.New("download requires -repo, -key, -generation and -output")
	}
	repo, err := openRepository(*root)
	if err != nil {
		return err
	}
	receipt, err := repo.DownloadRangeDetailed(contentquilt.DownloadRequest{
		Key:        *key,
		Generation: manifest.Generation(*generation),
		Offset:     *offset,
		Length:     *length,
		Output:     *output,
		LeaseID:    *leaseID,
		TTL:        *ttl,
	})
	if err != nil {
		return err
	}
	return printJSON(receipt)
}

func stat(args []string) error {
	set := flag.NewFlagSet("stat", flag.ContinueOnError)
	root := set.String("repo", "", "repository path")
	key := set.String("key", "", "object key")
	generation := set.String("generation", "", "object generation")
	if err := set.Parse(args); err != nil {
		return err
	}
	repo, err := openRepository(*root)
	if err != nil {
		return err
	}
	object, err := repo.Manifests().Get(*key, manifest.Generation(*generation))
	if err != nil {
		return err
	}
	return printJSON(object)
}

func deleteObject(args []string) error {
	set := flag.NewFlagSet("delete", flag.ContinueOnError)
	root := set.String("repo", "", "repository path")
	key := set.String("key", "", "object key")
	expected := set.String("expected", "", "expected generation")
	if err := set.Parse(args); err != nil {
		return err
	}
	repo, err := openRepository(*root)
	if err != nil {
		return err
	}
	receipt, err := repo.Delete(*key, manifest.Generation(*expected))
	if err != nil {
		return err
	}
	return printJSON(receipt)
}

func gc(args []string) error {
	set := flag.NewFlagSet("gc", flag.ContinueOnError)
	root := set.String("repo", "", "repository path")
	if err := set.Parse(args); err != nil {
		return err
	}
	repo, err := openRepository(*root)
	if err != nil {
		return err
	}
	receipt, err := repo.Collect()
	if err != nil {
		return err
	}
	return printJSON(receipt)
}

func pack(args []string) error {
	set := flag.NewFlagSet("pack", flag.ContinueOnError)
	root := set.String("repo", "", "repository path")
	name := set.String("name", "snapshot", "pack name")
	if err := set.Parse(args); err != nil {
		return err
	}
	repo, err := openRepository(*root)
	if err != nil {
		return err
	}
	index, path, err := repo.BuildPack(*name)
	if err != nil {
		return err
	}
	return printJSON(struct {
		Path  string `json:"path"`
		Index any    `json:"index"`
	}{path, index})
}

func printJSON(value any) error {
	encoder := json.NewEncoder(os.Stdout)
	encoder.SetIndent("", "  ")
	return encoder.Encode(value)
}
