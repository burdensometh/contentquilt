package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"

	"contentquilt"
	"contentquilt/blockstore"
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
	case "stat":
		return stat(args[1:])
	case "delete":
		return deleteObject(args[1:])
	case "gc":
		return gc(args[1:])
	case "pack":
		return pack(args[1:])
	case "repair":
		return repair(args[1:])
	default:
		return usage()
	}
}

func usage() error {
	return errors.New("usage: contentquilt <put|get|stat|delete|gc|pack|repair> [options]")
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

func repair(args []string) error {
	set := flag.NewFlagSet("repair", flag.ContinueOnError)
	root := set.String("repo", "", "repository path")
	blockID := set.String("block", "", "logical block id to restore (comma-separated for several)")
	packPath := set.String("pack", "", "pack file used as healthy replica")
	indexPath := set.String("index", "", "pack index (defaults to <pack>.index.json)")
	if err := set.Parse(args); err != nil {
		return err
	}
	if *root == "" || *blockID == "" {
		return errors.New("repair requires -repo and -block")
	}
	var ids []blockstore.ID
	for _, raw := range strings.Split(*blockID, ",") {
		if value := strings.TrimSpace(raw); value != "" {
			ids = append(ids, blockstore.ID(value))
		}
	}
	if len(ids) == 0 {
		return errors.New("repair requires at least one block id")
	}
	repo, err := openRepository(*root)
	if err != nil {
		return err
	}
	if *packPath != "" {
		index := *indexPath
		if index == "" {
			index = *packPath + ".index.json"
		}
		if err := repo.AddPackFallback(*packPath, index); err != nil {
			return err
		}
	}
	outcomes, err := repo.RepairLooseBlocks(ids)
	if printErr := printJSON(outcomes); printErr != nil {
		return printErr
	}
	return err
}
