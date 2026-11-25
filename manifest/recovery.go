package manifest

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
)

type RecoveryAction string

const (
	RecoveryKeep    RecoveryAction = "keep"
	RecoveryCreate  RecoveryAction = "create"
	RecoveryAdvance RecoveryAction = "advance"
	RecoveryRefuse  RecoveryAction = "refuse-fork"
)

type RecoveryDecision struct {
	Key      string         `json:"key"`
	Action   RecoveryAction `json:"action"`
	Before   Generation     `json:"before,omitempty"`
	After    Generation     `json:"after,omitempty"`
	Sequence uint64         `json:"sequence"`
	Reason   string         `json:"reason"`
}

// RecoverPointers repairs missing or lagging current pointers only when immutable manifests form one chain.
// It refuses forks instead of selecting the newest wall-clock timestamp.
func (s *Store) RecoverPointers(apply bool) ([]RecoveryDecision, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	objects, err := s.listAllUnlocked()
	if err != nil {
		return nil, err
	}
	byKey := make(map[string][]Object)
	for _, object := range objects {
		byKey[object.Key] = append(byKey[object.Key], object)
	}
	keys := make([]string, 0, len(byKey))
	for key := range byKey {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	var decisions []RecoveryDecision
	for _, key := range keys {
		chain, chainErr := linearChain(byKey[key])
		if chainErr != nil {
			decisions = append(decisions, RecoveryDecision{Key: key, Action: RecoveryRefuse, Reason: chainErr.Error()})
			continue
		}
		tip := chain[len(chain)-1]
		current, currentErr := s.currentUnlocked(key)
		missing := errors.Is(currentErr, ErrNotFound)
		if currentErr != nil && !missing {
			return decisions, currentErr
		}
		if !missing && current.Generation == tip.Generation {
			decisions = append(decisions, RecoveryDecision{Key: key, Action: RecoveryKeep, Before: current.Generation, After: current.Generation, Sequence: current.Sequence, Reason: "pointer already names chain tip"})
			continue
		}
		sequence := uint64(1)
		action := RecoveryCreate
		var before Generation
		if !missing {
			position := -1
			for i, object := range chain {
				if object.Generation == current.Generation {
					position = i
					break
				}
			}
			if position < 0 {
				decisions = append(decisions, RecoveryDecision{Key: key, Action: RecoveryRefuse, Before: current.Generation, After: tip.Generation, Reason: "current pointer is outside immutable chain"})
				continue
			}
			sequence = current.Sequence + uint64(len(chain)-1-position)
			action = RecoveryAdvance
			before = current.Generation
		}
		decision := RecoveryDecision{Key: key, Action: action, Before: before, After: tip.Generation, Sequence: sequence, Reason: "advance to unique immutable chain tip"}
		if apply {
			pointer := Pointer{Key: key, Generation: tip.Generation, Sequence: sequence, Deleted: tip.Deleted}
			b, _ := json.MarshalIndent(pointer, "", "  ")
			temporary, err := writeTemporary(s.pointerPath(key), b)
			if err != nil {
				return decisions, err
			}
			if err := os.Rename(temporary, s.pointerPath(key)); err != nil {
				os.Remove(temporary)
				return decisions, err
			}
		}
		decisions = append(decisions, decision)
	}
	return decisions, nil
}

func linearChain(objects []Object) ([]Object, error) {
	if len(objects) == 0 {
		return nil, errors.New("empty object chain")
	}
	byGeneration := make(map[Generation]Object, len(objects))
	children := make(map[Generation][]Generation)
	var roots []Generation
	for _, object := range objects {
		if _, exists := byGeneration[object.Generation]; exists {
			return nil, fmt.Errorf("duplicate generation %s", object.Generation)
		}
		byGeneration[object.Generation] = object
		if object.Previous == "" {
			roots = append(roots, object.Generation)
		} else {
			children[object.Previous] = append(children[object.Previous], object.Generation)
		}
	}
	if len(roots) != 1 {
		return nil, fmt.Errorf("expected one root, found %d", len(roots))
	}
	var chain []Object
	current := roots[0]
	for {
		object, ok := byGeneration[current]
		if !ok {
			return nil, fmt.Errorf("chain references missing generation %s", current)
		}
		chain = append(chain, object)
		next := children[current]
		if len(next) == 0 {
			break
		}
		if len(next) != 1 {
			return nil, fmt.Errorf("generation %s has %d children", current, len(next))
		}
		current = next[0]
	}
	if len(chain) != len(objects) {
		return nil, errors.New("manifest set contains disconnected generations")
	}
	return chain, nil
}

func (s *Store) ListCurrent(includeDeleted bool) ([]Object, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	entries, err := os.ReadDir(filepath.Join(s.root, "current"))
	if err != nil {
		return nil, err
	}
	var objects []Object
	for _, entry := range entries {
		if entry.IsDir() || filepath.Ext(entry.Name()) != ".json" {
			continue
		}
		b, err := os.ReadFile(filepath.Join(s.root, "current", entry.Name()))
		if err != nil {
			return nil, err
		}
		var pointer Pointer
		if err := json.Unmarshal(b, &pointer); err != nil {
			return nil, err
		}
		object, err := s.getUnlocked(pointer.Key, pointer.Generation)
		if err != nil {
			return nil, err
		}
		if object.Deleted && !includeDeleted {
			continue
		}
		objects = append(objects, object)
	}
	sort.Slice(objects, func(i, j int) bool { return objects[i].Key < objects[j].Key })
	return objects, nil
}

func (s *Store) listAllUnlocked() ([]Object, error) {
	root := filepath.Join(s.root, "objects")
	var objects []Object
	err := filepath.WalkDir(root, func(path string, entry os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if entry.IsDir() || filepath.Ext(entry.Name()) != ".json" {
			return nil
		}
		b, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		var object Object
		if err := json.Unmarshal(b, &object); err != nil {
			return err
		}
		if err := object.Validate(); err != nil {
			return err
		}
		objects = append(objects, object)
		return nil
	})
	return objects, err
}
