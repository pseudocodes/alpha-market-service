package server

import (
	"encoding/json"
)

// DiffEngine computes JSON diffs between the previous snapshot and the new data.
// Compatible with tqsdk's diff protocol: only changed fields are sent.
type DiffEngine struct {
	snapshots map[string]json.RawMessage // path → last sent JSON
}

func NewDiffEngine() *DiffEngine {
	return &DiffEngine{
		snapshots: make(map[string]json.RawMessage),
	}
}

// ComputeDiff compares newData with the last snapshot for the given path.
// Returns a diff (map of changed fields) or nil if no changes.
// For first-time data, returns the full object.
func (de *DiffEngine) ComputeDiff(path string, newData interface{}) (map[string]interface{}, error) {
	newJSON, err := json.Marshal(newData)
	if err != nil {
		return nil, err
	}

	oldJSON, exists := de.snapshots[path]
	de.snapshots[path] = newJSON

	if !exists {
		var full map[string]interface{}
		if err := json.Unmarshal(newJSON, &full); err != nil {
			return nil, err
		}
		return full, nil
	}

	var oldMap, newMap map[string]interface{}
	if err := json.Unmarshal(oldJSON, &oldMap); err != nil {
		var full map[string]interface{}
		json.Unmarshal(newJSON, &full)
		return full, nil
	}
	if err := json.Unmarshal(newJSON, &newMap); err != nil {
		return nil, err
	}

	diff := computeMapDiff(oldMap, newMap)
	if len(diff) == 0 {
		return nil, nil
	}
	return diff, nil
}

// SetNull marks a path as deleted (sends null in diff).
func (de *DiffEngine) SetNull(path string) {
	delete(de.snapshots, path)
}

// Reset clears the snapshot for a path.
func (de *DiffEngine) Reset(path string) {
	delete(de.snapshots, path)
}

func computeMapDiff(oldMap, newMap map[string]interface{}) map[string]interface{} {
	diff := make(map[string]interface{})

	for k, newVal := range newMap {
		oldVal, exists := oldMap[k]
		if !exists {
			diff[k] = newVal
			continue
		}

		oldNested, oldIsMap := oldVal.(map[string]interface{})
		newNested, newIsMap := newVal.(map[string]interface{})

		if oldIsMap && newIsMap {
			nestedDiff := computeMapDiff(oldNested, newNested)
			if len(nestedDiff) > 0 {
				diff[k] = nestedDiff
			}
			continue
		}

		if !jsonEqual(oldVal, newVal) {
			diff[k] = newVal
		}
	}

	// Check for deleted keys
	for k := range oldMap {
		if _, exists := newMap[k]; !exists {
			diff[k] = nil
		}
	}

	return diff
}

func jsonEqual(a, b interface{}) bool {
	aj, _ := json.Marshal(a)
	bj, _ := json.Marshal(b)
	return string(aj) == string(bj)
}

// BuildDiffMessage constructs a tqsdk-compatible diff message.
// The data is organized as nested diffs under "data".
func BuildDiffMessage(diffs map[string]interface{}) map[string]interface{} {
	msg := map[string]interface{}{
		"aid":  "rtn_data",
		"data": []interface{}{diffs},
	}
	return msg
}
