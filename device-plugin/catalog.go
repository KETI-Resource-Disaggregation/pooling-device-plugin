package main

import (
	"encoding/json"
	"fmt"
	"os"
	"strings"
)

// catalogDevice is one entry under "devices" in lsu/catalog.json.
type catalogDevice struct {
	LSU            int     `json:"lsu"`
	ThroughputImgS float64 `json:"throughput_img_s"`
	Measured       bool    `json:"measured"`
	Note           string  `json:"note"`
}

// LSUCatalog mirrors lsu/catalog.json — the single source of truth that maps a
// physical device model name to its LSU (Logical Slice Unit) value.  It is
// produced/updated by lsu/benchmark.py and consumed here to decide how many
// logical units each GPU advertises to Kubernetes.
type LSUCatalog struct {
	ReferenceWorkload string                   `json:"reference_workload"`
	UnitImgPerS       float64                  `json:"unit_img_per_s"`
	UnitSource        string                   `json:"unit_source"`
	Status            string                   `json:"status"`
	Devices           map[string]catalogDevice `json:"devices"`
	DefaultLSU        int                      `json:"default_lsu"`
}

// LoadCatalog reads and parses the LSU catalog JSON.
func LoadCatalog(path string) (*LSUCatalog, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("LSU catalog 읽기 실패 (%s): %w", path, err)
	}
	var c LSUCatalog
	if err := json.Unmarshal(raw, &c); err != nil {
		return nil, fmt.Errorf("LSU catalog 파싱 실패 (%s): %w", path, err)
	}
	if c.DefaultLSU <= 0 {
		c.DefaultLSU = 50
	}
	return &c, nil
}

// LSUFor resolves the LSU value for a discovered GPU name.  It first tries an
// exact match, then a case-insensitive substring match (so "NVIDIA RTX A6000"
// from nvidia-smi matches a catalog key of the same model).  When nothing
// matches it falls back to DefaultLSU and reports that fact in source.
func (c *LSUCatalog) LSUFor(deviceName string) (lsu int, source string) {
	if d, ok := c.Devices[deviceName]; ok {
		return d.LSU, fmt.Sprintf("exact match (measured=%v)", d.Measured)
	}
	lower := strings.ToLower(deviceName)
	for name, d := range c.Devices {
		if strings.Contains(lower, strings.ToLower(name)) ||
			strings.Contains(strings.ToLower(name), lower) {
			return d.LSU, fmt.Sprintf("substring match '%s' (measured=%v)", name, d.Measured)
		}
	}
	return c.DefaultLSU, fmt.Sprintf("default_lsu (no catalog entry for %q)", deviceName)
}
