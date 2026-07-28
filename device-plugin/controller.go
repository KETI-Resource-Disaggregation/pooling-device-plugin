package main

import (
	"bytes"
	"errors"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"time"
)

// ControllerClient wraps HTTP calls to prism_controller.py.
type ControllerClient struct {
	baseURL string
	client  *http.Client
}

// ControllerStatus mirrors the /status JSON response.
type ControllerStatus struct {
	GroupID        string  `json:"group_id"`
	Mode           string  `json:"mode"`
	PhysicalSM     int32   `json:"physical_sm"`
	PhysicalMemMB  int64   `json:"physical_mem_mb"`
	TenantCount    int     `json:"tenant_count"`
	PolicyVersion  uint64  `json:"policy_version"`
}

type registerReq struct {
	TenantID     string  `json:"tenant_id"`
	VirtualSM    int32   `json:"virtual_sm"`
	VirtualMemMB int32   `json:"virtual_mem_mb"`
	Weight       float64 `json:"weight"`
}

type registerResp struct {
	TenantIdx int               `json:"tenant_idx"`
	Env       map[string]string `json:"env"`
}

type deregisterReq struct {
	TenantIdx int `json:"tenant_idx"`
}

type deregisterByIDReq struct {
	TenantID string `json:"tenant_id"`
}

// NewControllerClient creates a client targeting the given base URL.
func NewControllerClient(baseURL string) *ControllerClient {
	return &ControllerClient{
		baseURL: baseURL,
		client: &http.Client{
			Timeout: 10 * time.Second,
		},
	}
}

// GetStatus fetches global GPU and scheduler status from the controller.
func (c *ControllerClient) GetStatus() (*ControllerStatus, error) {
	resp, err := c.client.Get(c.baseURL + "/status")
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		return nil, fmt.Errorf("HTTP %d: %s", resp.StatusCode, body)
	}

	var s ControllerStatus
	if err := json.NewDecoder(resp.Body).Decode(&s); err != nil {
		return nil, fmt.Errorf("응답 파싱 실패: %w", err)
	}
	return &s, nil
}

// Register calls POST /register and returns the assigned tenant_idx.
// virtualMemMB is int32 to match the JSON schema (int field).
func (c *ControllerClient) Register(
	tenantID string,
	virtualSM int32,
	virtualMemMB int32,
	weight float64,
) (int, error) {
	body, err := json.Marshal(registerReq{
		TenantID:     tenantID,
		VirtualSM:    virtualSM,
		VirtualMemMB: virtualMemMB,
		Weight:       weight,
	})
	if err != nil {
		return 0, err
	}

	resp, err := c.client.Post(
		c.baseURL+"/register",
		"application/json",
		bytes.NewReader(body),
	)
	if err != nil {
		return 0, fmt.Errorf("POST /register 실패: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(resp.Body)
		return 0, fmt.Errorf("POST /register HTTP %d: %s", resp.StatusCode, b)
	}

	var reg registerResp
	if err := json.NewDecoder(resp.Body).Decode(&reg); err != nil {
		return 0, fmt.Errorf("register 응답 파싱 실패: %w", err)
	}
	return reg.TenantIdx, nil
}

// Deregister calls POST /deregister with the numeric tenant slot index.
func (c *ControllerClient) Deregister(tenantIdx int) error {
	body, _ := json.Marshal(deregisterReq{TenantIdx: tenantIdx})

	resp, err := c.client.Post(
		c.baseURL+"/deregister",
		"application/json",
		bytes.NewReader(body),
	)
	if err != nil {
		return fmt.Errorf("POST /deregister 실패: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("POST /deregister HTTP %d: %s", resp.StatusCode, b)
	}
	return nil
}

// ErrTenantNotFound marks a /deregister_by_id 404 — the ID is not a registered
// tenant. Under LSU mode this is a NORMAL outcome for all but the canonical
// (first) device ID of an allocation (내부 시험 O-2/watcher 위생).
var ErrTenantNotFound = errors.New("tenant_id not registered (HTTP 404)")

// DeregisterByTenantID calls POST /deregister_by_id with the tenant_id string.
// This is used by the pod watcher when it knows the device ID but not the slot index.
func (c *ControllerClient) DeregisterByTenantID(tenantID string) error {
	body, _ := json.Marshal(deregisterByIDReq{TenantID: tenantID})

	resp, err := c.client.Post(
		c.baseURL+"/deregister_by_id",
		"application/json",
		bytes.NewReader(body),
	)
	if err != nil {
		return fmt.Errorf("POST /deregister_by_id 실패: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusNotFound {
		return fmt.Errorf("deregister_by_id %s: %w", tenantID, ErrTenantNotFound)
	}
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("POST /deregister_by_id HTTP %d: %s", resp.StatusCode, b)
	}
	return nil
}
