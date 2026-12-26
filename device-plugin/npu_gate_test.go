package main

// npu_gate_test.go — NPU 요청 게이트 슬롯(게이트 모드)의 Allocate · 토큰 · 동기화.

import (
	"encoding/json"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// adminCapture listens on <dir>/admin.sock and collects datagrams.
func adminCapture(t *testing.T, dir string) (func() []string, func()) {
	t.Helper()
	c, err := net.ListenUnixgram("unixgram", &net.UnixAddr{Name: filepath.Join(dir, "admin.sock"), Net: "unixgram"})
	if err != nil {
		t.Fatal(err)
	}
	ch := make(chan string, 64)
	go func() {
		buf := make([]byte, 65536)
		for {
			n, _, err := c.ReadFromUnix(buf)
			if err != nil {
				return
			}
			ch <- string(buf[:n])
		}
	}()
	drain := func() []string {
		var out []string
		deadline := time.After(200 * time.Millisecond)
		for {
			select {
			case m := <-ch:
				out = append(out, m)
			case <-deadline:
				return out
			}
		}
	}
	return drain, func() { c.Close() }
}

func TestNPUGateAllocateAndTokens(t *testing.T) {
	dir := t.TempDir()
	drain, closeAdmin := adminCapture(t, dir)
	defer closeAdmin()

	p := NewNPUGatePlugin("qwen25", dir, "http://192.0.2.1:18200")
	if p.resourceName != "keti.re.kr/npu-qwen25" {
		t.Fatalf("resource=%s", p.resourceName)
	}
	if len(p.deviceIDs) != npuModelSlots {
		t.Fatalf("슬롯 %d개, 기대 %d", len(p.deviceIDs), npuModelSlots)
	}
	ids := p.deviceIDs[:7] // 7 슬롯 = 몫 0.7
	envs, mounts, err := p.modelAllocateOne(ids)
	if err != nil {
		t.Fatal(err)
	}
	if mounts != nil {
		t.Errorf("게이트 모드는 마운트가 없어야 한다: %v", mounts)
	}
	tenant := envs["KETI_NPU_GATE_TENANT"]
	tok := envs["KETI_NPU_GATE_TOKEN"]
	if tenant != p.deviceIDs[0] || len(tok) != 32 || envs["KETI_NPU_GATE_URL"] != "http://192.0.2.1:18200" ||
		envs["KETI_NPU_GATE_SHARE"] != "0.7" || envs["KETI_NPU_GATE_SLOTS"] != "7" || envs["KETI_NPU_GATE_MODEL"] != "qwen25" {
		t.Errorf("env 가 기대와 다르다: %v", envs)
	}
	if _, legacy := envs["KETI_NPU_PROXY_DATA_SOCK"]; legacy {
		t.Error("게이트 모드에 종전 프록시 env 가 섞였다")
	}
	// 토큰 파일: 0600, 내용 일치
	fi, err := os.Stat(filepath.Join(dir, "tokens.json"))
	if err != nil || fi.Mode().Perm() != 0o600 {
		t.Errorf("tokens.json 권한 %v err=%v, 기대 0600", fi, err)
	}
	// 같은 슬롯을 다시 Allocate 하면 토큰이 바뀜(이전 파드의 토큰은 무효)
	envs2, _, _ := p.modelAllocateOne(ids)
	if envs2["KETI_NPU_GATE_TOKEN"] == tok {
		t.Error("재할당인데 토큰이 같다")
	}
	tok = envs2["KETI_NPU_GATE_TOKEN"]

	// 자동 등록 → 게이트 관리 소켓에 register <tenant> <token>
	p.autoRegister(tenant, 7)
	got := drain()
	if len(got) != 1 || got[0] != "register "+tenant+" "+tok {
		t.Errorf("관리 소켓 수신 %q, 기대 register %s <토큰>", got, tenant)
	}
	if !p.IsSlotRegistered(tenant) {
		t.Error("controller 가 없어도 할당 표에는 남아야 한다(주기 동기화의 근거)")
	}

	// 주기 동기화 → sync {"tenants": {tenant: token}}
	p.syncOnce()
	got = drain()
	if len(got) != 1 || !strings.HasPrefix(got[0], "sync ") {
		t.Fatalf("동기화 수신 %q", got)
	}
	var msg struct {
		Tenants map[string]string `json:"tenants"`
	}
	if err := json.Unmarshal([]byte(strings.TrimPrefix(got[0], "sync ")), &msg); err != nil || msg.Tenants[tenant] != tok || len(msg.Tenants) != 1 {
		t.Errorf("동기화 본문 %q", got[0])
	}

	// DaemonSet 재기동: 새 인스턴스가 토큰을 파일에서 읽음
	p2 := NewNPUGatePlugin("qwen25", dir, "http://192.0.2.1:18200")
	if p2.tokens[tenant] != tok {
		t.Errorf("재기동 뒤 토큰 %q, 기대 %q", p2.tokens[tenant], tok)
	}

	// 해제 → unregister + 토큰 삭제
	p.CleanupTenant(tenant)
	got = drain()
	if len(got) != 1 || got[0] != "unregister "+tenant {
		t.Errorf("해제 수신 %q", got)
	}
	raw, _ := os.ReadFile(filepath.Join(dir, "tokens.json"))
	if strings.Contains(string(raw), tok) {
		t.Error("해제한 테넌트의 토큰이 파일에 남았다")
	}
	// 해제 뒤 동기화는 빈 목록
	p.syncOnce()
	got = drain()
	if len(got) != 1 || got[0] != `sync {"tenants":{}}` {
		t.Errorf("해제 뒤 동기화 %q", got)
	}
}

func TestNPUGatePruneTokens(t *testing.T) {
	dir := t.TempDir()
	drain, closeAdmin := adminCapture(t, dir)
	defer closeAdmin()
	os.WriteFile(filepath.Join(dir, "tokens.json"), []byte(`{"keti-gate-m-s00":"live","keti-gate-m-s03":"gone"}`), 0o600)
	cp := `{"Data":{"PodDeviceEntries":[
	 {"PodUID":"u1","ContainerName":"c","ResourceName":"keti.re.kr/npu-m","DeviceIDs":{"-1":["keti-gate-m-s00","keti-gate-m-s01"]}},
	 {"PodUID":"u2","ContainerName":"c","ResourceName":"keti.re.kr/npu-m","DeviceIDs":{"-1":["keti-gate-m-s03"]}}]}}`
	cpf := filepath.Join(dir, "cp.json")
	os.WriteFile(cpf, []byte(cp), 0o600)
	p := NewNPUGatePlugin("m", dir, "http://x")
	fresh, _ := p.issueToken("keti-gate-m-s05") // 복원 중에 새로 할당된 슬롯
	p.RestoreFromCheckpoint(cpf, map[string]bool{"u1": true})
	drain()
	if p.tokens["keti-gate-m-s00"] != "live" {
		t.Error("살아 있는 파드의 토큰이 사라졌다")
	}
	if _, ok := p.tokens["keti-gate-m-s03"]; ok {
		t.Error("사라진 파드의 토큰이 남았다")
	}
	if p.tokens["keti-gate-m-s05"] != fresh {
		t.Error("새로 발급한 토큰을 지웠다")
	}
	raw, _ := os.ReadFile(filepath.Join(dir, "tokens.json"))
	if strings.Contains(string(raw), "gone") {
		t.Errorf("파일에 남았다: %s", raw)
	}
}

func TestNPUGateReconcile(t *testing.T) {
	dir := t.TempDir()
	drain, closeAdmin := adminCapture(t, dir)
	defer closeAdmin()
	p := NewNPUGatePlugin("m", dir, "http://x")
	for _, s := range []string{"keti-gate-m-s00", "keti-gate-m-s03", "keti-gate-m-s07"} {
		p.issueToken(s)
		p.autoRegister(s, 1)
	}
	drain()
	cpf := filepath.Join(dir, "cp.json")
	os.WriteFile(cpf, []byte(`{"Data":{"PodDeviceEntries":[
	 {"PodUID":"u1","ResourceName":"keti.re.kr/npu-m","DeviceIDs":{"-1":["keti-gate-m-s00"]}},
	 {"PodUID":"u2","ResourceName":"keti.re.kr/npu-m","DeviceIDs":{"-1":["keti-gate-m-s03"]}}]}}`), 0o600)
	live := map[string]bool{"u1": true} // u2 는 삭제됨, s07 은 체크포인트에도 없음
	p.reconcile(cpf, nil)               // 파드 목록을 조회하지 못하면 아무것도 하지 않음
	p.reconcile(filepath.Join(dir, "none"), live)
	p.reconcile(cpf, live)
	if len(p.allocs) != 3 {
		t.Fatalf("한 번 안 보인 것으로 거뒀다: %v", p.allocs)
	}
	p.reconcile(cpf, live)
	if len(p.allocs) != 1 || p.allocs["keti-gate-m-s00"] != 1 {
		t.Errorf("두 번 이어서 주인이 없으면 거둬야 한다: %v", p.allocs)
	}
	got := strings.Join(drain(), "|")
	if !strings.Contains(got, "unregister keti-gate-m-s03") || !strings.Contains(got, "unregister keti-gate-m-s07") || strings.Contains(got, "s00") {
		t.Errorf("게이트에 보낸 것 %q", got)
	}
}

func TestNPUGateSyncWarnOnce(t *testing.T) {
	// 게이트가 없을 때(관리 소켓 없음) 동기화 실패는 사유가 바뀔 때만 기록함 — 상태만 확인함
	dir := t.TempDir()
	p := NewNPUGatePlugin("m", dir, "http://x")
	p.syncOnce()
	first := p.syncWarn
	if first == "" {
		t.Fatal("관리 소켓이 없는데 경고 상태가 비었다")
	}
	p.syncOnce()
	if p.syncWarn != first {
		t.Errorf("같은 실패인데 사유가 바뀌었다: %q → %q", first, p.syncWarn)
	}
}

func TestLegacyProxyAllocateUnchanged(t *testing.T) {
	// 기존(프록시) 경로는 동일함 — 마운트 1개 + PROXY env
	p := NewNPUModelPlugin("resnet50", "npu0pe0", "/var/lib/kraken/npu-proxy")
	envs, mounts, err := p.modelAllocateOne(p.deviceIDs[:3])
	if err != nil || len(mounts) != 1 || envs["KETI_NPU_PROXY_SHARE"] != "0.3" || p.resourceName != "keti.io/npu-resnet50" || p.feederRes != "npu" {
		t.Errorf("종전 경로가 바뀌었다: envs=%v mounts=%v res=%s feederRes=%s err=%v", envs, mounts, p.resourceName, p.feederRes, err)
	}
}
