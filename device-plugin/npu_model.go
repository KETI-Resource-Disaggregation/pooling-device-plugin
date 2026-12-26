package main

// npu_model.go — 모델별 NPU 리소스 (시험, 게이트 1(B)+게이트 2(A)).
//
// 프록시 전용 PE(예: npu0pe0)를 `keti.io/npu-<model>` 로 광고한다. 프록시가 PE 의
// 유일 소유자(상시 기동)이므로 이 리소스의 소비 파드는 디바이스 노드를 받지 않고
// **프록시 데이터 소켓**(hostPath)을 받아 요청 레벨로 공유한다.
//
// 수량 규약 — 슬롯 광고: 프록시 PE 는 다중 테넌트 공유가 목적이므로 수량 1 이
// 아니라 **슬롯 npuModelSlots(10)개**를 광고한다 (수량 1 이면 파드 1개가 독점해
// 시분할 자체가 불가). 파드의 슬롯 수 = 시간 몫 표현 (7 슬롯 = duty 0.7 의향) —
// LSU 비례 배분과 동형. 실제 비율 집행은 controller feeder 등록이 담당하며
// 슬롯 수는 스케줄링 힌트·계약 표현이다 (플러그인이 feeder 자동 등록까지 하지는
// 않음 — v1 범위,).
//
// 이중계상 금지: 이 PE 는 npu.go 의 직접 할당 풀에서 제외된다 (NewNPUPlugin excludePE).
// fusion: PE 풀이 갈리므로 "수량 2 = fusion" 규약은 모델 리소스에 없음 — 직접 풀도
// 1 PE 뿐이라 fusion 은 본 구성에서 미지원 (PE 분할과 fusion 은 원래 상충).

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log"
	"net"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	pluginapi "k8s.io/kubelet/pkg/apis/deviceplugin/v1beta1"
)

const (
	npuModelSocketName = "kraken-npu-model.sock"
	npuModelSlots      = 10 // 슬롯 1개 = duty 0.1 의향 (시간 몫 표현 단위)
)

// NPUModelPlugin serves keti.io/npu-<model> backed by the proxy-owned PE.
type NPUModelPlugin struct {
	pluginapi.UnimplementedDevicePluginServer

	model    string // "resnet50"
	pe       string // "npu0pe0" (프록시 전용 PE — 광고 ID 접두)
	proxyDir string // hostPath: data.sock/admin.sock/socks/logs (파드에 마운트)

	resourceName string
	socketPath   string
	sockName     string // kubelet Register Endpoint (모델별)
	deviceIDs    []string

	// 생명주기 자동화: Allocate → 프록시 admin register + feeder
	// register/arm. 실패는 경고만 (Allocate 를 막지 않음 — 파드 기동 우선).
	controller   *ControllerClient // nil 이면 자동 등록 비활성
	redistribute bool              // 정책 B opt-in (기본 A=release 만, Phase 1)
	allocs       map[string]int    // canonical 슬롯 ID → 슬롯 수 (해제·복원용)
	allocsMu     sync.Mutex

	// ── 게이트 모드 — NPU 요청 게이트(runtime/npu_proxy/npu_gate.py) 슬롯 ──
	//   gateURL 이 있으면 게이트 모드임. 프록시 방식과 다른 점:
	//     · 파드는 데이터 소켓 마운트 대신 HTTP 주소와 토큰을 받음
	//     · 테넌트는 Allocate 때 발급한 토큰으로 식별됨
	//     · feeder 에는 resource "npu:<모델>" 로 등록함 — GPU 와 다른 봉투(feeder.py budgets)
	//     · 10 s 마다 게이트 · feeder 와 목록을 맞춤(둘 중 하나만 재시작됐을 때의 복구 경로)
	gateURL   string
	feederRes string                 // feeder resource 태그 (기본 "npu")
	tokens    map[string]string      // canonical 슬롯 ID → 토큰
	loaded    map[string]string      // 기동 시 파일에서 읽은 토큰(복원 뒤 소유 파드가 없는 것을 정리하는 데 사용)
	livePods  func() map[string]bool // 실행 중인 파드 UID(watcher). nil 결과 = 조회 실패
	missing   map[string]int         // 소유 파드를 찾지 못한 연속 횟수
	syncWarn  string                 // 직전 동기화 실패 사유(같은 사유의 반복 출력 방지)

	server *grpc.Server
	stopCh chan struct{}
	wg     sync.WaitGroup
}

// NewNPUModelPlugin prepares the model-resource plugin.
// 소켓명은 첫 모델(하위호환) = kraken-npu-model.sock, 그 외 = 모델별 접미.
func NewNPUModelPlugin(model, pe, proxyDir string) *NPUModelPlugin {
	return newNPUModelPluginSock(model, pe, proxyDir, npuModelSocketName)
}

// NewNPUModelPluginN prepares the i-th model plugin (다중 모델).
// i==0 은 기존 소켓명을 그대로 써 라이브 교체 시 재등록 노이즈가 없다.
func NewNPUModelPluginN(model, pe, proxyDir string, i int) *NPUModelPlugin {
	name := npuModelSocketName
	if i > 0 {
		name = fmt.Sprintf("kraken-npu-model-%s.sock", model)
	}
	return newNPUModelPluginSock(model, pe, proxyDir, name)
}

func newNPUModelPluginSock(model, pe, proxyDir, sockName string) *NPUModelPlugin {
	p := &NPUModelPlugin{
		model:        model,
		pe:           pe,
		proxyDir:     proxyDir,
		resourceName: "keti.io/npu-" + model,
		socketPath:   filepath.Join(pluginSocketDir, sockName),
		sockName:     sockName,
		allocs:       make(map[string]int),
		feederRes:    "npu",
		tokens:       make(map[string]string),
		stopCh:       make(chan struct{}),
	}
	for i := 0; i < npuModelSlots; i++ {
		p.deviceIDs = append(p.deviceIDs,
			fmt.Sprintf("keti-%s-%s-s%02d", pe, model, i))
	}
	return p
}

// NewNPUGatePlugin prepares the slot resource of the resident NPU request gate.
// resource = keti.re.kr/npu-<model>, 슬롯 10개(슬롯 수 ÷ 10 = 시간 몫).
func NewNPUGatePlugin(model, gateDir, gateURL string) *NPUModelPlugin {
	p := newNPUModelPluginSock(model, "gate", gateDir, "kraken-npu-gate-"+model+".sock")
	p.resourceName = "keti.re.kr/npu-" + model
	p.gateURL = gateURL
	p.feederRes = "npu:" + model
	p.loadTokens()
	return p
}

func (p *NPUModelPlugin) tokenFile() string { return filepath.Join(p.proxyDir, "tokens.json") }

// loadTokens reads persisted tokens (DaemonSet 재기동 뒤에도 실행 중인 파드의 토큰이 유효해야 함 —
// 토큰은 Allocate 때 파드 env 로 전달되어 바뀌지 않음).
func (p *NPUModelPlugin) loadTokens() {
	raw, err := os.ReadFile(p.tokenFile())
	if err != nil {
		return
	}
	m := map[string]string{}
	if json.Unmarshal(raw, &m) == nil {
		p.allocsMu.Lock()
		p.tokens = m
		p.loaded = make(map[string]string, len(m))
		for t, tok := range m {
			p.loaded[t] = tok
		}
		p.allocsMu.Unlock()
	}
}

// pruneTokens drops tokens that came from the file but belong to no live pod — 플러그인이 중단된 동안
// 삭제된 파드의 토큰임. 남아 있으면 게이트 재기동 시(tokens.json 을 읽음) 존재하지 않는 테넌트가 등록됨.
// 파일에서 읽은 그대로인 것만 삭제하고, 복원 중에 새로 발급된 토큰은 유지함.
func (p *NPUModelPlugin) pruneTokens() {
	p.allocsMu.Lock()
	defer p.allocsMu.Unlock()
	n := 0
	for t, tok := range p.loaded {
		if _, live := p.allocs[t]; !live && p.tokens[t] == tok {
			delete(p.tokens, t)
			n++
		}
	}
	p.loaded = nil
	if n > 0 {
		p.saveTokensLocked()
		log.Printf("[npu-model] 주인 없는 토큰 %d개 정리", n)
	}
}

// saveTokensLocked writes tokens atomically (0600). 호출자가 allocsMu 를 잡고 있어야 함.
func (p *NPUModelPlugin) saveTokensLocked() {
	raw, err := json.Marshal(p.tokens)
	if err != nil {
		return
	}
	if err := os.MkdirAll(p.proxyDir, 0o755); err != nil {
		log.Printf("[npu-model] 경고: 게이트 디렉터리 생성 실패 (%s): %v", p.proxyDir, err)
		return
	}
	tmp := p.tokenFile() + ".tmp"
	if err := os.WriteFile(tmp, raw, 0o600); err != nil {
		log.Printf("[npu-model] 경고: 토큰 저장 실패: %v", err)
		return
	}
	if err := os.Rename(tmp, p.tokenFile()); err != nil {
		log.Printf("[npu-model] 경고: 토큰 저장 실패: %v", err)
	}
}

// issueToken makes a fresh random token for the tenant (같은 슬롯이 새 파드에 할당되면 이전 토큰은 무효가 됨).
func (p *NPUModelPlugin) issueToken(tenant string) (string, error) {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	tok := hex.EncodeToString(b)
	p.allocsMu.Lock()
	p.tokens[tenant] = tok
	p.saveTokensLocked()
	p.allocsMu.Unlock()
	return tok, nil
}

// syncOnce reconciles the gate and the feeder with our allocation table.
// 게이트 또는 controller 만 재시작되면 해당 상태가 비므로 주기적으로 다시 맞춤.
func (p *NPUModelPlugin) syncOnce() {
	p.allocsMu.Lock()
	table := make(map[string]string, len(p.allocs))
	slots := make(map[string]int, len(p.allocs))
	for t, n := range p.allocs {
		slots[t] = n
		if tok, ok := p.tokens[t]; ok {
			table[t] = tok
		}
	}
	p.allocsMu.Unlock()
	warn := ""
	raw, _ := json.Marshal(map[string]interface{}{"tenants": table})
	if err := p.adminSend("sync " + string(raw)); err != nil {
		warn = fmt.Sprintf("게이트 동기화 실패: %v", err)
	}
	if p.controller != nil && len(slots) > 0 {
		have, err := p.controller.FeederTenants()
		if err != nil {
			if warn == "" {
				warn = fmt.Sprintf("feeder 조회 실패: %v", err)
			}
		} else {
			for t, n := range slots {
				if !have[t] {
					log.Printf("[npu-model] feeder 에 %s 가 없다 — 다시 등록한다", t)
					p.feederRegisterArm(t, n)
				}
			}
		}
	}
	if warn != p.syncWarn {
		if warn != "" {
			log.Printf("[npu-model][경고] %s — 10 s 마다 다시 시도한다", warn)
		} else {
			log.Printf("[npu-model] 게이트 · feeder 동기화 회복")
		}
		p.syncWarn = warn
	}
}

// reconcile frees slots whose pod no longer exists — 삭제 이벤트를 놓친 경우의 복구 경로.
// 두 번(20 s) 연속으로 소유 파드가 없을 때만 회수함: Allocate 직후에는 kubelet 체크포인트에 아직 없을 수 있음.
// 파드 목록이나 체크포인트를 읽지 못하면 아무것도 하지 않음.
func (p *NPUModelPlugin) reconcile(cpPath string, live map[string]bool) {
	if live == nil {
		return
	}
	raw, err := os.ReadFile(cpPath)
	if err != nil {
		return
	}
	var cp checkpointData
	if json.Unmarshal(raw, &cp) != nil {
		return
	}
	owned := map[string]bool{}
	for _, e := range cp.Data.PodDeviceEntries {
		if e.ResourceName != p.resourceName || !live[e.PodUID] {
			continue
		}
		if ids := e.allDeviceIDs(); len(ids) > 0 {
			sort.Strings(ids)
			owned[ids[0]] = true
		}
	}
	var gone []string
	p.allocsMu.Lock()
	if p.missing == nil {
		p.missing = map[string]int{}
	}
	for t := range p.allocs {
		if owned[t] {
			delete(p.missing, t)
			continue
		}
		p.missing[t]++
		if p.missing[t] >= 2 {
			gone = append(gone, t)
			delete(p.missing, t)
		}
	}
	p.allocsMu.Unlock()
	for _, t := range gone {
		log.Printf("[npu-model] 재조정: %s 의 파드가 없다 — 몫을 거둔다", t)
		p.CleanupTenant(t)
	}
}

func (p *NPUModelPlugin) syncLoop() {
	defer p.wg.Done()
	tk := time.NewTicker(10 * time.Second)
	defer tk.Stop()
	for {
		select {
		case <-p.stopCh:
			return
		case <-tk.C:
			p.allocsMu.Lock()
			n := len(p.allocs)
			p.allocsMu.Unlock()
			if n > 0 && p.livePods != nil {
				p.reconcile(kubeletCheckpointPath, p.livePods())
			}
			p.syncOnce()
		}
	}
}

// feederRegisterArm registers+arms one tenant on the feeder. 반환: 성공 여부.
func (p *NPUModelPlugin) feederRegisterArm(tenant string, slots int) bool {
	ratio := float64(slots) / float64(npuModelSlots)
	sock, logPath := p.tenantPaths(tenant)
	if err := p.controller.FeederRegister(tenant, sock, logPath, ratio, p.feederRes); err != nil {
		log.Printf("[npu-model] 경고: feeder register 실패 (%s): %v — 파드 기동은 계속", tenant, err)
		return false
	}
	if err := p.controller.FeederArm(tenant); err != nil {
		log.Printf("[npu-model] 경고: feeder arm 실패 (%s): %v", tenant, err)
		return false
	}
	return true
}

// Start serves gRPC and registers the model resource with kubelet.
func (p *NPUModelPlugin) Start() error {
	_ = os.Remove(p.socketPath)
	ln, err := net.Listen("unix", p.socketPath)
	if err != nil {
		return fmt.Errorf("NPU 모델 소켓 생성 실패 (%s): %w", p.socketPath, err)
	}
	p.server = grpc.NewServer()
	pluginapi.RegisterDevicePluginServer(p.server, p)

	p.wg.Add(1)
	go func() {
		defer p.wg.Done()
		if err := p.server.Serve(ln); err != nil {
			select {
			case <-p.stopCh:
			default:
				log.Printf("[npu-model] gRPC 서버 오류: %v", err)
			}
		}
	}()

	if err := waitForSocket(p.socketPath, 5*time.Second); err != nil {
		p.server.Stop()
		return err
	}

	conn, err := grpc.NewClient(
		"unix://"+kubeletSocket,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		p.server.Stop()
		return fmt.Errorf("kubelet 소켓 연결 실패: %w", err)
	}
	defer conn.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_, err = pluginapi.NewRegistrationClient(conn).Register(ctx, &pluginapi.RegisterRequest{
		Version:      pluginapi.Version,
		Endpoint:     p.sockName,
		ResourceName: p.resourceName,
	})
	if err != nil {
		p.server.Stop()
		return fmt.Errorf("kubelet 등록 실패 (%s): %w", p.resourceName, err)
	}

	if p.gateURL != "" {
		p.wg.Add(1)
		go p.syncLoop()
		log.Printf("[npu-model] 준비 완료: resource=%s 슬롯=%d개 (요청 게이트 %s, dir=%s)",
			p.resourceName, npuModelSlots, p.gateURL, p.proxyDir)
		return nil
	}
	log.Printf("[npu-model] 준비 완료: resource=%s pe=%s 슬롯=%d개 (프록시 경유)",
		p.resourceName, p.pe, npuModelSlots)
	return nil
}

// Stop shuts down the server and removes the socket.
func (p *NPUModelPlugin) Stop() {
	close(p.stopCh)
	if p.server != nil {
		p.server.Stop()
	}
	p.wg.Wait()
	_ = os.Remove(p.socketPath)
}

// ── gRPC 메서드 ───────────────────────────────────────────────────────────────

func (p *NPUModelPlugin) GetDevicePluginOptions(
	_ context.Context, _ *pluginapi.Empty,
) (*pluginapi.DevicePluginOptions, error) {
	return &pluginapi.DevicePluginOptions{}, nil
}

func (p *NPUModelPlugin) ListAndWatch(
	_ *pluginapi.Empty,
	stream pluginapi.DevicePlugin_ListAndWatchServer,
) error {
	resp := &pluginapi.ListAndWatchResponse{}
	for _, id := range p.deviceIDs {
		resp.Devices = append(resp.Devices, &pluginapi.Device{
			ID: id, Health: pluginapi.Healthy,
		})
	}
	if err := stream.Send(resp); err != nil {
		return err
	}
	<-p.stopCh
	return nil
}

// ── 생명주기 자동화 ─────────────────────────────────────────────────

// adminSend sends a one-way command to the proxy admin socket (UDS DGRAM).
func (p *NPUModelPlugin) adminSend(msg string) error {
	conn, err := net.Dial("unixgram", filepath.Join(p.proxyDir, "admin.sock"))
	if err != nil {
		return err
	}
	defer conn.Close()
	_, err = conn.Write([]byte(msg))
	return err
}

// tenantPaths returns the feeder-facing sock/log paths for a tenant
// (npu-proxy 계약: <proxyDir>/socks/<t>.sock, <proxyDir>/logs/<t>.log).
func (p *NPUModelPlugin) tenantPaths(tenant string) (string, string) {
	return filepath.Join(p.proxyDir, "socks", tenant+".sock"),
		filepath.Join(p.proxyDir, "logs", tenant+".log")
}

// autoRegister wires a tenant into proxy+feeder: admin register(소켓 선생성)
// → feeder register(ratio=slots/10, resource=npu) → arm. 오류는 경고 반환만.
func (p *NPUModelPlugin) autoRegister(tenant string, slots int) {
	reg := "register " + tenant
	if p.gateURL != "" {
		// 게이트 모드: 할당을 먼저 기록함 — 아래 등록이 실패해도(게이트 · controller 일시 중단)
		//   10 s 주기 동기화가 이 표를 기준으로 다시 맞춤.
		p.allocsMu.Lock()
		p.allocs[tenant] = slots
		tok, ok := p.tokens[tenant]
		p.allocsMu.Unlock()
		if !ok {
			// 토큰 파일이 유실됨 — 실행 중인 파드의 env 토큰을 확인할 수 없으므로 경고를 남김.
			log.Printf("[npu-model][경고] %s 의 토큰이 없다 — 그 파드의 요청은 게이트가 거절한다(파드 재생성 필요)", tenant)
		} else {
			reg += " " + tok
		}
	}
	if err := p.adminSend(reg); err != nil {
		log.Printf("[npu-model] 경고: 프록시 admin register 실패 (%s): %v", tenant, err)
	}
	if p.controller == nil {
		return
	}
	// 게이트가 제어 소켓을 생성할 시간을 둠(관리 소켓은 단방향이라 응답이 없음) — 소켓이 생기기 전에
	//   보낸 feeder 의 arm 명령은 전달되지 않음.
	if p.gateURL != "" {
		sock, _ := p.tenantPaths(tenant)
		for i := 0; i < 50; i++ {
			if _, err := os.Stat(sock); err == nil {
				break
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
	if !p.feederRegisterArm(tenant, slots) {
		return
	}
	p.allocsMu.Lock()
	p.allocs[tenant] = slots
	p.allocsMu.Unlock()
	log.Printf("[npu-model] 자동 등록: tenant=%s ratio=%.1f (slots=%d, resource=%s)", tenant,
		float64(slots)/float64(npuModelSlots), slots, p.feederRes)
}

// CleanupTenant tears a tenant down: feeder release+deregister + 프록시
// unregister (+정책 B 면 남은 테넌트 재정규화). 부분 실패는 로그만 —
// 다음 정리 기회(checkpoint 재동기화)에서 복구 가능 (Phase 3).
func (p *NPUModelPlugin) CleanupTenant(tenant string) {
	if p.controller != nil {
		if err := p.controller.FeederRelease(tenant); err != nil {
			log.Printf("[npu-model] 경고: feeder release 실패 (%s): %v", tenant, err)
		}
		if err := p.controller.FeederDeregister(tenant); err != nil {
			log.Printf("[npu-model] 경고: feeder deregister 실패 (%s): %v", tenant, err)
		}
	}
	if err := p.adminSend("unregister " + tenant); err != nil {
		log.Printf("[npu-model] 경고: 프록시 unregister 실패 (%s): %v", tenant, err)
	}
	p.allocsMu.Lock()
	delete(p.allocs, tenant)
	if _, ok := p.tokens[tenant]; ok {
		delete(p.tokens, tenant) // 해제된 파드의 토큰은 즉시 무효화함
		p.saveTokensLocked()
	}
	remaining := make(map[string]int, len(p.allocs))
	for t, n := range p.allocs {
		remaining[t] = n
	}
	p.allocsMu.Unlock()
	log.Printf("[npu-model] 자동 해제: tenant=%s (정책=%s)", tenant,
		map[bool]string{true: "B 재정규화", false: "A 계약 유지"}[p.redistribute])
	// 정책 B (opt-in): 빈 몫을 남은 테넌트가 슬롯 비례로 나눔 (Σslots≤10 은
	// K8s 가 보장하므로 초과 위험 없음 — 시험 Phase 1)
	if p.redistribute && p.controller != nil && len(remaining) > 0 {
		tot := 0
		for _, n := range remaining {
			tot += n
		}
		ratios := make(map[string]float64, len(remaining))
		for t, n := range remaining {
			ratios[t] = float64(n) / float64(tot)
		}
		if err := p.controller.FeederRatios(ratios,
			"npu-model 이탈 재정규화 (정책 B)"); err != nil {
			log.Printf("[npu-model] 경고: 재정규화 실패: %v", err)
		}
	}
}

// IsSlotRegistered reports whether the canonical slot id is a live tenant.
func (p *NPUModelPlugin) IsSlotRegistered(id string) bool {
	p.allocsMu.Lock()
	defer p.allocsMu.Unlock()
	_, ok := p.allocs[id]
	return ok
}

// RestoreFromCheckpoint re-registers tenants for pods that already hold our
// slots (DS 재기동 시 controller/feeder/프록시 상태가 함께 초기화되므로 필수 —
// 시험 Phase 4-5 영속성). checkpoint 는 kubelet 이 소유한 진실이나 파드 삭제
// 후 엔트리가 지연 정리될 수 있으므로 liveUIDs(현재 노드의 비종료 파드)로
// 필터한다 — stale 엔트리 재등록이 고아 테넌트를 만드는 것을 차단 (시험
// E2E 에서 실측된 결함의 수정).
func (p *NPUModelPlugin) RestoreFromCheckpoint(path string, liveUIDs map[string]bool) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return
	}
	var cp checkpointData
	if err := json.Unmarshal(raw, &cp); err != nil {
		return
	}
	n, stale := 0, 0
	for _, e := range cp.Data.PodDeviceEntries {
		if e.ResourceName != p.resourceName {
			continue
		}
		if liveUIDs != nil && !liveUIDs[e.PodUID] {
			stale++
			continue
		}
		ids := e.allDeviceIDs()
		if len(ids) == 0 {
			continue
		}
		sort.Strings(ids)
		p.autoRegister(ids[0], len(ids))
		n++
	}
	if n > 0 || stale > 0 {
		log.Printf("[npu-model] checkpoint 복원: 재등록 %d건, stale 제외 %d건", n, stale)
	}
	if p.gateURL != "" {
		p.pruneTokens()
	}
}

// modelAllocateOne computes envs/mount for one container request.
// 디바이스 노드는 부여하지 않는다 — PE 는 프록시 소유, 파드는 소켓 클라이언트.
func (p *NPUModelPlugin) modelAllocateOne(ids []string) (map[string]string, []*pluginapi.Mount, error) {
	if len(ids) == 0 || len(ids) > npuModelSlots {
		return nil, nil, fmt.Errorf("슬롯 요청 1..%d 지원: %d", npuModelSlots, len(ids))
	}
	sorted := append([]string(nil), ids...)
	sort.Strings(sorted)
	canonical := sorted[0] // 테넌트 ID = canonical 슬롯 (GPU LSU 경로와 동형, 위생)
	if p.gateURL != "" {
		// 게이트 모드 — 장치 노드와 마운트 없이 주소와 토큰만 전달함.
		tok, err := p.issueToken(canonical)
		if err != nil {
			return nil, nil, fmt.Errorf("토큰 발급 실패: %w", err)
		}
		return map[string]string{
			"KETI_NPU_GATE_URL":    p.gateURL,
			"KETI_NPU_GATE_MODEL":  p.model,
			"KETI_NPU_GATE_TENANT": canonical,
			"KETI_NPU_GATE_TOKEN":  tok,
			"KETI_NPU_GATE_SLOTS":  fmt.Sprintf("%d", len(ids)),
			"KETI_NPU_GATE_SHARE":  fmt.Sprintf("%.1f", float64(len(ids))/float64(npuModelSlots)),
		}, nil, nil
	}
	envs := map[string]string{
		"KETI_NPU_PROXY_MODEL":     p.model,
		"KETI_NPU_PROXY_PE":        p.pe,
		"KETI_NPU_PROXY_DATA_SOCK": filepath.Join(p.proxyDir, "data.sock"),
		"KETI_NPU_PROXY_TENANT":    canonical,
		// 슬롯 수 = 시간 몫 의향 (duty = slots/10). feeder 등록 시 time_ratio 로 사용.
		"KETI_NPU_PROXY_SLOTS": fmt.Sprintf("%d", len(ids)),
		"KETI_NPU_PROXY_SHARE": fmt.Sprintf("%.1f",
			float64(len(ids))/float64(npuModelSlots)),
	}
	mounts := []*pluginapi.Mount{{
		HostPath:      p.proxyDir,
		ContainerPath: p.proxyDir,
		ReadOnly:      false, // data.sock 연결에 쓰기 필요
	}}
	return envs, mounts, nil
}

// Allocate injects proxy socket + tenant identity (디바이스 노드 없음).
func (p *NPUModelPlugin) Allocate(
	_ context.Context,
	reqs *pluginapi.AllocateRequest,
) (*pluginapi.AllocateResponse, error) {
	resp := &pluginapi.AllocateResponse{}
	for _, creq := range reqs.ContainerRequests {
		envs, mounts, err := p.modelAllocateOne(creq.DevicesIds)
		if err != nil {
			return nil, err
		}
		resp.ContainerResponses = append(resp.ContainerResponses,
			&pluginapi.ContainerAllocateResponse{Envs: envs, Mounts: mounts})
		tenant, share := envs["KETI_NPU_PROXY_TENANT"], envs["KETI_NPU_PROXY_SHARE"]
		if p.gateURL != "" {
			tenant, share = envs["KETI_NPU_GATE_TENANT"], envs["KETI_NPU_GATE_SHARE"]
		}
		log.Printf("[npu-model] Allocate: slots=%d tenant=%s share=%s (%s)",
			len(creq.DevicesIds), tenant, share, p.resourceName)
		// 시험: 슬롯 → feeder 자동 등록 (실패해도 Allocate 는 성공)
		p.autoRegister(tenant, len(creq.DevicesIds))
	}
	return resp, nil
}

func (p *NPUModelPlugin) GetPreferredAllocation(
	_ context.Context,
	req *pluginapi.PreferredAllocationRequest,
) (*pluginapi.PreferredAllocationResponse, error) {
	return &pluginapi.PreferredAllocationResponse{}, nil
}

func (p *NPUModelPlugin) PreStartContainer(
	_ context.Context,
	_ *pluginapi.PreStartContainerRequest,
) (*pluginapi.PreStartContainerResponse, error) {
	return &pluginapi.PreStartContainerResponse{}, nil
}
