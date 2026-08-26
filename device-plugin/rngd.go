package main

// rngd.go — RNGD PE 단위 Device Plugin (내부 시험, 설계: 내부 시험 npu_gate_v2 §D-1).
//
// 광고: keti.re.kr/npu-pe = PE 단위 device (RNGD 1장 = 8 devices).
//   리소스명은 keti.re.kr 계보를 따른다 (구 keti.io/npu* 는 Warboy 전제 — 미승계).
// 정렬 제약 (내부 시험 B-4 실측): fusion 은 정렬 블록 {1,2,4,8} 만 성립한다.
//   K8s Extended Resource 카운트는 이를 표현하지 못하므로 (내부 시험 Phase 2 3안 비교
//   → (iii) 채택) 할당 시점에 강제한다:
//     - GetPreferredAllocation 이 정렬 블록을 선호 반환 (kubelet 이 통상 존중)
//     - Allocate 가 수량·정렬을 검증하고 위반 시 명시적 오류 (실행 불가 파드 차단)
// 부여 세트 (외부 검증 rngd_verify_20260803 phase2 §5.2 실측 — 분할 최소 집합):
//   블록 내 PE 노드 + 블록 내 fusion 노드(존재분) + BASE(mgmt,bar0/2/4,dmar,p2pmem)
//   + DMA ch 16개 전부(ch0..7, ch0r..7r — 부분 마운트는 실행 실패 실측).
//   격리는 커널이 강제한다: 블록 밖 PE 노드가 없으면 컨테이너가 쓸 수 없다.

import (
	"context"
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
	rngdSocketName   = "kraken-rngd.sock"
	rngdResourceName = "keti.re.kr/npu-pe"
)

// rngdAlignedSizes 는 허용 요청 수량 (fusion 입도 실측 {1,2,4,8} — 3·5·6·7 은
// 런타임이 "not supported count of PEs" 로 거부).
var rngdAlignedSizes = map[int]bool{1: true, 2: true, 4: true, 8: true}

// RNGDDevice is one advertised PE.
type RNGDDevice struct {
	NpuIdx  int
	PEIdx   int
	DevPath string // /dev/rngd/npu1pe0
}

func rngdDeviceID(npuIdx, peIdx int) string {
	return fmt.Sprintf("keti-rngd%d-pe%d", npuIdx, peIdx)
}

func parseRNGDDeviceID(id string) (npuIdx, peIdx int, err error) {
	_, err = fmt.Sscanf(id, "keti-rngd%d-pe%d", &npuIdx, &peIdx)
	return npuIdx, peIdx, err
}

// DiscoverRNGDPEs scans devRoot for RNGD PE nodes (npu{i}pe{j} — 구분자 없음,
// Warboy(/dev/npu0pe0)와 달리 /dev/rngd/ 아래에 있다).
func DiscoverRNGDPEs(devRoot string) ([]RNGDDevice, error) {
	var out []RNGDDevice
	for npu := 0; npu < maxNPUScan; npu++ {
		for pe := 0; pe < maxPEScan; pe++ {
			p := filepath.Join(devRoot, fmt.Sprintf("npu%dpe%d", npu, pe))
			if _, err := os.Stat(p); err == nil {
				out = append(out, RNGDDevice{NpuIdx: npu, PEIdx: pe, DevPath: p})
			}
		}
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("RNGD PE 디바이스 없음 (%s/npu*pe*)", devRoot)
	}
	return out, nil
}

// rngdCompanions returns BASE + 전체 DMA ch 노드 (부분 불가 — 실측).
// BASE 중 mgmt 는 필수, 나머지는 존재분만.
func rngdCompanions(devRoot string, npuIdx int) ([]string, error) {
	mgmt := filepath.Join(devRoot, fmt.Sprintf("npu%dmgmt", npuIdx))
	if _, err := os.Stat(mgmt); err != nil {
		return nil, fmt.Errorf("mgmt 노드 없음 (%s) — SDK 구동 불가 세트", mgmt)
	}
	out := []string{mgmt}
	for _, suffix := range []string{"bar0", "bar2", "bar4", "dmar", "p2pmem"} {
		p := filepath.Join(devRoot, fmt.Sprintf("npu%d%s", npuIdx, suffix))
		if _, err := os.Stat(p); err == nil {
			out = append(out, p)
		}
	}
	// DMA ch 16개 — 하나라도 없으면 실행이 실패하므로 필수 검증.
	for ch := 0; ch < 8; ch++ {
		for _, sfx := range []string{"", "r"} {
			p := filepath.Join(devRoot, fmt.Sprintf("npu%dch%d%s", npuIdx, ch, sfx))
			if _, err := os.Stat(p); err != nil {
				return nil, fmt.Errorf("DMA ch 노드 없음 (%s) — 전체 16개 필수 (실측)", p)
			}
			out = append(out, p)
		}
	}
	return out, nil
}

// rngdBlockFusionNodes returns fusion node paths fully contained in [lo,hi]
// (존재분만 — 8PE 전체 fusion 노드(pe0-7)는 실기기에 없다, 내부 시험).
func rngdBlockFusionNodes(devRoot string, npuIdx, lo, hi int) []string {
	var out []string
	for a := lo; a < hi; a++ {
		for b := a + 1; b <= hi; b++ {
			p := filepath.Join(devRoot, fmt.Sprintf("npu%dpe%d-%d", npuIdx, a, b))
			if _, err := os.Stat(p); err == nil {
				out = append(out, p)
			}
		}
	}
	return out
}

// rngdValidateBlock checks ids form an aligned block; returns (npuIdx, lo, hi).
func rngdValidateBlock(ids []string) (int, int, int, error) {
	k := len(ids)
	if !rngdAlignedSizes[k] {
		return 0, 0, 0, fmt.Errorf(
			"PE 요청 수량 %d 불가 — fusion 정렬 제약상 1/2/4/8 만 허용 (내부 시험 실측)", k)
	}
	npuIdx := -1
	pes := make([]int, 0, k)
	for _, id := range ids {
		n, pe, err := parseRNGDDeviceID(id)
		if err != nil {
			return 0, 0, 0, fmt.Errorf("device ID 파싱 실패 (%s): %w", id, err)
		}
		if npuIdx == -1 {
			npuIdx = n
		} else if n != npuIdx {
			return 0, 0, 0, fmt.Errorf("요청이 여러 NPU 에 걸침: %v", ids)
		}
		pes = append(pes, pe)
	}
	sort.Ints(pes)
	lo, hi := pes[0], pes[len(pes)-1]
	if hi-lo+1 != k || lo%k != 0 {
		return 0, 0, 0, fmt.Errorf(
			"비정렬 PE 조합 %v — 크기 %d 는 시작 인덱스 %d 배수의 연속 블록만 가능", pes, k, k)
	}
	for i := 1; i < len(pes); i++ {
		if pes[i] == pes[i-1] {
			return 0, 0, 0, fmt.Errorf("중복 PE: %v", pes)
		}
	}
	return npuIdx, lo, hi, nil
}

// RNGDPlugin implements the device-plugin API for keti.re.kr/npu-pe.
type RNGDPlugin struct {
	pluginapi.UnimplementedDevicePluginServer

	devRoot    string
	socketPath string
	devices    map[string]RNGDDevice

	server *grpc.Server
	stopCh chan struct{}
	wg     sync.WaitGroup
}

// NewRNGDPlugin discovers PEs under devRoot (기본 /dev/rngd).
func NewRNGDPlugin(devRoot string) (*RNGDPlugin, error) {
	pes, err := DiscoverRNGDPEs(devRoot)
	if err != nil {
		return nil, err
	}
	p := &RNGDPlugin{
		devRoot:    devRoot,
		socketPath: filepath.Join(pluginSocketDir, rngdSocketName),
		devices:    make(map[string]RNGDDevice),
		stopCh:     make(chan struct{}),
	}
	for _, d := range pes {
		// companion 완비 검증을 기동 시점에 수행 — 결손 상태로 광고하지 않는다.
		if _, err := rngdCompanions(devRoot, d.NpuIdx); err != nil {
			return nil, err
		}
		p.devices[rngdDeviceID(d.NpuIdx, d.PEIdx)] = d
		log.Printf("[rngd] 발견: %s (%s)", rngdDeviceID(d.NpuIdx, d.PEIdx), d.DevPath)
	}
	return p, nil
}

// Start serves the gRPC endpoint and registers keti.re.kr/npu-pe with kubelet.
func (p *RNGDPlugin) Start() error {
	_ = os.Remove(p.socketPath)
	ln, err := net.Listen("unix", p.socketPath)
	if err != nil {
		return fmt.Errorf("RNGD 소켓 생성 실패 (%s): %w", p.socketPath, err)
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
				log.Printf("[rngd] gRPC 서버 오류: %v", err)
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
		Endpoint:     rngdSocketName,
		ResourceName: rngdResourceName,
	})
	if err != nil {
		p.server.Stop()
		return fmt.Errorf("kubelet 등록 실패 (rngd): %w", err)
	}

	log.Printf("[rngd] 준비 완료: resource=%s PE=%d개", rngdResourceName, len(p.devices))
	return nil
}

// Stop shuts down the server and removes the socket.
func (p *RNGDPlugin) Stop() {
	close(p.stopCh)
	if p.server != nil {
		p.server.Stop()
	}
	p.wg.Wait()
	_ = os.Remove(p.socketPath)
}

// ── gRPC 메서드 ───────────────────────────────────────────────────────────────

func (p *RNGDPlugin) GetDevicePluginOptions(
	_ context.Context, _ *pluginapi.Empty,
) (*pluginapi.DevicePluginOptions, error) {
	return &pluginapi.DevicePluginOptions{
		PreStartRequired:                false,
		GetPreferredAllocationAvailable: true, // 정렬 블록 선호 — (iii)의 1차 방어선
	}, nil
}

func (p *RNGDPlugin) ListAndWatch(
	_ *pluginapi.Empty,
	stream pluginapi.DevicePlugin_ListAndWatchServer,
) error {
	resp := &pluginapi.ListAndWatchResponse{}
	for id := range p.devices {
		resp.Devices = append(resp.Devices, &pluginapi.Device{
			ID: id, Health: pluginapi.Healthy,
		})
	}
	sort.Slice(resp.Devices, func(i, j int) bool {
		return resp.Devices[i].ID < resp.Devices[j].ID
	})
	if err := stream.Send(resp); err != nil {
		return err
	}
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-p.stopCh:
			return nil
		case <-stream.Context().Done():
			return nil
		case <-ticker.C:
			changed := false
			for id, d := range p.devices {
				if _, err := os.Stat(d.DevPath); err != nil {
					log.Printf("[rngd] 디바이스 소실: %s", id)
					changed = true
				}
			}
			if changed {
				if err := stream.Send(resp); err != nil {
					return err
				}
			}
		}
	}
}

// rngdPreferredBlock picks the lowest fully-available aligned block of size k.
// avail 은 사용 가능 device ID 목록. 반환: 블록의 ID 목록 (없으면 오류).
func rngdPreferredBlock(avail []string, k int) ([]string, error) {
	if !rngdAlignedSizes[k] {
		return nil, fmt.Errorf(
			"PE 요청 수량 %d 불가 — 1/2/4/8 만 허용 (fusion 정렬 제약, 내부 시험 실측)", k)
	}
	byNpu := map[int]map[int]string{}
	for _, id := range avail {
		if n, pe, err := parseRNGDDeviceID(id); err == nil {
			if byNpu[n] == nil {
				byNpu[n] = map[int]string{}
			}
			byNpu[n][pe] = id
		}
	}
	npus := make([]int, 0, len(byNpu))
	for n := range byNpu {
		npus = append(npus, n)
	}
	sort.Ints(npus)
	for _, n := range npus {
		for lo := 0; lo+k-1 < maxPEScan; lo += k {
			ids := make([]string, 0, k)
			for pe := lo; pe < lo+k; pe++ {
				if id, ok := byNpu[n][pe]; ok {
					ids = append(ids, id)
				}
			}
			if len(ids) == k {
				return ids, nil
			}
		}
	}
	return nil, fmt.Errorf("크기 %d 정렬 블록 가용 없음 (avail=%v) — 단편화", k, avail)
}

func (p *RNGDPlugin) GetPreferredAllocation(
	_ context.Context,
	req *pluginapi.PreferredAllocationRequest,
) (*pluginapi.PreferredAllocationResponse, error) {
	resp := &pluginapi.PreferredAllocationResponse{}
	for _, creq := range req.ContainerRequests {
		ids, err := rngdPreferredBlock(creq.AvailableDeviceIDs, int(creq.AllocationSize))
		if err != nil {
			// 오류 반환 시 kubelet 이 자체 선택으로 폴백할 수 있으나, 그 경우도
			// Allocate 검증이 최종 차단한다 — 명시 오류가 디버깅에 낫다.
			return nil, err
		}
		resp.ContainerResponses = append(resp.ContainerResponses,
			&pluginapi.ContainerPreferredAllocationResponse{DeviceIDs: ids})
	}
	return resp, nil
}

// rngdAllocateOne computes the device set + envs for one container request.
func (p *RNGDPlugin) rngdAllocateOne(ids []string) ([]string, map[string]string, error) {
	npuIdx, lo, hi, err := rngdValidateBlock(ids)
	if err != nil {
		return nil, nil, err
	}
	var paths []string
	for pe := lo; pe <= hi; pe++ {
		paths = append(paths, filepath.Join(p.devRoot,
			fmt.Sprintf("npu%dpe%d", npuIdx, pe)))
	}
	paths = append(paths, rngdBlockFusionNodes(p.devRoot, npuIdx, lo, hi)...)
	comp, err := rngdCompanions(p.devRoot, npuIdx)
	if err != nil {
		return nil, nil, err
	}
	paths = append(paths, comp...)

	rangeStr := fmt.Sprintf("%d", lo)
	if hi > lo {
		rangeStr = fmt.Sprintf("%d-%d", lo, hi)
	}
	envs := map[string]string{
		// furiosa-llm --devices 형식 (외부 검증 §8 권고 운용 — npu:1:0-3)
		"KETI_NPU_DEVICES":  fmt.Sprintf("npu:%d:%s", npuIdx, rangeStr),
		"KETI_NPU_PE_RANGE": rangeStr,
		"KETI_NPU_PE_COUNT": fmt.Sprintf("%d", hi-lo+1),
	}
	return paths, envs, nil
}

// Allocate grants 블록 PE + 블록 내 fusion + BASE + DMA ch 전체.
func (p *RNGDPlugin) Allocate(
	_ context.Context,
	reqs *pluginapi.AllocateRequest,
) (*pluginapi.AllocateResponse, error) {
	resp := &pluginapi.AllocateResponse{}
	for _, creq := range reqs.ContainerRequests {
		paths, envs, err := p.rngdAllocateOne(creq.DevicesIds)
		if err != nil {
			return nil, err
		}
		car := &pluginapi.ContainerAllocateResponse{Envs: envs}
		for _, hp := range paths {
			car.Devices = append(car.Devices, &pluginapi.DeviceSpec{
				HostPath:      hp,
				ContainerPath: hp,
				Permissions:   "rw",
			})
		}
		log.Printf("[rngd] Allocate: ids=%v → devices=%d개 env=%s",
			creq.DevicesIds, len(paths), envs["KETI_NPU_DEVICES"])
		resp.ContainerResponses = append(resp.ContainerResponses, car)
	}
	return resp, nil
}

func (p *RNGDPlugin) PreStartContainer(
	_ context.Context,
	_ *pluginapi.PreStartContainerRequest,
) (*pluginapi.PreStartContainerResponse, error) {
	return &pluginapi.PreStartContainerResponse{}, nil
}
