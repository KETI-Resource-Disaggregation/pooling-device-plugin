package main

// npu_model.go — 모델별 NPU 리소스 (내부 시험, 게이트 1(B)+게이트 2(A)).
//
// 프록시 전용 PE(예: npu0pe0)를 `keti.io/npu-<model>` 로 광고한다. 프록시가 PE 의
// 유일 소유자(상시 기동)이므로 이 리소스의 소비 파드는 디바이스 노드를 받지 않고
// **프록시 데이터 소켓**(hostPath)을 받아 요청 레벨로 공유한다 (내부 시험).
//
// ★수량 규약 — 슬롯 광고: 프록시 PE 는 다중 테넌트 공유가 목적이므로 수량 1 이
// 아니라 **슬롯 npuModelSlots(10)개**를 광고한다 (수량 1 이면 파드 1개가 독점해
// 시분할 자체가 불가). 파드의 슬롯 수 = 시간 몫 표현 (7 슬롯 = duty 0.7 의향) —
// LSU 비례 배분과 동형. 실제 비율 집행은 controller feeder 등록(내부 시험)이 담당하며
// 슬롯 수는 스케줄링 힌트·계약 표현이다 (플러그인이 feeder 자동 등록까지 하지는
// 않음 — v1 범위, report §Phase 1).
//
// 이중계상 금지: 이 PE 는 npu.go 의 직접 할당 풀에서 제외된다 (NewNPUPlugin excludePE).
// fusion: PE 풀이 갈리므로 "수량 2 = fusion" 규약은 모델 리소스에 없음 — 직접 풀도
// 1 PE 뿐이라 fusion 은 본 구성에서 미지원 (PE 분할과 fusion 은 원래 상충, 내부 시험).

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
	npuModelSocketName = "prism-npu-model.sock"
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
	deviceIDs    []string

	server *grpc.Server
	stopCh chan struct{}
	wg     sync.WaitGroup
}

// NewNPUModelPlugin prepares the model-resource plugin.
func NewNPUModelPlugin(model, pe, proxyDir string) *NPUModelPlugin {
	p := &NPUModelPlugin{
		model:        model,
		pe:           pe,
		proxyDir:     proxyDir,
		resourceName: "keti.io/npu-" + model,
		socketPath:   filepath.Join(pluginSocketDir, npuModelSocketName),
		stopCh:       make(chan struct{}),
	}
	for i := 0; i < npuModelSlots; i++ {
		p.deviceIDs = append(p.deviceIDs,
			fmt.Sprintf("keti-%s-%s-s%02d", pe, model, i))
	}
	return p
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
		Endpoint:     npuModelSocketName,
		ResourceName: p.resourceName,
	})
	if err != nil {
		p.server.Stop()
		return fmt.Errorf("kubelet 등록 실패 (%s): %w", p.resourceName, err)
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

// modelAllocateOne computes envs/mount for one container request.
// 디바이스 노드는 부여하지 않는다 — PE 는 프록시 소유, 파드는 소켓 클라이언트.
func (p *NPUModelPlugin) modelAllocateOne(ids []string) (map[string]string, []*pluginapi.Mount, error) {
	if len(ids) == 0 || len(ids) > npuModelSlots {
		return nil, nil, fmt.Errorf("슬롯 요청 1..%d 지원: %d", npuModelSlots, len(ids))
	}
	sorted := append([]string(nil), ids...)
	sort.Strings(sorted)
	canonical := sorted[0] // 테넌트 ID = canonical 슬롯 (GPU LSU 경로와 동형, 내부 시험 위생)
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
		log.Printf("[npu-model] Allocate: slots=%d tenant=%s share=%s (proxy=%s)",
			len(creq.DevicesIds), envs["KETI_NPU_PROXY_TENANT"],
			envs["KETI_NPU_PROXY_SHARE"], p.pe)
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
