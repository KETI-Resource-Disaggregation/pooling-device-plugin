package main

import (
	"flag"
	"log"
	"os"
	"os/signal"
	"syscall"
)

func main() {
	controllerURL := flag.String("controller-url", "http://localhost:8090",
		"PRISM 컨트롤러 HTTP URL")
	slicesPerGPU := flag.Int("slices-per-gpu", 4,
		"물리 GPU 당 논리 슬라이스 수 (slice 모드)")
	resourceName := flag.String("resource-name", "",
		"K8s Extended Resource 이름 (비우면 모드별 기본값: lsu→keti.re.kr/lsu, slice→keti.re.kr/gpu-slice)")
	lsuMode := flag.Bool("lsu", false,
		"LSU 모드: GPU를 catalog 기반 LSU 수량으로 노출 (resource keti.re.kr/lsu)")
	catalogPath := flag.String("catalog", "../lsu/catalog.json",
		"LSU 카탈로그 경로 (lsu 모드)")
	dryRun := flag.Bool("dry-run", false,
		"광고 내용·Allocate 매핑만 로그로 출력하고 종료 (kubelet 등록·controller 변경 없음)")
	sampleLSU := flag.Int("sample-lsu", 13,
		"dry-run Allocate 시뮬레이션에서 요청할 LSU 수")
	kubeconfig := flag.String("kubeconfig", "",
		"kubeconfig 경로 (비어있으면 in-cluster ServiceAccount 사용)")
	npuMode := flag.Bool("npu", false,
		"NPU 모듈 활성화: Warboy PE 단위로 keti.io/npu 광고 (내부 시험)")
	npuDevRoot := flag.String("npu-dev-root", "/dev",
		"NPU 디바이스 노드 루트 (테스트용)")
	npuProxyModel := flag.String("npu-proxy-model", "",
		"프록시 서비스 모델명 (예: resnet50) — 지정 시 프록시 PE 를 직접 풀에서 "+
			"제외하고 keti.io/npu-<model> 슬롯으로 광고 (내부 시험 게이트 1B/2A)")
	npuProxyPE := flag.String("npu-proxy-pe", "npu0pe0",
		"프록시 전용 PE (직접 할당 풀에서 제외)")
	npuProxyDir := flag.String("npu-proxy-dir", "/var/lib/prism/npu",
		"프록시 소켓 hostPath 디렉토리 (모델 리소스 파드에 마운트)")
	npuRedistribute := flag.Bool("npu-redistribute", false,
		"모델 슬롯 테넌트 이탈 시 남은 테넌트 비례 재정규화 (정책 B, 내부 시험 — 기본 A)")
	blessSO := flag.String("bless-so", "",
		"libbless.so 호스트 경로 — 지정 시 GPU Allocate 가 LD_PRELOAD 주입 (내부 시험)")
	blessSockDir := flag.String("bless-sock-dir", "",
		"호스트 디렉토리 — 컨테이너 /tmp 로 마운트해 bless 제어 소켓을 호스트에 노출")
	flag.Parse()

	// 모드별 기본 resource 이름 (기존 slice 동작 보존).
	if *resourceName == "" {
		if *lsuMode {
			*resourceName = "keti.re.kr/lsu"
		} else {
			*resourceName = "keti.re.kr/gpu-slice"
		}
	}

	log.SetFlags(log.Ldate | log.Ltime | log.Lmicroseconds)
	log.Printf("[main] PRISM Device Plugin 시작 (mode=%s dry-run=%v)",
		map[bool]string{true: "LSU", false: "slice"}[*lsuMode], *dryRun)
	log.Printf("[main]   resource    = %s", *resourceName)
	log.Printf("[main]   controller  = %s", *controllerURL)

	// ── 컨트롤러 접속 확인 ────────────────────────────────────────────────────
	// dry-run에서는 controller 미가동이어도 SM 0으로 진행(노출 로직만 검증).
	ctrl := NewControllerClient(*controllerURL)
	status, err := ctrl.GetStatus()
	if err != nil {
		if !*dryRun {
			log.Fatalf("[main] controller 접속 실패: %v", err)
		}
		log.Printf("[main] controller 접속 실패(dry-run 계속): %v", err)
		status = &ControllerStatus{GroupID: "default", PhysicalSM: 0, PhysicalMemMB: 0, Mode: "N/A"}
	} else {
		log.Printf("[main] controller 연결 완료: group=%s SM=%d mem=%dMB mode=%s",
			status.GroupID, status.PhysicalSM, status.PhysicalMemMB, status.Mode)
	}

	// ── GPU 감지 ──────────────────────────────────────────────────────────────
	gpus, err := DiscoverGPUs()
	if err != nil {
		log.Fatalf("[main] GPU 감지 실패: %v", err)
	}
	// SM count는 controller /status에서 가져옴.
	// 현재 prism_controller는 단일 GPU 그룹을 관리하므로
	// physical_sm_total을 모든 GPU에 균등 배분.
	smPerGPU := status.PhysicalSM / int32(len(gpus))
	if smPerGPU == 0 {
		smPerGPU = status.PhysicalSM
	}

	// ── LSU 모드: catalog 로드 후 GPU별 LSU 산정 ──────────────────────────────
	var catalog *LSUCatalog
	if *lsuMode {
		catalog, err = LoadCatalog(*catalogPath)
		if err != nil {
			log.Fatalf("[main] LSU catalog 로드 실패: %v", err)
		}
		log.Printf("[main] LSU catalog: workload=%s unit=%.2f img/s/LSU (%s)",
			catalog.ReferenceWorkload, catalog.UnitImgPerS, catalog.Status)
	}

	for i := range gpus {
		gpus[i].SmCount = smPerGPU
		if *lsuMode {
			lsu, src := catalog.LSUFor(gpus[i].Name)
			gpus[i].LSU = lsu
			gpus[i].LSUSource = src
			log.Printf("[main]   GPU%d: %s  mem=%dMB  sm=%d  LSU=%d (%s)",
				gpus[i].Index, gpus[i].Name, gpus[i].MemoryMB, gpus[i].SmCount, lsu, src)
		} else {
			log.Printf("[main]   GPU%d: %s  mem=%dMB  sm=%d",
				gpus[i].Index, gpus[i].Name, gpus[i].MemoryMB, gpus[i].SmCount)
		}
	}

	// ── Device Plugin 생성 ────────────────────────────────────────────────────
	plugin := NewDevicePlugin(*resourceName, *slicesPerGPU, *lsuMode, ctrl, gpus)
	plugin.blessSO = *blessSO
	plugin.blessSockDir = *blessSockDir
	if *blessSO != "" {
		log.Printf("[main] libbless 주입 활성: so=%s sock-dir=%s",
			*blessSO, *blessSockDir)
	}

	// ── dry-run: 노출·Allocate 매핑만 출력하고 종료 ───────────────────────────
	if *dryRun {
		plugin.DryRun(*sampleLSU)
		return
	}

	if err := plugin.Start(); err != nil {
		log.Fatalf("[main] Device Plugin 시작 실패: %v", err)
	}

	// ── NPU 모듈 (내부 시험 — keti.io/npu PE 단위; 내부 시험 — 프록시 PE 풀 분할) ──
	var npu *NPUPlugin
	var npuModel *NPUModelPlugin
	if *npuMode {
		excludePE := ""
		if *npuProxyModel != "" {
			excludePE = *npuProxyPE // 게이트 1(B): 이중계상 원천 차단
		}
		npu, err = NewNPUPlugin(*npuDevRoot, excludePE)
		if err != nil {
			log.Printf("[main] NPU 모듈 비활성 (감지 실패): %v", err)
			npu = nil
		} else if err := npu.Start(); err != nil {
			log.Fatalf("[main] NPU Plugin 시작 실패: %v", err)
		}
		if *npuProxyModel != "" {
			npuModel = NewNPUModelPlugin(*npuProxyModel, *npuProxyPE, *npuProxyDir)
			npuModel.controller = ctrl          // 내부 시험: feeder 자동 등록
			npuModel.redistribute = *npuRedistribute
			if err := npuModel.Start(); err != nil {
				log.Fatalf("[main] NPU 모델 리소스 시작 실패: %v", err)
			}
		}
	}

	// ── Pod Watcher 시작 (deregister 담당) ───────────────────────────────────
	watcher, err := NewPodWatcher(*resourceName, ctrl, *kubeconfig)
	if err != nil {
		log.Printf("[main] Pod Watcher 초기화 실패 (deregister 비활성): %v", err)
	} else {
		// 내부 시험: 등록에 실제 사용된 ID 로만 deregister (watcher 위생)
		watcher.SetRegistryLookup(plugin.IsRegisteredDevice, plugin.ForgetDevice)
		// 내부 시험: NPU 모델 슬롯 소멸 자동 정리 + DS 재기동 복원(라이브 파드 필터
		// — stale checkpoint 엔트리의 고아 재등록 차단)
		if npuModel != nil {
			watcher.SetNPUWatch(npuModel.resourceName, npuModel.CleanupTenant)
			npuModel.RestoreFromCheckpoint(kubeletCheckpointPath,
				watcher.LivePodUIDs())
		}
		watcher.Start()
		log.Printf("[main] Pod Watcher 시작: checkpoint=%s", kubeletCheckpointPath)
	}

	// ── 종료 시그널 대기 ──────────────────────────────────────────────────────
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGTERM, syscall.SIGINT)
	<-sig

	log.Println("[main] 종료 신호 수신 — 정리 중...")
	if watcher != nil {
		watcher.Stop()
	}
	if npu != nil {
		npu.Stop()
	}
	if npuModel != nil {
		npuModel.Stop()
	}
	plugin.Stop()
	log.Println("[main] 종료 완료")
}
