package main

import (
	"errors"
	"flag"
	"log"
	"os"
	"os/signal"
	"syscall"
)

// buildStamp 는 빌드 시 -ldflags 로 주입한다(tools/build_stamp.sh).
//   기본값이 그대로 뜨면 스탬프 없이 빌드된 것 — deploy_verify 가 실패시킨다.
var buildStamp = "unstamped"

func main() {
	controllerURL := flag.String("controller-url", "http://localhost:8090",
		"KRAKEN 컨트롤러 HTTP URL")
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
	rngdMode := flag.Bool("rngd", false,
		"RNGD 모듈 활성화: PE 단위로 keti.re.kr/npu-pe 광고 (내부 시험)")
	rngdDevRoot := flag.String("rngd-dev-root", "/dev/rngd",
		"RNGD 디바이스 노드 루트 (테스트용)")
	npuDevRoot := flag.String("npu-dev-root", "/dev",
		"NPU 디바이스 노드 루트 (테스트용)")
	npuProxyModel := flag.String("npu-proxy-model", "",
		"프록시 서비스 모델명 (예: resnet50) — 지정 시 프록시 PE 를 직접 풀에서 "+
			"제외하고 keti.io/npu-<model> 슬롯으로 광고 (내부 시험 게이트 1B/2A)")
	npuProxyPE := flag.String("npu-proxy-pe", "npu0pe0",
		"프록시 전용 PE (직접 할당 풀에서 제외)")
	npuProxyDir := flag.String("npu-proxy-dir", "/var/lib/kraken/npu",
		"프록시 소켓 hostPath 디렉토리 (모델 리소스 파드에 마운트)")
	npuRedistribute := flag.Bool("npu-redistribute", false,
		"모델 슬롯 테넌트 이탈 시 남은 테넌트 비례 재정규화 (정책 B, 내부 시험 — 기본 A)")
	var npuProxies npuProxyList
	flag.Var(&npuProxies, "npu-proxy",
		"추가 프록시 PE (반복 가능): model=<이름>,pe=<npuXpeY>[,dir=<hostPath>] — "+
			"내부 시험 다중 모델. --npu-proxy-model 과 함께 쓰면 그것이 첫 모델. "+
			"각 모델은 서로 다른 PE 여야 한다(물리 분리 = 이중계상 없음).")
	blessSO := flag.String("bless-so", "",
		"libbless.so 호스트 경로 — 지정 시 GPU Allocate 가 LD_PRELOAD 주입 (내부 시험)")
	mpsPipeDir := flag.String("mps-pipe-dir", "",
		"MPS 파이프 디렉토리 (예: /tmp/nvidia-mps) — 지정 시 GPU Allocate 가 "+
			"마운트 + BLESS_SPACE_MODE=mps_env 주입 (내부 시험 Part B)")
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
	// [내부 시험 2부] 배포 검증 — 도는 바이너리가 의도한 소스인지 대조할 근거.
	//   태그만으로는 "같은 태그·다른 내용"(내부 시험)을 못 잡는다.
	log.Printf("[main] build=%s", buildStamp)
	log.Printf("[main] KRAKEN Device Plugin 시작 (mode=%s dry-run=%v)",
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
	// 현재 kraken_controller는 단일 GPU 그룹을 관리하므로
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
	if *lsuMode && catalog != nil && catalog.OvercommitFactor > 0 {
		plugin.SetOvercommitFactor(catalog.OvercommitFactor) // 광고 device 맵 재생성
		log.Printf("[main] 오버커밋 factor=%.2f (물리 LSU→광고 LSU ×factor; "+
			"컴퓨트 pct÷물리, 메모리 quota÷광고 — Σpct>100%% 정상)", plugin.ocFactor)
	}
	plugin.blessSO = *blessSO
	plugin.blessSockDir = *blessSockDir
	plugin.mpsPipeDir = *mpsPipeDir
	if *mpsPipeDir != "" {
		log.Printf("[main] MPS 모드 활성: pipe-dir=%s (BLESS_SPACE_MODE=mps_env 주입)",
			*mpsPipeDir)
	}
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

	// ── NPU 모듈 (내부 시험 — keti.io/npu PE 단위; 내부 시험 — 프록시 PE 풀 분할;
	//    내부 시험 — 다중 모델: 프록시 PE 를 여러 개 두고 각각 모델 리소스로 광고) ──
	var npu *NPUPlugin
	var npuModels []*NPUModelPlugin
	if *npuMode {
		proxies, perr := resolveNPUProxies(*npuProxyModel, *npuProxyPE,
			*npuProxyDir, npuProxies)
		if perr != nil {
			log.Fatalf("[main] NPU 프록시 구성 오류: %v", perr)
		}
		excludePEs := make([]string, 0, len(proxies))
		for _, pr := range proxies {
			excludePEs = append(excludePEs, pr.PE) // 게이트 1(B): 이중계상 원천 차단
		}
		npu, err = NewNPUPlugin(*npuDevRoot, excludePEs...)
		if errors.Is(err, ErrNoDirectPEs) {
			// 다중 모델에서 전 PE 가 프록시 소유 = 정상 구성. 직접 경로만 없다
			// (내부 시험 트레이드오프 — 모델 수를 늘린 대가로 keti.io/npu 상실).
			log.Printf("[main] keti.io/npu 광고 생략: 직접 할당 PE 0개 " +
				"(전 PE 가 프록시 전용 — 다중 모델 구성의 트레이드오프)")
			npu = nil
		} else if err != nil {
			log.Printf("[main] NPU 모듈 비활성 (감지 실패): %v", err)
			npu = nil
		} else if err := npu.Start(); err != nil {
			log.Fatalf("[main] NPU Plugin 시작 실패: %v", err)
		}
		for i, pr := range proxies {
			m := NewNPUModelPluginN(pr.Model, pr.PE, pr.Dir, i)
			m.controller = ctrl // 내부 시험: feeder 자동 등록
			m.redistribute = *npuRedistribute
			if err := m.Start(); err != nil {
				log.Fatalf("[main] NPU 모델 리소스 시작 실패 (%s): %v", pr.Model, err)
			}
			npuModels = append(npuModels, m)
		}
	}

	// ── RNGD 모듈 (내부 시험 — keti.re.kr/npu-pe PE 단위, 정렬 블록 강제) ────────
	var rngd *RNGDPlugin
	if *rngdMode {
		rngd, err = NewRNGDPlugin(*rngdDevRoot)
		if err != nil {
			log.Printf("[main] RNGD 모듈 비활성 (감지 실패): %v", err)
			rngd = nil
		} else if err := rngd.Start(); err != nil {
			log.Fatalf("[main] RNGD Plugin 시작 실패: %v", err)
		}
	}

	// ── Pod Watcher 시작 (deregister 담당) ───────────────────────────────────
	watcher, err := NewPodWatcher(*resourceName, ctrl, *kubeconfig)
	if err != nil {
		log.Printf("[main] Pod Watcher 초기화 실패 (deregister 비활성): %v", err)
	} else {
		// 내부 시험: 등록에 실제 사용된 ID 로만 deregister (watcher 위생)
		watcher.SetRegistryLookup(plugin.IsRegisteredDevice, plugin.ForgetDevice)
		watcher.SetAllocatedLister(plugin.AllocatedOlderThan) // [내부 시험 Part D]
		// [내부 시험 R-1] class 선기록 — libbless init 을 기다리지 않고 파드 env 에서 즉시 쓴다.
		watcher.SetBlessSockDir(*blessSockDir)
		// 내부 시험: NPU 모델 슬롯 소멸 자동 정리 + DS 재기동 복원(라이브 파드 필터
		// — stale checkpoint 엔트리의 고아 재등록 차단)
		for _, m := range npuModels {
			watcher.SetNPUWatch(m.resourceName, m.CleanupTenant)
			m.RestoreFromCheckpoint(kubeletCheckpointPath, watcher.LivePodUIDs())
		}
		watcher.Start()
		log.Printf("[main] Pod Watcher 시작: checkpoint=%s", kubeletCheckpointPath)
	}

	// ── GPU 시간축 자동 배선 (내부 시험 Part B) ─────────────────────────────────
	// bless 제어 소켓 감지 → feeder register+arm. blessSockDir 이 있어야 소켓이
	// 호스트에 노출된다. lsuMode(GPU libbless 경로)에서만 의미.
	var blessWirer *blessFeederWirer
	if *lsuMode && *blessSockDir != "" {
		blessWirer = newBlessFeederWirer(*blessSockDir, ctrl, plugin.RequestedUnits, gpus[0].LSU)
		blessWirer.Start()
	}

	// ── 종료 시그널 대기 ──────────────────────────────────────────────────────
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGTERM, syscall.SIGINT)
	<-sig

	log.Println("[main] 종료 신호 수신 — 정리 중...")
	if blessWirer != nil {
		blessWirer.Stop()
	}
	if watcher != nil {
		watcher.Stop()
	}
	if npu != nil {
		npu.Stop()
	}
	if rngd != nil {
		rngd.Stop()
	}
	for _, m := range npuModels {
		m.Stop()
	}
	plugin.Stop()
	log.Println("[main] 종료 완료")
}
