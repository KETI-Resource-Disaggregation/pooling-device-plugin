package main

// bless_feeder.go — GPU 테넌트 시간축 자동 배선 (내부 시험 Part B).
//
// 문제: libbless 제어 소켓은 파드 기동 후에야 생기므로(Allocate 시점엔 없음)
//   GPU Allocate 경로가 feeder 에 등록할 수 없었다 → 라이브 시간 축이 계속 꺼짐.
// 해결: blessSockDir 아래 <devID>/bless-1.sock 을 주기 스캔해 reconcile —
//   ★새 소켓 = feeder register+arm, ★사라진 소켓 = deregister(stale 누적 방지,
//   내부 시험 위생 계보). 감지 주체를 watcher(소켓 생성 관측)로 둔 이유: Allocate 는
//   너무 이르고, 파드 PID 네임스페이스에서 libbless 가 pid 1 로 bless-1.sock 을
//   결정적으로 만든다(내부 시험 실측).

import (
	"log"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

// blessFeederWirer reconciles bless control sockets → feeder registration.
type blessFeederWirer struct {
	sockDir string
	ctrl    *ControllerClient
	// units(devID) → (요청 LSU, 살아있음). 내부 시험: stale 배제 + LSU 비례 ratio.
	units func(devID string) (int, bool)
	// physLSU (내부 시험) — 물리 LSU. ratio = 요청LSU/물리LSU (분수 계약 복원,
	// time_sharing.md §4). 0 이면 안전상 1(분수화 안 함=구 동작).
	physLSU    int
	interval   time.Duration
	stopCh     chan struct{}
	wg         sync.WaitGroup
	registered map[string]int  // devID → 등록에 쓴 ratio(=units)
	armed      map[string]bool // devID → 현재 arm 상태(쌍 판정 결과)
}

// relaxedDecision computes per-tenant arm state by the pair-wise rule
// (내부 시험 A-0: 격리는 aggressor 에게만, victim 은 풀어준다). 반환: devID→arm(=gate).
//   · aggressor(compute) 와 victim(memory) 가 ★공존할 때만 victim 을 해제(arm=false).
//   · 동종(전부 compute 또는 전부 memory) / 미선언 혼재 → 전원 arm(strict, 안전).
//     이유: memory 만 둘이면 양쪽 해제 = 몫 제어 소멸(A-0 금지).
func relaxedDecision(classes map[string]string) map[string]bool {
	hasAgg, hasVic := false, false
	for _, c := range classes {
		if c == "compute" {
			hasAgg = true
		} else if c == "memory" {
			hasVic = true
		}
	}
	relaxed := hasAgg && hasVic
	out := make(map[string]bool, len(classes))
	for id, c := range classes {
		// relaxed 성립 && 이 테넌트가 victim(memory) → 해제. 그 외 전부 arm.
		out[id] = !(relaxed && c == "memory")
	}
	return out
}

func newBlessFeederWirer(sockDir string, ctrl *ControllerClient,
	units func(string) (int, bool), physLSU int) *blessFeederWirer {
	return &blessFeederWirer{
		sockDir:    sockDir,
		ctrl:       ctrl,
		units:      units,
		physLSU:    physLSU,
		interval:   2 * time.Second,
		stopCh:     make(chan struct{}),
		registered: make(map[string]int),
		armed:      make(map[string]bool),
	}
}

// scanned holds a live tenant's socket path, requested LSU (ratio), and
// declared workload class (내부 시험 — "compute"|"memory"|""(미선언)).
type scanned struct {
	sock  string
	units int
	class string
}

// readClass reads the declared workload class file (libbless BLESS_CLASS_LOG).
// 미선언/미기록 = "" → 안전 기본값 strict 로 이어진다.
func readClass(dir string) string {
	b, err := os.ReadFile(filepath.Join(dir, "class"))
	if err != nil {
		return ""
	}
	c := strings.TrimSpace(string(b))
	if c == "compute" || c == "memory" {
		return c
	}
	return ""
}

// scan returns live devIDs (할당됨 + 소켓 존재) with their requested LSU.
func (w *blessFeederWirer) scan() map[string]scanned {
	out := map[string]scanned{}
	entries, err := os.ReadDir(w.sockDir)
	if err != nil {
		return out
	}
	for _, e := range entries {
		if !e.IsDir() {
			continue
		}
		devID := e.Name()
		// ★stale 배제: 소켓 파일은 파드 사망 후에도 디스크에 남는다. 현재 할당된
		// 테넌트만 등록 대상. units==0 이면 무효.
		u, live := 0, true
		if w.units != nil {
			u, live = w.units(devID)
		}
		if !live || u <= 0 {
			continue
		}
		// ★내부 시험: bless-*.sock glob. libbless 소켓명은 컨테이너 PID(getpid())로
		// 결정 — 워크로드가 pid 1 이 아니면(예: `bash -c "python ..."` 에서 python
		// 은 bash 의 자식) bless-1.sock 이 아니다. bless-1.sock 하드코딩은 그런
		// 워크로드(실 추론 등)를 놓쳐 무게이트가 됐다. 소켓 파일 아무거나 매칭.
		if sock := findBlessSock(filepath.Join(w.sockDir, devID)); sock != "" {
			out[devID] = scanned{sock: sock, units: u,
				class: readClass(filepath.Join(w.sockDir, devID))}
		}
	}
	return out
}

// ratioOf converts requested LSU to the feeder's fractional ratio (내부 시험
// 계약 복원): ratio = 요청LSU / 물리LSU. strict(Σreq=물리) → Σratio=1.0 → 각자 몫.
// relaxed(aggressor만 armed) → Σ<1 → denom 하한 1.0 → aggressor 가 그 분수로 스로틀.
// 오버커밋(Σreq>물리) → Σratio>1 → 비례 정규화(시분할 흡수). physLSU<=0 이면 구 동작.
func (w *blessFeederWirer) ratioOf(units int) float64 {
	if w.physLSU > 0 {
		return float64(units) / float64(w.physLSU)
	}
	return float64(units)
}

// findBlessSock returns the newest live bless-*.sock in dir, or "".
func findBlessSock(dir string) string {
	matches, _ := filepath.Glob(filepath.Join(dir, "bless-*.sock"))
	var best string
	var bestT int64
	for _, p := range matches {
		fi, err := os.Stat(p)
		if err != nil || fi.Mode()&os.ModeSocket == 0 {
			continue
		}
		if mt := fi.ModTime().UnixNano(); mt >= bestT { // 최신 소켓(재기동 대비)
			bestT = mt
			best = p
		}
	}
	return best
}

// reconcile registers newly-seen sockets and deregisters vanished ones.
// ★내부 시험: ratio = 요청 LSU. feeder 가 매 tick armed 집합에서 ratio_i/Σ 로
// 정규화하므로(Σt=1 완전배분), 테넌트 추가·제거 시 남은 테넌트 비율은 자동
// 재계산된다 — 등록 시 raw units 만 넣으면 된다. LSU 가 바뀌면(재할당) ratio 갱신.
func (w *blessFeederWirer) reconcile() {
	live := w.scan()
	// 1) 신규 등록 / ratio 갱신 (LSU 비례, ★분수 계약: ratio=요청LSU/물리LSU)
	for devID, s := range live {
		prev, known := w.registered[devID]
		logPath := filepath.Join(w.sockDir, devID, "feed.log")
		ratio := w.ratioOf(s.units)
		if !known {
			if err := w.ctrl.FeederRegister(devID, s.sock, logPath, ratio, "gpu"); err != nil {
				log.Printf("[bless-feeder] register 실패 %s: %v (재시도)", devID, err)
				continue
			}
			log.Printf("[bless-feeder] 자동 등록: %s ratio=%d class=%q", devID, s.units, s.class)
		} else if prev != s.units {
			if err := w.ctrl.FeederRegister(devID, s.sock, logPath, ratio, "gpu"); err != nil {
				log.Printf("[bless-feeder] ratio 갱신 실패 %s: %v", devID, err)
				continue
			}
			log.Printf("[bless-feeder] ratio 갱신: %s %d→%d", devID, prev, s.units)
		}
		w.registered[devID] = s.units
	}
	// 2) ★쌍 판정 (내부 시험): 현재 공존 조합으로 arm/release 재계산. 조합이 바뀌면
	//    (테넌트 추가·제거) 매 스캔 재평가된다.
	classes := make(map[string]string, len(live))
	for devID, s := range live {
		classes[devID] = s.class
	}
	want := relaxedDecision(classes)
	for devID, arm := range want {
		if cur, ok := w.armed[devID]; ok && cur == arm {
			continue // 상태 동일 — 재호출 생략
		}
		var err error
		if arm {
			err = w.ctrl.FeederArm(devID)
		} else {
			err = w.ctrl.FeederRelease(devID) // victim 해제(ungate, Σt>1 relaxed)
		}
		if err != nil {
			log.Printf("[bless-feeder] arm/release 실패 %s: %v", devID, err)
			continue
		}
		w.armed[devID] = arm
		log.Printf("[bless-feeder] 쌍판정: %s → %s (class=%q)", devID,
			map[bool]string{true: "arm(gate)", false: "release(victim)"}[arm], classes[devID])
	}
	// 3) 사라진 소켓 해제 (파드 종료 = stale 방지)
	for devID := range w.registered {
		if _, ok := live[devID]; !ok {
			if err := w.ctrl.FeederDeregister(devID); err != nil {
				log.Printf("[bless-feeder] deregister 실패 %s: %v", devID, err)
			}
			delete(w.registered, devID)
			delete(w.armed, devID)
			log.Printf("[bless-feeder] 자동 해제(소켓 소멸): %s", devID)
		}
	}
}

func (w *blessFeederWirer) Start() {
	w.wg.Add(1)
	go func() {
		defer w.wg.Done()
		t := time.NewTicker(w.interval)
		defer t.Stop()
		for {
			select {
			case <-w.stopCh:
				return
			case <-t.C:
				w.reconcile()
			}
		}
	}()
	log.Printf("[bless-feeder] GPU 시간축 자동 배선 시작 (scan %s every %s)",
		w.sockDir, w.interval)
}

func (w *blessFeederWirer) Stop() {
	close(w.stopCh)
	w.wg.Wait()
}
