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
	"sync"
	"time"
)

// blessFeederWirer reconciles bless control sockets → feeder registration.
type blessFeederWirer struct {
	sockDir string
	ctrl    *ControllerClient
	// units(devID) → (요청 LSU, 살아있음). 내부 시험: stale 배제 + LSU 비례 ratio.
	units      func(devID string) (int, bool)
	interval   time.Duration
	stopCh     chan struct{}
	wg         sync.WaitGroup
	registered map[string]int // devID → 등록에 쓴 ratio(=units)
}

func newBlessFeederWirer(sockDir string, ctrl *ControllerClient,
	units func(string) (int, bool)) *blessFeederWirer {
	return &blessFeederWirer{
		sockDir:    sockDir,
		ctrl:       ctrl,
		units:      units,
		interval:   2 * time.Second,
		stopCh:     make(chan struct{}),
		registered: make(map[string]int),
	}
}

// scanned holds a live tenant's socket path and requested LSU (ratio).
type scanned struct {
	sock  string
	units int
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
		sock := filepath.Join(w.sockDir, devID, "bless-1.sock")
		if fi, err := os.Stat(sock); err == nil && fi.Mode()&os.ModeSocket != 0 {
			out[devID] = scanned{sock: sock, units: u}
		}
	}
	return out
}

// reconcile registers newly-seen sockets and deregisters vanished ones.
// ★내부 시험: ratio = 요청 LSU. feeder 가 매 tick armed 집합에서 ratio_i/Σ 로
// 정규화하므로(Σt=1 완전배분), 테넌트 추가·제거 시 남은 테넌트 비율은 자동
// 재계산된다 — 등록 시 raw units 만 넣으면 된다. LSU 가 바뀌면(재할당) ratio 갱신.
func (w *blessFeederWirer) reconcile() {
	live := w.scan()
	// 신규 등록 + arm, 또는 units 변경 시 ratio 갱신
	for devID, s := range live {
		prev, known := w.registered[devID]
		if known && prev == s.units {
			continue
		}
		logPath := filepath.Join(w.sockDir, devID, "feed.log")
		ratio := float64(s.units) // LSU 비례 (feeder 가 Σ 정규화)
		if !known {
			if err := w.ctrl.FeederRegister(devID, s.sock, logPath, ratio, "gpu"); err != nil {
				log.Printf("[bless-feeder] register 실패 %s: %v (다음 스캔 재시도)", devID, err)
				continue
			}
			if err := w.ctrl.FeederArm(devID); err != nil {
				log.Printf("[bless-feeder] arm 실패 %s: %v", devID, err)
				continue
			}
			log.Printf("[bless-feeder] 자동 등록+arm: %s ratio=%d(LSU 비례, 시간축 가동)", devID, s.units)
		} else {
			// units 변경 → ratio 재설정 (feeder /feeder/ratios 는 전체 맵을 받으므로
			// 단일 갱신은 재등록으로 반영 — register 는 멱등, ratio 만 갱신).
			if err := w.ctrl.FeederRegister(devID, s.sock, logPath, ratio, "gpu"); err != nil {
				log.Printf("[bless-feeder] ratio 갱신 실패 %s: %v", devID, err)
				continue
			}
			log.Printf("[bless-feeder] ratio 갱신: %s %d→%d", devID, prev, s.units)
		}
		w.registered[devID] = s.units
	}
	// 사라진 소켓 해제 (파드 종료 = stale 방지). 남은 테넌트 비율은 feeder 정규화가 자동 조정.
	for devID := range w.registered {
		if _, ok := live[devID]; !ok {
			if err := w.ctrl.FeederDeregister(devID); err != nil {
				log.Printf("[bless-feeder] deregister 실패 %s: %v", devID, err)
			}
			delete(w.registered, devID)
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
