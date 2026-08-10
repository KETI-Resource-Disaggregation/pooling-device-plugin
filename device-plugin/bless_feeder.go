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
	sockDir    string
	ctrl       *ControllerClient
	isLive     func(devID string) bool // 현재 할당된 테넌트인가 (stale 소켓 배제)
	interval   time.Duration
	stopCh     chan struct{}
	wg         sync.WaitGroup
	registered map[string]bool // devID → 등록됨
}

func newBlessFeederWirer(sockDir string, ctrl *ControllerClient,
	isLive func(string) bool) *blessFeederWirer {
	return &blessFeederWirer{
		sockDir:    sockDir,
		ctrl:       ctrl,
		isLive:     isLive,
		interval:   2 * time.Second,
		stopCh:     make(chan struct{}),
		registered: make(map[string]bool),
	}
}

// scan returns the set of devIDs whose bless-1.sock currently exists.
func (w *blessFeederWirer) scan() map[string]string {
	out := map[string]string{} // devID → sock path
	entries, err := os.ReadDir(w.sockDir)
	if err != nil {
		return out
	}
	for _, e := range entries {
		if !e.IsDir() {
			continue
		}
		devID := e.Name()
		// ★stale 배제: 소켓 파일은 파드 사망 후에도 디스크에 남는다(unix 소켓 파일
		// 은 자동 삭제 안 됨). 현재 할당된 테넌트(allocations)만 등록 대상.
		if w.isLive != nil && !w.isLive(devID) {
			continue
		}
		sock := filepath.Join(w.sockDir, devID, "bless-1.sock")
		if fi, err := os.Stat(sock); err == nil && fi.Mode()&os.ModeSocket != 0 {
			out[devID] = sock
		}
	}
	return out
}

// reconcile registers newly-seen sockets and deregisters vanished ones.
func (w *blessFeederWirer) reconcile() {
	live := w.scan()
	// 신규 등록 + arm
	for devID, sock := range live {
		if w.registered[devID] {
			continue
		}
		logPath := filepath.Join(w.sockDir, devID, "feed.log")
		// ratio 1.0 = 균등(피더가 armed 집합에서 정규화). 목표 비율은 controller
		// /feeder/ratios 로 런타임 설정(내부 시험 경로) — 여기선 arm 까지만.
		if err := w.ctrl.FeederRegister(devID, sock, logPath, 1.0, "gpu"); err != nil {
			log.Printf("[bless-feeder] register 실패 %s: %v (다음 스캔 재시도)", devID, err)
			continue
		}
		if err := w.ctrl.FeederArm(devID); err != nil {
			log.Printf("[bless-feeder] arm 실패 %s: %v", devID, err)
			continue
		}
		w.registered[devID] = true
		log.Printf("[bless-feeder] 자동 등록+arm: %s (시간축 가동)", devID)
	}
	// 사라진 소켓 해제 (파드 종료 = stale 방지)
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
