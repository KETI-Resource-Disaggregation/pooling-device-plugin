package main

// bless_feeder_test.go — 자동 배선 stale 배제·reconcile (내부 시험 Part B).

import (
	"net"
	"os"
	"path/filepath"
	"testing"
)

// mkSock creates a live unix DGRAM socket file at dir/<devID>/bless-1.sock.
func mkSock(t *testing.T, root, devID string) *net.UnixConn {
	t.Helper()
	d := filepath.Join(root, devID)
	if err := os.MkdirAll(d, 0o777); err != nil {
		t.Fatal(err)
	}
	sp := filepath.Join(d, "bless-1.sock")
	c, err := net.ListenUnixgram("unixgram", &net.UnixAddr{Name: sp, Net: "unixgram"})
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestBlessWirerStaleExclusion(t *testing.T) {
	root := t.TempDir()
	// live: 할당됨 + 소켓 존재. stale: 소켓만 있고 할당 없음.
	c1 := mkSock(t, root, "keti-gpu0-lsu10")
	defer c1.Close()
	// stale 소켓 파일만 생성(리스너 닫아도 파일 잔존을 모사 — 그냥 파일로)
	sd := filepath.Join(root, "keti-gpu0-lsu99")
	os.MkdirAll(sd, 0o777)
	cStale := mkSock(t, root, "keti-gpu0-lsu99")
	cStale.Close() // 파일은 남고 리스너는 없음

	live := map[string]bool{"keti-gpu0-lsu10": true} // lsu99 는 할당 없음
	w := newBlessFeederWirer(root, nil, func(id string) bool { return live[id] })

	got := w.scan()
	if _, ok := got["keti-gpu0-lsu10"]; !ok {
		t.Error("live 테넌트가 scan 에서 누락")
	}
	if _, ok := got["keti-gpu0-lsu99"]; ok {
		t.Error("stale(할당없음) 소켓이 등록 대상에 포함 — isLive 게이트 실패")
	}
}
