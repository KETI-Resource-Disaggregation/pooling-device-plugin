package main

// obs_class_test.go — 스캐너 관측(obs_class)의 신선도 판정.

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestReadObsClassAge(t *testing.T) {
	old := scannerLink
	scannerLink = true
	defer func() { scannerLink = old }()

	d := t.TempDir()
	p := filepath.Join(d, "obs_class")
	now := time.Now()

	// 파일 없음 = 관측 없음(유효 시간 초과도 아님)
	if c, stale := readObsClassAge(d, now); c != "" || stale {
		t.Errorf("파일 없음: (%q, %v), 기대 (\"\", false)", c, stale)
	}
	for _, v := range []string{"COMPUTE_BOUND", "MEMORY_BOUND", "MIXED"} {
		os.WriteFile(p, []byte(v+"\n"), 0o644)
		if c, stale := readObsClassAge(d, time.Now()); c != v || stale {
			t.Errorf("신선한 %s: (%q, %v)", v, c, stale)
		}
	}
	// UNKNOWN · 지원하지 않는 값 = 근거 없음
	for _, v := range []string{"UNKNOWN", "", "garbage"} {
		os.WriteFile(p, []byte(v), 0o644)
		if c, stale := readObsClassAge(d, time.Now()); c != "" || stale {
			t.Errorf("값 %q: (%q, %v), 기대 (\"\", false)", v, c, stale)
		}
	}
	// 유효 시간이 지난 파일은 값과 무관하게 사용하지 않음
	os.WriteFile(p, []byte("MEMORY_BOUND"), 0o644)
	past := time.Now().Add(-obsMaxAge - time.Second)
	os.Chtimes(p, past, past)
	if c, stale := readObsClassAge(d, time.Now()); c != "" || !stale {
		t.Errorf("낡은 파일: (%q, %v), 기대 (\"\", true)", c, stale)
	}
	// 유효 시간 안(주기 × 3 미만)이면 사용함
	near := time.Now().Add(-obsMaxAge + time.Second)
	os.Chtimes(p, near, near)
	if c, stale := readObsClassAge(d, time.Now()); c != "MEMORY_BOUND" || stale {
		t.Errorf("경계 안쪽: (%q, %v), 기대 (MEMORY_BOUND, false)", c, stale)
	}
	// 연결이 꺼져 있으면 읽지 않음
	scannerLink = false
	if c, stale := readObsClassAge(d, time.Now()); c != "" || stale {
		t.Errorf("연결 꺼짐: (%q, %v)", c, stale)
	}
}
