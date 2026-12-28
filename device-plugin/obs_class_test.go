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

func TestEffectiveClassWithObservation(t *testing.T) {
	// 스캐너가 내는 값은 COMPUTE_BOUND · MEMORY_BOUND · UNKNOWN(= "") 세 가지임.
	cases := []struct{ decl, obs, want, why string }{
		{"", "MEMORY_BOUND", "memory", "관측"},          // 선언 없음 + 메모리 집약 → 해제 후보
		{"", "COMPUTE_BOUND", "compute", "관측"},        // 선언 없음 + 연산 집약 → 게이트
		{"", "", "", "선언"},                            // 근거 없음 → 선언(없음) 그대로 = 대칭
		{"memory", "COMPUTE_BOUND", "", "불일치-후퇴"},  // 잘못된 memory 선언 → 되돌림
		{"memory", "", "memory", "선언"},                // 근거 없으면 선언을 따름
		{"compute", "MEMORY_BOUND", "compute", "불일치-유지"}, // 해제하지 않음
	}
	for _, c := range cases {
		got, why := effectiveClassWC(c.decl, c.obs, false)
		if got != c.want || why != c.why {
			t.Errorf("effectiveClass(%q,%q) = (%q,%q), 기대 (%q,%q)", c.decl, c.obs, got, why, c.want, c.why)
		}
		// 유휴 편승이 켜져 있으면 「선언 없음 + 메모리 집약」의 결과만 달라짐(해제하지 않음)
		want, whyWC := c.want, c.why
		if c.decl == "" && c.obs == "MEMORY_BOUND" {
			want, whyWC = "", "관측-편승"
		}
		if got, why := effectiveClassWC(c.decl, c.obs, true); got != want || why != whyWC {
			t.Errorf("편승 켬 effectiveClass(%q,%q) = (%q,%q), 기대 (%q,%q)", c.decl, c.obs, got, why, want, whyWC)
		}
	}
	// 선언 없는 이종 조합 — 편승이 꺼져 있으면 memory 쪽을 해제하고, 켜져 있으면 둘 다 게이트를 유지함
	for _, wc := range []bool{false, true} {
		a, _ := effectiveClassWC("", "COMPUTE_BOUND", wc)
		b, _ := effectiveClassWC("", "MEMORY_BOUND", wc)
		d := relaxedDecision(map[string]string{"a": a, "b": b})
		if !d["a"] || d["b"] != wc {
			t.Errorf("편승=%v: 결정 %v (a 는 늘 걸고, b 는 편승이 켜져 있을 때만 건다)", wc, d)
		}
	}
	// memory 로 선언한 작업은 편승과 무관하게 해제함
	m, _ := effectiveClassWC("memory", "MEMORY_BOUND", true)
	if d := relaxedDecision(map[string]string{"a": "compute", "b": m}); d["b"] {
		t.Errorf("memory 로 선언한 작업이 풀리지 않는다: %v", d)
	}
}

// feed drives adoptObs with a sequence ("." = 근거 없음) and returns the adopted value after each step.
func feed(w *blessFeederWirer, seq ...string) []string {
	out := make([]string, 0, len(seq))
	for _, r := range seq {
		if r == "." {
			r = ""
		}
		out = append(out, w.adoptObs("d", r))
	}
	return out
}

func rep(v string, n int) []string {
	out := make([]string, n)
	for i := range out {
		out[i] = v
	}
	return out
}

func TestAdoptObs(t *testing.T) {
	const M, C = "MEMORY_BOUND", "COMPUTE_BOUND"
	mk := func() *blessFeederWirer { return newBlessFeederWirer(t.TempDir(), nil, nil, 178) }
	last := func(x []string) string { return x[len(x)-1] }

	// 연속 확인: 4번까지는 채택하지 않고 5번째에 채택함
	w := mk()
	if got := feed(w, rep(M, obsHoldTicks-1)...); last(got) != "" {
		t.Errorf("%d번째에 이미 채택: %v", obsHoldTicks-1, got)
	}
	if got := feed(w, M); got[0] != M {
		t.Errorf("%d번 이어졌는데 채택하지 않음: %v", obsHoldTicks, got)
	}
	// 한 번 비는 것은 유예함 — 이후 값이 돌아오면 그대로 이어짐
	if got := feed(w, ".", M, M, ".", ".", M); last(got) != M || got[0] != M || got[4] != M {
		t.Errorf("잠깐 빈 관측에 채택을 거뒀다: %v", got)
	}
	// 5번 연속으로 비면 철회함
	if got := feed(w, rep(".", obsHoldTicks)...); got[obsHoldTicks-2] != M || last(got) != "" {
		t.Errorf("빈 관측 %d회: %v", obsHoldTicks, got)
	}
	// 철회한 뒤 다시 채택하려면 처음부터 5번 필요함
	if got := feed(w, rep(M, obsHoldTicks)...); got[obsHoldTicks-2] != "" || last(got) != M {
		t.Errorf("재채택: %v", got)
	}
	// 반대 관측은 한 번에 철회하고, 새 값은 5번 이어져야 채택함
	if got := feed(w, rep(C, obsHoldTicks)...); got[0] != "" || got[obsHoldTicks-2] != "" || last(got) != C {
		t.Errorf("뒤집힘: %v", got)
	}
	// REVERT 는 바로 철회함
	w = mk()
	feed(w, rep(M, obsHoldTicks)...)
	if got := feed(w, obsRevert); got[0] != "" {
		t.Errorf("REVERT 인데 남음: %v", got)
	}
	// 채택 전에 비면 연속 확인을 처음부터 다시 셈
	w = mk()
	if got := feed(w, M, M, M, M, ".", M, M, M, M); last(got) != "" {
		t.Errorf("끊긴 관측을 이어 셌다: %v", got)
	}
	// 번갈아 바뀌는 관측(M · C)은 채택되지 않음
	w = mk()
	seq := []string{}
	for i := 0; i < 20; i++ {
		seq = append(seq, M, C)
	}
	for i, v := range feed(w, seq...) {
		if v != "" {
			t.Fatalf("%d번째에 흔들리는 관측을 채택: %q", i, v)
		}
	}
}

func TestRevertValueIsRead(t *testing.T) {
	old := scannerLink
	scannerLink = true
	defer func() { scannerLink = old }()
	d := t.TempDir()
	os.WriteFile(filepath.Join(d, "obs_class"), []byte("REVERT"), 0o644)
	if c, stale := readObsClassAge(d, time.Now()); c != obsRevert || stale {
		t.Errorf("REVERT: (%q, %v)", c, stale)
	}
	// effectiveClass 에는 REVERT 가 전달되지 않음 — adoptObs 가 "" 로 바꿈
	w := newBlessFeederWirer(d, nil, nil, 178)
	if got := w.adoptObs("x", obsRevert); got != "" {
		t.Errorf("adoptObs(REVERT)=%q", got)
	}
}
