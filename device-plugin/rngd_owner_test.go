package main

// [내부 시험] NPU 할당 PE 중복 카운팅 수정 — 단위 시험 U1~U7.
//   가짜 `furiosa-smi ps` 출력(parseSMIPS) + 가짜 kubelet 체크포인트(임시 파일) + 가짜 pid → 파드 UID.
//   allocatable = Healthy 수(kubelet 이 Unhealthy 를 뺀다), 스케줄러 가용 = allocatable − 우리 파드 요청 합.

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	pluginapi "k8s.io/kubelet/pkg/apis/deviceplugin/v1beta1"
)

const (
	uidA = "1a2b3c4d-0000-4000-8000-00000000000a"
	uidB = "1a2b3c4d-0000-4000-8000-00000000000b"
)

func pe(i int) string { return rngdDeviceID(0, i) }

func pes(lo, hi int) []string {
	var out []string
	for i := lo; i <= hi; i++ {
		out = append(out, pe(i))
	}
	return out
}

// newTestRNGD 는 npu0 PE 0~7 과 체크포인트 파일 · pid 표를 가진 plugin 을 만든다.
func newTestRNGD(t *testing.T, ckpt string, pods map[string]string) *RNGDPlugin {
	t.Helper()
	p := &RNGDPlugin{
		devices:  map[string]RNGDDevice{},
		resv:     newReservations(30 * time.Second),
		ckptPath: ckpt,
		podOf:    func(pid string) string { return pods[pid] },
	}
	for i := 0; i < 8; i++ {
		p.devices[pe(i)] = RNGDDevice{NpuIdx: 0, PEIdx: i}
	}
	return p
}

// writeCkpt 는 kubelet 체크포인트 모양으로 쓴다. entries: 파드 UID → 받은 PE.
func writeCkpt(t *testing.T, path string, entries map[string][]string) {
	t.Helper()
	type ent struct {
		PodUID        string
		ContainerName string
		ResourceName  string
		DeviceIDs     map[string][]string
	}
	var es []ent
	for uid, ids := range entries {
		es = append(es, ent{uid, "t", rngdResourceName, map[string][]string{"-1": ids}})
	}
	// GPU 항목도 하나 섞는다 — NPU 판단에 끼면 안 된다
	es = append(es, ent{"ffffffff-0000-4000-8000-000000000000", "g", "keti.re.kr/lsu",
		map[string][]string{"-1": {pe(7)}}})
	b, _ := json.Marshal(map[string]any{"Data": map[string]any{"PodDeviceEntries": es}, "Checksum": 1})
	if err := os.WriteFile(path, b, 0o644); err != nil {
		t.Fatal(err)
	}
}

func smiTable(rows ...string) string {
	s := "+-----+----------+-----+\n| PID | NPU core | CMD |\n+-----+----------+-----+\n"
	for _, r := range rows {
		s += r + "\n"
	}
	return s + "+-----+----------+-----+\n"
}

// eval 은 한 주기를 돌린다: (allocatable, Unhealthy 목록, 우리 할당 목록).
func eval(p *RNGDPlugin, smi string) (int, map[string]string, map[string]string) {
	occ := PEOccupancy{Busy: parseSMIPS(smi), At: time.Now()}
	h, mine := p.healthOf(occ, p.ownership())
	n := 0
	bad := map[string]string{}
	for id, why := range h {
		if why == "" {
			n++
		} else {
			bad[id] = why
		}
	}
	return n, bad, mine
}

// U1 — 우리 4PE 파드(0~3) 할당 · 프로세스 실행 중 → Unhealthy 0 → allocatable 8
func TestU1OurPodKeepsHealthy(t *testing.T) {
	ck := filepath.Join(t.TempDir(), "ckpt")
	writeCkpt(t, ck, map[string][]string{uidA: pes(0, 3)})
	p := newTestRNGD(t, ck, map[string]string{"501": uidA})
	n, bad, mine := eval(p, smiTable("| 501 | npu0:[0, 3] | python |"))
	if n != 8 || len(bad) != 0 {
		t.Fatalf("U1: allocatable 8 · Unhealthy 0 이어야 한다: %d %v", n, bad)
	}
	if len(mine) != 4 {
		t.Fatalf("U1: 우리 할당 4 PE 로 보여야 한다: %v", mine)
	}
	if free := n - 4; free != 4 {
		t.Fatalf("U1: 스케줄러 가용 4(PE 4~7) 여야 한다: %d", free)
	}
}

// U2 — 외부 1 PE(0) 점유, 우리 파드 없음 → Unhealthy 1 → 7
func TestU2ExternalOnePE(t *testing.T) {
	ck := filepath.Join(t.TempDir(), "ckpt")
	writeCkpt(t, ck, map[string][]string{})
	p := newTestRNGD(t, ck, map[string]string{}) // 900 = 호스트 프로세스(파드 UID 없음)
	n, bad, _ := eval(p, smiTable("| 900 | npu0:0 | npu_hold |"))
	if n != 7 || len(bad) != 1 || bad[pe(0)] == "" {
		t.Fatalf("U2: allocatable 7 · PE0 만 Unhealthy 여야 한다: %d %v", n, bad)
	}
}

// U3 — 외부 0~3 점유 + 우리 4PE 파드(4~7) (내부 시험 상황) → Unhealthy 4 → 4, 가용 0 유지
func TestU3ExternalPlusOurs(t *testing.T) {
	ck := filepath.Join(t.TempDir(), "ckpt")
	writeCkpt(t, ck, map[string][]string{uidA: pes(4, 7)})
	p := newTestRNGD(t, ck, map[string]string{"501": uidA})
	n, bad, _ := eval(p, smiTable("| 900 | npu0:[0, 3] | host |", "| 501 | npu0:[4, 7] | python |"))
	if n != 4 || len(bad) != 4 {
		t.Fatalf("U3: allocatable 4 · Unhealthy 4(PE 0~3) 여야 한다: %d %v", n, bad)
	}
	for i := 0; i < 4; i++ {
		if bad[pe(i)] == "" {
			t.Fatalf("U3: PE%d 는 외부 점유로 Unhealthy 여야 한다: %v", i, bad)
		}
	}
	if free := n - 4; free != 0 {
		t.Fatalf("U3: 스케줄러 가용 0 이어야 한다: %d", free)
	}
}

// U4 — U1 상태에서 plugin 재시작(새 인스턴스 · 예약 없음) → 체크포인트 복원으로 U1 과 같음
func TestU4RestartRestoresFromCheckpoint(t *testing.T) {
	ck := filepath.Join(t.TempDir(), "ckpt")
	writeCkpt(t, ck, map[string][]string{uidA: pes(0, 3)})
	pods := map[string]string{"501": uidA}
	before := newTestRNGD(t, ck, pods)
	before.resv.add(pes(0, 3))
	n1, bad1, _ := eval(before, smiTable("| 501 | npu0:[0, 3] | python |"))
	after := newTestRNGD(t, ck, pods) // 재시작 — 메모리 기록 없음
	if len(after.resv.active()) != 0 {
		t.Fatal("U4: 재시작 직후 Allocate 기록이 비어 있어야 한다(시험 조건)")
	}
	n2, bad2, mine2 := eval(after, smiTable("| 501 | npu0:[0, 3] | python |"))
	if n1 != 8 || n2 != 8 || len(bad1) != 0 || len(bad2) != 0 {
		t.Fatalf("U4: 재시작 전후 모두 allocatable 8 이어야 한다: %d %v → %d %v", n1, bad1, n2, bad2)
	}
	for i := 0; i < 4; i++ {
		if mine2[pe(i)] != "pod="+uidA {
			t.Fatalf("U4: 체크포인트에서 PE%d 주인 복원: %v", i, mine2)
		}
	}
}

// U5 — 우리 파드 종료 뒤 같은 PE 를 외부가 사용 → 기록 정리 · 그 PE Unhealthy
func TestU5OurPodEndsThenExternal(t *testing.T) {
	ck := filepath.Join(t.TempDir(), "ckpt")
	writeCkpt(t, ck, map[string][]string{uidA: pes(0, 3)})
	pods := map[string]string{"501": uidA}
	p := newTestRNGD(t, ck, pods)
	if n, _, _ := eval(p, smiTable("| 501 | npu0:[0, 3] | python |")); n != 8 {
		t.Fatalf("U5 전제: 8 이어야 한다: %d", n)
	}
	// (가) kubelet 기록이 아직 남은 동안(끝난 파드 항목은 다음 할당 때 정리된다) 외부가 PE0 을 연다
	n, bad, _ := eval(p, smiTable("| 900 | npu0:0 | host |"))
	if n != 7 || bad[pe(0)] == "" {
		t.Fatalf("U5(가): 주인 파드가 아닌 프로세스는 외부 — PE0 Unhealthy · 7: %d %v", n, bad)
	}
	// (나) kubelet 기록에서 빠짐 → 우리 기록에서도 빠지고 PE0 은 그대로 Unhealthy
	writeCkpt(t, ck, map[string][]string{})
	n, bad, mine := eval(p, smiTable("| 900 | npu0:0 | host |"))
	if n != 7 || bad[pe(0)] == "" || len(mine) != 0 {
		t.Fatalf("U5(나): 기록 정리 · PE0 Unhealthy · 7: %d %v %v", n, bad, mine)
	}
	if p.lastOwners != "" {
		t.Fatalf("U5(나): 우리 할당 기록이 비어야 한다: %q", p.lastOwners)
	}
	// (다) 다른 파드(B — 그 PE 의 주인이 아님)가 같은 PE 를 쥐어도 외부
	writeCkpt(t, ck, map[string][]string{uidA: pes(0, 3)})
	pods["777"] = uidB
	n, bad, _ = eval(p, smiTable("| 777 | npu0:[0, 3] | other |"))
	if n != 4 || len(bad) != 4 {
		t.Fatalf("U5(다): 주인 아닌 파드의 점유는 외부 — 4 Unhealthy: %d %v", n, bad)
	}
}

// U6 — 조회 표기 단일 PE(npu0:0) · 범위(npu0:[0, 3]) 둘 다 해석(내부 시험 회귀)
func TestU6SMIFormats(t *testing.T) {
	b := parseSMIPS(smiTable("| 900 | npu0:0 | a |", "| 901 | npu0:[4, 7] | b |", "| 902 | npu0:[2, 2] | c |"))
	want := map[string]string{
		"npu0/pe0": "smi_ps:pid=900", "npu0/pe2": "smi_ps:pid=902",
		"npu0/pe4": "smi_ps:pid=901", "npu0/pe5": "smi_ps:pid=901",
		"npu0/pe6": "smi_ps:pid=901", "npu0/pe7": "smi_ps:pid=901",
	}
	if len(b) != len(want) {
		t.Fatalf("U6: %v", b)
	}
	for k, v := range want {
		if b[k] != v {
			t.Fatalf("U6: %s = %q (기대 %q)", k, b[k], v)
		}
	}
	if busyPID(b["npu0/pe0"]) != "900" {
		t.Fatalf("U6: pid 꺼내기: %q", busyPID(b["npu0/pe0"]))
	}
	ck := filepath.Join(t.TempDir(), "ckpt")
	writeCkpt(t, ck, map[string][]string{uidA: pes(4, 7)})
	p := newTestRNGD(t, ck, map[string]string{"901": uidA})
	n, bad, _ := eval(p, smiTable("| 900 | npu0:0 | a |", "| 901 | npu0:[4, 7] | b |"))
	if n != 7 || bad[pe(0)] == "" {
		t.Fatalf("U6: 단일 외부 1 · 범위 우리 4 → 7: %d %v", n, bad)
	}
}

// U7 — Allocate 직후 프로세스가 아직 안 보이는 구간 → 우리 PE 는 Healthy, 같은 PE 는 다시 내주지 않음
func TestU7RightAfterAllocate(t *testing.T) {
	ck := filepath.Join(t.TempDir(), "ckpt")
	writeCkpt(t, ck, map[string][]string{}) // 체크포인트 반영 전
	p := newTestRNGD(t, ck, map[string]string{"501": uidA})
	p.devRoot = t.TempDir()
	mkFakeRNGDNodes(t, p.devRoot)
	if _, err := p.Allocate(context.Background(), &pluginapi.AllocateRequest{
		ContainerRequests: []*pluginapi.ContainerAllocateRequest{{DevicesIds: pes(0, 3)}}}); err != nil {
		t.Fatal(err)
	}
	n, bad, mine := eval(p, smiTable()) // 프로세스 아직 없음
	if n != 8 || len(bad) != 0 || len(mine) != 4 {
		t.Fatalf("U7: 예약 구간에도 allocatable 8 · 우리 할당 4: %d %v %v", n, bad, mine)
	}
	// 프로세스가 체크포인트보다 먼저 보여도(가정) 방금 내준 PE 를 연 파드 프로세스는 우리 것
	if n, bad, _ := eval(p, smiTable("| 501 | npu0:[0, 3] | python |")); n != 8 || len(bad) != 0 {
		t.Fatalf("U7: 예약 PE 의 파드 프로세스는 우리 것: %d %v", n, bad)
	}
	// 같은 PE 는 다시 내주지 않음 — kubelet 은 Healthy 에서 할당 장치를 빼고 후보를 준다
	allocated := map[string]bool{}
	for _, id := range pes(0, 3) {
		allocated[id] = true
	}
	var avail []string
	for i := 0; i < 8; i++ {
		if !allocated[pe(i)] {
			avail = append(avail, pe(i))
		}
	}
	resp, err := p.GetPreferredAllocation(context.Background(), &pluginapi.PreferredAllocationRequest{
		ContainerRequests: []*pluginapi.ContainerPreferredAllocationRequest{
			{AvailableDeviceIDs: avail, AllocationSize: 4}}})
	if err != nil {
		t.Fatal(err)
	}
	got := fmt.Sprint(resp.ContainerResponses[0].DeviceIDs)
	if got != fmt.Sprint(pes(4, 7)) {
		t.Fatalf("U7: 두 번째 4PE 는 PE 4~7 이어야 한다: %s", got)
	}
	// 체크포인트 반영 뒤에도 같다
	writeCkpt(t, ck, map[string][]string{uidA: pes(0, 3)})
	if n, bad, _ := eval(p, smiTable("| 501 | npu0:[0, 3] | python |")); n != 8 || len(bad) != 0 {
		t.Fatalf("U7: 체크포인트 반영 뒤 8: %d %v", n, bad)
	}
}

// 체크포인트를 못 읽으면 주인을 모르므로 ps 점유는 모두 외부(가용이 줄어드는 안전한 쪽) — 조용히 넘어가지 않는다
func TestOwnershipCheckpointUnreadable(t *testing.T) {
	p := newTestRNGD(t, filepath.Join(t.TempDir(), "없음"), map[string]string{"501": uidA})
	p.resv.add(pes(0, 3))
	n, bad, _ := eval(p, smiTable("| 501 | npu0:[0, 3] | python |"))
	if n != 4 || len(bad) != 4 {
		t.Fatalf("체크포인트 실패 시 ps 점유는 외부로: %d %v", n, bad)
	}
}

// pid → 파드 UID: cgroup 경로의 두 표기(systemd 밑줄 · cgroupfs 하이픈)와 호스트 프로세스
func TestPodUIDInCgroup(t *testing.T) {
	cases := map[string]string{
		"0::/kubepods.slice/kubepods-besteffort.slice/kubepods-besteffort-pod1a2b3c4d_0000_4000_8000_00000000000a.slice/cri-containerd-abc.scope": uidA,
		"0::/../../kubepods-besteffort-pod1a2b3c4d_0000_4000_8000_00000000000b.slice/cri-containerd-abc.scope":                                    uidB,
		"0::/kubepods/besteffort/pod1a2b3c4d-0000-4000-8000-00000000000a/abc":                                                                     uidA,
		"0::/user.slice/user-0.slice/session-1.scope":                                                                                             "",
	}
	for cg, want := range cases {
		if got := podUIDFromCgroup(cg); got != want {
			t.Fatalf("%s → %q (기대 %q)", cg, got, want)
		}
	}
}

func mkFakeRNGDNodes(t *testing.T, root string) {
	t.Helper()
	names := []string{"npu0mgmt"}
	for i := 0; i < 8; i++ {
		names = append(names, fmt.Sprintf("npu0pe%d", i))
	}
	for ch := 0; ch < 8; ch++ {
		names = append(names, fmt.Sprintf("npu0ch%d", ch), fmt.Sprintf("npu0ch%dr", ch))
	}
	for _, n := range names {
		if err := os.WriteFile(filepath.Join(root, n), nil, 0o644); err != nil {
			t.Fatal(err)
		}
	}
}
