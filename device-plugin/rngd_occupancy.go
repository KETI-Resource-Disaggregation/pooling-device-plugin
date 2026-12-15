package main

// rngd_occupancy.go — [내부 시험 4부] 가용 PE 동적 노출.
//
// 문제: ListAndWatch 가 PE 8개를 **고정 광고**한다. 4PE 가 점유 중이어도 8이 노출돼
//   실제 가용량과 어긋난다. 그 상태로 8PE 를 요청한 파드는 배치는 되지만
//   컨테이너 안에서 EBUSY 로 죽는다(내부 시험 2-B: 거절까지 5.6초 — 늦게 온다).
//
// ★점유 확인 경로 = `furiosa-smi ps` 를 주 경로로, 우리 Allocate 기록을 보조로 합집합.
//   근거:
//     (ㄱ) `furiosa-smi ps` 만이 **외부 점유**를 본다. 다른 팀이 NPU 를 쓰면 여기 잡힌다.
//          우리 배정 기록만으로는 우리 밖을 못 본다(4부 요구사항).
//     (ㄴ) 그런데 ps 에는 **공백 구간**이 있다 — kubelet 이 파드를 배치한 순간부터
//          컨테이너 안 프로세스가 PE 를 열 때까지 5~8초(2-B/3-A 실측 로드 시간).
//          그 사이 두 번째 파드가 같은 블록에 배치될 수 있다. 우리 배정 기록이 메꾼다.
//     (ㄷ) 장치 노드 존재 여부는 점유를 나타내지 않는다 — 항상 존재한다. 쓰지 않는다.
//     (ㄹ) Core Utilization 은 부하 중에도 0.00% 로 나온다(짧은 커널 미포착). 쓰지 않는다.
//
// 표현 방식: 점유된 PE 를 Unhealthy 로 보내 kubelet 이 allocatable 에서 뺀다
//   (device-plugin API 의 표준 수단 — 개수를 직접 줄이는 경로는 없다).
//
// ★[내부 시험] 중복 카운팅 수정 — **우리 파드에 할당한 PE 는 Healthy 로 둔다.**
//   kubelet 은 할당한 장치를 따로 기록하고 다시 내주지 않으며, 스케줄러는 파드 요청을
//   allocatable 에서 뺀다. 그 PE 를 Unhealthy 로도 보내면 같은 파드가 두 번 빠진다
//   (내부 시험 S4: PE 4~7 이 비었는데 두 번째 4PE 파드 75 s Pending). 그래서
//     - 예약(Allocate 직후 30 s)은 더 이상 Unhealthy 사유가 아니다
//     - ps 에 보인 pid 가 그 PE 를 할당받은 우리 파드의 프로세스면 외부 점유로 세지 않는다
//       (pid → /proc/<pid>/cgroup 의 파드 UID = kubelet 체크포인트의 그 PE 주인)
//   allocatable 에서 빠지는 것은 외부 점유 PE 뿐이다.

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"os/exec"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// smiPSLine: 범위 "| 1940701 | npu1:[0, 3] | cmd |" 와 **단일** "| 3072969 | npu0:0 | cmd |"
//   둘 다 매치한다. ★내부 시험 1부(A 음성 대조)에서 실측: 구 정규식은 범위 형식만 잡아
//   단일 PE 외부 점유가 광고에 **반영되지 않았다**(1PE 점유 중에도 8/8 광고 — 그 PE 를
//   내주면 충돌). 시험이 검사 결함이 아니라 광고 계층 결함을 잡은 사례.
var smiPSLine = regexp.MustCompile(`\|\s*(\d+)\s*\|\s*npu(\d+):(?:\[\s*(\d+)\s*,\s*(\d+)\s*\]|(\d+))\s*\|`)

// PEOccupancy 는 한 시점의 PE 점유 상태다.
type PEOccupancy struct {
	// key = "npu{idx}/pe{idx}" → 점유 사유
	Busy   map[string]string
	At     time.Time
	TookMS int64
	Err    error
}

func peKey(npuIdx, peIdx int) string { return fmt.Sprintf("npu%d/pe%d", npuIdx, peIdx) }

// scanSMIPS 는 `furiosa-smi ps` 로 실제 점유 PE 를 읽는다.
//   ★실패를 조용히 '점유 없음' 으로 바꾸지 않는다(내부 시험 T-5). Err 를 채워 올린다.
//   ★반드시 시한을 건다 — 시한 없는 외부 호출은 ListAndWatch 루프를 통째로 얼린다.
//     실측(내부 시험 4부 1차): hostPID 적용 후 `cmd.Output()` 이 돌아오지 않아 갱신이
//     한 번도 발화하지 않았다. 크래시도 경고도 없어 "8 고정" 과 구분되지 않았다.
func scanSMIPS(timeout time.Duration) PEOccupancy {
	occ := PEOccupancy{Busy: map[string]string{}, At: time.Now()}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, "furiosa-smi", "ps")
	cmd.Stdin = nil
	var buf, errBuf strings.Builder
	cmd.Stdout = &buf
	cmd.Stderr = &errBuf
	err := cmd.Run()
	occ.TookMS = time.Since(occ.At).Milliseconds()
	if ctx.Err() != nil {
		occ.Err = fmt.Errorf("furiosa-smi ps 시한 초과(%s)", timeout)
		return occ
	}
	if err != nil {
		occ.Err = fmt.Errorf("furiosa-smi ps 실패: %w (%s)", err,
			strings.TrimSpace(errBuf.String()))
		return occ
	}
	occ.Busy = parseSMIPS(buf.String())
	return occ
}

// parseSMIPS 는 `furiosa-smi ps` 표를 PE 별 "smi_ps:pid=<pid>" 로 바꾼다.
//   [내부 시험] scanSMIPS 에서 떼어냈다 — 단위 시험이 같은 파싱 코드를 지나게.
func parseSMIPS(out string) map[string]string {
	busy := map[string]string{}
	sc := bufio.NewScanner(strings.NewReader(out))
	for sc.Scan() {
		m := smiPSLine.FindStringSubmatch(sc.Text())
		if m == nil {
			continue
		}
		pid := m[1]
		npuIdx, _ := strconv.Atoi(m[2])
		var lo, hi int
		if m[5] != "" { // 단일 PE 형식 npuN:K
			lo, _ = strconv.Atoi(m[5])
			hi = lo
		} else { // 범위 형식 npuN:[a, b]
			lo, _ = strconv.Atoi(m[3])
			hi, _ = strconv.Atoi(m[4])
		}
		for pe := lo; pe <= hi; pe++ {
			busy[peKey(npuIdx, pe)] = "smi_ps:pid=" + pid
		}
	}
	return busy
}

// busyPID 는 점유 사유 "smi_ps:pid=<pid>" 에서 pid 를 꺼낸다("" = 없음).
func busyPID(why string) string {
	if i := strings.Index(why, "pid="); i >= 0 {
		return why[i+len("pid="):]
	}
	return ""
}

// reservations 는 우리가 Allocate 로 내준 블록이다. ps 의 공백 구간을 메꾼다.
type reservations struct {
	mu sync.Mutex
	// deviceID → 만료 시각. 컨테이너가 실제로 PE 를 열면 ps 가 잡으므로
	// 예약은 그때까지만 유효하면 된다. 만료를 두는 이유 — 파드가 기동에
	// 실패하면 예약이 영구히 남아 자원이 새기 때문이다.
	held map[string]time.Time
	ttl  time.Duration
}

func newReservations(ttl time.Duration) *reservations {
	return &reservations{held: map[string]time.Time{}, ttl: ttl}
}

func (r *reservations) add(ids []string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	exp := time.Now().Add(r.ttl)
	for _, id := range ids {
		r.held[id] = exp
	}
}

func (r *reservations) active() map[string]bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	now := time.Now()
	out := map[string]bool{}
	for id, exp := range r.held {
		if now.After(exp) {
			delete(r.held, id)
			continue
		}
		out[id] = true
	}
	return out
}

// peOwnership 은 한 주기의 「우리 파드에 할당한 PE」 판단 입력이다. [내부 시험]
type peOwnership struct {
	// owner: device ID → 파드 UID. kubelet 체크포인트의 keti.re.kr/npu-pe 항목에서
	//   주기마다 다시 만든다 — plugin 재시작 뒤에도 그대로 복원되고, kubelet 기록에서
	//   빠진 파드는 여기서도 빠진다.
	owner map[string]string
	// pending: Allocate 로 내줬고 예약 TTL 안인 PE(체크포인트 반영 전 공백을 덮는다).
	pending map[string]bool
	// podOf: pid → 파드 UID ("" = 파드 밖 프로세스이거나 알 수 없음).
	podOf func(pid string) string
	// ckptErr: 체크포인트를 못 읽었다 — 주인을 모르므로 ps 결과는 모두 외부로 본다
	//   (우리 파드를 외부로 오인해 가용이 줄어드는 쪽 — 같은 PE 를 남에게 내주는 쪽보다 안전).
	ckptErr error
}

// ours 는 그 PE 를 쥔 pid 가 그 PE 를 할당받은 우리 파드의 프로세스인가.
func (o peOwnership) ours(id, pid string) bool {
	if pid == "" || o.podOf == nil || o.ckptErr != nil {
		return false
	}
	uid := o.podOf(pid)
	if uid == "" {
		return false // 호스트 프로세스 · 알 수 없음 = 외부
	}
	if owner, ok := o.owner[id]; ok {
		return owner == uid // 다른 파드가 쥐었으면 외부(겹침)
	}
	// 체크포인트 반영 전(Allocate 직후) — 그 사이 그 PE 를 연 파드 프로세스는 방금 내준 파드다.
	return o.pending[id]
}

// healthOf 는 device ID 별 Health 사유("" = Healthy)와, 우리 파드에 할당한 PE(로그용)를 낸다.
//   ★[내부 시험] 우리 파드에 할당한 PE 는 Healthy — 외부 점유 PE 만 Unhealthy.
//     예약(Allocate 직후)은 사유가 아니다: kubelet 이 할당 장치를 다시 내주지 않는다.
//   ★smi 실패 시에는 **아무 것도 Unhealthy 로 만들지 않고 경고만 한다.**
//     근거: 관측 실패를 '전량 점유' 로 해석하면 노드의 NPU 가 통째로 사라진다.
//     '전량 유휴' 로 보는 위험은 남는다(외부 점유를 그 주기 동안 못 뺀다) — 그래서
//     **조용히 넘어가지 않는다**(ListAndWatch 가 경고를 찍는다).
func (p *RNGDPlugin) healthOf(occ PEOccupancy, own peOwnership) (map[string]string, map[string]string) {
	h := map[string]string{}
	mine := map[string]string{}
	for id, d := range p.devices {
		h[id] = ""
		if uid, ok := own.owner[id]; ok {
			mine[id] = "pod=" + uid
		} else if own.pending[id] {
			mine[id] = "allocate"
		}
		if occ.Err != nil {
			continue
		}
		why := occ.Busy[peKey(d.NpuIdx, d.PEIdx)]
		if why == "" || own.ours(id, busyPID(why)) {
			continue
		}
		if _, ok := mine[id]; ok {
			why += "(우리 할당 PE 를 다른 프로세스가 쥠)"
		}
		h[id] = why
	}
	return h, mine
}

// readNPUOwners 는 kubelet 체크포인트에서 keti.re.kr/npu-pe 의 device ID → 파드 UID 를 읽는다.
func readNPUOwners(path string) (map[string]string, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var cp checkpointData
	if err := json.Unmarshal(raw, &cp); err != nil {
		return nil, fmt.Errorf("체크포인트 파싱 실패: %w", err)
	}
	out := map[string]string{}
	for _, e := range cp.Data.PodDeviceEntries {
		if e.ResourceName != rngdResourceName {
			continue
		}
		for _, id := range e.allDeviceIDs() {
			out[id] = e.PodUID
		}
	}
	return out, nil
}

// podUIDInCgroup: 파드 프로세스의 cgroup 경로에 든 파드 UID(systemd 드라이버는 밑줄 표기).
//   예: .../kubepods-besteffort-pod1a2b3c4d_..._.slice/cri-containerd-<id>.scope
var podUIDInCgroup = regexp.MustCompile(
	`pod([0-9a-f]{8}[-_][0-9a-f]{4}[-_][0-9a-f]{4}[-_][0-9a-f]{4}[-_][0-9a-f]{12})`)

// podUIDOfPID 는 /proc/<pid>/cgroup 에서 파드 UID 를 찾는다(DS hostPID 전제).
//   시험 도구 check 의 KETI 판정(pid → cgroup → 파드 UID)과 같은 방식.
func podUIDOfPID(pid string) string {
	b, err := os.ReadFile("/proc/" + pid + "/cgroup")
	if err != nil {
		return ""
	}
	return podUIDFromCgroup(string(b))
}

func podUIDFromCgroup(cg string) string {
	m := podUIDInCgroup.FindStringSubmatch(cg)
	if m == nil {
		return ""
	}
	return strings.ReplaceAll(m[1], "_", "-")
}

// ownership 은 이번 주기의 판단 입력을 만든다 — 체크포인트를 다시 읽고, 바뀌면 로그를 남긴다.
func (p *RNGDPlugin) ownership() peOwnership {
	own := peOwnership{pending: p.resv.active(), podOf: p.podOf}
	owner, err := readNPUOwners(p.ckptPath)
	if err != nil {
		own.ckptErr = err
		rngdWarn("ckpt", fmt.Sprintf("kubelet 체크포인트를 못 읽었다(%v) — 우리 파드를 구분하지 못해 "+
			"ps 에 보인 점유를 모두 외부로 본다(가용이 실제보다 작을 수 있다)", err))
		owner = map[string]string{}
	}
	own.owner = owner
	var sig []string
	for id, uid := range owner {
		if _, ok := p.devices[id]; ok {
			sig = append(sig, id+"←"+uid)
		}
	}
	sort.Strings(sig)
	if cur := strings.Join(sig, ","); cur != p.lastOwners {
		p.lastOwners = cur
		log.Printf("[rngd] 우리 할당 기록(체크포인트): %d PE %v", len(sig), sig)
	}
	return own
}

var rngdWarnOnce sync.Map

func rngdWarn(key, msg string) {
	if _, dup := rngdWarnOnce.LoadOrStore(key, true); !dup {
		log.Printf("[rngd][경고] %s", msg)
	}
}
