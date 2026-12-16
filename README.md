# pooling-device-plugin

**자원 광고 계층 — 표준 Kubernetes 위의 논리 자원 분할**

AI 반도체 컴퓨팅 자원분해 및 자원풀링 기술 개발 (No.RS-2025-02220502)

> 2026년(2차년도) 말 기준 현황이다.

가속기를 **처리량으로 교정한 논리 단위**로 쪼개 Kubernetes에 광고하고, 파드에 배정하며,
배정과 동시에 런타임 제어를 자동 배선한다. 표준 Device Plugin API · CDI만 사용하며 스케줄러를 고치지 않는다.

---

## 구성

| 경로 | 역할 |
|---|---|
| `device-plugin/main.go` | 플러그인 진입점 · 기능 스위치 |
| `device-plugin/plugin.go` | Device Plugin API 서버, Allocate(런타임 · env · 마운트 주입), 배정 기록 |
| `device-plugin/gpu.go` | GPU 논리 단위(LSU) 광고 · 배정 |
| `device-plugin/rngd.go`, `rngd_occupancy.go` | RNGD NPU PE 광고 — 정렬 블록 {1,2,4,8} 강제, 외부 점유를 반영한 가용 PE 동적 노출 |
| `device-plugin/npu.go`, `npu_model.go`, `npu_proxy_cfg.go`, `npu_fit.go` | NPU 배정 · 모델별 자원 · 다중 프록시 구성 · 요청 PE와 모델 병렬도 적합 판정 |
| `device-plugin/bless_feeder.go` | **시간축 자동 배선** — 배정된 테넌트를 런타임 게이트 · 피더에 연결 |
| `device-plugin/watcher.go` | 배정 상태 조정 루프 — 종료 이벤트 누락 시 슬롯 회수, 재기동 시 할당 복원 |
| `device-plugin/controller.go`, `catalog.go` | 컨트롤러 연동, 자원 카탈로그 |
| `device-plugin/*_test.go` | 단위 시험 |
| `device-plugin/image/` | 컨테이너 이미지 레시피, 플러그인 · 컨트롤러 · 간섭 제어 · advertiser 엔트리포인트 |
| `device-plugin/deploy/` | 배포 매니페스트 — DaemonSet, MPS · CDI 호스트 서비스, NPU 적합 입장 정책 |
| `lsu/` | LSU 교정 벤치마크와 카탈로그 (GPU · NPU) |

---

## 논리 단위(LSU)란

가속기의 성능을 **처리량 기준으로 교정한 논리 자원 단위**다.
기준 워크로드의 처리량을 1 LSU로 두고, 카드가 낼 수 있는 총량을 나눠 광고한다.
물리 코어 수가 아니라 실제 처리 능력으로 나누므로 이기종 가속기를 같은 척도로 다룰 수 있다.
현재 기준은 **1 LSU = Qwen2.5-0.5B prefill 1,211.1 tok/s**이며, RTX PRO 6000 Blackwell 한 장이 물리 178 LSU다.

---

## 현재 구현 상태

### 동작 확인된 것

**단일 광고 계층**
- GPU와 NPU를 하나의 플러그인이 광고 — 표준 벤더 플러그인의 광고는 비활성화하고 이중 계상을 제거
- 초과 배정 배율 1.35 — 물리 178 LSU를 240 LSU로 광고
- 이기종 동시 배정: 한 노드에서 GPU 슬라이스와 NPU PE 블록이 함께 배정되어 동작

**NPU(RNGD) PE 블록**
- 정렬 블록 {1,2,4,8} 강제 — 4PE 두 블록 동시 처리량이 8PE 단일의 1.973배 (Qwen2.5-0.5B, n=3)
- 가용 PE 동적 노출 — 외부 프로세스가 점유한 PE는 사용 불가로 보고해 실제 가용량만 광고
- **2차년도 말 수정**: 우리 파드에 할당한 PE까지 점유로 이중 계산하던 결함을 고쳤다 — 점유 프로세스의 cgroup 파드 UID를 kubelet 체크포인트의 PE 주인과 대조해, 외부 점유 PE만 사용 불가로 보고한다
- 요청 PE와 모델 병렬도 적합 판정 — PE가 모자란 요청은 컨테이너 안에서 늦게 실패하기 전에 입장 단계(ValidatingAdmissionPolicy)에서 막는다

**배정과 제어의 자동 결합**
- 파드가 자원을 요청하면 배정과 동시에 런타임 게이트가 배선됨 — 워크로드는 수정하지 않음
- 어노테이션 → 환경변수 주입 웹훅으로 워크로드 클래스를 선언적으로 전달
- 빠른 해지 주입(기본 켬, `KRAKEN_FAST_TEARDOWN`) — 종료 경로를 앞당겨 자원 해지 시간을 줄인다 (측정은 `pooling-resource-deallocator`)

**디바이스 부여**
- CDI 기반. 워크로드에 runtimeClass나 가시성 환경변수를 요구하지 않음
- 자원을 요청하지 않은 파드는 가속기에 접근할 수 없음

**운영 상주화**
- MPS 데몬을 systemd 서비스로 영속화(`deploy/nvidia-mps.service`) — 재부팅 후 자동 기동
- CDI 스펙 재생성 서비스(`deploy/kraken-cdi-refresh.service`)
- 컨트롤러 · 간섭 제어 · 원격 풀 advertiser를 사이드카로 상주
- 플러그인 재기동 시 배정 기록에서 할당을 복원

**신뢰성**
- 배정 상태 조정 루프로 종료 이벤트 누락 시 슬롯 회수 — 노드 전체 배정 거부로 번지던 누수를 근본 처방
- 자원 회수 핸드셰이크를 CRD로 정의 (`spec.reclaim`, `status.leases`, 유예 기간)

**원격 자원 풀링** (`pooling-resource-allocator`)
- 다른 노드의 가속기를 논리 자원으로 광고하고 배정 — 소비 노드에 물리 디바이스가 없어도 동작
- 로컬 자원과 원격 자원이 한 노드에서 공존하며 서로 침범하지 않음

### 알려진 제약

| 항목 | 내용 |
|---|---|
| 우회 경로 | 파드가 runtimeClass를 명시하면 이미지 환경변수로 가시성 제한을 우회할 수 있음 |
| 메모리 쿼터 | 런타임 라이브러리가 주입될 때만 강제됨 |
| GPU 공간 비율 | MPS는 실행 중 SM 비율을 다시 설정할 수 없다 |
| 빠른 해지 | 파이썬 워크로드 전용 |
| 대역외 배선 | 컨트롤러를 거치지 않은 직접 호출은 플러그인 캐시와 어긋남 |

---

## 앞으로 할 것

- [ ] **runtimeClass 우회 차단** — 광고 계층을 거치지 않은 가속기 접근 경로 제거
- [ ] **통합 용량 노출** — GPU 178 + NPU 환산 104 = 282 LSU 산출은 가능하나, 지금은 GPU · NPU · 원격 자원이 별개 확장 자원으로 노출된다
- [ ] **CRD → DRA 전환 검토** — Kubernetes Dynamic Resource Allocation 대응
- [ ] **NPU 무중단 재배정** — 예비 블록이 차지하는 용량 대가 판단이 선행
- [ ] **패브릭 재측정** — 1 GbE 환경에서는 요청 단위 전송만 가능. 고속 패브릭에서 재검증 필요
- [ ] K8s Extended Resource 확장 (설계 잔여 항목)

---

## 빌드

```bash
cd device-plugin && make        # 플러그인 바이너리
cd device-plugin && go test ./...
```

요구 사항: Go 1.26 이상, Kubernetes 1.28 이상

---

## 관련 저장소

| 저장소 | 역할 |
|---|---|
| `kernel-scheduling` | 커널 · 요청 수준 실행 제어 |
| `Resource-manager` | 배분 정책 · 크레딧 피더 · 폐루프 간섭 제어 |
| `workload-profiler` | 워크로드 분류 · 페어링 판정 · 종료 감지 |
| `pooling-resource-deallocator` | 자원 반납 지연 측정 · 단축 |
| `pooling-resource-allocator` | 원격 자원 광고 · 점유 관리 · 회수 |

---

## 라이선스

- [Apache License 2.0](LICENSE)
- 저작권: 한국전자기술연구원(KETI) — [NOTICE](NOTICE) 참고
