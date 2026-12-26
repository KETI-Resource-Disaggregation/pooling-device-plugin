#!/bin/bash
# NPU 요청 게이트 엔트리포인트 — 디바이스 플러그인 DaemonSet 의 사이드카.
#
#   동작: 테넌트(슬롯 할당)별 추론 요청을 받아 몫에 따라 순서를 정하고(gate_core), 모델을 적재한 처리기
#   (runner 파드)에 전달함. 몫은 controller 의 feeder 가 GPU 와 같은 명령으로 주입함.
#
#   장치 점유: 이 컨테이너는 NPU 를 직접 사용하지 않음. 테넌트가 생기면 runner 파드를 만들고
#     (keti.re.kr/npu-pe 를 정상 요청 → K8s 회계에 반영됨), 테넌트가 없어지면 유예 뒤 삭제함.
#
#   스위치: KRAKEN_NPU_GATE=1(기본) 실행 / 그 밖 = 대기만.
#   설정  : NPU_GATE_MODEL(리소스 접미 — 플러그인 --npu-gate-model 과 같아야 함) · NPU_GATE_MODEL_ID ·
#           NPU_GATE_PE(runner 의 PE 수) · NPU_GATE_WORKERS · NPU_GATE_PORT · GATE_POLICY(wfq|deficit) ·
#           GATE_CREDIT_CAP_US · NPU_GATE_IDLE_GRACE_S  (기본값은 npu_gate.py · gate_core.py)
set -u
if [ "${KRAKEN_NPU_GATE:-1}" != "1" ]; then
  echo "[npu-gate] KRAKEN_NPU_GATE=${KRAKEN_NPU_GATE:-} → 기능 꺼짐(대기만)"
  exec sleep infinity
fi
MODEL="${NPU_GATE_MODEL:-qwen25}"
DIR="${NPU_GATE_DIR:-/var/lib/kraken/npu-gate/$MODEL}"
mkdir -p "$DIR/code" "$DIR/socks" "$DIR/logs"
# runner 파드는 다른 이미지(모델 런타임)를 사용하므로 처리기 코드를 hostPath 에 배치함(원자적 교체 —
#   entrypoint-plugin.sh 의 place 와 같은 방식).
install -m 0755 /opt/kraken/npu_proxy/npu_runner.py "$DIR/code/npu_runner.py.tmp.$$" \
  && mv -f "$DIR/code/npu_runner.py.tmp.$$" "$DIR/code/npu_runner.py" \
  || { echo "[npu-gate][실패] runner 코드를 $DIR/code 에 놓지 못했다"; exit 1; }
echo "[npu-gate] 상주 시작: model=$MODEL dir=$DIR policy=${GATE_POLICY:-deficit} pe=${NPU_GATE_PE:-8} workers=${NPU_GATE_WORKERS:-4} port=${NPU_GATE_PORT:-18200}"
cd /opt/kraken/npu_proxy
exec python3 -u /opt/kraken/npu_proxy/npu_gate.py --model-name "$MODEL" --dir "$DIR"
