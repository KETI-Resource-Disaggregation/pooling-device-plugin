#!/bin/bash
# AI Agent 엔트리포인트 — controller 파드의 사이드카.
#
#   동작: 관측(/metrics · /capacity) → 규칙 판정 → 권고. 몫 · 배율 · 모드는 변경하지 않음.
#     최근 권고   /var/lib/kraken/advisor_latest.json  (컨트롤러 GET /agent/advice 가 읽음)
#     판정 이력   /var/lib/kraken/advisor.jsonl        (판정이 바뀔 때만 한 줄)
#     K8s Event   AgentAdvice                          (판정이 바뀔 때)
#   127.0.0.1:8090(hostNetwork)과 /var/lib/kraken 을 controller 와 공유함.
#
#   스위치: KRAKEN_AGENT=1(기본) 실행 / 그 밖 = 대기만.
#   목표  : KRAKEN_AGENT_GOAL(기본 throughput).
#           운영 중에는 /var/lib/kraken/agent_goal 에 한 단어(throughput|latency|fair|placement)를
#           쓰면 다음 주기부터 적용됨(재시작 불필요). 파일을 삭제하면 기본 목표로 돌아감.
#   문장  : 템플릿. LLM 문장 다듬기(--llm on)는 이미지에 모델 · 런타임이 없어 사용하지 않음.
set -u
if [ "${KRAKEN_AGENT:-1}" != "1" ]; then
  echo "[agent] KRAKEN_AGENT=${KRAKEN_AGENT:-} → 기능 꺼짐(대기만)"
  exec sleep infinity
fi
# 컨트롤러 사이드카 대기(최대 60 s). 연결하지 못해도 Agent 는 실행됨 —
#   수집 실패는 advisor 가 주기마다 "[권고 중단]"으로 알림.
for i in $(seq 1 60); do
  curl -s --max-time 1 http://127.0.0.1:8090/status > /dev/null && break
  sleep 1
done
echo "[agent] 상주 시작: 목표=${KRAKEN_AGENT_GOAL:-throughput} 주기=${KRAKEN_AGENT_POLL_S:-15}s"
exec python3 -u /opt/kraken/controller/agent/advisor.py \
  --goal "${KRAKEN_AGENT_GOAL:-throughput}" \
  --watch --interval "${KRAKEN_AGENT_POLL_S:-15}" \
  --llm off \
  --log /var/lib/kraken/advisor.jsonl \
  --latest /var/lib/kraken/advisor_latest.json \
  --goal-file /var/lib/kraken/agent_goal \
  --on-change --emit-events
