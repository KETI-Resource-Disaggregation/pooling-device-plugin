#!/bin/bash
# 워크로드 분석기(scanner) 엔트리포인트 — controller 파드의 사이드카.
#
#   동작: tracer(kernel_tracer.so, 플러그인 env KRAKEN_TRACER=1 일 때 GPU 파드에 주입)가
#   /var/lib/kraken/socks/<devID>/ 에 남기는 커널 요약을 읽어 작업마다 최근 창의 성격
#   (연산 집약 / 메모리 집약)을 판정하고 같은 위치에 obs_class · obs_meta.json 으로 기록함.
#   와이어러(bless_feeder.go)는 KRAKEN_SCANNER_LINK=1 일 때 이를 읽어 Colocation 정책을 정함.
#
#   스위치: KRAKEN_SCANNER=1(기본) 실행 / 그 밖 = 대기만.
#   tracer 가 꺼져 있으면 읽을 입력이 없음을 주기적으로 알림.
set -u
if [ "${KRAKEN_SCANNER:-1}" != "1" ]; then
  echo "[scanner] KRAKEN_SCANNER=${KRAKEN_SCANNER:-} → 기능 꺼짐(대기만)"
  exec sleep infinity
fi
echo "[scanner] 상주 시작: sock-dir=/var/lib/kraken/socks interval=${KRAKEN_SCAN_INTERVAL_S:-2}s"
exec python3 -u /opt/kraken/controller/scanner/scan_loop.py \
  --sock-dir /var/lib/kraken/socks \
  --interval "${KRAKEN_SCAN_INTERVAL_S:-2}" \
  --log /var/lib/kraken/scan_loop.log
