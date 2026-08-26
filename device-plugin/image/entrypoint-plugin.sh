#!/bin/bash
# KRAKEN device-plugin 컨테이너 엔트리포인트 (내부 시험)
#
# Allocate 는 --bless-so / --bless-sock-dir 경로를 "호스트 경로 그대로" 워크로드
# 파드에 hostPath 마운트한다 (plugin.go). 따라서 이미지에 담긴 .so 를 기동 시
# hostPath 볼륨(/var/lib/kraken)으로 복사해 호스트에 실존시킨다 — 노드 상태가
# 이미지에서 파생되는 구조 (호스트 수동 배치 불필요).
set -e

mkdir -p /var/lib/kraken/lib /var/lib/kraken/socks
cp -f /opt/kraken/lib/libbless.so   /var/lib/kraken/lib/libbless.so
cp -f /opt/kraken/lib/gating_lib.so /var/lib/kraken/lib/gating_lib.so
echo "[entrypoint-plugin] hostPath 배치 완료: $(md5sum /var/lib/kraken/lib/*.so | awk '{print $1" "$2}' | tr '\n' ' ')"

# controller 사이드카 대기 (기동 순서 비결정 대비, 최대 60s)
for i in $(seq 1 60); do
  curl -s --max-time 1 http://127.0.0.1:8090/status > /dev/null && break
  sleep 1
done
curl -s --max-time 1 http://127.0.0.1:8090/status > /dev/null \
  && echo "[entrypoint-plugin] controller OK" \
  || echo "[entrypoint-plugin] 경고: controller 8090 무응답 — plugin 은 계속 기동"

exec /opt/kraken/kraken-device-plugin "$@"
