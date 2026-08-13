# PRISM device-plugin/controller 재현 가능 이미지 (내부 시험 — exp77 실 레시피 복원).
#   ★ device-plugin/deploy/Dockerfile(distroless-static)은 실 빌드본이 아니었다(내부 시험 §4).
#   exp77 레이어 history 해부로 실제 구성 복원: ubuntu22.04 + python + /opt/prism 레이아웃
#   + entrypoint 2종 + 232-빌드 .so. 빌드 입력 전부 git 추적(furiosa_native 115MB 벤더
#   바이너리는 plugin 광고(/dev/rngd discovery)에 불요라 생략 — 내부 시험 A-3 검증).
#
#   빌드(컨텍스트=레포 루트):
#     docker build -f device-plugin/image/Dockerfile -t prism-device-plugin:exp90 .
#     ctr -n k8s.io images import (또는 nerdctl로 k8s.io 네임스페이스에)
#
# ── 버전 고정 (재현성) ──
#   base ubuntu 22.04, go 1.26(go.mod), furiosa-sdk 0.10.2, numpy<2

# Stage 1: Go 바이너리 빌드 (host go=1.18 <  go.mod 1.26.0 → 컨테이너 빌더 필수)
FROM golang:1.26 AS build
WORKDIR /src
COPY device-plugin/go.mod device-plugin/go.sum ./
RUN go mod download
COPY device-plugin/ ./
RUN CGO_ENABLED=0 GOFLAGS=-trimpath go build -o /prism-device-plugin .

# Stage 2: 런타임 (exp77과 동일 레이아웃)
FROM ubuntu:22.04
RUN apt-get update \
 && apt-get install -y --no-install-recommends python3 python3-pip curl netcat-openbsd \
 && rm -rf /var/lib/apt/lists/*
RUN pip3 install --no-cache-dir "furiosa-sdk==0.10.2" "numpy<2"

# /opt/prism 레이아웃 (COPY 순서 = 변경 빈도 낮은 것부터)
COPY --from=build /prism-device-plugin      /opt/prism/prism-device-plugin
COPY device-plugin/image/lib/               /opt/prism/lib/
COPY controller/                            /opt/prism/controller/
COPY shm/                                   /opt/prism/shm/
COPY runtime/npu_proxy/                     /opt/prism/npu_proxy/
COPY lsu/catalog.json                       /opt/prism/catalog.json
COPY device-plugin/image/entrypoint-plugin.sh device-plugin/image/entrypoint-controller.sh /opt/prism/
RUN chmod +x /opt/prism/prism-device-plugin /opt/prism/entrypoint-*.sh

ENV PYTHONPATH=/opt/prism/shm
WORKDIR /opt/prism
ENTRYPOINT ["/opt/prism/entrypoint-plugin.sh"]
