package main

import (
	"context"
	"encoding/json"
	stderrors "errors"
	"fmt"
	"log"
	"os"
	"sort"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
)

const (
	// kubeletCheckpointPath is the kubelet internal checkpoint that maps
	// pod UIDs to allocated device IDs for each resource.
	kubeletCheckpointPath = "/var/lib/kubelet/device-plugins/kubelet_internal_checkpoint"
)

// checkpointData is the subset of the kubelet checkpoint we need.
// Schema reference: k8s.io/kubernetes/pkg/kubelet/cm/devicemanager/checkpoint/checkpoint.go
type checkpointData struct {
	Data struct {
		PodDeviceEntries []podDeviceEntry `json:"PodDeviceEntries"`
	} `json:"Data"`
}

type podDeviceEntry struct {
	PodUID        string              `json:"PodUID"`
	ContainerName string              `json:"ContainerName"`
	ResourceName  string              `json:"ResourceName"`
	// DeviceIDs is keyed by NUMA node index (e.g. "-1" means no affinity).
	// Each value is the list of device IDs allocated to that NUMA node.
	DeviceIDs     map[string][]string `json:"DeviceIDs"`
}

// allDeviceIDs flattens the NUMA-keyed map into a single slice.
func (e *podDeviceEntry) allDeviceIDs() []string {
	var ids []string
	for _, devs := range e.DeviceIDs {
		ids = append(ids, devs...)
	}
	return ids
}

// PodWatcher watches the kubelet checkpoint and K8s Pod events to detect
// when a pod using our resource has terminated, then calls the controller
// to deregister the associated tenant slice.
type PodWatcher struct {
	resourceName string
	controller   *ControllerClient
	// isRegistered/forget: plugin 의 allocations 조회 콜백 (내부 시험 —
	// 등록에 실제 사용된 canonical ID 로만 deregister). nil 이면 폴백 경로.
	isRegistered func(string) bool
	forget       func(string)
	k8sClient    kubernetes.Interface

	// podToDevices maps podUID → set of deviceIDs allocated to that pod
	podToDevices   map[string][]string
	podToDevicesMu sync.Mutex

	// NPU 모델 슬롯 추적 (내부 시험): checkpoint 의 ResourceName 으로 식별 —
	// 디바이스 노드가 없어도 슬롯 ID 가 checkpoint 에 남으므로 GPU 와 동일
	// 메커니즘으로 소멸 감지가 가능하다 (Phase 0-3 확인).
	npuResource   string       // 예: keti.io/npu-resnet50 ("" = 비활성, 첫 모델)
	npuCleanup    func(string) // canonical 슬롯 테넌트 정리 콜백 (첫 모델)
	// 내부 시험 다중 모델: 리소스명 → 정리 콜백. 슬롯 ID 접두가 PE·모델을 담아
	// 유일하므로 podToNpuSlots 는 모델 구분 없이 공유해도 충돌하지 않는다.
	npuCleanups   map[string]func(string)
	podToNpuSlots map[string][]string
	// podToNpuRes: podUID → 그 파드가 쓴 NPU 모델 리소스명 (정리 콜백 선택용)
	podToNpuRes map[string]string

	stopCh chan struct{}
}

// NewPodWatcher builds a PodWatcher.  kubeconfig may be empty for in-cluster auth.
func NewPodWatcher(resourceName string, ctrl *ControllerClient, kubeconfig string) (*PodWatcher, error) {
	cfg, err := buildRestConfig(kubeconfig)
	if err != nil {
		return nil, fmt.Errorf("kubeconfig 빌드 실패: %w", err)
	}

	client, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		return nil, fmt.Errorf("K8s 클라이언트 생성 실패: %w", err)
	}

	return &PodWatcher{
		resourceName: resourceName,
		controller:   ctrl,
		k8sClient:    client,
		podToDevices:  make(map[string][]string),
		podToNpuSlots: make(map[string][]string),
		podToNpuRes:   make(map[string]string),
		npuCleanups:   make(map[string]func(string)),
		stopCh:        make(chan struct{}),
	}, nil
}

// Start launches the checkpoint reader and the K8s pod event watcher in separate goroutines.
func (w *PodWatcher) Start() {
	go w.runCheckpointSync()
	go w.runPodEventWatch()
}

// Stop signals both goroutines to exit.
func (w *PodWatcher) Stop() {
	close(w.stopCh)
}

// runCheckpointSync periodically re-reads the kubelet checkpoint to refresh
// the podUID → deviceIDs mapping.  The checkpoint is the authoritative source
// for which pod was assigned which physical device slice.
func (w *PodWatcher) runCheckpointSync() {
	ticker := time.NewTicker(15 * time.Second)
	defer ticker.Stop()

	// Run once immediately on start.
	w.syncCheckpoint()

	for {
		select {
		case <-w.stopCh:
			return
		case <-ticker.C:
			w.syncCheckpoint()
		}
	}
}

func (w *PodWatcher) syncCheckpoint() {
	raw, err := os.ReadFile(kubeletCheckpointPath)
	if err != nil {
		// Non-fatal: checkpoint may not exist yet.
		return
	}

	var cp checkpointData
	if err := json.Unmarshal(raw, &cp); err != nil {
		log.Printf("[watcher] checkpoint 파싱 실패: %v", err)
		return
	}

	w.podToDevicesMu.Lock()
	defer w.podToDevicesMu.Unlock()

	// Rebuild from checkpoint (only entries for our resources).
	fresh := make(map[string][]string)
	freshNpu := make(map[string][]string)
	freshNpuRes := make(map[string]string)
	for _, entry := range cp.Data.PodDeviceEntries {
		if entry.ResourceName == w.resourceName {
			fresh[entry.PodUID] = append(fresh[entry.PodUID], entry.allDeviceIDs()...)
			continue
		}
		// 내부 시험: 등록된 NPU 모델 리소스 전부 추적 (단일 모델이면 종전과 동일).
		if w.npuResourceTracked(entry.ResourceName) {
			freshNpu[entry.PodUID] = append(freshNpu[entry.PodUID],
				entry.allDeviceIDs()...)
			freshNpuRes[entry.PodUID] = entry.ResourceName
		}
	}
	w.podToDevices = fresh
	w.podToNpuSlots = freshNpu
	w.podToNpuRes = freshNpuRes
}

// runPodEventWatch uses a K8s Watch to detect pod phase changes.
// When a pod reaches Succeeded or Failed it calls deregisterForPod().
func (w *PodWatcher) runPodEventWatch() {
	for {
		select {
		case <-w.stopCh:
			return
		default:
		}

		if err := w.watchOnce(); err != nil {
			log.Printf("[watcher] pod watch 오류: %v — 5초 후 재시도", err)
			select {
			case <-w.stopCh:
				return
			case <-time.After(5 * time.Second):
			}
		}
	}
}

func (w *PodWatcher) watchOnce() error {
	// 노드 자격증명(system:node:*)은 spec.nodeName 셀렉터 없는 클러스터 전역
	// watch 를 거부한다 (NodeAuthorizer). NODE_NAME 이 있으면 자기 노드로 한정.
	opts := metav1.ListOptions{Watch: true}
	if n := os.Getenv("NODE_NAME"); n != "" {
		opts.FieldSelector = "spec.nodeName=" + n
	}
	watcher, err := w.k8sClient.CoreV1().Pods("").Watch(
		context.Background(), opts)
	if err != nil {
		return fmt.Errorf("Watch 시작 실패: %w", err)
	}
	defer watcher.Stop()

	for {
		select {
		case <-w.stopCh:
			return nil
		case event, ok := <-watcher.ResultChan():
			if !ok {
				return fmt.Errorf("watch channel 닫힘")
			}
			if event.Type != watch.Modified && event.Type != watch.Deleted {
				continue
			}
			pod, ok := event.Object.(*corev1.Pod)
			if !ok {
				continue
			}
			if isPodTerminated(pod) {
				w.deregisterForPod(pod)
			}
		}
	}
}

// isPodTerminated returns true when a pod has reached a terminal phase
// and all containers have exited.
func isPodTerminated(pod *corev1.Pod) bool {
	if pod.Status.Phase == corev1.PodSucceeded ||
		pod.Status.Phase == corev1.PodFailed {
		return true
	}
	// Catch pods deleted while still running (DeletionTimestamp set, no containers left running).
	if pod.DeletionTimestamp != nil {
		for _, cs := range pod.Status.ContainerStatuses {
			if cs.State.Running != nil {
				return false
			}
		}
		return true
	}
	return false
}

// SetRegistryLookup wires the plugin's allocation map into the watcher so
// deregisterForPod can target only canonical(등록된) IDs (내부 시험 근본 수정).
func (w *PodWatcher) SetRegistryLookup(isRegistered func(string) bool,
	forget func(string)) {
	w.isRegistered = isRegistered
	w.forget = forget
}

// SetNPUWatch enables NPU model-slot tracking (내부 시험).
// cleanup 은 canonical 슬롯 ID 1건만 받는다 (내부 시험 위생 — N-1 노이즈 금지).
// 내부 시험: 다중 모델 — 모델별로 반복 호출하면 리소스별 정리 콜백이 누적된다
// (npuResource/npuCleanup 단일 필드는 첫 호출 값으로 유지 = 하위호환).
func (w *PodWatcher) SetNPUWatch(resource string, cleanup func(string)) {
	if w.npuCleanups == nil {
		w.npuCleanups = make(map[string]func(string))
	}
	w.npuCleanups[resource] = cleanup
	if w.npuResource == "" {
		w.npuResource = resource
		w.npuCleanup = cleanup
	}
}

// npuResourceTracked reports whether the checkpoint entry belongs to any
// registered NPU model resource (내부 시험 다중 모델).
func (w *PodWatcher) npuResourceTracked(resource string) bool {
	if resource == "" {
		return false
	}
	if _, ok := w.npuCleanups[resource]; ok {
		return true
	}
	return resource == w.npuResource && w.npuResource != ""
}

// deregisterForPod looks up the device IDs assigned to the pod in the
// checkpoint and calls the controller to free each slice.
func (w *PodWatcher) deregisterForPod(pod *corev1.Pod) {
	// NPU 모델 슬롯 정리 (내부 시험) — canonical(정렬 최솟값) 1건만.
	w.podToDevicesMu.Lock()
	slots, hasNpu := w.podToNpuSlots[string(pod.UID)]
	npuRes := w.podToNpuRes[string(pod.UID)]
	if hasNpu {
		delete(w.podToNpuSlots, string(pod.UID))
		delete(w.podToNpuRes, string(pod.UID))
	}
	w.podToDevicesMu.Unlock()
	if hasNpu && len(slots) > 0 {
		// 내부 시험: 그 파드가 쓴 모델 리소스의 콜백으로 라우팅 (미상이면 첫 모델).
		cleanup := w.npuCleanup
		if cb, ok := w.npuCleanups[npuRes]; ok && cb != nil {
			cleanup = cb
		}
		if cleanup != nil {
			sort.Strings(slots)
			log.Printf("[watcher] NPU 슬롯 정리: pod=%s/%s tenant=%s resource=%s (슬롯 %d개)",
				pod.Namespace, pod.Name, slots[0], npuRes, len(slots))
			cleanup(slots[0])
		}
	}

	w.podToDevicesMu.Lock()
	devices, ok := w.podToDevices[string(pod.UID)]
	if !ok {
		w.podToDevicesMu.Unlock()
		return
	}
	// Remove from local map so we don't deregister twice.
	delete(w.podToDevices, string(pod.UID))
	w.podToDevicesMu.Unlock()

	// 내부 시험 근본 수정: LSU 모드는 파드당 N개 device ID 중 1개(canonical)만
	// 등록된다. plugin allocations 조회로 그 ID만 선별 — N-1건의 404 시도
	// (내부 시험 의 88건 노이즈)를 원천 제거. plugin 재시작 등으로 조회가 비면
	// 전체 ID 폴백하되, 404(ErrTenantNotFound)는 정상 흐름으로 조용히 처리.
	targets := devices
	fallback := true
	if w.isRegistered != nil {
		var reg []string
		for _, id := range devices {
			if w.isRegistered(id) {
				reg = append(reg, id)
			}
		}
		if len(reg) > 0 {
			targets = reg
			fallback = false
		} else {
			log.Printf("[watcher] 등록 조회 0건 (pod=%s) — 전체 %d개 ID 폴백",
				pod.Name, len(devices))
		}
	}
	for _, deviceID := range targets {
		err := w.controller.DeregisterByTenantID(deviceID)
		switch {
		case err == nil:
			if w.forget != nil {
				w.forget(deviceID)
			}
			log.Printf("[watcher] deregister 완료: pod=%s/%s device=%s",
				pod.Namespace, pod.Name, deviceID)
		case stderrors.Is(err, ErrTenantNotFound):
			if !fallback {
				// 선별 경로에서의 404 는 비정상 — 남긴다 (조용한 실패 금지)
				log.Printf("[watcher] deregister 404 (선별 경로 — 조사 필요) "+
					"pod=%s device=%s", pod.Name, deviceID)
			}
			// 폴백 경로의 404 는 정상 (canonical 아님) — 무로그
		default:
			log.Printf("[watcher] deregister 실패 (pod=%s device=%s): %v",
				pod.Name, deviceID, err)
		}
	}
}

// LivePodUIDs lists non-terminated pods on this node (내부 시험 — 복원 필터).
func (w *PodWatcher) LivePodUIDs() map[string]bool {
	opts := metav1.ListOptions{}
	if n := os.Getenv("NODE_NAME"); n != "" {
		opts.FieldSelector = "spec.nodeName=" + n
	}
	pods, err := w.k8sClient.CoreV1().Pods("").List(context.Background(), opts)
	if err != nil {
		log.Printf("[watcher] LivePodUIDs 실패: %v — 필터 없이 진행", err)
		return nil
	}
	out := make(map[string]bool, len(pods.Items))
	for i := range pods.Items {
		if !isPodTerminated(&pods.Items[i]) {
			out[string(pods.Items[i].UID)] = true
		}
	}
	return out
}

// buildRestConfig creates a *rest.Config from kubeconfig path or in-cluster env.
func buildRestConfig(kubeconfig string) (*rest.Config, error) {
	if kubeconfig != "" {
		return clientcmd.BuildConfigFromFlags("", kubeconfig)
	}
	// In-cluster (ServiceAccount token).
	cfg, err := rest.InClusterConfig()
	if err != nil {
		// Fallback: look for KUBECONFIG env var.
		if kc := os.Getenv("KUBECONFIG"); kc != "" {
			return clientcmd.BuildConfigFromFlags("", kc)
		}
		return nil, err
	}
	return cfg, nil
}
