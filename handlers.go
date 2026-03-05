package main

import (
	"bufio"
	"context"
	"encoding/json"
	"log"
	"net/http"
	"strconv"

	"github.com/gorilla/websocket"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
)

var upgrader = websocket.Upgrader{
	ReadBufferSize:  1024,
	WriteBufferSize: 4096,
	CheckOrigin:     func(r *http.Request) bool { return true },
}

func jsonOK(w http.ResponseWriter, data any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Access-Control-Allow-Origin", "*")
	json.NewEncoder(w).Encode(data)
}

func checkClient(cs *kubernetes.Clientset, w http.ResponseWriter) bool {
	if cs == nil {
		http.Error(w, "Kubernetes client not available: check kubeconfig", http.StatusServiceUnavailable)
		return false
	}
	return true
}

// GET /api/namespaces
func handleNamespaces(cs *kubernetes.Clientset, w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if !checkClient(cs, w) {
		return
	}
	list, err := cs.CoreV1().Namespaces().List(r.Context(), metav1.ListOptions{})
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	names := make([]string, len(list.Items))
	for i, ns := range list.Items {
		names[i] = ns.Name
	}
	jsonOK(w, names)
}

// GET /api/pods?namespace=X
func handlePods(cs *kubernetes.Clientset, w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if !checkClient(cs, w) {
		return
	}
	namespace := r.URL.Query().Get("namespace")
	if namespace == "" {
		namespace = "default"
	}
	list, err := cs.CoreV1().Pods(namespace).List(r.Context(), metav1.ListOptions{})
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	type PodInfo struct {
		Name   string `json:"name"`
		Status string `json:"status"`
		Ready  string `json:"ready"`
	}
	pods := make([]PodInfo, len(list.Items))
	for i, pod := range list.Items {
		ready := 0
		for _, cs := range pod.Status.ContainerStatuses {
			if cs.Ready {
				ready++
			}
		}
		pods[i] = PodInfo{
			Name:   pod.Name,
			Status: string(pod.Status.Phase),
			Ready:  strconv.Itoa(ready) + "/" + strconv.Itoa(len(pod.Spec.Containers)),
		}
	}
	jsonOK(w, pods)
}

// GET /api/containers?namespace=X&pod=Y
func handleContainers(cs *kubernetes.Clientset, w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if !checkClient(cs, w) {
		return
	}
	namespace := r.URL.Query().Get("namespace")
	podName := r.URL.Query().Get("pod")
	if namespace == "" || podName == "" {
		http.Error(w, "namespace and pod are required", http.StatusBadRequest)
		return
	}
	pod, err := cs.CoreV1().Pods(namespace).Get(r.Context(), podName, metav1.GetOptions{})
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	type ContainerInfo struct {
		Name   string `json:"name"`
		IsInit bool   `json:"isInit"`
		Image  string `json:"image"`
	}

	var containers []ContainerInfo
	for _, c := range pod.Spec.InitContainers {
		containers = append(containers, ContainerInfo{Name: c.Name, IsInit: true, Image: c.Image})
	}
	for _, c := range pod.Spec.Containers {
		containers = append(containers, ContainerInfo{Name: c.Name, IsInit: false, Image: c.Image})
	}
	jsonOK(w, containers)
}

// WS /ws/logs?namespace=X&pod=Y&container=Z&tail=N&timestamps=true&previous=false
func handleLogsWS(cs *kubernetes.Clientset, w http.ResponseWriter, r *http.Request) {
	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		log.Printf("WebSocket upgrade error: %v", err)
		return
	}
	defer conn.Close()

	if cs == nil {
		sendWS(conn, "error", "Kubernetes client not available: check kubeconfig")
		return
	}

	q := r.URL.Query()
	namespace := q.Get("namespace")
	podName := q.Get("pod")
	container := q.Get("container")
	tailStr := q.Get("tail")
	timestamps := q.Get("timestamps") == "true"
	previous := q.Get("previous") == "true"

	var tailLines *int64
	if tailStr != "" {
		n, err := strconv.ParseInt(tailStr, 10, 64)
		if err == nil && n > 0 {
			tailLines = &n
		}
	}

	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()

	// Detect client disconnect
	go func() {
		for {
			if _, _, err := conn.ReadMessage(); err != nil {
				cancel()
				return
			}
		}
	}()

	opts := &corev1.PodLogOptions{
		Container:  container,
		Follow:     true,
		Timestamps: timestamps,
		TailLines:  tailLines,
		Previous:   previous,
	}

	req := cs.CoreV1().Pods(namespace).GetLogs(podName, opts)
	stream, err := req.Stream(ctx)
	if err != nil {
		sendWS(conn, "error", err.Error())
		return
	}
	defer stream.Close()

	sendWS(conn, "connected", "")

	scanner := bufio.NewScanner(stream)
	buf := make([]byte, 2*1024*1024)
	scanner.Buffer(buf, cap(buf))

	for scanner.Scan() {
		select {
		case <-ctx.Done():
			return
		default:
		}
		line := scanner.Text()
		msg, _ := json.Marshal(map[string]string{"type": "log", "line": line})
		if err := conn.WriteMessage(websocket.TextMessage, msg); err != nil {
			return
		}
	}

	if err := scanner.Err(); err != nil && ctx.Err() == nil {
		sendWS(conn, "error", err.Error())
		return
	}

	sendWS(conn, "eof", "")
}

func sendWS(conn *websocket.Conn, msgType, message string) {
	msg, _ := json.Marshal(map[string]string{"type": msgType, "message": message})
	conn.WriteMessage(websocket.TextMessage, msg)
}