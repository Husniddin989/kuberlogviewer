package main

import (
	"embed"
	"io/fs"
	"log"
	"net/http"
	"os"

	"k8s.io/client-go/kubernetes"
)

//go:embed static
var staticFiles embed.FS

// clientset may be nil if Kubernetes is unreachable; handlers check for this.
var clientset *kubernetes.Clientset

func main() {
	port := os.Getenv("PORT")
	if port == "" {
		port = "8080"
	}

	var k8sErr error
	clientset, k8sErr = newK8sClient()
	if k8sErr != nil {
		log.Printf("WARNING: Kubernetes client unavailable: %v", k8sErr)
		log.Printf("Server will start but API calls will return errors until kubeconfig is available.")
	}

	mux := http.NewServeMux()

	mux.HandleFunc("/api/namespaces", func(w http.ResponseWriter, r *http.Request) {
		handleNamespaces(clientset, w, r)
	})
	mux.HandleFunc("/api/pods", func(w http.ResponseWriter, r *http.Request) {
		handlePods(clientset, w, r)
	})
	mux.HandleFunc("/api/containers", func(w http.ResponseWriter, r *http.Request) {
		handleContainers(clientset, w, r)
	})
	mux.HandleFunc("/ws/logs", func(w http.ResponseWriter, r *http.Request) {
		handleLogsWS(clientset, w, r)
	})

	staticFS, err := fs.Sub(staticFiles, "static")
	if err != nil {
		log.Fatalf("Failed to create sub filesystem: %v", err)
	}
	mux.Handle("/", http.FileServer(http.FS(staticFS)))

	log.Printf("KuberLogViewer started on :%s", port)
	if err := http.ListenAndServe(":"+port, mux); err != nil {
		log.Fatalf("Server failed: %v", err)
	}
}
