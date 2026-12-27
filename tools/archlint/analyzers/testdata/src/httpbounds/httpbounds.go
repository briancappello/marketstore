package httpbounds

import (
	"net/http"
	"time"
)

func badClient() *http.Client {
	return &http.Client{} // want "zero-value http.Client"
}

func goodClient() *http.Client {
	return &http.Client{Timeout: 30 * time.Second}
}

func badServer(h http.Handler) *http.Server {
	return &http.Server{Handler: h} // want "http.Server literal omits ReadHeaderTimeout"
}

func goodServer(h http.Handler) *http.Server {
	return &http.Server{Handler: h, ReadHeaderTimeout: 10 * time.Second}
}
