package svc

import "net/http"

// halfWritten parses and does not compile.
func halfWritten(w http.ResponseWriter) {
	h := 1, w.Header()
	var v = 1, w.Header()
	_, _ = h, v
}
