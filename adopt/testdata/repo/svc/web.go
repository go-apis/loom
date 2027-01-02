package svc

import (
	"net/http"
	"net/url"
)

// allowApp answers CORS by hand, for the preflight and for the request.
func allowApp(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodOptions {
			w.Header().Set("Access-Control-Allow-Origin", "https://app.example.com")
			return
		}
		next.ServeHTTP(w, r)
	})
}

// allowAll holds the header in a variable.
func allowAll(w http.ResponseWriter) {
	var h = w.Header()
	h.Add("access-control-allow-origin", "*")
}

// askApp reads the header of another service's answer, and sets it where it is
// no answer.
func askApp(h http.Header, r *http.Request, form url.Values) string {
	r.Header.Set("Access-Control-Allow-Origin", "x")
	form.Set("Access-Control-Allow-Origin", "x")
	return h.Get("Access-Control-Allow-Origin")
}
