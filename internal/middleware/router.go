package middleware

import "net/http"

// Router registers handlers. *http.ServeMux is one.
type Router interface {
	Handle(pattern string, handler http.Handler)
	HandleFunc(pattern string, handler func(http.ResponseWriter, *http.Request))
}

// Protect returns a Router that wraps every handler registered on it with wrap,
// such as an Auth check. The wrapper runs after the mux has matched the route,
// so metrics and access logs still see the route of a rejected request.
func Protect(mux Router, wrap func(http.Handler) http.Handler) Router {
	return protected{mux: mux, wrap: wrap}
}

type protected struct {
	mux  Router
	wrap func(http.Handler) http.Handler
}

func (p protected) Handle(pattern string, handler http.Handler) {
	p.mux.Handle(pattern, p.wrap(handler))
}

func (p protected) HandleFunc(pattern string, handler func(http.ResponseWriter, *http.Request)) {
	p.mux.Handle(pattern, p.wrap(http.HandlerFunc(handler)))
}
