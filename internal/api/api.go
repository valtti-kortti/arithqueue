package api

import (
	"arithqueue/internal/handlers"
	"net/http"
)

type API struct {
	mux *http.ServeMux
}

func NewAPI(h *handlers.Handlers) *API {
	mux := http.NewServeMux()
	
	mux.HandleFunc("/tasks", func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodPost:
			h.CreateTask(w, r)
		case http.MethodGet:
			h.GetList(w, r)
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	})

	return &API{mux: mux}
}

func (a *API) Handler() http.Handler {
	return a.mux
}
