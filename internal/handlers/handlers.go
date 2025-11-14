package handlers

import (
	"arithqueue/internal/dto"
	"arithqueue/internal/service"
	"encoding/json"
	"log"
	"net/http"
)

type Service interface {
	GetList() []*service.Task
	Process(task *service.Task) service.Task
}

type Handlers struct {
	srv Service
}

func NewHandlers(srv Service) *Handlers {
	return &Handlers{srv: srv}
}
func (h *Handlers) GetList(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}

	tasks := h.srv.GetList()

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(dto.ResponseList{
		NumberOfTasks: int64(len(tasks)),
		Tasks:         tasks,
	})
}

func (h *Handlers) CreateTask(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}

	req := dto.Request{}

	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		w.WriteHeader(http.StatusBadRequest)
	}
	defer r.Body.Close()

	task := &service.Task{
		N:        req.N,
		D:        req.D,
		N1:       req.N1,
		Interval: req.I,
		TTL:      req.TTL,
	}
	log.Println(req.I)

	resp := h.srv.Process(task)

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(resp)
}
