package dto

import "arithqueue/internal/service"

type Request struct {
	N   int64   `json:"n"`
	D   float64 `json:"d"`
	N1  float64 `json:"n1"`
	I   float64 `json:"i"`
	TTL float64 `json:"ttl"`
}

type ResponseList struct {
	NumberOfTasks int64           `json:"number_of_tasks"`
	Tasks         []*service.Task `json:"tasks"`
}
