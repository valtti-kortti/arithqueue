package service

import (
	"sort"
	"sync"
	"time"
)

var (
	StatusFinished = "finished"
	StatusRunning  = "running"
	StatusQueued   = "queued"
)

type Task struct {
	mux              sync.Mutex `json:"-"`
	QueueNumber      int64      `json:"queue_number"`
	Status           string     `json:"status"`
	N                int64      `json:"n"`
	D                float64    `json:"d"`
	N1               float64    `json:"n1"`
	Interval         float64    `json:"i"`
	TTL              float64    `json:"ttl"`
	CurrentIteration int64      `json:"current_iteration"`
	CreatedAt        time.Time  `json:"created_at"`
	StartedAt        time.Time  `json:"started_at"`
	EndedAt          time.Time  `json:"ended_at"`
	Values           []float64  `json:"values"`
}

type Service struct {
	mux        sync.RWMutex
	tasks      map[int64]*Task
	wg         sync.WaitGroup
	nextID     int64
	queue      chan *Task
	maxWorkers int
	stopChan   chan struct{}
}

func NewService(maxWorkers, queueSize, period int) *Service {
	s := &Service{
		maxWorkers: maxWorkers,
		queue:      make(chan *Task, queueSize),
		tasks:      make(map[int64]*Task),
		stopChan:   make(chan struct{}),
	}

	for i := 0; i < s.maxWorkers; i++ {
		s.wg.Add(1)
		go s.worker()
	}

	go s.cleanupLoop(period)
	return s
}
func (s *Service) Stop() {
	close(s.stopChan)
	close(s.queue)
	s.wg.Wait()
}

func (s *Service) GetList() []*Task {
	now := time.Now()

	s.mux.RLock()
	defer s.mux.RUnlock()

	tasks := make([]*Task, 0, len(s.tasks))

	for _, t := range s.tasks {
		t.mux.Lock()

		if t.Status == StatusFinished {
			expire := t.EndedAt.Add(time.Duration(t.TTL * float64(time.Second)))
			if now.After(expire) {
				t.mux.Unlock()
				continue
			}
		}

		copyTask := *t
		if t.Values != nil {
			copyTask.Values = append([]float64(nil), t.Values...)
		}

		t.mux.Unlock()

		tasks = append(tasks, &copyTask)
	}

	sort.Slice(tasks, func(i, j int) bool {
		return tasks[i].QueueNumber < tasks[j].QueueNumber
	})

	return tasks
}

func (s *Service) Process(task *Task) Task {
	s.mux.Lock()
	s.nextID++
	id := s.nextID
	task.QueueNumber = id
	task.CreatedAt = time.Now()
	task.Status = StatusQueued

	s.tasks[id] = task
	s.mux.Unlock()

	copyTask := *task

	s.queue <- task
	return copyTask
}

func (s *Service) worker() {
	defer s.wg.Done()
	for {
		select {
		case <-s.stopChan:
			return
		case task, ok := <-s.queue:
			if !ok {
				return
			}
			s.runTask(task)
		}
	}
}

func (s *Service) runTask(task *Task) {
	task.mux.Lock()
	task.Status = StatusRunning
	task.StartedAt = time.Now()
	task.CurrentIteration = 0
	task.Values = make([]float64, 0, task.N)

	value := task.N1
	task.mux.Unlock()

	interval := time.Duration(task.Interval * float64(time.Second))

	for i := int64(0); i < task.N; i++ {
		task.mux.Lock()
		task.CurrentIteration = i + 1
		task.Values = append(task.Values, value)
		task.mux.Unlock()

		value += task.D

		if i < task.N-1 {
			select {
			case <-s.stopChan:
				task.mux.Lock()
				task.Status = StatusFinished
				task.EndedAt = time.Now()
				task.mux.Unlock()
				return
			case <-time.After(interval):
			}
		}
	}

	task.mux.Lock()
	task.EndedAt = time.Now()
	task.Status = StatusFinished
	task.mux.Unlock()
}

func (s *Service) cleanupLoop(period int) {
	ticker := time.NewTicker(time.Duration(period) * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-s.stopChan:
			return
		case <-ticker.C:
			now := time.Now()

			s.mux.Lock()
			for id, task := range s.tasks {
				if task.Status != StatusFinished {
					continue
				}

				expireAt := task.EndedAt.Add(time.Duration(task.TTL * float64(time.Second)))
				if now.After(expireAt) {
					delete(s.tasks, id)
				}
			}
			s.mux.Unlock()
		}
	}
}
