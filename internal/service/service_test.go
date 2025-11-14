package service

import (
	"testing"
	"time"
)

func waitFor(t *testing.T, timeout time.Duration, step time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		if cond() {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("condition not met within %s", timeout)
		}
		time.Sleep(step)
	}
}

func TestProcessAndRunTask_ProgressionValuesAndStatus(t *testing.T) {
	s := NewService(1, 10, 10*time.Millisecond)
	defer s.Stop()

	task := &Task{
		N:        5,
		D:        1,
		N1:       0,
		Interval: 0.01,
		TTL:      1,
	}

	copyTask := s.Process(task)
	if copyTask.Status != StatusQueued {
		t.Fatalf("expected status %q after Process, got %q", StatusQueued, copyTask.Status)
	}
	if copyTask.QueueNumber != 1 {
		t.Fatalf("expected queue_number 1, got %d", copyTask.QueueNumber)
	}

	waitFor(t, time.Second, 10*time.Millisecond, func() bool {
		tasks := s.GetList()
		if len(tasks) != 1 {
			return false
		}
		return tasks[0].Status == StatusFinished
	})

	tasks := s.GetList()
	if len(tasks) != 1 {
		t.Fatalf("expected 1 task, got %d", len(tasks))
	}
	got := tasks[0]

	if got.CurrentIteration != task.N {
		t.Fatalf("expected CurrentIteration %d, got %d", task.N, got.CurrentIteration)
	}

	if len(got.Values) != int(task.N) {
		t.Fatalf("expected %d values, got %d", task.N, len(got.Values))
	}

	expected := task.N1
	for i, v := range got.Values {
		if v != expected {
			t.Fatalf("values[%d] = %v, expected %v", i, v, expected)
		}
		expected += task.D
	}
}

func TestGetList_SortedByQueueNumber(t *testing.T) {
	s := NewService(2, 10, 10*time.Millisecond)
	defer s.Stop()

	// три задачи подряд
	s.Process(&Task{N: 1, D: 1, N1: 0, Interval: 0.001, TTL: 1})
	s.Process(&Task{N: 1, D: 1, N1: 0, Interval: 0.001, TTL: 1})
	s.Process(&Task{N: 1, D: 1, N1: 0, Interval: 0.001, TTL: 1})

	waitFor(t, time.Second, 10*time.Millisecond, func() bool {
		return len(s.GetList()) == 3
	})

	tasks := s.GetList()
	if len(tasks) != 3 {
		t.Fatalf("expected 3 tasks, got %d", len(tasks))
	}

	if tasks[0].QueueNumber != 1 || tasks[1].QueueNumber != 2 || tasks[2].QueueNumber != 3 {
		t.Fatalf("unexpected queue order: %d, %d, %d",
			tasks[0].QueueNumber, tasks[1].QueueNumber, tasks[2].QueueNumber)
	}
}

func TestTTLAndCleanup_RemovesExpiredTasks(t *testing.T) {
	s := NewService(1, 10, 10*time.Millisecond)
	defer s.Stop()

	task := &Task{
		N:        1,
		D:        1,
		N1:       0,
		Interval: 0,
		TTL:      0.1,
	}
	s.Process(task)

	waitFor(t, time.Second, 10*time.Millisecond, func() bool {
		tasks := s.GetList()
		return len(tasks) == 1 && tasks[0].Status == StatusFinished
	})

	waitFor(t, time.Second, 10*time.Millisecond, func() bool {
		tasks := s.GetList()
		return len(tasks) == 0
	})

	s.mux.RLock()
	defer s.mux.RUnlock()
	if len(s.tasks) != 0 {
		t.Fatalf("expected internal tasks map to be empty, got %d", len(s.tasks))
	}
}

func TestProcess_ReturnsCopyNotLinkedToInternalTask(t *testing.T) {
	s := NewService(1, 10, 10*time.Millisecond)
	defer s.Stop()

	task := &Task{
		N:        2,
		D:        1,
		N1:       0,
		Interval: 0.001,
		TTL:      1,
	}

	copyTask := s.Process(task)

	copyTask.Status = "modified"

	tasks := s.GetList()
	if len(tasks) == 0 {

		waitFor(t, time.Second, 10*time.Millisecond, func() bool {
			return len(s.GetList()) > 0
		})
		tasks = s.GetList()
	}

	internal := tasks[0]
	if internal.Status == "modified" {
		t.Fatalf("internal task should not be affected by modifying returned copy")
	}
}

func TestStop_CancelsLongRunningTask(t *testing.T) {
	s := NewService(1, 10, 50*time.Millisecond)

	longTask := &Task{
		N:        1000,
		D:        1,
		N1:       0,
		Interval: 1,
		TTL:      60.0,
	}

	s.Process(longTask)

	time.Sleep(50 * time.Millisecond)

	done := make(chan struct{})
	go func() {
		s.Stop()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("Stop() timed out, likely deadlock or worker didn't exit")
	}
}
