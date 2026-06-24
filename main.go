package main

import (
	"flag"
	"log"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"
)

type queue struct {
	mu      sync.Mutex
	msgs    []string
	waiters []chan string
}

func (q *queue) put(msg string) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if len(q.waiters) > 0 {
		ch := q.waiters[0]
		q.waiters = q.waiters[1:]
		ch <- msg // канал буферизирован (cap 1), отправка не блокирует
		return
	}
	q.msgs = append(q.msgs, msg)
}

// get возвращает (msg, true) сразу, если сообщение есть, иначе встаёт в очередь
// ожидания и блокируется до прихода сообщения или таймаута. При таймауте — ("", false).
func (q *queue) get(timeout int) (string, bool) {
	q.mu.Lock()
	if len(q.msgs) > 0 {
		msg := q.msgs[0]
		q.msgs = q.msgs[1:]
		q.mu.Unlock()
		return msg, true
	}
	if timeout <= 0 {
		q.mu.Unlock()
		return "", false
	}
	ch := make(chan string, 1)
	q.waiters = append(q.waiters, ch)
	q.mu.Unlock()

	select {
	case msg := <-ch:
		return msg, true
	case <-time.After(time.Duration(timeout) * time.Second):
		// Сработал таймаут: проверяем, остались ли мы ещё в очереди ожидания
		// (не выбрал ли нас параллельный PUT). Если нас уже сняли — сообщение в ch.
		q.mu.Lock()
		removed := q.removeWaiter(ch)
		q.mu.Unlock()
		if !removed {
			// Параллельный PUT успел отправить в ch; забираем и отдаём.
			return <-ch, true
		}
		return "", false
	}
}

// removeWaiter удаляет ch из q.waiters по идентичности канала. Возвращает true,
// если канал найден. Вызывать только при захваченном q.mu.
func (q *queue) removeWaiter(ch chan string) bool {
	for i, w := range q.waiters {
		if w == ch {
			q.waiters = append(q.waiters[:i], q.waiters[i+1:]...)
			return true
		}
	}
	return false
}

type broker struct {
	mu     sync.Mutex
	queues map[string]*queue
}

func newBroker() *broker {
	return &broker{queues: make(map[string]*queue)}
}

func (b *broker) getQueue(name string) *queue {
	b.mu.Lock()
	defer b.mu.Unlock()
	q := b.queues[name]
	if q == nil {
		q = &queue{}
		b.queues[name] = q
	}
	return q
}

func (b *broker) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	name := strings.TrimPrefix(r.URL.Path, "/")
	q := b.getQueue(name)

	switch r.Method {
	case http.MethodPut:
		if !r.URL.Query().Has("v") {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		q.put(r.URL.Query().Get("v"))
		w.WriteHeader(http.StatusOK)

	case http.MethodGet:
		timeout, _ := strconv.Atoi(r.URL.Query().Get("timeout"))
		msg, ok := q.get(timeout)
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.WriteHeader(http.StatusOK)
		w.Write([]byte(msg)) //nolint:errcheck

	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

func main() {
	port := flag.String("port", "8080", "port to listen on")
	flag.Parse()
	b := newBroker()
	log.Fatal(http.ListenAndServe(":"+*port, b))
}
