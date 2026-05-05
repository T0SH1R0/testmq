package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"path"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

const queueLimit = 100

// Broker - структура для хранения очередей сообщений
type Broker struct {
	muRead  sync.Mutex
	muWrite sync.Mutex
	queues  map[string]*[]string
}

// NewBroker - конструктор брокера
func NewBroker() *Broker {
	b := new(Broker)
	b.queues = make(map[string]*[]string, queueLimit)
	return b
}

// isQueueFull - функция для проверки заполненности определенной очереди
func (b *Broker) isQueueFull(queueName string) bool {
	if _, ok := b.queues[queueName]; ok {
		return len(*b.queues[queueName]) == queueLimit
	}
	return false
}

// PutMessage - функция брокера для добавления сообщения в указаную очередь
func (b *Broker) PutMessage(queueName, msg string) {
	b.muWrite.Lock()
	defer b.muWrite.Unlock()
	if _, ok := b.queues[queueName]; !ok {
		b.queues[queueName] = new([]string)
	}
	*b.queues[queueName] = append(*b.queues[queueName], msg)
}

// GetMessage - функция брокера для получения сообщения из указанной очереди
func (b *Broker) GetMessage(ctx context.Context, queueName string) (string, error) {
	b.muRead.Lock()
	defer b.muRead.Unlock()
	for {
		select {
		case <-ctx.Done():
			return "", ctx.Err()
		default:
			if _, ok := b.queues[queueName]; ok {
				if len(*b.queues[queueName]) > 0 {
					msg := (*b.queues[queueName])[0]
					*b.queues[queueName] = (*b.queues[queueName])[1:]
					return msg, nil
				}
			}
		}
	}
}

// main - основной цикл
func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	slog.SetDefault(logger)

	flagPort := flag.Int("port", 49152, "Service port")
	flag.Parse()

	if !(*flagPort > 49152 || *flagPort < 65535) {
		slog.Error("Please select port in range from 49152 to 65535")
		os.Exit(1)
	}

	chServerError := make(chan error, 1)
	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	broker := NewBroker()

	http.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "PUT" && r.Method != "GET" {
			http.NotFound(w, r)
			return
		}
		params := r.URL.Query()
		queueName := strings.TrimPrefix(path.Clean(r.URL.Path), "/")
		if r.Method == "GET" {
			timeOut := 0
			if params.Has("timeout") {
				timeOutTemp, errAtoi := strconv.Atoi(params.Get("timeout"))
				if errAtoi != nil {
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				timeOut = timeOutTemp
			}
			ctxRequest, cancelRequestCTX := context.WithTimeout(context.Background(), time.Duration(timeOut)*time.Second)
			defer cancelRequestCTX() // Release resources

			result, getErr := broker.GetMessage(ctxRequest, queueName)
			if getErr != nil {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.Write([]byte(result))
		} else {
			if broker.isQueueFull(queueName) {
				w.WriteHeader(http.StatusTooManyRequests)
				return
			}
			if !params.Has("v") {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			val := params.Get("v")
			if val == "" {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			broker.PutMessage(queueName, val)
		}
	})

	go func() {
		chServerError <- http.ListenAndServe(fmt.Sprintf(":%v", *flagPort), nil)
	}()
	slog.Info("Server started", "port", *flagPort)

	select {
	case <-ctx.Done():
		slog.Info("Received shutdown signal")
		cancel()
	case err := <-chServerError:
		if err != nil {
			slog.Error(err.Error())
			os.Exit(1)
		}
		break
	}
}
