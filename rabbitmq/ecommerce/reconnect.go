package main

import (
	"context"
	"log"
	"sync"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

// Keep retrying even when RabbitMQ is down at application startup.
func (l *lab) reconnect(ctx context.Context, url string) {
	delay := time.Second
	for ctx.Err() == nil {
		connected, err := l.runSession(ctx, url)
		if ctx.Err() != nil {
			return
		}
		if connected {
			delay = time.Second
		}
		log.Printf("RabbitMQ unavailable (%v). Retrying in %s", err, delay)
		select {
		case <-ctx.Done():
			return
		case <-time.After(delay):
			delay = min(2*delay, 8*time.Second)
		}
	}
}

// A connection owns its channels, confirmations and workers. Replace them together.
type session struct {
	ctx     context.Context
	stop    context.CancelCauseFunc
	conn    *amqp.Connection
	workers sync.WaitGroup
}

func (l *lab) runSession(parent context.Context, url string) (bool, error) {
	conn, err := amqp.DialConfig(url, amqp.Config{
		Heartbeat: 5 * time.Second,
		Dial:      amqp.DefaultDial(4 * time.Second),
	})
	if err != nil {
		return false, err
	}
	ctx, stop := context.WithCancelCause(parent)
	s := &session{ctx: ctx, stop: stop, conn: conn}
	defer func() {
		stop(nil)
		conn.CloseDeadline(time.Now().Add(2 * time.Second))
		s.workers.Wait()
	}()

	publish, err := s.newPublisher()
	if err != nil {
		return false, err
	}
	for i := range services {
		if err := l.subscribe(s, i); err != nil {
			return false, err
		}
	}
	if ctx.Err() != nil {
		return false, context.Cause(ctx)
	}

	l.mu.Lock()
	l.publish = publish
	l.mu.Unlock()
	log.Print("RabbitMQ connected. Publisher confirms and three consumers ready.")
	<-ctx.Done()
	l.mu.Lock()
	l.publish = nil
	l.mu.Unlock()
	return true, context.Cause(ctx)
}

// A broker can close an individual channel while the TCP connection stays up.
func (s *session) channel() (*amqp.Channel, error) {
	ch, err := s.conn.Channel()
	if err != nil {
		return nil, err
	}
	closed := ch.NotifyClose(make(chan *amqp.Error, 1))
	cancelled := ch.NotifyCancel(make(chan string, 1))
	go func() {
		select {
		case <-s.ctx.Done():
		case err := <-closed:
			if err != nil {
				s.stop(err)
			} else {
				s.stop(amqp.ErrClosed)
			}
		case <-cancelled:
			s.stop(amqp.ErrClosed)
		}
	}()
	return ch, nil
}
