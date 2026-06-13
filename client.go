package asr

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"sync"
	"time"

	"online_asr_go/sami"

	"github.com/gorilla/websocket"
)

type ResponseType int

const (
	RespTaskStarted    ResponseType = iota
	RespSessionStarted
	RespSessionFinished
	RespInterimResult
	RespFinalResult
	RespHeartbeat
	RespError
)

type ASRResult struct {
	Type    ResponseType
	Text    string
	IsFinal bool
	Error   string
}

type Client struct {
	cfg       *Config
	conn      *websocket.Conn
	mu        sync.Mutex
	taskID    string
	resultCh  chan ASRResult
	closeOnce sync.Once
	done      chan struct{}
}

func NewClient(cfg *Config) *Client {
	return &Client{
		cfg:      cfg,
		resultCh: make(chan ASRResult, 100),
		done:     make(chan struct{}),
	}
}

func uuid() string {
	b := make([]byte, 16)
	rand.Read(b)
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	return fmt.Sprintf("%08x-%04x-%04x-%04x-%012x",
		b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}

func (c *Client) EnsureConnected(ctx context.Context) error {
	c.mu.Lock()
	if c.conn != nil {
		c.mu.Unlock()
		return nil // already connected
	}
	c.mu.Unlock()
	return c.Connect(ctx)
}

func (c *Client) Connect(ctx context.Context) error {
	wsURL := c.cfg.WsURL()
	log.Printf("[CONNECT] %s", wsURL)

	dialer := &websocket.Dialer{
		HandshakeTimeout: time.Duration(c.cfg.ConnectTimeout) * time.Second,
	}

	hdrs := c.cfg.Headers()
	httpHeader := http.Header{}
	for k, v := range hdrs {
		httpHeader.Set(k, v)
	}

	conn, _, err := dialer.DialContext(ctx, wsURL, httpHeader)
	if err != nil {
		return fmt.Errorf("dial: %w", err)
	}
	c.conn = conn

	go c.readLoop()
	return nil
}

func (c *Client) readLoop() {
	defer func() {
		if r := recover(); r != nil {
			log.Printf("[RECOVER] readLoop: %v", r)
		}
	}()
	for {
		_, msg, err := c.conn.ReadMessage()
		if err != nil {
			select {
			case <-c.done:
				return
			default:
			}
			log.Printf("[CONN] Connection lost: %v", err)
			c.mu.Lock()
			c.conn = nil
			c.mu.Unlock()
			c.pushResult(ASRResult{Type: RespError, Error: fmt.Sprintf("connection lost: %v", err)})
			return
		}
		c.handleMessage(msg)
	}
}

func (c *Client) pushResult(r ASRResult) {
	select {
	case c.resultCh <- r:
	default:
		log.Printf("[WARN] result channel full, dropping: %+v", r)
	}
}

func (c *Client) handleMessage(raw []byte) {
	fr, err := sami.Decode(raw)
	if err != nil {
		log.Printf("[DECODE ERROR] %v", err)
		return
	}

	switch fr.Event {
	case "TaskStarted":
		log.Printf("[TASK] Started: task=%s", fr.RequestID)
		c.pushResult(ASRResult{Type: RespTaskStarted})

	case "SessionStarted":
		log.Printf("[SESSION] Started")
		c.pushResult(ASRResult{Type: RespSessionStarted})

	case "SessionFinished":
		log.Printf("[SESSION] Finished")
		c.pushResult(ASRResult{Type: RespSessionFinished})

	case "TaskFailed", "SessionFailed":
		msg := fmt.Sprintf("server error: %s (%s)", fr.Event, fr.StatusText)
		log.Printf("[ERROR] %s", msg)
		c.pushResult(ASRResult{Type: RespError, Error: msg})

	default:
		if fr.PayloadJSON == "" {
			return
		}

		var resp struct {
			Results []struct {
				Text      string `json:"text"`
				IsInterim bool   `json:"is_interim"`
			} `json:"results"`
			Extra struct {
				PacketNumber int  `json:"packet_number"`
				VADStart     bool `json:"vad_start"`
			} `json:"extra"`
		}
		if err := json.Unmarshal([]byte(fr.PayloadJSON), &resp); err != nil {
			log.Printf("[PARSE ERROR] %v: %s", err, fr.PayloadJSON[:min(200, len(fr.PayloadJSON))])
			return
		}

		if resp.Results == nil {
			return
		}

		for _, r := range resp.Results {
			isFinal := !r.IsInterim
			if isFinal {
				log.Printf("[FINAL] %s", r.Text)
				c.pushResult(ASRResult{Type: RespFinalResult, Text: r.Text, IsFinal: true})
			} else {
				log.Printf("[INTERIM] %s", r.Text)
				c.pushResult(ASRResult{Type: RespInterimResult, Text: r.Text, IsFinal: false})
			}
		}
	}
}

func (c *Client) sendBinary(data []byte) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.conn.WriteMessage(websocket.BinaryMessage, data)
}

func (c *Client) waitForResult(ctx context.Context, expected ResponseType, timeout time.Duration) (ASRResult, error) {
	timer := time.NewTimer(timeout)
	defer timer.Stop()

	for {
		select {
		case <-ctx.Done():
			return ASRResult{}, ctx.Err()
		case <-timer.C:
			return ASRResult{}, fmt.Errorf("timeout waiting for %v", expected)
		case r := <-c.resultCh:
			if r.Type == expected {
				return r, nil
			}
			if r.Type == RespError {
				return r, fmt.Errorf(r.Error)
			}
			if r.Type == RespInterimResult || r.Type == RespHeartbeat {
				continue
			}
			return r, nil
		}
	}
}

func (c *Client) StartSession(ctx context.Context) error {
	if err := c.EnsureConnected(ctx); err != nil {
		return err
	}

	c.taskID = uuid()
	log.Printf("[TASK] taskID=%s", c.taskID)

	if err := c.sendBinary(sami.EncodeStartTask(c.cfg.Token, c.taskID)); err != nil {
		return fmt.Errorf("send StartTask: %w", err)
	}
	if _, err := c.waitForResult(ctx, RespTaskStarted, 10*time.Second); err != nil {
		return fmt.Errorf("StartTask: %w", err)
	}

	sessionJSON := c.cfg.SessionConfigJSON()
	if err := c.sendBinary(sami.EncodeStartSession(c.cfg.Token, c.taskID, []byte(sessionJSON))); err != nil {
		return fmt.Errorf("send StartSession: %w", err)
	}
	if _, err := c.waitForResult(ctx, RespSessionStarted, 10*time.Second); err != nil {
		return fmt.Errorf("StartSession: %w", err)
	}

	log.Printf("[READY] Session ready, start speaking...")
	return nil
}

func (c *Client) SendOpusFrame(frameData []byte, frameState int, timestampMS int64) error {
	msg := sami.EncodeTaskRequest(c.taskID, timestampMS, frameState, frameData)
	return c.sendBinary(msg)
}

func (c *Client) FinishSession(ctx context.Context) (string, error) {
	log.Printf("[FINISH] Sending FinishSession...")
	if err := c.sendBinary(sami.EncodeFinishSession(c.cfg.Token, c.taskID)); err != nil {
		return "", fmt.Errorf("send FinishSession: %w", err)
	}
	c.taskID = ""

	var finalTexts []string
	timeout := time.After(15 * time.Second)
	for {
		select {
		case <-ctx.Done():
			return concatTexts(finalTexts), ctx.Err()
		case <-timeout:
			return concatTexts(finalTexts), nil
		case r := <-c.resultCh:
			switch r.Type {
			case RespFinalResult:
				finalTexts = append(finalTexts, r.Text)
			case RespSessionFinished:
				return concatTexts(finalTexts), nil
			case RespError:
				return concatTexts(finalTexts), fmt.Errorf(r.Error)
			}
		}
	}
}

func (c *Client) Results() <-chan ASRResult {
	return c.resultCh
}

func concatTexts(texts []string) string {
	// Remove duplicates (same text may appear multiple times)
	seen := make(map[string]bool)
	var result []string
	for _, t := range texts {
		if t != "" && !seen[t] {
			seen[t] = true
			result = append(result, t)
		}
	}
	// Join with newlines
	out := ""
	for i, t := range result {
		if i > 0 {
			out += "\n"
		}
		out += t
	}
	return out
}

func (c *Client) Close() {
	c.closeOnce.Do(func() {
		close(c.done)
		c.mu.Lock()
		if c.conn != nil {
			c.conn.Close()
			c.conn = nil
		}
		c.mu.Unlock()
	})
}
