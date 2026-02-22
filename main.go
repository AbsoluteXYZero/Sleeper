package main

import (
	"context"
	"encoding/json"
	"fmt"
	"html/template"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/docker/docker/api/types/container"
	"github.com/docker/docker/client"
	"github.com/docker/docker/pkg/stdcopy"
)

type state int32

const (
	stateStopped  state = iota
	stateWaiting        // loading page served, waiting for JS poll to confirm real user
	stateStarting       // confirmed real user, container starting
	stateReady
)

type pageData struct {
	DisplayName     string
	ContainerName   string
	SessionDuration string
	StatusText      string
	AutoRedirect    bool
}

const loadingHTML = `<!DOCTYPE html>
<html lang="en">
<head>
    <meta charset="utf-8">
    <meta name="viewport" content="width=device-width, initial-scale=1">
    <meta name="robots" content="noindex, nofollow" />
    <title>Sleeper</title>
    <style>
        html, body {
            height: 100%;
            overflow: hidden;
            margin: 0;
            padding: 0;
            font-size: 0;
        }
        body {
            box-sizing: border-box;
            background-color: #000000;
            background-image: radial-gradient(#11581E, #041607);
            background-repeat: no-repeat;
            background-size: cover;
            font-family: 'Inconsolata', 'Courier New', Courier, monospace;
            color: rgba(128, 255, 128, 0.8);
            text-shadow: 0 0 11px rgba(51, 255, 51, 1), 0 0 2px rgba(255, 255, 255, 0.8);
        }
        .overlay {
            pointer-events: none;
            position: absolute;
            width: 100%;
            height: 100%;
            background: repeating-linear-gradient(180deg, rgba(0,0,0,0) 0, rgba(0,0,0,0.3) 50%, rgba(0,0,0,0) 100%);
            background-size: auto 4px;
            z-index: 1;
        }
        .overlay::before {
            content: "";
            pointer-events: none;
            position: absolute;
            display: block;
            top: 0; left: 0; right: 0; bottom: 0;
            width: 100%; height: 100%;
            background-image: linear-gradient(0deg, transparent 0%, rgba(32,128,32,0.2) 2%, rgba(32,128,32,0.8) 3%, rgba(32,128,32,0.2) 3%, transparent 100%);
            background-repeat: no-repeat;
            animation: scan 7.5s linear 0s infinite;
        }
        @keyframes scan {
            0%        { background-position: 0 -100vh; }
            35%, 100% { background-position: 0 100vh; }
        }
        .terminal {
            box-sizing: inherit;
            position: absolute;
            height: 100%;
            width: 1000px;
            max-width: 100%;
            padding: 64px;
            text-transform: uppercase;
            overflow: hidden;
        }
        h1 { font-size: 48px; }
        p  { font-size: 24px; }
        .output {
            color: rgba(128, 255, 128, 0.8);
            text-shadow: 0 0 1px rgba(51,255,51,0.4), 0 0 2px rgba(255,255,255,0.8);
        }
        .output::before  { content: "> "; }
        .error_code { color: white; }
        .details { margin-bottom: 24px; }
        .details p { margin-top: .5em; margin-bottom: .5em; }
        .details * { font-size: 15px; }
        .details .command::before { content: "$ "; }
        #log-box {
            margin-top: 16px;
            max-height: 40vh;
            overflow-y: auto;
            scrollbar-width: none;
        }
        #log-box::-webkit-scrollbar { display: none; }
        .log-line {
            font-size: 13px;
            color: rgba(128, 255, 128, 0.65);
            text-shadow: 0 0 6px rgba(51,255,51,0.4);
            white-space: pre-wrap;
            word-break: break-all;
            line-height: 1.4;
        }
        .log-line::before { content: "  | "; }
        #connect-btn {
            display: none;
            margin-top: 24px;
            background: transparent;
            border: 2px solid rgba(128, 255, 128, 0.8);
            color: rgba(128, 255, 128, 0.8);
            text-shadow: 0 0 11px rgba(51, 255, 51, 1), 0 0 2px rgba(255, 255, 255, 0.8);
            font-family: 'Inconsolata', 'Courier New', Courier, monospace;
            font-size: 24px;
            text-transform: uppercase;
            padding: 12px 32px;
            cursor: pointer;
            letter-spacing: 2px;
        }
        #connect-btn:hover {
            background: rgba(128, 255, 128, 0.15);
            box-shadow: 0 0 16px rgba(51, 255, 51, 0.6);
        }
    </style>
</head>
<body>
<div class="overlay"></div>
<div class="terminal">
    <h1><span>Starting </span><span class="error_code">{{.DisplayName}}</span>...</h1>
    <p class="output"><span>Instance will stop after {{.SessionDuration}} of inactivity</span>.</p>
    <div class="details">
        <p class="output command"><span>sleeper status <span class="error_code">{{.ContainerName}}</span></span></p>
        <p class="output" id="status-line"><span id="status-text">{{.StatusText}}</span></p>
    </div>
    <div id="log-box"></div>
    <button id="connect-btn" onclick="window.location.reload()">[ Connect ]</button>
</div>
<script>
    const autoRedirect = {{.AutoRedirect}};
    const logBox = document.getElementById('log-box');
    const statusText = document.getElementById('status-text');
    const connectBtn = document.getElementById('connect-btn');

    function appendLog(line) {
        const el = document.createElement('p');
        el.className = 'log-line';
        el.textContent = line;
        logBox.appendChild(el);
        logBox.scrollTop = logBox.scrollHeight;
    }

    // Stream container logs via SSE
    const sse = new EventSource('/sleeper/logs');
    sse.onmessage = function(e) {
        if (e.data) appendLog(e.data);
    };
    sse.onerror = function() { sse.close(); };

    // Poll status — first call also confirms this is a real user, triggering wake
    (function poll() {
        fetch('/sleeper/status')
            .then(r => r.json())
            .then(d => {
                statusText.textContent = d.message;
                if (d.ready) {
                    sse.close();
                    if (autoRedirect) {
                        window.location.reload();
                    } else {
                        connectBtn.style.display = 'block';
                    }
                } else {
                    setTimeout(poll, 1500);
                }
            })
            .catch(() => setTimeout(poll, 2000));
    })();
</script>
</body>
</html>`

type Server struct {
	docker          *client.Client
	targetContainer string
	targetHost      string
	targetPort      string
	displayName     string
	idleTimeout     time.Duration
	idleTimeoutStr  string
	wakeDelay       time.Duration
	autoRedirect    bool

	mu           sync.Mutex
	currentState state
	lastActivity time.Time
	activeConns  int

	proxy *httputil.ReverseProxy
	tmpl  *template.Template
}

func newServer() (*Server, error) {
	targetContainer := os.Getenv("TARGET_CONTAINER")
	targetHost      := os.Getenv("TARGET_HOST")
	targetPort      := os.Getenv("TARGET_PORT")
	displayName     := os.Getenv("DISPLAY_NAME")
	idleTimeoutStr  := os.Getenv("IDLE_TIMEOUT")
	wakeDelayStr    := os.Getenv("WAKE_DELAY")
	autoRedirectStr := os.Getenv("AUTO_REDIRECT")

	if targetContainer == "" {
		return nil, fmt.Errorf("TARGET_CONTAINER is required")
	}
	if targetPort == "" {
		return nil, fmt.Errorf("TARGET_PORT is required")
	}
	if targetHost == "" {
		targetHost = "localhost"
	}
	if displayName == "" {
		displayName = targetContainer
	}
	if idleTimeoutStr == "" {
		idleTimeoutStr = "10m"
	}

	idleTimeout, err := time.ParseDuration(idleTimeoutStr)
	if err != nil || idleTimeout == 0 {
		idleTimeout = 10 * time.Minute
		idleTimeoutStr = "10m"
	}

	wakeDelay, err := time.ParseDuration(wakeDelayStr)
	if err != nil || wakeDelay == 0 {
		wakeDelay = 5 * time.Second
	}

	autoRedirect := autoRedirectStr != "false"

	docker, err := client.NewClientWithOpts(client.FromEnv, client.WithAPIVersionNegotiation())
	if err != nil {
		return nil, fmt.Errorf("docker client: %w", err)
	}

	targetURL, _ := url.Parse(fmt.Sprintf("http://%s:%s", targetHost, targetPort))
	proxy := httputil.NewSingleHostReverseProxy(targetURL)

	tmpl, err := template.New("loading").Parse(loadingHTML)
	if err != nil {
		return nil, fmt.Errorf("template parse: %w", err)
	}

	s := &Server{
		docker:          docker,
		targetContainer: targetContainer,
		targetHost:      targetHost,
		targetPort:      targetPort,
		displayName:     displayName,
		idleTimeout:     idleTimeout,
		idleTimeoutStr:  idleTimeoutStr,
		wakeDelay:       wakeDelay,
		autoRedirect:    autoRedirect,
		lastActivity:    time.Now(),
		proxy:           proxy,
		tmpl:            tmpl,
	}

	proxy.ErrorHandler = func(w http.ResponseWriter, r *http.Request, err error) {
		log.Printf("proxy error: %v — resetting state", err)
		s.setState(stateStopped)
		http.Redirect(w, r, "/", http.StatusTemporaryRedirect)
	}

	return s, nil
}

func (s *Server) getState() state {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.currentState
}

func (s *Server) setState(st state) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.currentState = st
}

func (s *Server) tryTransition(from, to state) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.currentState != from {
		return false
	}
	s.currentState = to
	return true
}

func (s *Server) touchActivity() {
	s.mu.Lock()
	s.lastActivity = time.Now()
	s.mu.Unlock()
}

func (s *Server) isContainerRunning(ctx context.Context) (bool, error) {
	info, err := s.docker.ContainerInspect(ctx, s.targetContainer)
	if err != nil {
		return false, err
	}
	return info.State.Running, nil
}

func (s *Server) startContainer(ctx context.Context) error {
	return s.docker.ContainerStart(ctx, s.targetContainer, container.StartOptions{})
}

func (s *Server) stopContainer(ctx context.Context) error {
	timeout := 10
	return s.docker.ContainerStop(ctx, s.targetContainer, container.StopOptions{Timeout: &timeout})
}

func (s *Server) probeReady() bool {
	addr := net.JoinHostPort(s.targetHost, s.targetPort)
	conn, err := net.DialTimeout("tcp", addr, 2*time.Second)
	if err != nil {
		return false
	}
	conn.Close()
	return true
}

// doWake performs the actual container start and probe sequence.
// Must only be called after transitioning to stateStarting.
func (s *Server) doWake() {
	ctx := context.Background()
	running, err := s.isContainerRunning(ctx)
	if err != nil {
		log.Printf("inspect error: %v", err)
		s.setState(stateStopped)
		return
	}
	if !running {
		log.Printf("starting container %s", s.targetContainer)
		if err := s.startContainer(ctx); err != nil {
			log.Printf("start error: %v", err)
			s.setState(stateStopped)
			return
		}
	}
	log.Printf("probing %s:%s", s.targetHost, s.targetPort)
	for {
		if s.probeReady() {
			log.Printf("container ready")
			s.setState(stateReady)
			return
		}
		time.Sleep(1 * time.Second)
	}
}

// enterWaiting transitions to stateWaiting and starts the confirmation timeout.
// If /sleeper/status is not polled within wakeDelay, resets to stateStopped.
func (s *Server) enterWaiting() {
	if !s.tryTransition(stateStopped, stateWaiting) {
		return
	}
	go func() {
		time.Sleep(s.wakeDelay)
		if s.tryTransition(stateWaiting, stateStopped) {
			log.Printf("wake cancelled — no JS confirmation within %s (likely a health check)", s.wakeDelay)
		}
	}()
}

// confirmWake is called by /sleeper/status when state is stateWaiting.
// Transitions to stateStarting and begins container wake sequence.
func (s *Server) confirmWake() {
	if !s.tryTransition(stateWaiting, stateStarting) {
		return
	}
	log.Printf("wake confirmed by JS poll — starting container")
	go s.doWake()
}

func (s *Server) serveLoadingPage(w http.ResponseWriter, statusText string) {
	w.Header().Set("Content-Type", "text/html")
	s.tmpl.Execute(w, pageData{
		DisplayName:     s.displayName,
		ContainerName:   s.targetContainer,
		SessionDuration: s.idleTimeoutStr,
		StatusText:      statusText,
		AutoRedirect:    s.autoRedirect,
	})
}

func (s *Server) handleStatus(w http.ResponseWriter, r *http.Request) {
	// JS polling from the loading page confirms this is a real user
	s.confirmWake()

	w.Header().Set("Content-Type", "application/json")
	st := s.getState()
	var msg string
	switch st {
	case stateStopped, stateWaiting:
		msg = "Waiting for container to start..."
	case stateStarting:
		msg = "Container is starting..."
	case stateReady:
		msg = "Ready!"
	}
	json.NewEncoder(w).Encode(map[string]interface{}{
		"ready":   st == stateReady,
		"message": msg,
	})
}

func (s *Server) handleLogs(w http.ResponseWriter, r *http.Request) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")

	ctx := r.Context()

	for {
		st := s.getState()
		if st == stateStarting || st == stateReady {
			break
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(500 * time.Millisecond):
		}
	}

	logs, err := s.docker.ContainerLogs(ctx, s.targetContainer, container.LogsOptions{
		ShowStdout: true,
		ShowStderr: true,
		Follow:     true,
		Timestamps: false,
	})
	if err != nil {
		fmt.Fprintf(w, "data: (could not attach to container logs)\n\n")
		flusher.Flush()
		return
	}
	defer logs.Close()

	pr, pw := io.Pipe()

	go func() {
		stdcopy.StdCopy(pw, pw, logs)
		pw.Close()
	}()

	buf := make([]byte, 4096)
	for {
		n, err := pr.Read(buf)
		if n > 0 {
			line := strings.TrimRight(string(buf[:n]), "\r\n")
			for _, l := range strings.Split(line, "\n") {
				l = strings.TrimRight(l, "\r")
				if l != "" {
					fmt.Fprintf(w, "data: %s\n\n", l)
					flusher.Flush()
				}
			}
		}
		if err != nil {
			break
		}
		select {
		case <-ctx.Done():
			return
		default:
		}
	}
}

func (s *Server) handleWebSocket(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	s.activeConns++
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		s.activeConns--
		s.mu.Unlock()
		s.touchActivity()
	}()

	backend, err := net.Dial("tcp", net.JoinHostPort(s.targetHost, s.targetPort))
	if err != nil {
		http.Error(w, "backend unavailable", http.StatusBadGateway)
		return
	}
	defer backend.Close()

	hijacker, ok := w.(http.Hijacker)
	if !ok {
		http.Error(w, "hijack unsupported", http.StatusInternalServerError)
		return
	}
	conn, _, err := hijacker.Hijack()
	if err != nil {
		return
	}
	defer conn.Close()

	if err := r.Write(backend); err != nil {
		return
	}

	done := make(chan struct{}, 2)
	go func() { io.Copy(backend, conn); done <- struct{}{} }()
	go func() { io.Copy(conn, backend); done <- struct{}{} }()
	<-done
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	switch r.URL.Path {
	case "/sleeper/status":
		s.handleStatus(w, r)
		return
	case "/sleeper/logs":
		s.handleLogs(w, r)
		return
	}

	log.Printf("request from %s | %s %s | UA: %s", r.RemoteAddr, r.Method, r.URL.Path, r.Header.Get("User-Agent"))
	s.touchActivity()
	st := s.getState()

	switch st {
	case stateStopped:
		s.enterWaiting()
		s.serveLoadingPage(w, "Waking up container...")
	case stateWaiting:
		s.serveLoadingPage(w, "Waking up container...")
	case stateStarting:
		s.serveLoadingPage(w, "Container is starting...")
	case stateReady:
		if strings.EqualFold(r.Header.Get("Upgrade"), "websocket") {
			s.handleWebSocket(w, r)
			return
		}
		s.proxy.ServeHTTP(w, r)
	}
}

func (s *Server) idleWatcher() {
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()

	for range ticker.C {
		if s.getState() != stateReady {
			continue
		}
		s.mu.Lock()
		idle := time.Since(s.lastActivity) > s.idleTimeout
		conns := s.activeConns
		s.mu.Unlock()

		if idle && conns == 0 {
			log.Printf("idle timeout, stopping %s", s.targetContainer)
			if err := s.stopContainer(context.Background()); err != nil {
				log.Printf("stop error: %v", err)
				continue
			}
			s.setState(stateStopped)
			log.Printf("container stopped")
		}
	}
}

func (s *Server) init(ctx context.Context) {
	running, err := s.isContainerRunning(ctx)
	if err != nil {
		log.Printf("init check failed: %v", err)
		return
	}
	if running {
		if s.probeReady() {
			log.Printf("container already running and ready")
			s.setState(stateReady)
		} else {
			log.Printf("container running, waiting for ready...")
			s.setState(stateStarting)
			go func() {
				for {
					if s.probeReady() {
						s.setState(stateReady)
						log.Printf("container ready")
						return
					}
					time.Sleep(1 * time.Second)
				}
			}()
		}
	}
}

func main() {
	s, err := newServer()
	if err != nil {
		log.Fatal(err)
	}

	s.init(context.Background())
	go s.idleWatcher()

	listenPort := os.Getenv("LISTEN_PORT")
	if listenPort == "" {
		listenPort = "8080"
	}

	log.Printf("sleeper listening :%s → %s:%s (idle: %s, wake delay: %s)",
		listenPort, s.targetHost, s.targetPort, s.idleTimeoutStr, s.wakeDelay)

	if err := http.ListenAndServe(":"+listenPort, s); err != nil {
		log.Fatal(err)
	}
}
