package main

import (
	"encoding/binary"
	"encoding/json"
	"log"
	"net/http"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"
)

type Msg struct {
	T      string     `json:"t"`
	Role   string     `json:"role,omitempty"`
	ID     string     `json:"id,omitempty"`
	Name   string     `json:"name,omitempty"`
	Pin    string     `json:"pin,omitempty"`
	OK     bool       `json:"ok,omitempty"`
	Err    string     `json:"err,omitempty"`
	S      uint32     `json:"s,omitempty"`
	Target string     `json:"target,omitempty"`
	Host   string     `json:"host,omitempty"`
	Port   int        `json:"port,omitempty"`
	From   string     `json:"from,omitempty"`
	Sources []SrcInfo `json:"sources,omitempty"`
}

type SrcInfo struct {
	ID   string `json:"id"`
	Name string `json:"name"`
	Busy int    `json:"busy"`
}


type conn struct {
	ws     *websocket.Conn
	wmu    sync.Mutex
	id     string
	role   string
	name   string
	closed atomic.Bool
}

func (c *conn) send(v any) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	return c.sendRaw(websocket.TextMessage, b)
}

func (c *conn) sendRaw(mt int, b []byte) error {
	c.wmu.Lock()
	defer c.wmu.Unlock()
	if c.closed.Load() {
		return nil
	}
	c.ws.SetWriteDeadline(time.Now().Add(15 * time.Second))
	return c.ws.WriteMessage(mt, b)
}

func (c *conn) data(sid uint32, p []byte) error {
	buf := make([]byte, 5+len(p))
	buf[0] = 1
	binary.BigEndian.PutUint32(buf[1:5], sid)
	copy(buf[5:], p)
	return c.sendRaw(websocket.BinaryMessage, buf)
}

type stream struct {
	client   *conn
	clientS  uint32
	sourceS  uint32
	sourceID string
}

var (
	mu      sync.RWMutex
	sources = map[string]*conn{}
	clients = map[string]*conn{}
	srcStreams = map[string]map[uint32]*stream{} // sourceID -> relaySID -> stream
	cliStreams = map[*conn]map[uint32]*stream{}  // client conn -> clientSID -> stream
	streamSeq  uint32 = 100
	pin        string
)

func upgrader() websocket.Upgrader {
	return websocket.Upgrader{
		ReadBufferSize:  32 * 1024,
		WriteBufferSize: 32 * 1024,
		CheckOrigin:     func(r *http.Request) bool { return true },
	}
}

func main() {
	pin = os.Getenv("SANDNET_PIN")
	if pin == "" {
		pin = "sandnet"
	}
	port := os.Getenv("PORT")
	if port == "" {
		port = "8080"
	}
	http.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		mu.RLock()
		n := len(sources)
		m := len(clients)
		mu.RUnlock()
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{"ok": true, "sources": n, "clients": m})
	})
	http.HandleFunc("/ws", handleWS)
	appDir := os.Getenv("SANDNET_APP_DIR")
	if appDir == "" {
		appDir = "."
	}
	http.Handle("/app/", http.StripPrefix("/app/", http.FileServer(http.Dir(appDir))))
	http.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte("SAND Net relay"))
	})
	log.Printf("relay listening on :%s", port)
	srv := &http.Server{Addr: ":" + port, ReadHeaderTimeout: 10 * time.Second}
	log.Fatal(srv.ListenAndServe())
}

func handleWS(w http.ResponseWriter, r *http.Request) {
	up := upgrader()
	ws, err := up.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	c := &conn{ws: ws, role: "pending"}
	defer func() {
		c.closed.Store(true)
		dropConn(c)
		ws.Close()
	}()
	ws.SetReadLimit(4 << 20)
	for {
		mt, b, err := ws.ReadMessage()
		if err != nil {
			return
		}
		if mt == websocket.BinaryMessage {
			if len(b) < 5 || b[0] != 1 {
				continue
			}
			sid := binary.BigEndian.Uint32(b[1:5])
			routeData(c, sid, b[5:])
			continue
		}
		var m Msg
		if json.Unmarshal(b, &m) != nil {
			continue
		}
		switch m.T {
		case "hello":
			handleHello(c, m)
		case "p":
			c.send(Msg{T: "p"})
		case "open":
			handleOpen(c, m)
		case "ok":
			handleOpenResult(c, m, true)
		case "fail":
			handleOpenResult(c, m, false)
		case "close":
			handleClose(c, m)
		}
	}
}

func handleHello(c *conn, m Msg) {
	if m.Pin != pin {
		c.send(Msg{T: "welcome", OK: false, Err: "pin"})
		c.ws.Close()
		return
	}
	c.id = m.ID
	c.role = m.Role
	c.name = m.Name
	if c.id == "" {
		c.id = strconv.FormatInt(time.Now().UnixNano(), 36)
	}
	mu.Lock()
	if m.Role == "source" {
		if old, ok := sources[c.id]; ok && old != c {
			old.closed.Store(true)
			old.ws.Close()
		}
		sources[c.id] = c
		srcStreams[c.id] = map[uint32]*stream{}
	} else {
		clients[c.id] = c
		cliStreams[c] = map[uint32]*stream{}
	}
	mu.Unlock()
	c.send(Msg{T: "welcome", OK: true, ID: c.id})
	if m.Role == "client" {
		pushSources(c)
	} else {
		broadcastSources()
	}
	log.Printf("hello role=%s id=%s name=%q", m.Role, c.id, m.Name)
}

func pushSources(c *conn) {
	mu.RLock()
	list := make([]SrcInfo, 0, len(sources))
	for id, s := range sources {
		busy := len(srcStreams[id])
		list = append(list, SrcInfo{ID: id, Name: s.name, Busy: busy})
	}
	mu.RUnlock()
	c.send(Msg{T: "srclist"})
	for _, it := range list {
		c.send(Msg{T: "src", ID: it.ID, Name: it.Name})
	}
	c.send(Msg{T: "srcend"})
}

func broadcastSources() {
	mu.RLock()
	cs := make([]*conn, 0, len(clients))
	for _, v := range clients {
		cs = append(cs, v)
	}
	mu.RUnlock()
	for _, v := range cs {
		pushSources(v)
	}
}

func handleOpen(c *conn, m Msg) {
	mu.Lock()
	src, ok := sources[m.Target]
	if !ok {
		mu.Unlock()
		c.send(Msg{T: "fail", S: m.S, Err: "source offline"})
		return
	}
	streamSeq++
	rid := streamSeq
	st := &stream{client: c, clientS: m.S, sourceS: rid, sourceID: m.Target}
	srcStreams[m.Target][rid] = st
	if cliStreams[c] == nil {
		cliStreams[c] = map[uint32]*stream{}
	}
	cliStreams[c][m.S] = st
	mu.Unlock()
	src.send(Msg{T: "open", S: rid, Host: m.Host, Port: m.Port, From: c.id})
}

func handleOpenResult(c *conn, m Msg, ok bool) {
	mu.RLock()
	st := srcStreams[c.id][m.S]
	mu.RUnlock()
	if st == nil {
		return
	}
	if ok {
		st.client.send(Msg{T: "ok", S: st.clientS})
	} else {
		st.client.send(Msg{T: "fail", S: st.clientS, Err: m.Err})
		mu.Lock()
		delete(srcStreams[c.id], m.S)
		delete(cliStreams[st.client], st.clientS)
		mu.Unlock()
	}
}

func routeData(c *conn, sid uint32, p []byte) {
	mu.RLock()
	var target *conn
	var tsid uint32
	if c.role == "client" {
		if st := cliStreams[c][sid]; st != nil {
			target = sources[st.sourceID]
			tsid = st.sourceS
		}
	} else if c.role == "source" {
		if st := srcStreams[c.id][sid]; st != nil {
			target = st.client
			tsid = st.clientS
		}
	}
	mu.RUnlock()
	if target != nil {
		target.data(tsid, p)
	}
}

func handleClose(c *conn, m Msg) {
	mu.Lock()
	if c.role == "client" {
		if st := cliStreams[c][m.S]; st != nil {
			if src := sources[st.sourceID]; src != nil {
				src.send(Msg{T: "close", S: st.sourceS})
				delete(srcStreams[st.sourceID], st.sourceS)
			}
			delete(cliStreams[c], m.S)
		}
	} else if c.role == "source" {
		if st := srcStreams[c.id][m.S]; st != nil {
			st.client.send(Msg{T: "close", S: st.clientS})
			delete(cliStreams[st.client], st.clientS)
			delete(srcStreams[c.id], m.S)
		}
	}
	mu.Unlock()
}

func dropConn(c *conn) {
	mu.Lock()
	defer mu.Unlock()
	if c.role == "source" {
		gone := false
		if sources[c.id] == c {
			delete(sources, c.id)
			gone = true
		}
		for rid, st := range srcStreams[c.id] {
			st.client.send(Msg{T: "close", S: st.clientS})
			delete(cliStreams[st.client], st.clientS)
			delete(srcStreams[c.id], rid)
		}
		delete(srcStreams, c.id)
		if gone {
			go broadcastSources()
		}
	} else if c.role == "client" {
		if clients[c.id] == c {
			delete(clients, c.id)
		}
		for csid, st := range cliStreams[c] {
			if src := sources[st.sourceID]; src != nil {
				src.send(Msg{T: "close", S: st.sourceS})
				delete(srcStreams[st.sourceID], st.sourceS)
			}
			delete(cliStreams[c], csid)
		}
		delete(cliStreams, c)
	}
}
