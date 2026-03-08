package main

import (
	"encoding/json"
	"log"
	"net"
	"net/http"
	"sync"

	"github.com/gin-contrib/cors"
	"github.com/gin-gonic/gin"
	"github.com/gorilla/websocket"
	"github.com/pion/turn/v3"
)

// SignalMessage is the envelope for all WebSocket signaling messages.
type SignalMessage struct {
	Type      string          `json:"type"`
	RoomID    string          `json:"roomId"`
	SDP       string          `json:"sdp,omitempty"`
	Candidate json.RawMessage `json:"candidate,omitempty"`
}

// Client represents a single connected browser peer.
type Client struct {
	conn   *websocket.Conn
	roomID string
	mu     sync.Mutex
}

// Room holds up to two clients doing peer signaling.
type Room struct {
	mu      sync.Mutex
	clients []*Client
}

var (
	rooms   = make(map[string]*Room)
	roomsMu sync.RWMutex
	upgrader = websocket.Upgrader{
		CheckOrigin: func(r *http.Request) bool { return true },
	}
)

func getOrCreateRoom(id string) *Room {
	roomsMu.Lock()
	defer roomsMu.Unlock()
	if r, ok := rooms[id]; ok {
		return r
	}
	r := &Room{}
	rooms[id] = r
	return r
}

func removeClientFromRoom(client *Client) {
	if client.roomID == "" {
		return
	}
	roomsMu.RLock()
	room, ok := rooms[client.roomID]
	roomsMu.RUnlock()
	if !ok {
		return
	}
	room.mu.Lock()
	defer room.mu.Unlock()
	for i, c := range room.clients {
		if c == client {
			room.clients = append(room.clients[:i], room.clients[i+1:]...)
			log.Printf("[room:%s] peer left, %d remaining", client.roomID, len(room.clients))
			break
		}
	}
}

func writeJSON(client *Client, v any) {
	data, err := json.Marshal(v)
	if err != nil {
		log.Println("marshal error:", err)
		return
	}
	client.mu.Lock()
	defer client.mu.Unlock()
	if err := client.conn.WriteMessage(websocket.TextMessage, data); err != nil {
		log.Println("write error:", err)
	}
}

func handleWS(c *gin.Context) {
	conn, err := upgrader.Upgrade(c.Writer, c.Request, nil)
	if err != nil {
		log.Println("ws upgrade error:", err)
		return
	}
	defer conn.Close()

	client := &Client{conn: conn}
	defer removeClientFromRoom(client)

	for {
		_, raw, err := conn.ReadMessage()
		if err != nil {
			log.Println("ws read closed:", err)
			break
		}

		var msg SignalMessage
		if err := json.Unmarshal(raw, &msg); err != nil {
			log.Println("json error:", err)
			continue
		}

		switch msg.Type {
		case "join":
			client.roomID = msg.RoomID
			room := getOrCreateRoom(msg.RoomID)
			room.mu.Lock()
			room.clients = append(room.clients, client)
			count := len(room.clients)
			var initiator *Client
			if count >= 2 {
				initiator = room.clients[0]
			}
			room.mu.Unlock()

			log.Printf("[room:%s] %d peer(s) connected", msg.RoomID, count)

			if count >= 2 {
				// Signal the first peer to become the offerer.
				writeJSON(initiator, map[string]string{"type": "ready"})
			}

		default:
			// Forward any non-join message as-is to the other peer(s) in the room.
			// This covers: offer, answer, candidate, requestRenegotiate, …
			room := getOrCreateRoom(msg.RoomID)
			room.mu.Lock()
			var targets []*Client
			for _, peer := range room.clients {
				if peer != client {
					targets = append(targets, peer)
				}
			}
			room.mu.Unlock()

			for _, t := range targets {
				t.mu.Lock()
				t.conn.WriteMessage(websocket.TextMessage, raw)
				t.mu.Unlock()
			}
		}
	}
}

// startTURNServer starts an embedded TURN server on UDP :3478.
// Credentials: username=user  password=password
func startTURNServer() {
	udpConn, err := net.ListenPacket("udp4", "0.0.0.0:3478")
	if err != nil {
		log.Fatalf("TURN: failed to listen on UDP :3478 — %v", err)
	}

	_, err = turn.NewServer(turn.ServerConfig{
		Realm: "local",
		AuthHandler: func(username, realm string, srcAddr net.Addr) ([]byte, bool) {
			if username == "user" {
				return turn.GenerateAuthKey(username, realm, "password"), true
			}
			return nil, false
		},
		PacketConnConfigs: []turn.PacketConnConfig{
			{
				PacketConn: udpConn,
				RelayAddressGenerator: &turn.RelayAddressGeneratorStatic{
					RelayAddress: net.ParseIP("127.0.0.1"),
					Address:      "0.0.0.0",
				},
			},
		},
	})
	if err != nil {
		log.Fatalf("TURN: failed to create server — %v", err)
	}
	log.Println("TURN server listening on UDP :3478  (user/password)")
	// Block forever — the server runs in goroutines internally.
	select {}
}

func main() {
	go startTURNServer()

	r := gin.Default()
	r.Use(cors.Default())

	// Serve the single-page frontend.
	r.StaticFile("/", "./frontend/index.html")

	// WebSocket signaling endpoint.
	r.GET("/ws", handleWS)

	log.Println("Signaling server listening on :8080  →  http://localhost:8080")
	if err := r.Run(":8080"); err != nil {
		log.Fatal(err)
	}
}
