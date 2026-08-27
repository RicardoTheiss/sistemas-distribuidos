package main

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"net"
	"os"
	"strings"
	"sync"
	"time"
)

// doc: prefixo usado para identificar mensagens de broadcast que podem
// ser retransmitidas (relay) para outros peers, evitando que a rede
// funcione só como uma "estrela" quando nem todo mundo está conectado
// diretamente com todo mundo.
const RelayPrefix = "/relay "

type Node struct {
	Name        string
	connections map[net.Conn]*Peer
	mu          sync.Mutex

	// doc: guarda os IDs de mensagens já vistas/repassadas, para não
	// reenviar a mesma mensagem em loop numa rede com ciclos
	// (ex: A conectado com B e C, e B conectado com C).
	seen   map[string]time.Time
	seenMu sync.Mutex
}

func NewNode(name string) *Node {
	n := &Node{
		Name:        name,
		connections: make(map[net.Conn]*Peer),
		seen:        make(map[string]time.Time),
	}

	go n.cleanupSeenLoop()

	return n
}

// doc: gera um identificador único e curto para cada mensagem de broadcast,
// usado para reconhecer e descartar mensagens duplicadas na retransmissão.
func generateMessageID() string {
	b := make([]byte, 8)
	if _, err := rand.Read(b); err != nil {
		// doc: fallback extremamente raro, caso a fonte de aleatoriedade falhe
		return fmt.Sprintf("%d", time.Now().UnixNano())
	}
	return hex.EncodeToString(b)
}

// doc: marca um ID de mensagem como "já visto"
func (n *Node) markSeen(id string) {
	n.seenMu.Lock()
	defer n.seenMu.Unlock()
	n.seen[id] = time.Now()
}

// doc: verifica se esse ID de mensagem já passou por aqui antes
func (n *Node) alreadySeen(id string) bool {
	n.seenMu.Lock()
	defer n.seenMu.Unlock()
	_, exists := n.seen[id]
	return exists
}

// doc: de tempos em tempos, limpa IDs antigos da memória para não crescer
// para sempre (o chat pode ficar rodando por horas)
func (n *Node) cleanupSeenLoop() {
	ticker := time.NewTicker(1 * time.Minute)
	defer ticker.Stop()

	for range ticker.C {
		n.seenMu.Lock()
		for id, seenAt := range n.seen {
			if time.Since(seenAt) > 5*time.Minute {
				delete(n.seen, id)
			}
		}
		n.seenMu.Unlock()
	}
}

func (n *Node) StartListening(port string) {
	// (anotação de entendimento) quando chega aqui, trava até achar alguém se conectar
	listener, err := net.Listen("tcp", ":"+port)
	if err != nil {
		msg := "erro ao abrir porta: " + port
		SendError(msg, err)
		os.Exit(1)
	}
	defer listener.Close()

	for {
		// (anotação de entendimento) destrava quando acha alguem
		conn, err := listener.Accept()
		if err != nil {
			SendError("[-] erro ao aceitar conexão:", err)
			continue
		}

		fmt.Printf("[+] nova conexão: %s\n", conn.RemoteAddr())
		n.AddConnection(conn)
	}
}

func (n *Node) ConnectToPeers(peers []string) {
	for _, peerAddr := range peers {
		// doc: tenta estabelecer conexão em até 3 segundos, caso contrário não conecta
		conn, err := net.DialTimeout("tcp", peerAddr, 3*time.Second)
		if err != nil {
			fmt.Printf("[-] não foi possível conectar ao par %s: %v\n", peerAddr, err)
			continue
		}

		fmt.Printf("[+] conectado com sucesso ao par: %s\n", peerAddr)
		n.AddConnection(conn)
	}
}

func (n *Node) AddConnection(conn net.Conn) {
	n.mu.Lock()
	// doc: cria canal com limite de 100 mensagens, se o usuário não recebe-las a tempo
	// a esteira vai travar e o usuário vai ser descontado por conta da lentidão
	msgCh := make(chan []byte, 100)
	newPeer := Peer{
		Name:  "",
		MsgCh: msgCh,
	}
	n.connections[conn] = &newPeer
	n.mu.Unlock()

	go n.handleConnection(conn)
	go n.writeLoop(conn, msgCh)
}

func (n *Node) handleConnection(conn net.Conn) {
	defer conn.Close()
	handshakeMsg := fmt.Sprintf("/start-connection %s", n.Name)
	WriteFrame(conn, []byte(handshakeMsg))

	for {
		frame, err := ReadFrame(conn)
		if err != nil {
			// doc: cai aqui quando a conexão cai "na marra" (crash, terminal
			// fechado, rede caiu) - sem passar pelo /quit e pelo Shutdown().
			// Usa o nome do peer se já sabemos, senão o endereço mesmo.
			n.mu.Lock()
			label := conn.RemoteAddr().String()
			if peer, exists := n.connections[conn]; exists && peer.Name != "" {
				label = peer.Name
			}
			n.mu.Unlock()

			fmt.Printf("[-] %s desconectou\n", label)

			n.RemoveConnection(conn)
			return
		}

		text := string(frame)

		if strings.HasPrefix(text, StartConnection) {
			peerName := strings.TrimPrefix(text, StartConnection)

			n.mu.Lock()
			peer, exists := n.connections[conn]
			if exists {
				peer.Name = strings.TrimSpace(peerName)
			}
			n.mu.Unlock()

			continue
		}

		if strings.HasPrefix(text, RelayPrefix) {
			rest := strings.TrimPrefix(text, RelayPrefix)

			// doc: formato do payload é "<id> <mensagem>" -> separa só na
			// primeira ocorrência do espaço, o resto é o texto da mensagem
			parts := strings.SplitN(rest, " ", 2)
			if len(parts) != 2 {
				continue
			}
			id, message := parts[0], parts[1]

			if n.alreadySeen(id) {
				// doc: essa mensagem já chegou por outro caminho da rede,
				// descarta pra não imprimir duplicado nem retransmitir de novo
				continue
			}
			n.markSeen(id)

			fmt.Println(message)

			// doc: repassa pros outros peers conectados a este nó,
			// exceto para quem acabou de mandar essa mensagem pra gente
			n.relay(id, message, conn)

			continue
		}

		fmt.Println(text)
	}
}

func (n *Node) RemoveConnection(conn net.Conn) {
	n.mu.Lock()
	defer n.mu.Unlock()

	delete(n.connections, conn)
}

func (n *Node) Broadcast(texto string) {
	message := fmt.Sprintf("%s: %s", n.Name, texto)

	// doc: toda mensagem nova (criada por mim agora) ganha um ID único.
	// Isso é o que permite os outros nós da rede reconhecerem se já viram
	// essa mensagem antes, e assim retransmiti-la sem cair em loop infinito.
	id := generateMessageID()
	n.markSeen(id)

	// doc: exclude = nil porque essa mensagem está nascendo aqui, não veio
	// de nenhum peer que precise ser excluído do repasse
	n.relay(id, message, nil)
}

// doc: chamado quando o usuário digita /quit. Avisa educadamente todo mundo
// que este nó está saindo, ANTES de fechar as conexões.
//
// Importante: aqui escrevemos direto na conexão (WriteFrame), sem passar
// pela fila (msgCh) + writeLoop como o resto do código faz. Isso é de
// propósito: como o programa vai chamar os.Exit(0) logo em seguida,
// não dá tempo da goroutine de escrita processar a fila com calma —
// escrever de forma síncrona aqui garante que o aviso realmente saiu
// pela rede antes do processo morrer.
func (n *Node) Shutdown() {
	message := fmt.Sprintf("[Sistema] %s saiu do chat.", n.Name)

	id := generateMessageID()
	n.markSeen(id)

	n.mu.Lock()
	defer n.mu.Unlock()

	payload := []byte(RelayPrefix + id + " " + message)
	for conn := range n.connections {
		WriteFrame(conn, payload)
	}
}

// doc: manda a mensagem para todos os peers conectados a este nó,
// exceto o "exclude" (quem mandou essa mensagem pra gente, se for o caso).
// É essa função que faz o papel de "retransmissor" (flooding) da rede.
func (n *Node) relay(id string, message string, exclude net.Conn) {
	n.mu.Lock()
	defer n.mu.Unlock()

	payload := []byte(RelayPrefix + id + " " + message)

	for conn, peer := range n.connections {
		if conn == exclude {
			continue
		}

		select {
		case peer.MsgCh <- payload:
		default:
			// doc: cai aqui no dafault quando a esteira está travada com 100 mensagens
			// desconecta usuário devido a lentidão
			fmt.Printf("[-] %s está travado. Desconectando...\n", conn.RemoteAddr())
			conn.Close()
		}
	}
}

func (n *Node) writeLoop(conn net.Conn, msgCh chan []byte) {
	for msg := range msgCh {
		err := WriteFrame(conn, msg)
		if err != nil {
			SendError("erro ao escrever mensagem", err)
			return
		}
	}
}

func (n *Node) ListConnections() {
	n.mu.Lock()
	defer n.mu.Unlock()

	if len(n.connections) == 0 {
		fmt.Println("[-] você não está conectado a nenhum participante no momento.")
		return
	}

	fmt.Printf("[i] você está conectado a %d participante(s):\n", len(n.connections))

	for conn, peer := range n.connections {
		fmt.Printf("Nome: %s - %s\n", peer.Name, conn.RemoteAddr().String())
	}
}

func (n *Node) SendPrivate(targetName string, texto string) {
	n.mu.Lock()
	defer n.mu.Unlock()

	message := fmt.Sprintf("[Privado de %s]: %s", n.Name, texto)
	payload := []byte(message)
	found := false

	for conn, peer := range n.connections {
		if strings.EqualFold(peer.Name, targetName) {
			found = true
			select {
			case peer.MsgCh <- payload:
			default:
				// doc: cai aqui no dafault quando a esteira está travada com 100 mensagens
				// desconecta usuário devido a lentidão
				fmt.Printf("[-] %s está travado. Desconectando...\n", peer.Name)
				conn.Close()
			}
			break
		}
	}

	if !found {
		fmt.Printf("[-] '%s' não encontrado.\n", targetName)
	}
}
