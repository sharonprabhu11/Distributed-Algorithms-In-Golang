package main

import (
	"bufio"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

type MessageType int
type ProcessColor int

const (
	AppMessage MessageType = iota
	MarkerMessage
	StateMessage 
)

const (
	White ProcessColor = iota
	Red
)


type Message struct {
	Type     MessageType
	Content  string
	SenderID int
	Color    ProcessColor 
}

type Channel struct {
	Queue    chan Message
	Recorded []Message 
}


type CLState struct {
	IsRecording bool
}


type LYState struct {
	Color                 ProcessColor
	SentWhileWhite        []Message
	ReceivedWhileWhite    []Message
	PartnerSentWhileWhite []Message // State received from the other process
}


type Process struct {
	ID    int
	State string 

	SnapshotTaken bool
	SnapshotState string
	SnapshotType  string 

	InChan, OutChan *Channel
	commandChan     chan interface{}
	isRunning       bool

	CL CLState
	LY LYState
}


type sendAppMessageCmd struct{ content string }
type initiateCLSnapshotCmd struct{}
type takeLYSnapshotCmd struct{}
type getStatusCmd struct{ respChan chan string }
type resetCmd struct{}
type stopCmd struct{}


func NewProcess(id int, inChan, outChan *Channel) *Process {
	return &Process{
		ID:          id,
		State:       fmt.Sprintf("InitialState-P%d", id),
		InChan:      inChan,
		OutChan:     outChan,
		commandChan: make(chan interface{}),
		isRunning:   true,
		// LYState is initialized to WHITE by default (zero value)
	}
}


func (p *Process) SendAppMessage(content string) { p.commandChan <- sendAppMessageCmd{content} }
func (p *Process) InitiateCLSnapshot()         { p.commandChan <- initiateCLSnapshotCmd{} }
func (p *Process) TakeLYSnapshot()               { p.commandChan <- takeLYSnapshotCmd{} }
func (p *Process) Reset()                      { p.commandChan <- resetCmd{} }
func (p *Process) Stop()                       { p.commandChan <- stopCmd{} }
func (p *Process) GetStatus() string {
	respChan := make(chan string)
	p.commandChan <- getStatusCmd{respChan}
	return <-respChan
}



// Run starts the main event loop for the process.
func (p *Process) Run() {
	go func() {
		for p.isRunning {
			select {
			case msg := <-p.InChan.Queue:
				p.handleMessage(msg)
			case cmd := <-p.commandChan:
				p.handleCommand(cmd)
			}
		}
	}()
}

// handleMessage dispatches incoming messages from other processes.
func (p *Process) handleMessage(msg Message) {
	// For Lai-Yang: a WHITE process receiving a RED message must take a snapshot.
	if p.LY.Color == White && msg.Color == Red && msg.Type == AppMessage {
		fmt.Printf("P%d: WHITE process received RED message. Taking snapshot.\n", p.ID)
		p.executeLYSnapshot()
	}

	fmt.Printf("P%d: Received '%s' from P%d\n", p.ID, msg.Content, msg.SenderID)

	switch msg.Type {
	case AppMessage:
		// Chandy-Lamport: Record message if recording is active.
		if p.CL.IsRecording {
			p.InChan.Recorded = append(p.InChan.Recorded, msg)
		}
		// Lai-Yang: Record message if the process is WHITE.
		if p.LY.Color == White {
			p.LY.ReceivedWhileWhite = append(p.LY.ReceivedWhileWhite, msg)
		}
	case MarkerMessage:
		p.executeCLMarkerLogic()
	case StateMessage:
		// Lai-Yang: Received the history of white messages from the other process.
		if p.SnapshotType == "LY" {
			p.LY.PartnerSentWhileWhite = deserializeHistory(msg.Content)
			fmt.Printf("P%d: Received white message history from P%d.\n", p.ID, msg.SenderID)
		}
	}
}

// handleCommand dispatches internal commands from the main goroutine.
func (p *Process) handleCommand(cmd interface{}) {
	switch c := cmd.(type) {
	case sendAppMessageCmd:
		msg := Message{Type: AppMessage, Content: c.content, SenderID: p.ID, Color: p.LY.Color}
		if p.LY.Color == White {
			p.LY.SentWhileWhite = append(p.LY.SentWhileWhite, msg)
		}
		p.OutChan.Queue <- msg
		fmt.Printf("P%d: Sent '%s'\n", p.ID, c.content)
	case initiateCLSnapshotCmd:
		p.initiateCLSnapshot()
	case takeLYSnapshotCmd:
		p.executeLYSnapshot()
	case getStatusCmd:
		c.respChan <- p.buildStatusString()
	case resetCmd:
		p.resetState()
	case stopCmd:
		p.isRunning = false
	}
}



// initiateCLSnapshot starts the Chandy-Lamport snapshot from this process.
func (p *Process) initiateCLSnapshot() {
	p.SnapshotState, p.SnapshotTaken, p.SnapshotType = p.State, true, "CL"
	p.CL.IsRecording = true
	p.OutChan.Queue <- Message{Type: MarkerMessage, SenderID: p.ID, Content: "marker"}
	fmt.Printf("P%d: Initiated CL snapshot (State: %s).\n", p.ID, p.SnapshotState)
}

// executeCLMarkerLogic handles receiving a marker message.
func (p *Process) executeCLMarkerLogic() {
	if !p.SnapshotTaken {
		// First marker received: record state, start recording channel, forward marker.
		p.SnapshotState, p.SnapshotTaken, p.SnapshotType = p.State, true, "CL"
		p.CL.IsRecording = true
		p.OutChan.Queue <- Message{Type: MarkerMessage, SenderID: p.ID, Content: "marker"}
		fmt.Printf("P%d: CL Snapshot taken (State: %s), marker sent.\n", p.ID, p.SnapshotState)
	} else {
		// Second marker received: stop recording.
		p.CL.IsRecording = false
		fmt.Printf("P%d: Second marker received, stopped CL recording.\n", p.ID)
	}
}

// executeLYSnapshot takes a Lai-Yang snapshot.
func (p *Process) executeLYSnapshot() {
	if p.LY.Color == White {
		p.LY.Color = Red
		p.SnapshotState = p.State
		p.SnapshotTaken = true
		p.SnapshotType = "LY"
		fmt.Printf("P%d: Took LY snapshot (State: %s). Now RED.\n", p.ID, p.SnapshotState)

		// Send history of white messages to the other process.
		historyContent := serializeHistory(p.LY.SentWhileWhite)
		p.OutChan.Queue <- Message{Type: StateMessage, SenderID: p.ID, Content: historyContent}
	}
}



// buildStatusString generates the status report for the process.
func (p *Process) buildStatusString() string {
	status := fmt.Sprintf("\n--- P%d Status ---\n", p.ID)
	if p.SnapshotTaken {
		status += fmt.Sprintf("Snapshot Type: %s\n", p.SnapshotType)
		status += fmt.Sprintf("My Snapshot State: %s\n", p.SnapshotState)

		if p.SnapshotType == "CL" {
			status += fmt.Sprintf("Recorded Messages on Incoming Channel (%d):\n", len(p.InChan.Recorded))
			for _, msg := range p.InChan.Recorded {
				status += fmt.Sprintf("  - From P%d: %s\n", msg.SenderID, msg.Content)
			}
		} else if p.SnapshotType == "LY" {
			inTransit := findInTransitMessages(p.LY.PartnerSentWhileWhite, p.LY.ReceivedWhileWhite)
			status += fmt.Sprintf("In-Transit Messages on Incoming Channel (%d):\n", len(inTransit))
			for _, msg := range inTransit {
				status += fmt.Sprintf("  - From P%d: %s\n", msg.SenderID, msg.Content)
			}
		}
	} else {
		status += "No snapshot taken yet.\n"
	}
	return status
}

// resetState clears all snapshot data to start a new simulation.
func (p *Process) resetState() {
	p.SnapshotTaken = false
	p.SnapshotState = ""
	p.SnapshotType = ""
	p.InChan.Recorded = nil
	p.CL = CLState{}
	p.LY = LYState{}
	fmt.Printf("P%d: Snapshot state has been reset.\n", p.ID)
}

// serializeHistory converts a slice of messages to a string for transport.
func serializeHistory(messages []Message) string {
	var contents []string
	for _, msg := range messages {
		contents = append(contents, fmt.Sprintf("%d:%s", msg.SenderID, msg.Content))
	}
	return strings.Join(contents, "||") 
}

// deserializeHistory converts a string back into a slice of messages.
func deserializeHistory(data string) []Message {
	if data == "" {
		return nil
	}
	parts := strings.Split(data, "||")
	var messages []Message
	for _, part := range parts {
		subParts := strings.SplitN(part, ":", 2)
		if len(subParts) == 2 {
			senderID, _ := strconv.Atoi(subParts[0])
			messages = append(messages, Message{SenderID: senderID, Content: subParts[1]})
		}
	}
	return messages
}

// findInTransitMessages determines which messages were sent but not yet received.
func findInTransitMessages(sent, received []Message) []Message {
	receivedMap := make(map[string]bool)
	for _, msg := range received {
		receivedMap[msg.Content] = true
	}

	var inTransit []Message
	for _, msg := range sent {
		if !receivedMap[msg.Content] {
			inTransit = append(inTransit, msg)
		}
	}
	return inTransit
}


func main() {
	ch01 := &Channel{Queue: make(chan Message, 10)}
	ch10 := &Channel{Queue: make(chan Message, 10)}
	p0 := NewProcess(0, ch10, ch01)
	p1 := NewProcess(1, ch01, ch10)

	p0.Run()
	p1.Run()
	defer p0.Stop()
	defer p1.Stop()

	scanner := bufio.NewScanner(os.Stdin)
	fmt.Println("Distributed Snapshot Algorithms Simulation")

	for {
		fmt.Print("\n1. Send Message\n2. Chandy-Lamport (FIFO channels)\n3. Lai-Yang (Non-FIFO channels)\n4. Get Status\n5. Reset\n6. Exit\n> ")
		if !scanner.Scan() {
			break
		}

		switch strings.TrimSpace(scanner.Text()) {
		case "1":
			fmt.Print("Sender (0/1): ")
			scanner.Scan()
			sender, _ := strconv.Atoi(scanner.Text())
			fmt.Print("Message: ")
			scanner.Scan()
			content := scanner.Text()
			if sender == 0 {
				p0.SendAppMessage(content)
			} else {
				p1.SendAppMessage(content)
			}
		case "2":
			fmt.Print("Initiator (0/1): ")
			scanner.Scan()
			initiator, _ := strconv.Atoi(scanner.Text())
			if initiator == 0 {
				p0.InitiateCLSnapshot()
			} else {
				p1.InitiateCLSnapshot()
			}
		case "3":
			fmt.Print("Process to take snapshot (0/1): ")
			scanner.Scan()
			initiator, _ := strconv.Atoi(scanner.Text())
			if initiator == 0 {
				p0.TakeLYSnapshot()
			} else {
				p1.TakeLYSnapshot()
			}
		case "4":
			fmt.Print(p0.GetStatus())
			fmt.Print(p1.GetStatus())
		case "5":
			p0.Reset()
			p1.Reset()
		case "6":
			return
		}
		time.Sleep(200 * time.Millisecond)
	}
}