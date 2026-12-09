package zero

import (
	"fmt"
	"net"
	"testing"
	"time"
)

func TestService(t *testing.T) {
	// Port 0: the OS assigns a free ephemeral port so tests never collide.
	host := "127.0.0.1:0"

	ss, err := NewSocketService(host)
	if err != nil {
		t.Fatal(err)
	}
	addr := ss.Addr().String()

	// ss.SetHeartBeat(5*time.Second, 30*time.Second)

	ss.RegMessageHandler(HandleMessage)
	ss.RegConnectHandler(HandleConnect)
	ss.RegDisconnectHandler(HandleDisconnect)

	go NewClientConnect(addr)

	timer := time.NewTimer(time.Second * 1)
	go func() {
		<-timer.C
		ss.Stop("stop service")
		t.Log("service stopped")
	}()

	t.Log("service running on " + addr)
	if err := ss.Serv(); err != nil {
		t.Logf("Serv returned: %v", err)
	}
}

func HandleMessage(s *Session, msg *Message) {
	fmt.Println("receive msgID:", msg)
	fmt.Println("receive data:", string(msg.GetData()))
}

func HandleDisconnect(s *Session, err error) {
	fmt.Println(s.GetConn().GetName() + " lost.")
}

func HandleConnect(s *Session) {
	fmt.Println(s.GetConn().GetName() + " connected.")
}

func NewClientConnect(host string) {
	tcpAddr, err := net.ResolveTCPAddr("tcp", host)
	if err != nil {
		return
	}

	conn, err := net.DialTCP("tcp", nil, tcpAddr)
	if err != nil {
		return
	}
	defer conn.Close()

	msg := NewMessage(1, []byte("Hello Zero!"))
	data, err := Encode(msg)
	if err != nil {
		return
	}
	conn.Write(data)
}
