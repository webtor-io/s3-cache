package main

import (
	"net"
	"syscall"
	"testing"
)

func TestReserveSocketMemory(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()

	conn, err := (&net.Dialer{Control: reserveSocketMemory}).Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatalf("the option must never break a dial: %v", err)
	}
	defer conn.Close()

	raw, err := conn.(*net.TCPConn).SyscallConn()
	if err != nil {
		t.Fatal(err)
	}
	var got int
	var getErr, setErr error
	if err := raw.Control(func(fd uintptr) {
		got, getErr = syscall.GetsockoptInt(int(fd), syscall.SOL_SOCKET, soReserveMem)
		setErr = syscall.SetsockoptInt(int(fd), syscall.SOL_SOCKET, soReserveMem, upstreamSocketReserve)
	}); err != nil {
		t.Fatal(err)
	}
	if setErr != nil {
		t.Skipf("the kernel refuses SO_RESERVE_MEM here: %v", setErr)
	}
	if getErr != nil || got != upstreamSocketReserve {
		t.Fatalf("the dialer reserved %d, %v; want %d", got, getErr, upstreamSocketReserve)
	}
}
