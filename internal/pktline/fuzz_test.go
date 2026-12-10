package pktline

import (
	"bytes"
	"strconv"
	"testing"
)

// checkPacket asserts the invariant both fuzz targets rely on: a packet is at
// least a length prefix, its prefix parses as hexadecimal, a magic packet is
// exactly four bytes, and any other packet's length matches its prefix.
func checkPacket(t *testing.T, pkt []byte) {
	t.Helper()
	if len(pkt) < 4 {
		t.Fatalf("packet shorter than a length prefix: %q", pkt)
	}
	length, err := strconv.ParseUint(string(pkt[:4]), 16, 32)
	if err != nil {
		t.Fatalf("unparseable length prefix: %q", pkt)
	}
	if length < 4 {
		if len(pkt) != 4 {
			t.Fatalf("magic packet with length %d has %d bytes", length, len(pkt))
		}
		return
	}
	if uint64(len(pkt)) != length {
		t.Fatalf("prefix says %d bytes, packet is %d bytes: %q", length, len(pkt), pkt)
	}
}

// FuzzScanner checks the invariant that every packet the scanner returns
// carries a length prefix that matches its own length, or is one of the
// magic packets 0000-0003, which are exactly four bytes.
func FuzzScanner(f *testing.F) {
	seeds := [][]byte{
		[]byte("0000"),
		[]byte("0009done\n"),
		[]byte("0014abc"),
		[]byte("ffff"),
		[]byte("0001" + "0009done\n"),
		[]byte("zzzz"),
		[]byte("0010"),
	}
	for _, s := range seeds {
		f.Add(s)
	}

	f.Fuzz(func(t *testing.T, data []byte) {
		scanner := NewScanner(bytes.NewReader(data))
		for scanner.Scan() {
			checkPacket(t, scanner.Bytes())
		}
	})
}

// FuzzReadPacket checks that ReadPacket either fails or returns a packet whose
// prefix matches its length, and never consumes the following packet.
func FuzzReadPacket(f *testing.F) {
	f.Add([]byte("0009done\n0000"))
	f.Add([]byte("0004"))
	f.Add([]byte("0000"))
	f.Add([]byte("ffff"))
	f.Fuzz(func(t *testing.T, data []byte) {
		reader := bytes.NewReader(data)
		pkt, err := ReadPacket(reader)
		if err != nil {
			return
		}
		if consumed := len(data) - reader.Len(); consumed != len(pkt) || !bytes.HasPrefix(data, pkt) {
			t.Fatalf("ReadPacket consumed %d bytes for a %d-byte packet %q", consumed, len(pkt), pkt)
		}
		checkPacket(t, pkt)
	})
}
