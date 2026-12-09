package pktline

import (
	"bytes"
	"strconv"
	"testing"
)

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
			pkt := scanner.Bytes()
			if len(pkt) < 4 {
				t.Fatalf("packet shorter than a length prefix: %q", pkt)
			}
			length, err := strconv.ParseUint(string(pkt[:4]), 16, 32)
			if err != nil {
				t.Fatalf("scanner returned a packet with an unparseable prefix: %q", pkt)
			}
			if length < 4 {
				if len(pkt) != 4 {
					t.Fatalf("magic packet with length %d has %d bytes", length, len(pkt))
				}
				continue
			}
			if uint64(len(pkt)) != length {
				t.Fatalf("prefix says %d bytes, packet is %d bytes: %q", length, len(pkt), pkt)
			}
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
		if len(pkt) < 4 {
			t.Fatalf("ReadPacket returned %d bytes: %q", len(pkt), pkt)
		}
		length, perr := strconv.ParseUint(string(pkt[:4]), 16, 32)
		if perr != nil {
			t.Fatalf("ReadPacket returned an unparseable prefix: %q", pkt)
		}
		if length < 4 {
			if len(pkt) != 4 {
				t.Fatalf("magic packet with length %d has %d bytes", length, len(pkt))
			}
			return
		}
		if uint64(len(pkt)) != length {
			t.Fatalf("prefix says %d bytes, packet is %d bytes", length, len(pkt))
		}
	})
}
