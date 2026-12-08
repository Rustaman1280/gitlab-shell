package pktline

import (
	"bytes"
	"testing"
)

// A length prefix is exactly four hexadecimal digits. strconv.ParseInt also
// accepts a leading sign, so "+009" and "+000" used to frame as packets even
// though Git rejects them. Found by FuzzScanner.
func TestScannerRejectsSignedLengthPrefix(t *testing.T) {
	for _, input := range []string{"+009done\n", "+000", "-001"} {
		scanner := NewScanner(bytes.NewReader([]byte(input)))
		if scanner.Scan() {
			t.Errorf("scanner accepted %q as packet %q", input, scanner.Bytes())
		}
		if err := scanner.Err(); err == nil {
			t.Errorf("scanner returned no error for %q", input)
		}
	}
}
