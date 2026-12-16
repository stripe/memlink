package memcache

import (
	"bufio"
	"bytes"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestReadCLRF(t *testing.T) {
	tests := []struct {
		name      string
		input     string
		expectErr bool
	}{
		{"Valid CLRF", "\r\n", false},
		{"Invalid CLRF", "xx", true},
		{"Partial CLRF", "\r", true},
		{"Empty Input", "", true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			reader := bufio.NewReader(bytes.NewBufferString(tc.input))
			err := ReadCLRF(reader)
			if tc.expectErr {
				assert.Error(t, err, tc.name)
			} else {
				assert.NoError(t, err, tc.name)
			}
		})
	}
}

func TestReadMNResp(t *testing.T) {
	tests := []struct {
		name      string
		input     string
		expectErr bool
	}{
		{"Valid MNResp", "MN\r\n", false},
		{"Invalid MNResp: Wrong Start", "XM\r\n", true},
		{"Invalid MNResp: Missing CLRF", "MNxx", true},
		{"Empty Input", "", true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			reader := bufio.NewReader(bytes.NewBufferString(tc.input))
			err := ReadMNResp(reader)
			if tc.expectErr {
				assert.Error(t, err, tc.name)
			} else {
				assert.NoError(t, err, tc.name)
			}
		})
	}
}

func TestIsLegalMemcacheKey(t *testing.T) {
	tests := []struct {
		key        string
		isLegalKey bool
	}{
		{"validKey", true},
		{string(make([]byte, 251)), false},
		{"contain space", false},
		{"contains\tspecialchar", false},
	}

	for _, tc := range tests {
		t.Run(tc.key, func(t *testing.T) {
			assert.Equal(t, tc.isLegalKey, isLegalMemcacheKey(tc.key))
		})
	}
}

func TestWriteKey(t *testing.T) {
	var buffer bytes.Buffer
	assert.NoError(t, writeKey(&buffer, "testKey"))
	expected := "testKey "
	assert.Equal(t, expected, buffer.String())
}

func TestWriteOpaque(t *testing.T) {
	var buffer bytes.Buffer
	writeOpaque(&buffer, 12345)
	expected := "O12345 "
	assert.Equal(t, expected, buffer.String())
}

func TestWriteCasId(t *testing.T) {
	var buffer bytes.Buffer
	writeCasId(&buffer, 67890)
	expected := "C67890 "
	assert.Equal(t, expected, buffer.String())
}

func TestWriteTTL(t *testing.T) {
	var buffer bytes.Buffer
	writeTTL(&buffer, 3600)
	expected := "T3600 "
	assert.Equal(t, expected, buffer.String())
}

func TestWriteBlockTTL(t *testing.T) {
	var buffer bytes.Buffer
	writeBlockTTL(&buffer, 7200)
	expected := "N7200 "
	assert.Equal(t, expected, buffer.String())
}

func TestWriteRecacheTTL(t *testing.T) {
	var buffer bytes.Buffer
	writeRecacheTTL(&buffer, 1800)
	expected := "R1800 "
	assert.Equal(t, expected, buffer.String())
}

func TestUnicodeWhitespaceKeysRejected(t *testing.T) {
	for _, k := range []string{"a\u00a033", "a\u008533", "a\u200333", "a\u202833"} {
		if isLegalMemcacheKey(k) {
			t.Errorf("key %q should be illegal", k)
		}
	}
}

func TestMetaGetDecodeDoesNotSplitOnUnicodeWhitespace(t *testing.T) {
	in := "EN kattacker\u00a033\r\nNEXT"
	r := bufio.NewReader(strings.NewReader(in))
	d := &MetaGetDecoder{}
	if err := d.Decode(r); err != nil {
		t.Fatal(err)
	}
	if d.Value != nil {
		t.Fatalf("unexpected value %q", d.Value)
	}
	if d.ItemKey != "attacker\u00a033" {
		t.Fatalf("key = %q", d.ItemKey)
	}
	rest, _ := r.ReadString('T')
	if rest != "NEXT" {
		t.Fatalf("stream desynced: %q", rest)
	}
}
