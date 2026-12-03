package src

import (
	"encoding/binary"
	"encoding/hex"
	"strings"
	"testing"

	"github.com/pierrec/lz4/v4"
)

func TestBuildWebSocketFrameUsesBinaryWebProtocol(t *testing.T) {
	cfg := &Config{
		DeviceID: "device-id",
		UserAgent: &UserAgentConfig{
			UserAgent: "test-agent", Locale: "en", DeviceLocale: "en-US",
			OSVersion: "Linux", DeviceName: "Firefox", AppVersion: "26.11.9",
			Screen: "1080x1920 1.0x", Timezone: "Europe/Samara",
		},
	}
	frame, err := buildWebSocketFrame(cfg, WebSocketPayload{"seq": 0, "opcode": int(INIT), "payload": map[string]interface{}{}})
	if err != nil {
		t.Fatalf("buildWebSocketFrame: %v", err)
	}
	if frame[0] != 0x0a || binary.BigEndian.Uint16(frame[4:6]) != uint16(INIT) || frame[6] != 2 {
		t.Fatalf("unexpected frame header: %x", frame[:mobileFrameHeader])
	}
	payload, err := decodeMobilePayload(frame[mobileFrameHeader:], frame[6])
	if err != nil {
		t.Fatalf("decodeMobilePayload: %v", err)
	}
	if payload["deviceId"] != cfg.DeviceID {
		t.Fatalf("deviceId = %v, want %q", payload["deviceId"], cfg.DeviceID)
	}
}

func TestDecodeWebSocketFrame(t *testing.T) {
	frame, err := buildMobileRequestFrame(7, uint16(GET_CHATS), map[string]interface{}{"chats": []interface{}{}}, 2, nil)
	if err != nil {
		t.Fatalf("buildMobileRequestFrame: %v", err)
	}
	frame[1] = 1 // response command
	payload, err := decodeWebSocketFrame(frame)
	if err != nil {
		t.Fatalf("decodeWebSocketFrame: %v", err)
	}
	if cmd, _ := parseInt(payload["cmd"]); cmd != 1 {
		t.Fatalf("cmd = %d, want 1", cmd)
	}
	if seq, _ := parseInt(payload["seq"]); seq != 7 {
		t.Fatalf("seq = %d, want 7", seq)
	}
	if opcode, _ := parseInt(payload["opcode"]); opcode != int(GET_CHATS) {
		t.Fatalf("opcode = %d, want %d", opcode, GET_CHATS)
	}
}

func TestDecodeWebSocketFrameAcceptsEmptyPing(t *testing.T) {
	frame := make([]byte, mobileFrameHeader)
	frame[0] = 0x0a
	frame[1] = 1
	binary.BigEndian.PutUint16(frame[2:4], 12)
	binary.BigEndian.PutUint16(frame[4:6], uint16(PING))
	payload, err := decodeWebSocketFrame(frame)
	if err != nil {
		t.Fatalf("decodeWebSocketFrame: %v", err)
	}
	if opcode, _ := parseInt(payload["opcode"]); opcode != int(PING) {
		t.Fatalf("opcode = %d, want %d", opcode, PING)
	}
	if _, ok := payload["payload"].(map[string]interface{}); !ok {
		t.Fatalf("empty PING response payload has type %T", payload["payload"])
	}
}

func TestDecodeMAXIntegerExtension(t *testing.T) {
	body, err := hex.DecodeString("82a6636861744964c70501d20de1e13aa6757365724964c70501d200210cc4")
	if err != nil {
		t.Fatal(err)
	}
	payload, err := decodeMobilePayload(body, 0)
	if err != nil {
		t.Fatalf("decodeMobilePayload: %v", err)
	}
	if chatID, ok := parseInt(payload["chatId"]); !ok || chatID != 232907066 {
		t.Fatalf("chatId = %v, want 232907066", payload["chatId"])
	}
}

func TestDecodeMAXRejectsInvalidMessagePackSizes(t *testing.T) {
	tests := []struct {
		name string
		hex  string
		want string
	}{
		{"map", "dfffffffff", "collection length"},
		{"nested array", "81a178ddffffffff", "collection length"},
		{"binary", "81a178c6ffffffff", "scalar length"},
		{"extension", "81a178c9ffffffff01", "scalar length"},
		{"depth", "81a178" + strings.Repeat("91", maxMAXDepth) + "c0", "nesting"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			body, err := hex.DecodeString(tt.hex)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := decodeMobilePayload(body, 0); err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("decodeMobilePayload error = %v, want %q", err, tt.want)
			}
		})
	}
}

func TestDecodeMAXSkipsInvalidMapInPrefix(t *testing.T) {
	body := []byte{0xdf, 0xff, 0xff, 0xff, 0xff, 0x81, 0xa1, 'x', 0x01}
	payload, err := decodeMobilePayload(body, 0)
	if err != nil || payload["x"] != int8(1) {
		t.Fatalf("decodeMobilePayload = %v, %v", payload, err)
	}
}

func TestDecodeMAXRejectsOversizedLZ4Output(t *testing.T) {
	body := make([]byte, maxMAXDecodedBody+1)
	compressed := make([]byte, lz4.CompressBlockBound(len(body)))
	n, err := lz4.CompressBlock(body, compressed, nil)
	if err != nil || n == 0 {
		t.Fatalf("compressing test payload: n=%d, err=%v", n, err)
	}
	if _, err := decodeMobilePayload(compressed[:n], 2); err == nil || !strings.Contains(err.Error(), "output exceeds") {
		t.Fatalf("decodeMobilePayload error = %v, want an LZ4 size error", err)
	}
}

func TestMessageIDRequestsUseIntegers(t *testing.T) {
	builder := NewRequestBuilder(nil)
	const messageID int64 = 117640012376257622

	tests := []struct {
		name    string
		payload WebSocketPayload
		key     string
	}{
		{"get", builder.GetMessage(42, messageID), "messageIds"},
		{"edit", builder.EditMessage(42, messageID, "text", nil), "messageId"},
		{"delete", builder.DeleteMessage(42, messageID), "messageIds"},
		{"reaction", builder.SetReaction(42, messageID, "👍"), "messageId"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			body := tt.payload["payload"].(map[string]interface{})
			value := body[tt.key]
			if ids, ok := value.([]int64); ok {
				if len(ids) != 1 || ids[0] != messageID {
					t.Fatalf("message IDs = %v, want [%d]", ids, messageID)
				}
				return
			}
			if id, ok := value.(int64); !ok || id != messageID {
				t.Fatalf("message ID has type/value %T/%v, want int64/%d", value, value, messageID)
			}
		})
	}
}

func TestWebSocketAcknowledgementUsesServerSequence(t *testing.T) {
	frame, err := buildWebSocketFrame(nil, WebSocketPayload{
		"cmd": 1, "seq": 129, "opcode": int(PING), "payload": nil,
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(frame) != mobileFrameHeader || frame[1] != 1 {
		t.Fatalf("expected empty response frame, got %x", frame)
	}
	payload, err := decodeWebSocketFrame(frame)
	if err != nil {
		t.Fatal(err)
	}
	if payload["seq"] != 129 || payload["opcode"] != int(PING) {
		t.Fatalf("unexpected acknowledgement: %v", payload)
	}
}

func TestReadMessageUsesMAXIDsAndTimestamp(t *testing.T) {
	const chatID, messageID, timestamp = -72037306845707, 72137912341234, 1784000123456
	request := NewRequestBuilder(nil).ReadMessage(chatID, messageID, timestamp)
	frame, err := buildWebSocketFrame(nil, request)
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := decodeWebSocketFrame(frame)
	if err != nil {
		t.Fatal(err)
	}
	body, ok := decoded["payload"].(map[string]interface{})
	if !ok {
		t.Fatalf("unexpected read mark payload: %v", decoded)
	}
	if decoded["opcode"] != int(CHAT_MARK) || body["type"] != "READ_MESSAGE" {
		t.Fatalf("unexpected read mark request: %v", decoded)
	}
	if ParseID(body["chatId"]) != chatID || ParseID(body["messageId"]) != messageID {
		t.Fatalf("incorrect read mark IDs: %v", body)
	}
	if mark, ok := parseInt64(body["mark"]); !ok || mark != timestamp {
		t.Fatalf("incorrect read mark timestamp: %v", body["mark"])
	}
}
