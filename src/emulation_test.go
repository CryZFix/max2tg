package src

import "testing"

func TestWebClientSyncRequestFrames(t *testing.T) {
	participants := map[int]int{1: 0}
	for id := 2; id <= 32; id++ {
		participants[id] = 0
	}
	requests := webClientSyncRequests(NewRequestBuilder(nil), &Me{ID: 1}, []Chat{
		{ID: -100, Participants: participants},
		{ID: -101, Participants: map[int]int{2: 0}},
	})
	want := []Opcode{GET_CHATS, GET_CHATS, GET_CONTACTS, SYNC_BANNERS, PING, GET_STORIES, SYNC_FOLDERS,
		SYNC_ASSETS, SYNC_ASSETS, SYNC_ASSETS, SYNC_ASSETS, GET_STORIES_PREVIEWS, GET_PRESENCE}
	if len(requests) != len(want) {
		t.Fatalf("got %d requests, want %d", len(requests), len(want))
	}

	for i, request := range requests {
		frame, err := buildWebSocketFrame(nil, request)
		if err != nil {
			t.Fatalf("encode opcode %d: %v", want[i], err)
		}
		decoded, err := decodeWebSocketFrame(frame)
		if err != nil {
			t.Fatalf("decode opcode %d: %v", want[i], err)
		}
		if decoded["opcode"] != int(want[i]) || decoded["seq"] != i {
			t.Fatalf("unexpected request %d: %v", i, decoded)
		}

		payload := decoded["payload"].(map[string]interface{})
		switch want[i] {
		case GET_STORIES_PREVIEWS:
			owners := payload["owners"].([]interface{})
			if len(owners) != maxStoriesOwners || ParseID(owners[0].(map[string]interface{})["ownerId"]) != 2 {
				t.Fatalf("unexpected story owners: %v", owners)
			}
		case GET_PRESENCE:
			ids := payload["contactIds"].([]interface{})
			if len(ids) != 31 || ParseID(ids[0]) != 2 || ParseID(ids[len(ids)-1]) != 32 {
				t.Fatalf("unexpected presence IDs: %v", ids)
			}
		}
	}
}

func TestWebClientEmulationDisabledByDefault(t *testing.T) {
	client := NewClient(&Config{})
	client.connection.connected.Store(true)
	client.EmulateWebClient()
	client.OpenChat(-100)

	if got := client.connection.GetRequestBuilder().Ping()["seq"]; got != 0 {
		t.Fatalf("disabled emulation consumed request sequences: next = %v", got)
	}
}
