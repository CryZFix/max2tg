package src

import "slices"

const maxStoriesOwners = 30

// EmulateWebClient sends the optional web-client service requests after login.
func (c *Client) EmulateWebClient() {
	if !c.config.ClientEmulation || !c.connection.IsConnected() {
		return
	}

	c.emulationMu.Lock()
	defer c.emulationMu.Unlock()
	c.openChatID = 0

	requests := webClientSyncRequests(c.connection.GetRequestBuilder(), c.GetMe(), c.GetChats())
	for _, request := range requests {
		if err := c.connection.send(request); err != nil {
			Logf("Client emulation request %v failed: %v", request["opcode"], err)
			return
		}
	}
}

func webClientSyncRequests(rb *RequestBuilder, me *Me, chats []Chat) []WebSocketPayload {
	chatIDs := make([]int, 0, len(chats))
	contacts := make(map[int]struct{})
	for _, chat := range chats {
		chatIDs = append(chatIDs, chat.ID)
		for userID := range chat.Participants {
			if me == nil || userID != me.ID {
				contacts[userID] = struct{}{}
			}
		}
	}

	requests := []WebSocketPayload{rb.GetChats([]int{0})}
	if len(chatIDs) > 0 {
		requests = append(requests, rb.GetChats(chatIDs))
	}
	if me != nil {
		requests = append(requests, rb.GetContacts([]int{me.ID}))
	}
	requests = append(requests,
		rb.buildBaseRequest(SYNC_BANNERS, map[string]interface{}{"bannersSync": 0}),
		rb.Ping(),
		rb.buildBaseRequest(GET_STORIES, map[string]interface{}{"cursor": "0", "count": len(chats)}),
		rb.buildBaseRequest(SYNC_FOLDERS, map[string]interface{}{"folderSync": 0}),
	)
	for _, asset := range []string{"STICKER", "FAVORITE_STICKER", "REACTION", "ANIMOJI_SET"} {
		requests = append(requests, rb.buildBaseRequest(SYNC_ASSETS, map[string]interface{}{"type": asset, "sync": 0}))
	}
	if len(contacts) == 0 {
		return requests
	}

	contactIDs := make([]maxInteger, 0, len(contacts))
	for id := range contacts {
		contactIDs = append(contactIDs, maxInteger(id))
	}
	slices.Sort(contactIDs)

	type storyOwner struct {
		Type int        `msgpack:"type" json:"type"`
		ID   maxInteger `msgpack:"ownerId" json:"ownerId"`
	}
	owners := make([]storyOwner, min(len(contactIDs), maxStoriesOwners))
	for i := range owners {
		owners[i].ID = contactIDs[i]
	}
	return append(requests,
		rb.buildBaseRequest(GET_STORIES_PREVIEWS, map[string]interface{}{"owners": owners}),
		rb.buildBaseRequest(GET_PRESENCE, map[string]interface{}{"contactIds": contactIDs}),
	)
}

// OpenChat switches the optional web-client subscription before a history sync.
func (c *Client) OpenChat(chatID int) {
	if !c.config.ClientEmulation || !c.connection.IsConnected() || chatID == 0 {
		return
	}

	c.emulationMu.Lock()
	defer c.emulationMu.Unlock()

	if c.openChatID == chatID {
		return
	}
	if c.openChatID != 0 {
		if err := c.UnsubscribeFromChat(c.openChatID); err != nil {
			Logf("Failed to unsubscribe from MAX chat %d: %v", c.openChatID, err)
			return
		}
		c.openChatID = 0
	}
	if err := c.SubscribeToChat(chatID); err != nil {
		Logf("Failed to subscribe to MAX chat %d: %v", chatID, err)
		return
	}
	c.openChatID = chatID
}
