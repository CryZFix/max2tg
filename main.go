package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/cryzfix/max2tg/src"
)

func safeInt64(m map[string]interface{}, key string) int64 {
	if v, ok := m[key]; ok {
		if i, ok := v.(int64); ok {
			return i
		}
	}
	return 0
}

func BuildOutput(message src.Message, senderName string, userNames *src.SafeMap, deletionTime *int64, loc *time.Location, notes []string) string {
	timeStr := src.FormatTime(src.GetMessageTime(message), loc)

	text := ""
	if message.FormattedHTMLText != nil {
		text = *message.FormattedHTMLText
	} else {
		text = message.Text
	}

	if strings.HasPrefix(text, "Добавил") || strings.HasPrefix(text, "Присоединился") || strings.HasPrefix(text, "Создал") {
		return "🕐 • " + timeStr + "\n\n" + text
	}

	output := "👤 • " + senderName + "\n🕐 • " + timeStr

	if message.Status == src.MessageStatusEDITED && message.UpdateTime != nil {
		editTimeStr := src.FormatTime(*message.UpdateTime, loc)
		output += "\n✏️ • [Редактировано " + editTimeStr + "]"
	}

	for _, note := range notes {
		output += "\n• " + note
	}

	if message.ForwardedMessage != nil {
		fwdSender := ""
		if message.ForwardedMessage.Channel != nil {
			fwdSender = message.ForwardedMessage.Channel.Name
		} else if message.ForwardedMessage.SenderID != nil {
			uid := strconv.Itoa(*message.ForwardedMessage.SenderID)
			fwdSender = userNames.GetOrDefault(uid, uid)
		}
		if fwdSender == "" {
			fwdSender = strconv.Itoa(message.ForwardedMessage.ID)
		}
		output += "\n• [Пересланное сообщение от " + fwdSender + "]"
		if deletionTime != nil {
			deletionTimeStr := src.FormatTime(*deletionTime, loc)
			output += "\n🗑️ • [Удалено " + deletionTimeStr + "]"
		}
		fwdText := ""
		if message.ForwardedMessage.FormattedHTMLText != nil {
			fwdText = *message.ForwardedMessage.FormattedHTMLText
		} else {
			fwdText = message.ForwardedMessage.Text
		}
		output += "\n\n" + fwdText
	} else {
		if deletionTime != nil {
			deletionTimeStr := src.FormatTime(*deletionTime, loc)
			output += "\n🗑️ • [Удалено " + deletionTimeStr + "]"
		}
		output += "\n\n" + text
	}

	return output
}

func HandleControlMessage(message src.Message, userNames *src.SafeMap, loc *time.Location) string {
	if len(message.Attaches) == 0 {
		return ""
	}

	var controlAttach *src.Attachment
	for i := range message.Attaches {
		attach := message.Attaches[i]
		if attach.Type == src.AttachmentTypeControl {
			controlAttach = &attach
			break
		}
	}
	if controlAttach == nil {
		return ""
	}

	event := controlAttach.Event
	if event == "" || (event != "add" && event != "joinByLink" && event != "remove" && event != "leave" && event != "new") {
		return ""
	}

	timeStr := src.FormatTime(src.GetMessageTime(message), loc)

	getName := func(uid int) string {
		return userNames.GetOrDefault(strconv.Itoa(uid), strconv.Itoa(uid))
	}

	switch event {
	case "joinByLink":
		userID := controlAttach.UserID
		if userID == nil {
			uid := message.SenderID
			userID = &uid
		}
		name := getName(*userID)
		return "🕐 • " + timeStr + "\n\n" + name + " присоединился(-ась) к чату"

	case "add":
		if len(controlAttach.UserIDs) == 0 {
			return ""
		}
		actorName := getName(message.SenderID)
		addedNames := make([]string, len(controlAttach.UserIDs))
		for i, uid := range controlAttach.UserIDs {
			addedNames[i] = getName(uid)
		}
		text := ""
		if len(addedNames) == 1 {
			text = actorName + " добавил(-а) " + addedNames[0] + " в чат"
		} else {
			text = actorName + " добавил(-а) " + strings.Join(addedNames[:len(addedNames)-1], ", ") + " и " + addedNames[len(addedNames)-1] + " в чат"
		}
		return "🕐 • " + timeStr + "\n\n" + text

	case "remove":
		var removedUserIDs []int
		if len(controlAttach.UserIDs) > 0 {
			removedUserIDs = controlAttach.UserIDs
		} else if controlAttach.UserID != nil {
			removedUserIDs = []int{*controlAttach.UserID}
		} else {
			return ""
		}
		actorName := getName(message.SenderID)
		removedNames := make([]string, len(removedUserIDs))
		for i, uid := range removedUserIDs {
			removedNames[i] = getName(uid)
		}
		text := ""
		if len(removedNames) == 1 {
			text = actorName + " удалил(-а) " + removedNames[0] + " из чата"
		} else {
			text = actorName + " удалил(-а) " + strings.Join(removedNames[:len(removedNames)-1], ", ") + " и " + removedNames[len(removedNames)-1] + " из чата"
		}
		return "🕐 • " + timeStr + "\n\n" + text

	case "leave":
		name := getName(message.SenderID)
		return "🕐 • " + timeStr + "\n\n" + name + " покинул(-а) чат"

	case "new":
		actorName := getName(message.SenderID)
		return "🕐 • " + timeStr + "\n\n" + actorName + " создал(-а) новый чат"
	}

	return ""
}

var processingMessages sync.Map

const maxStartupFailureStateKey = "max_startup_failure"

func notifyMaxStartupFailure(db *src.Database, sender *src.TelegramSender, cfg *src.Config, startErr error) {
	if cfg.TGDebugUserID == 0 {
		return
	}
	_, alreadyReported, err := db.GetServiceState(maxStartupFailureStateKey)
	if err != nil {
		src.Logf("Failed to read MAX startup failure state: %v", err)
		return
	}
	if alreadyReported {
		return
	}
	message := fmt.Sprintf("MAX is unavailable; max2tg will retry automatically. Error: %v", startErr)
	if err := sender.SendDebugMessage(message, cfg.TGDebugUserID); err != nil {
		src.Logf("Failed to send MAX startup failure debug message: %v", err)
		return
	}
	if err := db.SetServiceState(maxStartupFailureStateKey, "reported"); err != nil {
		src.Logf("Failed to save MAX startup failure state: %v", err)
	}
}

func notifyMaxStartupRecovery(db *src.Database, sender *src.TelegramSender, cfg *src.Config) {
	if cfg.TGDebugUserID == 0 {
		return
	}
	_, pending, err := db.GetServiceState(maxStartupFailureStateKey)
	if err != nil {
		src.Logf("Failed to read MAX startup failure state: %v", err)
		return
	}
	if !pending {
		return
	}
	if err := sender.SendDebugMessage("MAX is available again; max2tg has started successfully.", cfg.TGDebugUserID); err != nil {
		src.Logf("Failed to send MAX startup recovery debug message: %v", err)
		return
	}
	if err := db.DeleteServiceState(maxStartupFailureStateKey); err != nil {
		src.Logf("Failed to clear MAX startup failure state: %v", err)
	}
}

func tooLargeNote(media *src.MediaFile) string {
	return "[Файл слишком много весит (" + src.FormatFileSize(media.Size) + ")]"
}

func resolveContact(client *src.Client, userNames *src.SafeMap, userID int) string {
	key := strconv.Itoa(userID)
	if name, ok := userNames.Get(key); ok {
		return name
	}
	contacts, err := client.GetContacts([]int{userID})
	if err == nil && len(contacts) > 0 {
		contact := contacts[0]
		name := strings.TrimSpace(contact.FirstName + " " + contact.LastName)
		if name == "" {
			name = key
		}
		userNames.Set(key, name)
		return name
	}
	userNames.Set(key, key)
	return key
}

func ProcessMessage(client *src.Client, db *src.Database, sender *src.TelegramSender, message src.Message, userNames *src.SafeMap, channelNames *src.SafeIntMap, cfg *src.Config) {
	defer func() {
		if r := recover(); r != nil {
			src.Logf("PANIC in ProcessMessage (msgID=%d, chatID=%d): %v", message.ID, message.ChatID, r)
		}
	}()

	route := sender.FindRoute(message.ChatID)
	if route == nil {
		return
	}

	if _, busy := processingMessages.LoadOrStore(message.ID, struct{}{}); busy {
		src.Logf("Message %d is already being processed, skipping duplicate", message.ID)
		return
	}
	defer processingMessages.Delete(message.ID)

	src.Logf("Processing message %d from chat %d (sender %d)", message.ID, message.ChatID, message.SenderID)

	isVirtual := route.TelegramChatID == cfg.DefaultGroupChatID

	if isVirtual {
		chatTitle := fmt.Sprintf("Chat %d", message.ChatID)
		chat := client.GetChat(message.ChatID)
		if chat != nil && chat.Title != "" {
			chatTitle = chat.Title
		} else {
			chats, err := client.GetChatInfo([]int{message.ChatID})
			if err == nil && len(chats) > 0 && chats[0].Title != "" {
				chatTitle = chats[0].Title
			}
		}
		if chatTitle == fmt.Sprintf("Chat %d", message.ChatID) {
			contacts, err := client.GetContacts([]int{message.SenderID})
			if err == nil && len(contacts) > 0 {
				name := strings.TrimSpace(contacts[0].FirstName + " " + contacts[0].LastName)
				if name != "" {
					chatTitle = name
				}
			}
		}
		if _, err := sender.EnsureTopicExists(message.ChatID, chatTitle); err != nil {
			src.Logf("Failed to create topic for chat %d: %v", message.ChatID, err)
			return
		}
	}

	existing, _ := db.GetMessageByMaxID(int64(message.ID))
	if existing != nil {
		return
	}

	src.Logf("Resolving sender contact for message %d", message.ID)
	resolveContact(client, userNames, message.SenderID)

	if message.ForwardedMessage != nil && message.ForwardedMessage.SenderID != nil {
		resolveContact(client, userNames, *message.ForwardedMessage.SenderID)
	}

	if message.ForwardedMessage != nil && message.ForwardedMessage.Channel != nil && message.ForwardedMessage.Channel.ID != 0 {
		channelID := message.ForwardedMessage.Channel.ID
		if _, ok := channelNames.Get(channelID); !ok {
			if message.ForwardedMessage.Channel.Name != "" {
				channelNames.Set(channelID, message.ForwardedMessage.Channel.Name)
			} else if channelID < 0 {
				if chats, err := client.GetChatInfo([]int{channelID}); err == nil && len(chats) > 0 {
					channelNames.Set(channelID, chats[0].Title)
				}
			}
		}
	}

	var controlUserIDs []int
	for _, attach := range message.Attaches {
		if attach.Type == src.AttachmentTypeControl {
			controlUserIDs = append(controlUserIDs, message.SenderID)
			switch attach.Event {
			case "add", "remove":
				controlUserIDs = append(controlUserIDs, attach.UserIDs...)
			case "joinByLink":
				if attach.UserID != nil {
					controlUserIDs = append(controlUserIDs, *attach.UserID)
				}
			}
			break
		}
	}

	if len(controlUserIDs) > 0 {
		uniqueUserIDs := make(map[int]struct{})
		for _, uid := range controlUserIDs {
			uniqueUserIDs[uid] = struct{}{}
		}
		idsToFetch := make([]int, 0, len(uniqueUserIDs))
		for uid := range uniqueUserIDs {
			if _, ok := userNames.Get(strconv.Itoa(uid)); !ok {
				idsToFetch = append(idsToFetch, uid)
			}
		}
		if len(idsToFetch) > 0 {
			contacts, err := client.GetContacts(idsToFetch)
			if err == nil {
				for _, contact := range contacts {
					key := strconv.Itoa(contact.ID)
					fullName := strings.TrimSpace(contact.FirstName + " " + contact.LastName)
					if fullName == "" {
						fullName = key
					}
					userNames.Set(key, fullName)
				}
			} else {
				src.Logf("Failed to fetch contacts for control message: %v", err)
			}
		}
	}

	loc := cfg.GetTimezone()

	if controlOutput := HandleControlMessage(message, userNames, loc); controlOutput != "" {
		tgMsgID, err := sender.SendMessage(controlOutput, message.ChatID, nil)
		if err != nil {
			src.Logf("Failed to send control message to Telegram: %v", err)
			return
		}
		ts := src.GetMessageTime(message)
		db.AddMessage(int64(message.ID), int64(tgMsgID), int64(message.SenderID), ts, 0, message.ChatID)
		src.Logf("Control message %d saved with TG ID %d", message.ID, tgMsgID)
		return
	}

	audios := []*src.MediaFile{}
	audioDurations := []int{}
	audioFiles := []*src.MediaFile{}
	files := []*src.MediaFile{}
	images := []*src.MediaFile{}
	videos := []*src.MediaFile{}

	maxProxy := src.GetMaxProxy(cfg)

	var mediaNotes []string
	collect := func(list *[]*src.MediaFile, media *src.MediaFile) bool {
		if media == nil {
			return false
		}
		if media.TooLarge {
			mediaNotes = append(mediaNotes, tooLargeNote(media))
			return false
		}
		*list = append(*list, media)
		return true
	}

	for _, attach := range message.Attaches {
		switch attach.Type {
		case src.AttachmentTypeAudio:
			if attach.AudioURL != "" {
				media := src.DownloadAudio(attach.AudioURL, attach.AudioID, cfg.DownloadPath, cfg.AudioHeaders, cfg.UserAgent.UserAgent, maxProxy, cfg.MediaDownloadMaxRetries, cfg.MediaDownloadRetryDelay, cfg.SaveMedia, cfg.GetTelegramFileSizeLimit())
				if collect(&audios, media) {
					dur := 0
					if attach.AudioDuration != nil {
						dur = *attach.AudioDuration
					}
					audioDurations = append(audioDurations, dur)
				}
			}
		case src.AttachmentTypeFile:
			url, err := client.GetFileLink(attach, message)
			if err == nil {
				media := src.DownloadFile(url, attach.FileID, attach.FileName, attach.FileSize, cfg.DownloadPath, cfg.UserAgent.UserAgent, maxProxy, cfg.MediaDownloadMaxRetries, cfg.MediaDownloadRetryDelay, cfg.SaveMedia, cfg.GetTelegramFileSizeLimit())
				if src.IsAudioFile(attach.FileName) {
					collect(&audioFiles, media)
				} else {
					collect(&files, media)
				}
			}
		case src.AttachmentTypePhoto:
			if attach.BaseURL != "" && attach.PhotoToken != "" {
				media := src.DownloadPhoto(attach.BaseURL, attach.PhotoToken, attach.PhotoID, cfg.DownloadPath, cfg.UserAgent.UserAgent, maxProxy, cfg.MediaDownloadMaxRetries, cfg.MediaDownloadRetryDelay, cfg.SaveMedia, cfg.GetTelegramFileSizeLimit())
				collect(&images, media)
			}
		case src.AttachmentTypeVideo:
			url, err := client.GetVideoLink(attach, message)
			if err == nil {
				media := src.DownloadVideo(url, attach.VideoID, cfg.DownloadPath, cfg.VideoHeaders, cfg.UserAgent.UserAgent, maxProxy, cfg.MediaDownloadMaxRetries, cfg.MediaDownloadRetryDelay, cfg.SaveMedia, cfg.GetTelegramFileSizeLimit())
				collect(&videos, media)
			}
		}
	}

	if message.ForwardedMessage != nil {
		for _, attach := range message.ForwardedMessage.Attaches {
			switch attach.Type {
			case src.AttachmentTypePhoto:
				if attach.BaseURL != "" && attach.PhotoToken != "" {
					media := src.DownloadPhoto(attach.BaseURL, attach.PhotoToken, attach.PhotoID, cfg.DownloadPath, cfg.UserAgent.UserAgent, maxProxy, cfg.MediaDownloadMaxRetries, cfg.MediaDownloadRetryDelay, cfg.SaveMedia, cfg.GetTelegramFileSizeLimit())
					collect(&images, media)
				}
			case src.AttachmentTypeVideo:
				url, err := client.GetVideoLink(attach, message)
				if err == nil {
					media := src.DownloadVideo(url, attach.VideoID, cfg.DownloadPath, cfg.VideoHeaders, cfg.UserAgent.UserAgent, maxProxy, cfg.MediaDownloadMaxRetries, cfg.MediaDownloadRetryDelay, cfg.SaveMedia, cfg.GetTelegramFileSizeLimit())
					collect(&videos, media)
				}
			case src.AttachmentTypeFile:
				url, err := client.GetFileLink(attach, message)
				if err == nil {
					media := src.DownloadFile(url, attach.FileID, attach.FileName, attach.FileSize, cfg.DownloadPath, cfg.UserAgent.UserAgent, maxProxy, cfg.MediaDownloadMaxRetries, cfg.MediaDownloadRetryDelay, cfg.SaveMedia, cfg.GetTelegramFileSizeLimit())
					if src.IsAudioFile(attach.FileName) {
						collect(&audioFiles, media)
					} else {
						collect(&files, media)
					}
				}
			case src.AttachmentTypeAudio:
				if attach.AudioURL != "" {
					media := src.DownloadAudio(attach.AudioURL, attach.AudioID, cfg.DownloadPath, cfg.AudioHeaders, cfg.UserAgent.UserAgent, maxProxy, cfg.MediaDownloadMaxRetries, cfg.MediaDownloadRetryDelay, cfg.SaveMedia, cfg.GetTelegramFileSizeLimit())
					if collect(&audios, media) {
						dur := 0
						if attach.AudioDuration != nil {
							dur = *attach.AudioDuration
						}
						audioDurations = append(audioDurations, dur)
					}
				}
			}
		}
	}

	senderName := userNames.GetOrDefault(strconv.Itoa(message.SenderID), strconv.Itoa(message.SenderID))
	output := BuildOutput(message, senderName, userNames, nil, loc, mediaNotes)

	var replyToMsgID *int
	if message.Link != nil {
		if linkType, ok := message.Link["type"].(string); ok && linkType == "REPLY" {
			if replyMsg, ok := message.Link["message"].(map[string]interface{}); ok {
				if replyIDVal := replyMsg["id"]; replyIDVal != nil {
					rid := src.ParseID(replyIDVal)
					if rid != 0 {
						existingReply, _ := db.GetMessageByMaxID(int64(rid))
						if existingReply != nil {
							tgID := int(safeInt64(existingReply, "tg_message_id"))
							if tgID != 0 {
								replyToMsgID = &tgID
							}
						}
					}
				}
			}
		}
	}

	var tgMsgID int

	hasMediaFiles := len(images) > 0 || len(videos) > 0 || len(files) > 0
	hasAudio := len(audios) > 0
	hasAudioFiles := len(audioFiles) > 0

	src.Logf("Sending message %d to Telegram (hasMedia=%v, audioCount=%d, audioFileCount=%d)", message.ID, hasMediaFiles, len(audios), len(audioFiles))

	if !hasMediaFiles && !hasAudio && !hasAudioFiles {
		var err error
		tgMsgID, err = sender.SendMessage(output, message.ChatID, replyToMsgID)
		if err != nil {
			src.Logf("Failed to send message to Telegram: %v", err)
			return
		}
	} else {
		if hasMediaFiles {
			allFiles := append(append([]*src.MediaFile{}, images...), append(videos, files...)...)
			caption := output
			if hasAudio || hasAudioFiles {
				caption = ""
			}
			mediaGroupIDs, err := sender.SendMediaGroup(allFiles, caption, message.ChatID, replyToMsgID)
			if err != nil {
				src.Logf("Failed to send media group to Telegram: %v", err)
				return
			}
			if len(mediaGroupIDs) > 0 {
				tgMsgID = mediaGroupIDs[0]
			}
		}

		if hasAudioFiles {
			for _, audioFile := range audioFiles {
				caption := ""
				if !hasMediaFiles && !hasAudio {
					caption = output
				}
				audioMsgID, err := sender.SendAudio(audioFile, caption, message.ChatID, replyToMsgID)
				if err != nil {
					src.Logf("Failed to send audio file to Telegram: %v", err)
				} else if tgMsgID == 0 {
					tgMsgID = audioMsgID
				}
			}
		}

		if hasAudio {
			for i, audio := range audios {
				dur := 0
				if i < len(audioDurations) {
					dur = audioDurations[i]
				}
				_, err := sender.SendVoice(audio, message.ChatID, replyToMsgID, dur)
				if err != nil {
					src.Logf("Failed to send voice to Telegram: %v", err)
				}
			}
		}

		if hasAudio || (hasAudioFiles && hasMediaFiles) {
			textMsgID, err := sender.SendMessage(output, message.ChatID, nil)
			if err != nil {
				src.Logf("Failed to send audio caption message to Telegram: %v", err)
			} else if tgMsgID == 0 {
				tgMsgID = textMsgID
			}
		}
	}

	ts := src.GetMessageTime(message)
	db.AddMessage(int64(message.ID), int64(tgMsgID), int64(message.SenderID), ts, 0, message.ChatID)
	src.Logf("Message %d sent to Telegram with TG ID %d", message.ID, tgMsgID)
}

func HandleEditedMessage(client *src.Client, db *src.Database, sender *src.TelegramSender, message src.Message, userNames *src.SafeMap, channelNames *src.SafeIntMap, cfg *src.Config) {
	route := sender.FindRoute(message.ChatID)
	if route == nil {
		return
	}

	existing, err := db.GetMessageByMaxID(int64(message.ID))
	if err != nil || existing == nil {
		src.Logf("Edited message %d not found in database", message.ID)
		return
	}

	resolveContact(client, userNames, message.SenderID)

	if message.ForwardedMessage != nil && message.ForwardedMessage.SenderID != nil {
		resolveContact(client, userNames, *message.ForwardedMessage.SenderID)
	}

	loc := cfg.GetTimezone()
	senderName := userNames.GetOrDefault(strconv.Itoa(message.SenderID), strconv.Itoa(message.SenderID))
	output := BuildOutput(message, senderName, userNames, nil, loc, nil)

	tgMsgID := int(safeInt64(existing, "tg_message_id"))
	if tgMsgID == 0 {
		src.Logf("Edited message %d has no valid tg_message_id in database, skipping", message.ID)
		return
	}

	hasAttachments := false
	for _, a := range message.Attaches {
		if a.Type == src.AttachmentTypePhoto || a.Type == src.AttachmentTypeVideo ||
			a.Type == src.AttachmentTypeFile || a.Type == src.AttachmentTypeAudio {
			hasAttachments = true
			break
		}
	}
	if !hasAttachments && message.ForwardedMessage != nil {
		for _, a := range message.ForwardedMessage.Attaches {
			if a.Type == src.AttachmentTypePhoto || a.Type == src.AttachmentTypeVideo ||
				a.Type == src.AttachmentTypeFile || a.Type == src.AttachmentTypeAudio {
				hasAttachments = true
				break
			}
		}
	}

	if hasAttachments {
		err = sender.EditMessageCaption(tgMsgID, output, message.ChatID)
		if err != nil {
			err = sender.EditMessageText(tgMsgID, output, message.ChatID)
		}
	} else {
		err = sender.EditMessageText(tgMsgID, output, message.ChatID)
	}
	if err != nil {
		src.Logf("Failed to edit message %d in Telegram: %v", message.ID, err)
	} else {
		src.Logf("Message %d edited in Telegram", message.ID)
		editTime := src.GetMessageTime(message)
		if message.UpdateTime != nil {
			editTime = *message.UpdateTime
		}
		if editTime > 0 {
			db.UpdateMessageEditedAt(int64(message.ID), editTime)
		}
	}
}

func HandleDeletedMessage(client *src.Client, db *src.Database, sender *src.TelegramSender, message src.Message, userNames *src.SafeMap, channelNames *src.SafeIntMap, cfg *src.Config) {
	route := sender.FindRoute(message.ChatID)
	if route == nil {
		return
	}

	tgMessageID, linkedMaxChatID, found, err := db.GetTelegramMessageForMaxID(int64(message.ID))
	if err != nil || !found {
		src.Logf("Deleted message %d not found in database", message.ID)
		return
	}

	tgMsgID := int(tgMessageID)
	if tgMsgID == 0 {
		src.Logf("Deleted message %d has no valid tg_message_id in database, skipping", message.ID)
		return
	}

	// Use the route stored with the mapping. A deletion notification may omit
	// or alter chatId, while the database value identifies the original
	// Telegram destination (including its forum topic).
	maxChatID := linkedMaxChatID
	if maxChatID == 0 && message.ChatID != 0 {
		maxChatID = message.ChatID
	}
	src.Logf("Marking deleted MAX message %d in Telegram message %d (MAX chat %d)", message.ID, tgMsgID, maxChatID)

	if !cfg.SaveDeleted {
		err = sender.DeleteMessage(tgMsgID, maxChatID)
		if err != nil {
			src.Logf("Failed to delete message %d in Telegram: %v", message.ID, err)
		} else {
			db.DeleteMessageByMaxID(int64(message.ID))
			src.Logf("Message %d deleted from Telegram and database", message.ID)
		}
		return
	}

	resolveContact(client, userNames, message.SenderID)

	if message.ForwardedMessage != nil && message.ForwardedMessage.SenderID != nil {
		resolveContact(client, userNames, *message.ForwardedMessage.SenderID)
	}

	senderName := userNames.GetOrDefault(strconv.Itoa(message.SenderID), strconv.Itoa(message.SenderID))

	var deletionTimestamp int64
	if message.UpdateTime != nil {
		deletionTimestamp = *message.UpdateTime
	} else {
		deletionTimestamp = time.Now().Unix()
	}

	loc := cfg.GetTimezone()
	output := BuildOutput(message, senderName, userNames, &deletionTimestamp, loc, nil)

	hasAttachments := len(message.Attaches) > 0
	if message.ForwardedMessage != nil {
		hasAttachments = hasAttachments || len(message.ForwardedMessage.Attaches) > 0
	}

	if hasAttachments {
		err = sender.EditMessageCaption(tgMsgID, output, maxChatID)
		if err != nil {
			err = sender.EditMessageText(tgMsgID, output, maxChatID)
		}
	} else {
		err = sender.EditMessageText(tgMsgID, output, maxChatID)
	}
	if err != nil {
		src.Logf("Failed to mark deleted MAX message %d in Telegram message %d: %v", message.ID, tgMsgID, err)
	}
}

func SyncChatHistory(client *src.Client, db *src.Database, sender *src.TelegramSender, userNames *src.SafeMap, channelNames *src.SafeIntMap, cfg *src.Config, chatID int) {
	src.Logf("Starting chat history synchronization for chat %d...", chatID)

	messages, err := client.GetMessages(chatID, cfg.SyncHistoryDepth, 0, nil)
	if err != nil {
		src.Logf("Failed to get chat history: %v", err)
		return
	}

	for _, msg := range messages {
		if msg.Status == src.MessageStatusREMOVED {
			continue
		}

		existing, _ := db.GetMessageByMaxID(int64(msg.ID))
		if existing == nil {
			src.Logf("Found historical message %d, sending to Telegram", msg.ID)
			ProcessMessage(client, db, sender, msg, userNames, channelNames, cfg)
		} else {
			if msg.Status == src.MessageStatusEDITED {
				updateTime := src.GetMessageTime(msg)
				if msg.UpdateTime != nil {
					updateTime = *msg.UpdateTime
				}
				storedEditTime := safeInt64(existing, "edited_at")
				if updateTime > storedEditTime {
					src.Logf("Message %d was edited, updating in Telegram", msg.ID)
					HandleEditedMessage(client, db, sender, msg, userNames, channelNames, cfg)
				}
			}
		}
	}

	src.Logf("Chat history synchronization completed.")
}

func main() {
	configPath, mobileLogin, mobileDebug, err := parseStartupArgs(os.Args[1:])
	if err != nil {
		fmt.Printf("%v\nUsage: max2tg [config.yml] | max2tg mobile-login [--debug] [config.yml]\n", err)
		os.Exit(2)
	}

	cfg, err := src.LoadConfig(configPath)
	if err != nil {
		fmt.Printf("Failed to load config: %v\n", err)
		os.Exit(1)
	}

	if err := src.SetupLogger(cfg.LogPath, cfg.Timezone); err != nil {
		fmt.Printf("Failed to setup logger: %v\n", err)
		os.Exit(1)
	}
	defer src.CloseLogger()
	if mobileLogin {
		if err := src.LoginMobileSessionWithOptions(cfg, os.Stdin, os.Stdout, src.MobileLoginOptions{Debug: mobileDebug}); err != nil {
			fmt.Printf("Mobile login failed: %v\n", err)
			os.Exit(1)
		}
		return
	}
	src.Logf("Starting %s...", src.GetVersionInfo())

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	latestVersion, updateAvailable, err := src.CheckForUpdates(ctx)
	cancel()

	if err != nil {
		src.Logf("Failed to check for updates: %v", err)
	} else if updateAvailable {
		src.Logf("New version available: %s (current: %s). Download: %s/releases/latest", latestVersion, src.AppVersion, src.RepositoryURL)
	} else {
		src.Logf("Application is up to date (%s)", src.AppVersion)
	}

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, os.Interrupt, syscall.SIGTERM)

	go func() {
		<-stop
		src.Logf("Stopped!")
		os.Exit(0)
	}()

	db, err := src.NewDatabase(cfg.DBPath)
	if err != nil {
		src.Logf("Failed to initialize database: %v", err)
		return
	}
	defer db.Close()

	src.StartDownloadCleanup(cfg)

	telegramSender := src.NewTelegramSender(cfg.TGToken, cfg.ChatRoutes, cfg, db)

	userNames := src.NewSafeMap()
	channelNames := src.NewSafeIntMap()

	client := src.NewClient(cfg)

	client.OnMessage(func(message src.Message) {
		ProcessMessage(client, db, telegramSender, message, userNames, channelNames, cfg)
	})

	client.OnEdited(func(message src.Message) {
		HandleEditedMessage(client, db, telegramSender, message, userNames, channelNames, cfg)
	})

	client.OnDeleted(func(message src.Message) {
		HandleDeletedMessage(client, db, telegramSender, message, userNames, channelNames, cfg)
	})

	client.OnDisconnected(func(reason string) {
		src.Logf("Disconnected: %s", reason)
		if cfg.TGDebugUserID != 0 {
			if err := telegramSender.SendDebugMessage("Disconnected: "+reason, cfg.TGDebugUserID); err != nil {
				src.Logf("Failed to send disconnect debug message: %v", err)
			}
		}
	})

	client.OnAfterReconnect(func() {
		src.Logf("Reconnected!")
		if cfg.TGDebugUserID != 0 {
			if err := telegramSender.SendDebugMessage("Reconnected!", cfg.TGDebugUserID); err != nil {
				src.Logf("Failed to send reconnect debug message: %v", err)
			}
		}
		for _, chatID := range telegramSender.GetAllMaxChatIDs() {
			SyncChatHistory(client, db, telegramSender, userNames, channelNames, cfg, chatID)
		}
	})

	client.OnAuthenticationFailure(func(err error) {
		src.Logf("MAX authorization requires attention: %v", err)
		if cfg.TGDebugUserID == 0 {
			return
		}
		message := "MAX authorization failed. Update MAX_TOKEN in the .env file to restore the session automatically."
		if authErr, ok := err.(*src.AuthenticationError); ok && authErr.Code != "" {
			message = fmt.Sprintf("MAX authorization failed (%s). Update MAX_TOKEN in the .env file to restore the session automatically.", authErr.Code)
		}
		if sendErr := telegramSender.SendDebugMessage(message, cfg.TGDebugUserID); sendErr != nil {
			src.Logf("Failed to send authorization debug message: %v", sendErr)
		}
	})

	client.OnAuthenticationRestored(func() {
		src.Logf("MAX session restored")
		if cfg.TGDebugUserID != 0 {
			if err := telegramSender.SendDebugMessage("MAX session restored!", cfg.TGDebugUserID); err != nil {
				src.Logf("Failed to send authorization recovery debug message: %v", err)
			}
		}
	})

	if err := client.Start(); err != nil {
		src.Logf("Failed to start client: %v", err)
		notifyMaxStartupFailure(db, telegramSender, cfg, err)
		// A failed initial connection is not a clean shutdown. In particular,
		// systemd's Restart=on-failure only retries the process when it exits
		// with a non-zero status.
		os.Exit(1)
	}

	me := client.GetMe()
	if me == nil {
		src.Logf("Failed to get client info")
		os.Exit(1)
	}
	notifyMaxStartupRecovery(db, telegramSender, cfg)
	src.Logf("Connected as %s (ID: %d)", me.FirstName, me.ID)

	explicitRouteIDs := make(map[int]bool)
	for _, route := range cfg.ChatRoutes {
		explicitRouteIDs[route.MaxChatID] = true
		targetChat := client.GetChat(route.MaxChatID)
		if targetChat == nil {
			src.Logf("Chat %d not found", route.MaxChatID)
			continue
		}

		for userID := range targetChat.Participants {
			resolveContact(client, userNames, userID)
		}

		SyncChatHistory(client, db, telegramSender, userNames, channelNames, cfg, route.MaxChatID)
	}

	for _, chatID := range telegramSender.GetAllMaxChatIDs() {
		if !explicitRouteIDs[chatID] {
			SyncChatHistory(client, db, telegramSender, userNames, channelNames, cfg, chatID)
		}
	}

	go telegramSender.StartPolling(client, db)

	select {}
}

func parseStartupArgs(args []string) (configPath string, mobileLogin, mobileDebug bool, err error) {
	configPath = "data/config.yml"
	if len(args) == 0 {
		return configPath, false, false, nil
	}
	if args[0] != "mobile-login" {
		if len(args) != 1 {
			return "", false, false, fmt.Errorf("unexpected arguments")
		}
		return args[0], false, false, nil
	}
	mobileLogin = true
	for _, arg := range args[1:] {
		switch arg {
		case "--debug":
			mobileDebug = true
		case "--help", "-h":
			return "", false, false, fmt.Errorf("help requested")
		default:
			if strings.HasPrefix(arg, "-") || configPath != "data/config.yml" {
				return "", false, false, fmt.Errorf("unexpected argument %q", arg)
			}
			configPath = arg
		}
	}
	return configPath, mobileLogin, mobileDebug, nil
}
