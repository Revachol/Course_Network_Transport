package models

// AudiobookChatSendMessage — запрос от браузера по WebSocket.
type AudiobookChatSendMessage struct {
	AudiobookListenerName     string `json:"audiobookListenerName"`
	AudiobookRequestTimestamp int64  `json:"audiobookRequestTimestamp"`
	AudiobookTitle            string `json:"audiobookTitle"`
	AudiobookRequestMode      string `json:"audiobookRequestMode"` // BY_CHAPTER | BY_TIMESTAMP
	AudiobookChapterNumber    int    `json:"audiobookChapterNumber,omitempty"`
	AudiobookStartTimestamp   string `json:"audiobookStartTimestamp,omitempty"`
	AudiobookMessageText      string `json:"audiobookMessageText,omitempty"`
}

// AudiobookStreamTask — задача для агентного уровня.
type AudiobookStreamTask struct {
	AudiobookTitle            string `json:"audiobookTitle"`
	AudiobookRequestTimestamp int64  `json:"audiobookRequestTimestamp"`
	AudiobookRequestMode      string `json:"audiobookRequestMode"`
	AudiobookChapterNumber    int    `json:"audiobookChapterNumber,omitempty"`
	AudiobookStartTimestamp   string `json:"audiobookStartTimestamp,omitempty"`
	AudiobookListenerName     string `json:"audiobookListenerName"`
}

// AudiobookSegment — сегмент, который агент кладёт в Kafka.
type AudiobookSegment struct {
	AudiobookRequestTimestamp    int64  `json:"audiobookRequestTimestamp"`
	TotalAudiobookSegments       int    `json:"totalAudiobookSegments"`
	CurrentAudiobookSegmentIndex int    `json:"currentAudiobookSegmentIndex"`
	AudiobookBinaryData          string `json:"audiobookBinaryData"` // Base64
	AudiobookTitle               string `json:"audiobookTitle,omitempty"`
	AudiobookChapterNumber       int    `json:"audiobookChapterNumber,omitempty"`
	AudiobookListenerName        string `json:"audiobookListenerName,omitempty"`
}

// AudiobookDeliveryMessage — итоговое сообщение браузеру по WebSocket.
type AudiobookDeliveryMessage struct {
	AudiobookListenerName        string `json:"audiobookListenerName"`
	AudiobookRequestTimestamp    int64  `json:"audiobookRequestTimestamp"`
	AudiobookDeliveryStatusError bool   `json:"audiobookDeliveryStatusError"`
	AudiobookFullPayload         string `json:"audiobookFullPayload,omitempty"` // Base64
	AudiobookTitle               string `json:"audiobookTitle"`
	AudiobookChapterNumber       int    `json:"audiobookChapterNumber,omitempty"`
	AudiobookPlaybackStartPoint  string `json:"audiobookPlaybackStartPoint,omitempty"`
}
