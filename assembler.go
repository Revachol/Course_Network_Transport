package main

import (
	"encoding/base64"
	"fmt"
	"log"
	"math/rand"
	"sort"
	"sync"
	"time"
)

const (
	lossPercent = 4   // вероятность потери сегмента, %
	timerSec    = 2   // интервал сборки, секунды
	maxCycles   = 30  // 30 × 2s = 60 секунд ожидания до отправки с ошибкой
)

// assemblyBuffer хранит состояние сборки одного запроса.
type assemblyBuffer struct {
	ListenerName  string
	Title         string
	ChapterNumber int
	StartPoint    string
	Expected      int
	Segments      map[int][]byte // index → сырые байты
	Cycles        int
	lastSeenCount int // количество сегментов на прошлом тике, для детекции остановки
}

// Assembler управляет буферами сборки.
type Assembler struct {
	mu      sync.Mutex
	buffers map[int64]*assemblyBuffer
	hub     *Hub
}

func NewAssembler(hub *Hub) *Assembler {
	return &Assembler{
		buffers: make(map[int64]*assemblyBuffer),
		hub:     hub,
	}
}

// Expect регистрирует ожидаемую сборку сразу после отправки задачи агенту.
func (a *Assembler) Expect(req AudiobookChatSendMessage) {
	startPoint := ""
	if req.AudiobookRequestMode == "BY_CHAPTER" {
		startPoint = fmt.Sprintf("Глава %d", req.AudiobookChapterNumber)
	} else {
		startPoint = fmt.Sprintf("с %s", req.AudiobookStartTimestamp)
	}

	a.mu.Lock()
	defer a.mu.Unlock()
	a.buffers[req.AudiobookRequestTimestamp] = &assemblyBuffer{
		ListenerName:  req.AudiobookListenerName,
		Title:         req.AudiobookTitle,
		ChapterNumber: req.AudiobookChapterNumber,
		StartPoint:    startPoint,
		Segments:      make(map[int][]byte),
	}
}

// AddSegment добавляет сегмент в буфер с имитацией потери 4%.
func (a *Assembler) AddSegment(seg AudiobookSegment) {
	if rand.Intn(100) < lossPercent {
		log.Printf("LOST segment %d/%d for request %d",
			seg.CurrentAudiobookSegmentIndex, seg.TotalAudiobookSegments, seg.AudiobookRequestTimestamp)
		return
	}

	raw, err := base64.StdEncoding.DecodeString(seg.AudiobookBinaryData)
	if err != nil {
		log.Printf("base64 decode error: %v", err)
		return
	}

	a.mu.Lock()
	defer a.mu.Unlock()

	buf, ok := a.buffers[seg.AudiobookRequestTimestamp]
	if !ok {
		// Буфер создаётся на лету, если Expect не был вызван
		buf = &assemblyBuffer{
			ListenerName:  seg.AudiobookListenerName,
			Title:         seg.AudiobookTitle,
			ChapterNumber: seg.AudiobookChapterNumber,
			Segments:      make(map[int][]byte),
		}
		a.buffers[seg.AudiobookRequestTimestamp] = buf
	}

	buf.Expected = seg.TotalAudiobookSegments
	buf.Segments[seg.CurrentAudiobookSegmentIndex] = raw

	log.Printf("received segment %d/%d for request %d",
		seg.CurrentAudiobookSegmentIndex, seg.TotalAudiobookSegments, seg.AudiobookRequestTimestamp)
}

// StartTimer запускает горутину-таймер: каждые timerSec секунд проверяет буферы.
func (a *Assembler) StartTimer() {
	ticker := time.NewTicker(timerSec * time.Second)
	for range ticker.C {
		a.tick()
	}
}

func (a *Assembler) tick() {
	a.mu.Lock()
	defer a.mu.Unlock()

	for ts, buf := range a.buffers {
		if buf.Expected == 0 {
			// Ещё нет ни одного сегмента
			buf.Cycles++
			if buf.Cycles > maxCycles {
				log.Printf("request %d: no segments at all, delivering error", ts)
				a.deliver(ts, buf, true)
			}
			continue
		}

		if len(buf.Segments) == buf.Expected {
			log.Printf("request %d: all %d segments ready", ts, buf.Expected)
			a.deliver(ts, buf, false)
			continue
		}

		current := len(buf.Segments)
		if current == buf.lastSeenCount {
			// За последний тик новых сегментов не поступило —
			// агент уже отправил всё, что мог; остальные потеряны.
			log.Printf("request %d: stalled at %d/%d, delivering with error", ts, current, buf.Expected)
			a.deliver(ts, buf, true)
		} else {
			buf.lastSeenCount = current
			buf.Cycles++
			log.Printf("request %d: %d/%d segments, cycle %d", ts, current, buf.Expected, buf.Cycles)
		}
	}
}

// deliver собирает файл и рассылает через Hub. Вызывается под мьютексом.
func (a *Assembler) deliver(ts int64, buf *assemblyBuffer, hasError bool) {
	defer delete(a.buffers, ts)

	msg := AudiobookDeliveryMessage{
		AudiobookListenerName:        buf.ListenerName,
		AudiobookRequestTimestamp:    ts,
		AudiobookDeliveryStatusError: hasError,
		AudiobookTitle:               buf.Title,
		AudiobookChapterNumber:       buf.ChapterNumber,
		AudiobookPlaybackStartPoint:  buf.StartPoint,
	}

	if len(buf.Segments) > 0 {
		msg.AudiobookFullPayload = assembleBase64(buf.Segments)
	}

	// Отправляем вне мьютекса, чтобы не блокировать tick
	go func(m AudiobookDeliveryMessage, listener string) {
		a.hub.Broadcast(m, listener)
		a.hub.SendTo(listener, m)
	}(msg, buf.ListenerName)
}

// assembleBase64 склеивает сегменты по индексам и кодирует результат в Base64.
func assembleBase64(segments map[int][]byte) string {
	keys := make([]int, 0, len(segments))
	for k := range segments {
		keys = append(keys, k)
	}
	sort.Ints(keys)

	var total []byte
	for _, k := range keys {
		total = append(total, segments[k]...)
	}
	return base64.StdEncoding.EncodeToString(total)
}
