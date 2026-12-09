package api

import (
	"errors"
	"time"

	"github.com/olhy-services/olhy-tiny-tunnel/internal/broker"
	"github.com/olhy-services/olhy-tiny-tunnel/internal/logstore"
)

// apiMessage is the wire shape of one message. Binary keys and values are sent
// as base64 in the *_base64 fields; UTF-8 payloads use the plain fields.
type apiMessage struct {
	Topic       string      `json:"topic,omitempty"`
	Partition   int         `json:"partition"`
	Offset      int64       `json:"offset"`
	Timestamp   time.Time   `json:"timestamp"`
	MsgID       string      `json:"msg_id,omitempty"`
	Key         string      `json:"key,omitempty"`
	KeyBase64   string      `json:"key_base64,omitempty"`
	Value       string      `json:"value,omitempty"`
	ValueBase64 string      `json:"value_base64,omitempty"`
	Headers     []apiHeader `json:"headers"`
	Attempts    int         `json:"attempts,omitempty"`
}

func messageToAPI(m broker.Message) apiMessage {
	out := apiMessage{
		Topic:     m.Topic,
		Partition: m.Partition,
		Offset:    m.Offset,
		Timestamp: m.Timestamp,
		MsgID:     m.MsgID,
		Headers:   headersToAPI(m.Headers),
		Attempts:  m.Attempts,
	}
	out.Key, out.KeyBase64 = binaryString(m.Key)
	out.Value, out.ValueBase64 = binaryString(m.Value)
	return out
}

func recordToAPI(topic string, partition int, r logstore.Record) apiMessage {
	out := apiMessage{
		Topic:     topic,
		Partition: partition,
		Offset:    r.Offset,
		Timestamp: r.Timestamp,
		MsgID:     broker.MsgIDFromHeaders(r.Headers),
		Headers:   headersToAPI(r.Headers),
	}
	out.Key, out.KeyBase64 = binaryString(r.Key)
	out.Value, out.ValueBase64 = binaryString(r.Value)
	return out
}

// publishMessage is the request shape for one message. Pointers preserve the
// distinction between an absent and an explicitly empty value.
type publishMessage struct {
	Partition   *int        `json:"partition"`
	MsgID       *string     `json:"msg_id"`
	Key         *string     `json:"key"`
	KeyBase64   *string     `json:"key_base64"`
	Value       *string     `json:"value"`
	ValueBase64 *string     `json:"value_base64"`
	Headers     []apiHeader `json:"headers"`
	Timestamp   *time.Time  `json:"timestamp"`
}

type publishRequest struct {
	Messages []publishMessage `json:"messages"`
}

func optionalBytes(text, encoded *string, field string) ([]byte, error) {
	t, e := "", ""
	if text != nil {
		t = *text
	}
	if encoded != nil {
		e = *encoded
	}
	if text == nil && encoded == nil {
		return nil, nil
	}
	return decodeBytes(t, e, field)
}

func (p publishMessage) toBroker() (broker.PublishMessage, error) {
	key, err := optionalBytes(p.Key, p.KeyBase64, "key")
	if err != nil {
		return broker.PublishMessage{}, err
	}
	value, err := optionalBytes(p.Value, p.ValueBase64, "value")
	if err != nil {
		return broker.PublishMessage{}, err
	}
	headers, err := apiHeadersToStore(p.Headers)
	if err != nil {
		return broker.PublishMessage{}, err
	}
	if p.Partition != nil && *p.Partition < 0 {
		return broker.PublishMessage{}, errors.New("partition cannot be negative")
	}
	out := broker.PublishMessage{
		Partition: p.Partition,
		Key:       key,
		Value:     value,
		Headers:   headers,
	}
	if p.MsgID != nil {
		out.MsgID = *p.MsgID
	}
	if p.Timestamp != nil {
		out.Timestamp = p.Timestamp.UTC()
	}
	return out, nil
}
