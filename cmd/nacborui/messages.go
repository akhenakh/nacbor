package main

import "charm.land/bubbles/v2/list"

type bucketsLoadedMsg []string

type streamsLoadedMsg []string

type kvKeysLoadedMsg struct {
	bucket string
	items  []list.Item
	total  int // total live keys in the bucket (may exceed len(items) when truncated)
}

type streamMsgsLoadedMsg struct {
	stream string
	items  []list.Item
}

type detailLoadedMsg struct {
	title       string
	payloadType string
	content     string
	key         string // source key (KV detail) so exports can name files
	raw         []byte // raw value bytes for the detail view
}

type exportMsg struct {
	filename string
	err      error
}

type logMsg struct {
	subject string // NATS core watch subject
	data    []byte // raw watched message bytes
	text    string // formatted message for display
}

type errorMsg error
