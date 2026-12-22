package net

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"tron-tracker/config"
)

func TestReportWarningChannelMessageToSlackAddsChannelMention(t *testing.T) {
	warningMessages := make(chan SlackMessage, 1)
	warningServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var msg SlackMessage
		if err := json.NewDecoder(r.Body).Decode(&msg); err != nil {
			t.Errorf("decode Slack message: %v", err)
		}
		warningMessages <- msg
		w.WriteHeader(http.StatusOK)
	}))
	defer warningServer.Close()

	previousConfigs := configs
	configs = &config.NetConfig{WarningWebhook: warningServer.URL}
	t.Cleanup(func() { configs = previousConfigs })

	msg := SlackMessage{
		Text: "combined internal transaction alert",
		Blocks: []SlackBlock{{
			Type: "header",
			Text: &SlackTextObject{Type: "plain_text", Text: "Alert"},
		}},
	}
	ReportWarningChannelMessageToSlack(msg)

	warningMsg := <-warningMessages
	if !strings.Contains(warningMsg.Text, "<!channel>") {
		t.Fatalf("warning message text does not mention channel: %#v", warningMsg)
	}
	if len(warningMsg.Blocks) != 2 || warningMsg.Blocks[1].Text == nil || warningMsg.Blocks[1].Text.Text != "<!channel>" {
		t.Fatalf("warning message blocks do not visibly mention channel: %#v", warningMsg.Blocks)
	}
}

func TestReportWarningMessageToSlackDoesNotAddChannelMention(t *testing.T) {
	messages := make(chan SlackMessage, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var msg SlackMessage
		if err := json.NewDecoder(r.Body).Decode(&msg); err != nil {
			t.Errorf("decode Slack message: %v", err)
		}
		messages <- msg
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	previousConfigs := configs
	configs = &config.NetConfig{WarningWebhook: server.URL}
	t.Cleanup(func() { configs = previousConfigs })

	ReportWarningMessageToSlack(SlackMessage{Text: "simple internal transaction alert"})
	msg := <-messages
	if msg.Text != "simple internal transaction alert" {
		t.Fatalf("warning message = %q, want unchanged simple message", msg.Text)
	}
	if strings.Contains(msg.Text, "<!channel>") || len(msg.Blocks) != 0 {
		t.Fatalf("simple warning unexpectedly notifies channel: %#v", msg)
	}
}

func TestReportWarningToSlackMentionsMeAtWarningWebhook(t *testing.T) {
	messages := make(chan SlackMessage, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var msg SlackMessage
		if err := json.NewDecoder(r.Body).Decode(&msg); err != nil {
			t.Errorf("decode Slack message: %v", err)
		}
		messages <- msg
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	previousConfigs := configs
	configs = &config.NetConfig{WarningWebhook: server.URL}
	t.Cleanup(func() { configs = previousConfigs })

	ReportWarningToSlack("TRON transaction OUT_OF_TIME", true)
	msg := <-messages
	if msg.Text != "TRON transaction OUT_OF_TIME <@U01DFGWQ2JK>" {
		t.Fatalf("unexpected personal warning: %#v", msg)
	}
}

func TestReportOnChainMonitorPersonalMessageToSlack(t *testing.T) {
	dedicatedMessages := make(chan SlackMessage, 1)
	dedicatedServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var msg SlackMessage
		if err := json.NewDecoder(r.Body).Decode(&msg); err != nil {
			t.Errorf("decode dedicated Slack message: %v", err)
		}
		dedicatedMessages <- msg
		w.WriteHeader(http.StatusOK)
	}))
	defer dedicatedServer.Close()

	fallbackMessages := make(chan SlackMessage, 1)
	fallbackServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var msg SlackMessage
		if err := json.NewDecoder(r.Body).Decode(&msg); err != nil {
			t.Errorf("decode fallback Slack message: %v", err)
		}
		fallbackMessages <- msg
		w.WriteHeader(http.StatusOK)
	}))
	defer fallbackServer.Close()

	previousConfigs := configs
	configs = &config.NetConfig{WarningWebhook: fallbackServer.URL}
	t.Cleanup(func() { configs = previousConfigs })

	orig := SlackMessage{
		Text: "critical security alert",
		Blocks: []SlackBlock{{
			Type: "header",
			Text: &SlackTextObject{Type: "plain_text", Text: "Critical"},
		}},
	}
	ReportOnChainMonitorPersonalMessageToSlack(dedicatedServer.URL, orig)
	if len(orig.Blocks) != 1 {
		t.Fatalf("original message blocks mutated: %#v", orig.Blocks)
	}

	gotDedicated := <-dedicatedMessages
	if !strings.Contains(gotDedicated.Text, "<@U01DFGWQ2JK>") {
		t.Fatalf("dedicated message text missing personal mention: %#v", gotDedicated)
	}
	if strings.Contains(gotDedicated.Text, "<!channel>") {
		t.Fatalf("dedicated message unexpectedly mentions channel: %#v", gotDedicated)
	}
	if len(gotDedicated.Blocks) != 2 || gotDedicated.Blocks[1].Text == nil || gotDedicated.Blocks[1].Text.Text != "<@U01DFGWQ2JK>" {
		t.Fatalf("dedicated message blocks missing personal mention: %#v", gotDedicated.Blocks)
	}

	ReportOnChainMonitorPersonalMessageToSlack("", SlackMessage{Text: "fallback alert"})
	gotFallback := <-fallbackMessages
	if gotFallback.Text != "fallback alert <@U01DFGWQ2JK>" {
		t.Fatalf("fallback message text = %q, want personal mention", gotFallback.Text)
	}
	if len(gotFallback.Blocks) != 0 {
		t.Fatalf("plain text fallback unexpectedly added blocks: %#v", gotFallback.Blocks)
	}
}

func TestReportSlackMessageToWebhookWithResultChecksHTTPStatusAndRetries429(t *testing.T) {
	badReqSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte("invalid_blocks"))
	}))
	defer badReqSrv.Close()

	if ok := ReportSlackMessageToWebhookWithResult(badReqSrv.URL, SlackMessage{Text: "bad"}); ok {
		t.Fatal("HTTP 400 should return false")
	}

	attempts := 0
	rateLimitedSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		attempts++
		if attempts == 1 {
			w.Header().Set("Retry-After", "1")
			w.WriteHeader(http.StatusTooManyRequests)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer rateLimitedSrv.Close()

	if ok := ReportSlackMessageToWebhookWithResult(rateLimitedSrv.URL, SlackMessage{Text: "retry"}); !ok {
		t.Fatal("expected HTTP 429 followed by 200 to succeed")
	}
	if attempts != 2 {
		t.Fatalf("attempts = %d, want 2", attempts)
	}
}
