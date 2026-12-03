package src

import (
	"context"
	"io"
	"net/http"
	"strings"
	"testing"
)

type versionTransport func(*http.Request) (*http.Response, error)

func (transport versionTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	return transport(req)
}

func TestFetchMAXVersionFromImportedChunk(t *testing.T) {
	pages := map[string]string{
		maxWebURL: `<script src="/_app/immutable/entry/app.test.js"></script>`,
		maxWebURL + "_app/immutable/entry/app.test.js":       `"../nodes/0.test.js"`,
		maxWebURL + "_app/immutable/nodes/0.test.js":         `import{M as Ml}from"../chunks/settings.test.js";so({versionName:Ml,versionCode:Number(Nl)})`,
		maxWebURL + "_app/immutable/chunks/settings.test.js": "var Ws=`wss://api.oneme.ru/websocket`,Version=`26.12.2`;",
	}
	client := &http.Client{Transport: versionTransport(func(req *http.Request) (*http.Response, error) {
		body, ok := pages[req.URL.String()]
		if !ok {
			t.Fatalf("unexpected request to %s", req.URL)
		}
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(body))}, nil
	})}
	version, err := fetchMaxAppVersion(context.Background(), client, "test")
	if err != nil || version != "26.12.2" {
		t.Fatalf("version = %q, err = %v", version, err)
	}
}
