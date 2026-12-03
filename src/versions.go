package src

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"
)

const (
	maxWebURL           = "https://web.max.ru/"
	yandexDownloadURL   = "https://browser.yandex.ru/download/?os=win&x64=1&full=1"
	chromeVersionsURL   = "https://versionhistory.googleapis.com/v1/chrome/platforms/win/channels/stable/versions?pageSize=1"
	versionCheckTimeout = 15 * time.Second
	yandexChromiumLag   = 1
)

var (
	appEntryPattern        = regexp.MustCompile(`_app/immutable/entry/app\.[\w-]+\.js`)
	rootNodePattern        = regexp.MustCompile(`nodes/0\.[\w-]+\.js`)
	maxAppVersionPattern   = regexp.MustCompile("`wss://[\\w.-]+/websocket`,[\\w$]+=`(\\d+(?:\\.\\d+){1,3})`")
	maxVersionAliasPattern = regexp.MustCompile(`versionName:\s*([\w$]+),\s*versionCode:`)
	maxChunkImportPattern  = regexp.MustCompile("import\\s*\\{([^}]+)\\}\\s*from\\s*[\"'`](?:\\.\\./)?(chunks/[\\w.-]+\\.js)[\"'`]")
	yandexVersionPattern   = regexp.MustCompile(`/browser/yandex/(\d+)_(\d+)_(\d+)_(\d+)`)
	chromeMajorPattern     = regexp.MustCompile(`Chrome/\d+\.0\.0\.0`)
	yandexUAPattern        = regexp.MustCompile(`YaBrowser/[\d.]+`)
	chromiumBrandPattern   = regexp.MustCompile(`"Chromium";v="\d+"`)
	greaseBrandPattern     = regexp.MustCompile(`"Not[^"]*Brand";v="\d+"`)
	yandexBrandPattern     = regexp.MustCompile(`"YaBrowser";v="[\d.]+"`)
	greaseCharacters       = []string{" ", "(", ":", "-", ".", "/", ")", ";", "=", "?", "_"}
	greaseBrandVersions    = []string{"8", "99", "24"}
)

func UpdateClientVersions(cfg *Config) {
	ua := cfg.UserAgent
	if ua == nil || !ua.AutoUpdateEnabled() {
		return
	}

	client, err := BuildHTTPClientWithProxy(GetMaxProxy(cfg), versionCheckTimeout)
	if err != nil {
		Logf("Failed to configure proxy for version check: %v", err)
		return
	}
	defer client.CloseIdleConnections()

	ctx, cancel := context.WithTimeout(context.Background(), versionCheckTimeout)
	defer cancel()
	updateClientVersions(ctx, client, ua)
}

func updateClientVersions(ctx context.Context, client *http.Client, ua *UserAgentConfig) {
	if version, err := fetchMaxAppVersion(ctx, client, ua.UserAgent); err != nil {
		Logf("Failed to get the current MAX version, using %s from config: %v", ua.AppVersion, err)
	} else if version != ua.AppVersion {
		Logf("MAX version updated: %s -> %s", ua.AppVersion, version)
		ua.AppVersion = version
	}

	if !yandexUAPattern.MatchString(ua.UserAgent) {
		return
	}

	yandexVersion, err := fetchYandexVersion(ctx, client, ua.UserAgent)
	if err != nil {
		Logf("Failed to get the current Yandex Browser version: %v", err)
		return
	}
	chromeMajor, err := fetchChromeMajor(ctx, client, ua.UserAgent)
	if err != nil {
		Logf("Failed to get the current Chromium version: %v", err)
		return
	}
	chromeMajor -= yandexChromiumLag

	userAgent := yandexUAPattern.ReplaceAllString(ua.UserAgent, "YaBrowser/"+yandexVersion)
	userAgent = chromeMajorPattern.ReplaceAllString(userAgent, fmt.Sprintf("Chrome/%d.0.0.0", chromeMajor))
	if userAgent != ua.UserAgent {
		Logf("Yandex Browser version updated: %s", yandexVersion)
		ua.UserAgent = userAgent
		ua.DeviceName = "Yandex Browser " + yandexVersion
	}
	if ua.SecChUA != "" {
		parts := strings.Split(yandexVersion, ".")
		secChUA := chromiumBrandPattern.ReplaceAllString(ua.SecChUA, fmt.Sprintf(`"Chromium";v="%d"`, chromeMajor))
		secChUA = greaseBrandPattern.ReplaceAllString(secChUA, greaseBrand(chromeMajor))
		secChUA = yandexBrandPattern.ReplaceAllString(secChUA, fmt.Sprintf(`"YaBrowser";v="%s.%s"`, parts[0], parts[1]))
		ua.SecChUA = secChUA
	}
}

func (ua *UserAgentConfig) AutoUpdateEnabled() bool {
	return ua.AutoUpdate == nil || *ua.AutoUpdate
}

func greaseBrand(major int) string {
	return fmt.Sprintf(`"Not%sA%sBrand";v="%s"`,
		greaseCharacters[major%len(greaseCharacters)],
		greaseCharacters[(major+1)%len(greaseCharacters)],
		greaseBrandVersions[major%len(greaseBrandVersions)])
}

func fetchText(ctx context.Context, client *http.Client, url, userAgent string, follow bool) (*http.Response, string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, "", err
	}
	req.Header.Set("User-Agent", userAgent)

	if !follow {
		noRedirect := *client
		noRedirect.CheckRedirect = func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		}
		client = &noRedirect
	}

	resp, err := client.Do(req)
	if err != nil {
		return nil, "", err
	}
	defer resp.Body.Close()

	if !follow {
		if resp.StatusCode < 300 || resp.StatusCode >= 400 {
			return nil, "", fmt.Errorf("%s returned HTTP %d instead of a redirect", url, resp.StatusCode)
		}
		return resp, "", nil
	}
	if resp.StatusCode != http.StatusOK {
		return resp, "", fmt.Errorf("%s returned HTTP %d", url, resp.StatusCode)
	}

	const maxVersionResponse = 8 << 20
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxVersionResponse+1))
	if err != nil {
		return resp, "", err
	}
	if len(body) > maxVersionResponse {
		return nil, "", fmt.Errorf("%s response exceeds %d bytes", url, maxVersionResponse)
	}
	return resp, string(body), nil
}

func fetchMaxAppVersion(ctx context.Context, client *http.Client, userAgent string) (string, error) {
	_, page, err := fetchText(ctx, client, maxWebURL, userAgent, true)
	if err != nil {
		return "", err
	}
	entry := appEntryPattern.FindString(page)
	if entry == "" {
		return "", fmt.Errorf("application entry not found")
	}

	_, app, err := fetchText(ctx, client, maxWebURL+entry, userAgent, true)
	if err != nil {
		return "", err
	}
	node := rootNodePattern.FindString(app)
	if node == "" {
		return "", fmt.Errorf("root node not found")
	}

	_, script, err := fetchText(ctx, client, maxWebURL+"_app/immutable/"+node, userAgent, true)
	if err != nil {
		return "", err
	}
	if match := maxAppVersionPattern.FindStringSubmatch(script); match != nil {
		return match[1], nil
	}

	// Newer builds import the version constant from a shared chunk.
	alias := maxVersionAliasPattern.FindStringSubmatch(script)
	if alias == nil {
		return "", fmt.Errorf("version not found in MAX root node")
	}
	for _, imported := range maxChunkImportPattern.FindAllStringSubmatch(script, -1) {
		for _, binding := range strings.Split(imported[1], ",") {
			fields := strings.Fields(binding)
			if len(fields) == 0 || fields[len(fields)-1] != alias[1] {
				continue
			}
			_, chunk, err := fetchText(ctx, client, maxWebURL+"_app/immutable/"+imported[2], userAgent, true)
			if err != nil {
				return "", err
			}
			if match := maxAppVersionPattern.FindStringSubmatch(chunk); match != nil {
				return match[1], nil
			}
			return "", fmt.Errorf("version not found in MAX version chunk")
		}
	}
	return "", fmt.Errorf("version import not found in MAX root node")
}

func fetchYandexVersion(ctx context.Context, client *http.Client, userAgent string) (string, error) {
	resp, _, err := fetchText(ctx, client, yandexDownloadURL, userAgent, false)
	if err != nil {
		return "", err
	}
	match := yandexVersionPattern.FindStringSubmatch(resp.Header.Get("Location"))
	if match == nil {
		return "", fmt.Errorf("version not found in download link")
	}
	return strings.Join(match[1:], "."), nil
}

func fetchChromeMajor(ctx context.Context, client *http.Client, userAgent string) (int, error) {
	_, body, err := fetchText(ctx, client, chromeVersionsURL, userAgent, true)
	if err != nil {
		return 0, err
	}
	var result struct {
		Versions []struct {
			Version string `json:"version"`
		} `json:"versions"`
	}
	if err := json.Unmarshal([]byte(body), &result); err != nil {
		return 0, err
	}
	if len(result.Versions) == 0 {
		return 0, fmt.Errorf("no versions in response")
	}
	major, err := strconv.Atoi(strings.SplitN(result.Versions[0].Version, ".", 2)[0])
	if err != nil {
		return 0, err
	}
	if major <= yandexChromiumLag {
		return 0, fmt.Errorf("invalid Chromium major version: %d", major)
	}
	return major, nil
}
