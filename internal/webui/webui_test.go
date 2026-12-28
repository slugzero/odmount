package webui

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"regexp"
	"sort"
	"strings"
	"testing"
)

func TestHandlerServesStaticAssetsAndI18nCatalogs(t *testing.T) {
	h := Handler()
	for _, path := range []string{"/", "/icon.png", "/i18n/en.json", "/i18n/de.json"} {
		req := httptest.NewRequest(http.MethodGet, "http://127.0.0.1"+path, nil)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("GET %s: got status %d, want 200", path, rec.Code)
		}
		if rec.Body.Len() == 0 {
			t.Fatalf("GET %s: returned empty body", path)
		}
	}
}

func TestI18nCatalogsParityAndPlaceholders(t *testing.T) {
	load := func(name string) map[string]string {
		t.Helper()
		raw, err := os.ReadFile("static/i18n/" + name)
		if err != nil {
			t.Fatalf("read %s: %v", name, err)
		}
		var m map[string]string
		if err := json.Unmarshal(raw, &m); err != nil {
			t.Fatalf("unmarshal %s: %v", name, err)
		}
		return m
	}

	en := load("en.json")
	de := load("de.json")
	if len(en) == 0 {
		t.Fatal("en.json is empty")
	}

	placeholderRE := regexp.MustCompile(`\{[a-z_]+\}`)
	sortedMatches := func(s string) string {
		m := placeholderRE.FindAllString(s, -1)
		sort.Strings(m)
		return strings.Join(m, ",")
	}

	for k, ev := range en {
		if strings.TrimSpace(ev) == "" {
			t.Errorf("en.json key %q is empty", k)
		}
		dv, ok := de[k]
		if !ok {
			t.Errorf("de.json missing key %q present in en.json", k)
			continue
		}
		if strings.TrimSpace(dv) == "" {
			t.Errorf("de.json key %q is empty", k)
		}
		if ep, dp := sortedMatches(ev), sortedMatches(dv); ep != dp {
			t.Errorf("placeholder mismatch for key %q: en=[%s] de=[%s]", k, ep, dp)
		}
	}
	for k := range de {
		if _, ok := en[k]; !ok {
			t.Errorf("de.json has extra key %q missing from en.json", k)
		}
	}

	htmlBytes, err := os.ReadFile("static/index.html")
	if err != nil {
		t.Fatalf("read static/index.html: %v", err)
	}
	html := string(htmlBytes)

	keyRefREs := []*regexp.Regexp{
		regexp.MustCompile(`data-i18n(?:-[a-z-]+)?="([^"]+)"`),
		regexp.MustCompile(`\bt\("([^"]+)"`),
	}
	seenRefs := 0
	for _, re := range keyRefREs {
		for _, match := range re.FindAllStringSubmatch(html, -1) {
			key := match[1]
			seenRefs++
			if _, ok := en[key]; !ok {
				t.Errorf("index.html references unknown i18n key %q (missing in en.json)", key)
			}
			if _, ok := de[key]; !ok {
				t.Errorf("index.html references unknown i18n key %q (missing in de.json)", key)
			}
		}
	}
	if seenRefs == 0 {
		t.Fatal("expected index.html to reference i18n keys")
	}
}

func TestIndexHTMLIsEnglishAndSafeDOMOnly(t *testing.T) {
	htmlBytes, err := os.ReadFile("static/index.html")
	if err != nil {
		t.Fatalf("read static/index.html: %v", err)
	}
	html := string(htmlBytes)

	if !strings.Contains(html, `<html lang="en">`) {
		t.Error(`expected index.html to declare <html lang="en">`)
	}
	if strings.Contains(html, ".innerHTML") {
		t.Error("index.html must not use .innerHTML")
	}
	if strings.Contains(html, "onclick=") {
		t.Error("index.html must not use inline onclick= attributes")
	}

	forbiddenGerman := []string{
		"Verbinde",
		"Synchronisiere",
		"Ungepinnter",
		"Gepinnt",
		"Konflikte",
		"Aktionen",
		"Größe",
		"Notfall-Dump",
		"Cache freigeben",
		"Zielordner",
		"Dieser Ordner ist leer",
	}
	for _, word := range forbiddenGerman {
		if strings.Contains(html, word) {
			t.Errorf("found leftover German string %q in index.html", word)
		}
	}
}
