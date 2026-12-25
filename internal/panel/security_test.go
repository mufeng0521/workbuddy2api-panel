package panel

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func newTestPanel() *Panel {
	// 启用鉴权：未带 key 的请求一律 401，不进入依赖 Pool/Upstream 的 handler。
	return New(Config{Version: "test", APIKey: "test-key"})
}

// 面板安全响应头必须覆盖：页面、静态脚本、鉴权失败响应。
func TestSecurityHeadersOnAllPanelResponses(t *testing.T) {
	p := newTestPanel()
	paths := []struct{ method, path string }{
		{"GET", "/panel/"},
		{"GET", "/panel/app.js"},
		{"GET", "/panel/api/overview"}, // 401（未提供 key）
		{"POST", "/panel/api/config"},  // 401
		{"GET", "/panel/api/nonexistent"},
	}
	for _, c := range paths {
		rec := httptest.NewRecorder()
		p.ServeHTTP(rec, httptest.NewRequest(c.method, c.path, nil))
		h := rec.Header()
		if got := h.Get("Content-Security-Policy"); got == "" {
			t.Errorf("%s %s: missing CSP", c.method, c.path)
		}
		if h.Get("X-Content-Type-Options") != "nosniff" {
			t.Errorf("%s %s: X-Content-Type-Options=%q", c.method, c.path, h.Get("X-Content-Type-Options"))
		}
		if h.Get("X-Frame-Options") != "DENY" {
			t.Errorf("%s %s: X-Frame-Options=%q", c.method, c.path, h.Get("X-Frame-Options"))
		}
		if h.Get("Referrer-Policy") != "no-referrer" {
			t.Errorf("%s %s: Referrer-Policy=%q", c.method, c.path, h.Get("Referrer-Policy"))
		}
	}
}

// CSP 必须禁止内联脚本与 iframe 嵌套（严格策略的核心约束）。
func TestCSPDisallowsInlineScriptAndFraming(t *testing.T) {
	p := newTestPanel()
	rec := httptest.NewRecorder()
	p.ServeHTTP(rec, httptest.NewRequest("GET", "/panel/", nil))
	csp := rec.Header().Get("Content-Security-Policy")

	for _, must := range []string{
		"script-src 'self'",
		"frame-ancestors 'none'",
		"base-uri 'none'",
		"default-src 'none'",
	} {
		if !strings.Contains(csp, must) {
			t.Errorf("CSP missing %q; got: %s", must, csp)
		}
	}
	if strings.Contains(csp, "script-src 'self' 'unsafe-inline'") || strings.Contains(csp, "script-src 'unsafe-inline'") {
		t.Errorf("CSP must not allow unsafe-inline scripts; got: %s", csp)
	}
}

// 页面必须引用外部脚本（内联脚本会被上面的 CSP 拦掉，页面将完全不可用）。
func TestIndexReferencesExternalScript(t *testing.T) {
	p := newTestPanel()
	rec := httptest.NewRecorder()
	p.ServeHTTP(rec, httptest.NewRequest("GET", "/panel/", nil))
	body := rec.Body.String()

	if !strings.Contains(body, `<script src="app.js"></script>`) {
		t.Error("index.html must load app.js externally (inline script is blocked by CSP)")
	}
	// 反例保护：出现内联 <script>...</script> 内容块即为回归
	if strings.Contains(body, "<script>\n") || strings.Contains(body, "<script> ") {
		t.Error("index.html still contains an inline <script> block; CSP would block it")
	}
}

// app.js 必须能作为同源脚本取到且类型正确（否则页面白屏）。
func TestAppScriptServed(t *testing.T) {
	p := newTestPanel()
	rec := httptest.NewRecorder()
	p.ServeHTTP(rec, httptest.NewRequest("GET", "/panel/app.js", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("code=%d want 200", rec.Code)
	}
	if ct := rec.Header().Get("Content-Type"); !strings.Contains(ct, "javascript") {
		t.Errorf("Content-Type=%q want javascript", ct)
	}
	if !strings.Contains(rec.Body.String(), "'use strict'") {
		t.Error("app.js body looks wrong")
	}
}

// UID 白名单：拒绝路径穿越与异常字符，放行真实 UUID 形态。
func TestValidUID(t *testing.T) {
	ok := []string{
		"248890d9-bb26-4131-87a7-4ec74d472344",
		"abc_123-XYZ",
		"a",
	}
	bad := []string{
		"",
		"../../evil",
		"x/../../y",
		`..\..\evil`,
		"a/b",
		"a\\b",
		"uid with space",
		"uid\nnewline",
		"uid\x00null",
		"café",
		strings.Repeat("a", 65), // 超长
	}
	for _, u := range ok {
		if !validUID(u) {
			t.Errorf("validUID(%q) = false, want true", u)
		}
	}
	for _, u := range bad {
		if validUID(u) {
			t.Errorf("validUID(%q) = true, want false", u)
		}
	}
}

// 未带密钥的 API 请求必须 401；携带正确密钥则通过鉴权层（不再是 401）。
func TestAuthLayerBehavior(t *testing.T) {
	p := newTestPanel()
	rec := httptest.NewRecorder()
	p.ServeHTTP(rec, httptest.NewRequest("GET", "/panel/api/overview", nil))
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("no key: code=%d want 401", rec.Code)
	}
	// 用不存在的路由验证"带正确 key 已过鉴权"（避免触碰依赖 nil 的 handler）。
	rec2 := httptest.NewRecorder()
	req2 := httptest.NewRequest("GET", "/panel/api/nonexistent", nil)
	req2.Header.Set("Authorization", "Bearer test-key")
	p.ServeHTTP(rec2, req2)
	if rec2.Code == http.StatusUnauthorized {
		t.Error("valid key must pass the auth layer")
	}
}

// TestCrossSiteWriteGuard 跨站写闸真值表：api_key 为空时它是唯一防线，拦住
// 浏览器跨站写请求；同源浏览器请求（含反代默认端口省略/去端口/X-Forwarded-Host
// 场景）与 curl/脚本请求放行。
func TestCrossSiteWriteGuard(t *testing.T) {
	p := New(Config{Version: "test"}) // api_key 为空（本机/私网部署）
	const defaultHost = "panel.example.com:8080"
	cases := []struct {
		name       string
		method     string
		path       string
		host       string
		origin     string
		xff        string
		secFetch   string
		wantReject bool
	}{
		{"cross-site 直接 403", "POST", "/panel/api/config", defaultHost, "", "", "cross-site", true},
		{"不同源 Origin 403", "POST", "/panel/api/config", defaultHost, "https://evil.example.com", "", "", true},
		{"同站兄弟子域 Origin 403", "POST", "/panel/api/config", defaultHost, "http://b.example.com:8080", "", "same-site", true},
		{"不可解析 Origin(null) 403", "POST", "/panel/api/config", defaultHost, "null", "", "", true},
		{"同源 Origin（含端口）放行", "POST", "/panel/api/config", defaultHost, "http://" + defaultHost, "", "", false},
		{"同源 Origin 大小写不敏感放行", "POST", "/panel/api/config", defaultHost, "http://PANEL.EXAMPLE.COM:8080", "", "", false},
		{"curl 无 Origin 无 Sec-Fetch-Site 放行", "POST", "/panel/api/config", defaultHost, "", "", "", false},
		{"Sec-Fetch-Site same-origin 放行", "POST", "/panel/api/config", defaultHost, "", "", "same-origin", false},
		{"Sec-Fetch-Site same-site 无 Origin 放行", "POST", "/panel/api/config", defaultHost, "", "", "same-site", false},
		{"GET 带 cross-site 放行", "GET", "/panel/api/config", defaultHost, "", "", "cross-site", false},
		// 反代场景：浏览器 Origin 省略默认端口、后端 Host 带端口/去端口/XFH 透传。
		{"https 默认端口省略 vs Host:443", "POST", "/panel/api/config", "example.com:443", "https://example.com", "", "", false},
		{"http 默认端口省略 vs Host:80", "POST", "/panel/api/config", "example.com:80", "http://example.com", "", "", false},
		{"外部端口映射 vs 去端口 Host", "POST", "/panel/api/config", "nas", "http://nas:8080", "", "", false},
		{"反代内部 Host + X-Forwarded-Host", "POST", "/panel/api/config", "127.0.0.1:7864", "http://nas:8080", "nas:8080", "", false},
		{"X-Forwarded-Host 多级取首段", "POST", "/panel/api/config", "127.0.0.1:7864", "http://nas:8080", "nas:8080, proxy.internal", "", false},
		{"IPv6 Origin 匹配放行", "POST", "/panel/api/config", "[::1]:8080", "http://[::1]:8080", "", "", false},
		{"显式不同端口仍 403", "POST", "/panel/api/config", "example.com:443", "https://example.com:444", "", "", true},
		{"不同源域名 vs Host:443 仍 403", "POST", "/panel/api/config", "example.com:443", "https://evil.example.com", "", "", true},
		{"端口不匹配 Host:80 vs Origin https 403", "POST", "/panel/api/config", "example.com:80", "https://example.com", "", "", true},
		{"X-Forwarded-Host 不匹配 Origin 403", "POST", "/panel/api/config", "127.0.0.1:7864", "http://nas:8080", "other:8080", "", true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			rec := httptest.NewRecorder()
			req := httptest.NewRequest(c.method, c.path, nil)
			req.Host = c.host
			if c.origin != "" {
				req.Header.Set("Origin", c.origin)
			}
			if c.xff != "" {
				req.Header.Set("X-Forwarded-Host", c.xff)
			}
			if c.secFetch != "" {
				req.Header.Set("Sec-Fetch-Site", c.secFetch)
			}
			p.ServeHTTP(rec, req)
			body := rec.Body.String()
			rejected := rec.Code == http.StatusForbidden && strings.Contains(body, "cross_site_write_rejected")
			if rejected != c.wantReject {
				t.Fatalf("code=%d body=%s wantReject=%v", rec.Code, body, c.wantReject)
			}
			if c.wantReject {
				if rec.Code != http.StatusForbidden {
					t.Fatalf("code=%d want 403", rec.Code)
				}
				if !strings.Contains(body, `"ok":false`) {
					t.Errorf("403 响应应走 writeErr 信封: body=%s", body)
				}
			} else if rec.Code == http.StatusForbidden {
				t.Fatalf("合法请求不应被 CSRF 层拦: code=%d body=%s", rec.Code, body)
			}
		})
	}
}

// TestCrossSiteWriteGuardBeforeAuth 跨站写闸先于 Bearer 鉴权生效：即便配置了
// api_key，跨站写请求也直接 403；同源且带正确 key 的请求不被拦（进入后续 handler）。
func TestCrossSiteWriteGuardBeforeAuth(t *testing.T) {
	p := newTestPanel() // APIKey: test-key

	rec := httptest.NewRecorder()
	req := httptest.NewRequest("POST", "/panel/api/config", nil)
	req.Header.Set("Sec-Fetch-Site", "cross-site")
	p.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden || !strings.Contains(rec.Body.String(), "cross_site_write_rejected") {
		t.Fatalf("cross-site 应先被写闸 403: code=%d body=%s", rec.Code, rec.Body.String())
	}

	rec2 := httptest.NewRecorder()
	req2 := httptest.NewRequest("POST", "/panel/api/config", nil)
	req2.Header.Set("Origin", "http://example.com") // httptest.NewRequest 默认 Host=example.com
	req2.Header.Set("Authorization", "Bearer test-key")
	p.ServeHTTP(rec2, req2)
	if rec2.Code == http.StatusForbidden || rec2.Code == http.StatusUnauthorized {
		t.Fatalf("同源且带 key 的合法请求不应被拒: code=%d body=%s", rec2.Code, rec2.Body.String())
	}
}
