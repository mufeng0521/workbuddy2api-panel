// Package panel 内嵌式 Web 管理面板：账号池总览、单号运维（解冻/禁用/签到/
// 刷新余额/移除）、浏览器内 OAuth 添加账号（免重启热加载进池）、手动批量
// 签到/保活，以及运行日志环形缓冲（镜像 log 包与 chat 表格日志）。
//
// 设计约束：
//   - 前端 go:embed 单文件（index.html），无任何外部构建依赖，与二进制同体部署；
//   - 鉴权复用网关 api_key（Bearer），与 /v1/* 同一口径；api_key 为空 = 不鉴权
//     （仅本机/私网使用）。面板 HTML 本身无秘密，可匿名加载，密钥只发给 /panel/api/*；
//   - 不改写既有池语义：所有运维操作落到 pool 已有入口（Revive/Disable/Remove...），
//     添加账号走 auth.SaveAtomic + pool.Add，重启后与 auths/ 目录天然对齐。
package panel

import (
	"encoding/json"
	"io"
	"log"
	"math/rand/v2"
	"net"
	"net/http"
	"net/url"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/linguo2625469/workbuddy2api-panel/internal/auth"
	"github.com/linguo2625469/workbuddy2api-panel/internal/credithist"
	"github.com/linguo2625469/workbuddy2api-panel/internal/httpauth"
	"github.com/linguo2625469/workbuddy2api-panel/internal/livecfg"
	"github.com/linguo2625469/workbuddy2api-panel/internal/pool"
	"github.com/linguo2625469/workbuddy2api-panel/internal/reqlog"
	"github.com/linguo2625469/workbuddy2api-panel/internal/scheduler"
	"github.com/linguo2625469/workbuddy2api-panel/internal/upstream"
	"github.com/linguo2625469/workbuddy2api-panel/internal/usage"
)

// Config 面板依赖（main 装配注入）。
type Config struct {
	Pool      *pool.Pool
	Upstream  *upstream.Client
	Scheduler *scheduler.Scheduler // 手动触发签到/保活；nil 时对应接口返回 501
	AuthDir   string               // OAuth 登录完成后凭证落盘目录
	APIKey    string               // 空 = 不鉴权（与主服务同语义）；与 Live 同时给出时 Live 优先
	RedisMode string               // "upstash" / "noop"，仅观测透出
	Version   string               // 面板版本号（展示用）

	// Live 运行期可变配置（在线改配置立即生效）。
	Live *livecfg.Holder

	// ConfigPath config.json 路径与加载器（配置页读写用）。
	// LoadConfig 返回解析后的配置对象（前端展示/校验用，具体类型由 main 注入的闭包决定）；
	// nil 时配置页返回 501。
	ConfigPath string
	LoadConfig func() (any, error)
	// SaveConfig 校验并落盘配置，返回需要重启才能生效的字段列表；随后由 main 注入的
	// ApplyConfig 闭包完成热生效（池参数/排程/密钥/脱敏）。error 时配置不写盘。
	SaveConfig func(raw []byte) (restartRequired []string, err error)

	// StickyCount 返回粘性会话绑定数；nil 时报告 0。
	StickyCount func() int

	// Usage 逐请求用量记录器（nil = 用量接口返回 501）。
	Usage *usage.Recorder
	// RequestLog 请求指标与归档（nil = 对应接口返回 501）。
	RequestLog *reqlog.Recorder
	// CreditHistory 积分变动账本（nil = 积分历史接口返回 501）。只读展示：
	// 留痕由余额查询路径（upstream.Client 的余额观察者）写入。
	CreditHistory *credithist.Ledger

	// ProbeFile 模型输出上限探测结果文件（scripts/probe_max_tokens.py --panel-out
	// 写入；空或文件不存在 = model_probes 端点返回空集，面板不显示任何实测标注）。
	// 只读展示：网关不解析、不依赖其内容做任何路由/出站决策。
	ProbeFile string
}

// Panel 管理面板 handler。挂载方式：外层 mux Handle("/panel/", panel)，
// 本 mux 的 pattern 均带 /panel 前缀（外层不做前缀剥离）。
type Panel struct {
	cfg     Config
	mux     *http.ServeMux
	started time.Time
	logs    *Ring

	// logins 进行中的 OAuth 设备授权会话（state → 会话信息）。
	// 完成后保留结果缓存（done=true + result），按 loginTTL 超时回收；面板常驻进程，容量天然有界。
	loginMu sync.Mutex
	logins  map[string]loginSession
	// loginInflight per-state 单飞：同一 state 的并发 poll 只允许一个实际执行
	// （auth/token、login/account、落盘与后台收尾），其余等待并复用结果。
	loginInflight map[string]*loginInflightCall

	// taskMu/taskLocks 一键完成任务的 per-account 互斥：同一账号的任务动作
	// （单任务 / 全量）同时只允许一条在跑。重复点击直接返回 409"仍在执行"，
	// 而不是并发跑两遍浪费上游请求（动作虽幂等，expert 系每遍含 8 次真实对话）。
	// 不同账号之间不互斥（并行照旧）。TryLock 语义，锁条目常驻（账号数有界）。
	taskMu    sync.Mutex
	taskLocks map[string]*sync.Mutex

	// 任务中心执行队列（taskcenter.go）。
	queueOnce sync.Once
	q         *queueState

	// keepaliveStarted 手动「立即保活」防连点：面板按钮连点只在后台起一个
	// RunKeepaliveNow 协程，完成后复位；调度器侧另有 keepaliveMu 防与定时轮叠加。
	keepaliveStarted atomic.Bool
	// checkinAllRunning 手动「全部签到」防连点：同一时刻只允许一个 RunCheckinNow 在跑。
	checkinAllRunning atomic.Bool

	// addTaskMu/addTasks 新号入池后台收尾（激活/trial/签到/刷余额）防重入：
	// 同一 uid 已有任务在跑时直接跳过，避免登录重放/导入重复触发并发打上游。
	addTaskMu sync.Mutex
	addTasks  map[string]bool

	// importGapFn 批量导入后台任务账号间的随机间隔（默认 2s~6s，测试可置 0）。
	importGapFn func() time.Duration
}

// tryLockAccount 尝试锁定账号的任务执行；已在执行返回 false。
func (p *Panel) tryLockAccount(uid string) bool {
	p.taskMu.Lock()
	if p.taskLocks == nil {
		p.taskLocks = make(map[string]*sync.Mutex)
	}
	mu := p.taskLocks[uid]
	if mu == nil {
		mu = &sync.Mutex{}
		p.taskLocks[uid] = mu
	}
	p.taskMu.Unlock()
	return mu.TryLock()
}

// unlockAccount 释放账号任务锁（与 tryLockAccount 配对）。
func (p *Panel) unlockAccount(uid string) {
	p.taskMu.Lock()
	mu := p.taskLocks[uid]
	p.taskMu.Unlock()
	if mu != nil {
		mu.Unlock()
	}
}

// loginTTL 授权 URL 的最长有效期：超时的 state 直接回收，
// 防止"开了添加账号弹窗就走开"的会话永久滞留。
const loginTTL = 15 * time.Minute

// loginSession OAuth 会话：创建时刻 + realm（cn/global，用于落盘与端点切换）
// + 完成态缓存（done/result，供二次轮询幂等返回，避免 404 误导重复添加）。
type loginSession struct {
	created time.Time
	realm   string // "cn" / "global"，缺省 cn
	done    bool
	result  map[string]any
}

// loginInflightCall 同一 OAuth state 在途 poll 的单飞凭据（doneCh 关闭唤醒等待者）。
type loginInflightCall struct {
	doneCh chan struct{}
}

// New 构建面板。
func New(cfg Config) *Panel {
	if cfg.RedisMode == "" {
		cfg.RedisMode = "noop"
	}
	p := &Panel{
		cfg:           cfg,
		mux:           http.NewServeMux(),
		started:       time.Now(),
		logs:          NewRing(500),
		logins:        map[string]loginSession{},
		loginInflight: map[string]*loginInflightCall{},
		addTasks:      map[string]bool{},
		importGapFn:   func() time.Duration { return time.Duration(2+rand.IntN(5)) * time.Second },
	}
	p.routes()
	return p
}

// Logs 返回日志环形缓冲（main 经 MultiWriter 镜像 log 与 chat 表格日志进来）。
func (p *Panel) Logs() *Ring { return p.logs }

func (p *Panel) routes() {
	p.mux.HandleFunc("GET /panel/{$}", p.index)
	p.mux.HandleFunc("GET /panel/app.js", p.appScript)
	p.mux.HandleFunc("GET /panel/mobile.css", p.mobileStyle)
	p.mux.HandleFunc("GET /panel/mobile.js", p.mobileScript)
	p.mux.HandleFunc("GET /panel/api/overview", p.withAuth(p.overview))
	p.mux.HandleFunc("GET /panel/api/logs", p.withAuth(p.logsHandler))
	p.mux.HandleFunc("GET /panel/api/request_metrics", p.withAuth(p.requestMetrics))
	p.mux.HandleFunc("GET /panel/api/request_logs", p.withAuth(p.requestLogs))
	p.mux.HandleFunc("GET /panel/api/credit_history", p.withAuth(p.creditHistory))
	p.mux.HandleFunc("GET /panel/api/models", p.withAuth(p.models))
	p.mux.HandleFunc("POST /panel/api/login/start", p.withAuth(p.loginStart))
	p.mux.HandleFunc("GET /panel/api/login/poll", p.withAuth(p.loginPoll))
	p.mux.HandleFunc("GET /panel/api/login/regions", p.withAuth(p.loginRegions))
	p.mux.HandleFunc("POST /panel/api/import/cockpit", p.withAuth(p.importCockpit))
	p.mux.HandleFunc("POST /panel/api/accounts/{uid}/revive", p.withAuth(p.accountRevive))
	p.mux.HandleFunc("POST /panel/api/accounts/{uid}/disable", p.withAuth(p.accountDisable))
	p.mux.HandleFunc("POST /panel/api/accounts/{uid}/pause", p.withAuth(p.accountPause))
	p.mux.HandleFunc("POST /panel/api/accounts/{uid}/resume", p.withAuth(p.accountResume))
	p.mux.HandleFunc("POST /panel/api/accounts/{uid}/daily_limit", p.withAuth(p.accountDailyLimit))
	p.mux.HandleFunc("POST /panel/api/accounts/{uid}/checkin", p.withAuth(p.accountCheckin))
	p.mux.HandleFunc("POST /panel/api/accounts/{uid}/balance", p.withAuth(p.accountBalance))
	p.mux.HandleFunc("POST /panel/api/accounts/{uid}/remove", p.withAuth(p.accountRemove))
	p.mux.HandleFunc("GET /panel/api/accounts/{uid}/tasks", p.withAuth(p.accountTasks))
	p.mux.HandleFunc("POST /panel/api/accounts/{uid}/tasks/accept", p.withAuth(p.accountTaskAccept))
	p.mux.HandleFunc("POST /panel/api/accounts/{uid}/tasks/accept_all", p.withAuth(p.taskAcceptAll))
	p.mux.HandleFunc("POST /panel/api/accounts/{uid}/tasks/claim", p.withAuth(p.accountTaskClaim))
	p.mux.HandleFunc("POST /panel/api/accounts/{uid}/tasks/auto", p.withAuth(p.accountTaskAuto))
	p.mux.HandleFunc("POST /panel/api/accounts/{uid}/tasks/auto_all", p.withAuth(p.accountTaskAutoAll))
	p.mux.HandleFunc("POST /panel/api/tasks/scan_all", p.withAuth(p.tasksScanAll))
	p.mux.HandleFunc("POST /panel/api/tasks/run_queue", p.withAuth(p.tasksRunQueue))
	p.mux.HandleFunc("GET /panel/api/tasks/queue", p.withAuth(p.tasksQueueStatus))
	p.mux.HandleFunc("GET /panel/api/school/vouchers", p.withAuth(p.schoolVouchers))
	p.mux.HandleFunc("POST /panel/api/checkin_all", p.withAuth(p.checkinAll))
	p.mux.HandleFunc("POST /panel/api/travel_all", p.withAuth(p.travelAll))
	p.mux.HandleFunc("POST /panel/api/activity_all", p.withAuth(p.activityAll))
	p.mux.HandleFunc("POST /panel/api/keepalive_all", p.withAuth(p.keepaliveAll))
	p.mux.HandleFunc("POST /panel/api/balance_all", p.withAuth(p.balanceAll))
	p.mux.HandleFunc("GET /panel/api/packages", p.withAuth(p.packages))
	p.mux.HandleFunc("GET /panel/api/usage", p.withAuth(p.usage))
	p.mux.HandleFunc("POST /panel/api/usage/save", p.withAuth(p.usageSave))
	p.mux.HandleFunc("GET /panel/api/model_probes", p.withAuth(p.modelProbes))
	p.mux.HandleFunc("GET /panel/api/config", p.withAuth(p.getConfig))
	p.mux.HandleFunc("POST /panel/api/config", p.withAuth(p.saveConfig))
	p.mux.HandleFunc("GET /panel/api/compensation", p.withAuth(p.compensation))
	p.mux.HandleFunc("POST /panel/api/accounts/{uid}/compensation", p.withAuth(p.accountCompensationClaim))
	p.mux.HandleFunc("POST /panel/api/compensation_all", p.withAuth(p.compensationAll))
}

// ServeHTTP 统一入口：先写安全响应头再分发，保证页面、静态资源、API
// 与 401 错误响应全都带上（API 也可能在浏览器里被直接打开）。
func (p *Panel) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	setSecurityHeaders(w)
	p.mux.ServeHTTP(w, r)
}

// withAuth 与 server 包同口径的 Bearer 鉴权（经 httpauth 常量时间比较）；
// api_key 为空时放行。密钥经 livecfg 快照读取：面板里改了 api_key，下一个请求
// 即用新值（无需重启）。
//
// 鉴权前先过跨站写闸：api_key 为空（本机/私网部署）时它是唯一防线，拦住浏览器
// 跨站表单/fetch 静默 POST 改配置、删号等写接口；合法脚本请求不受影响。
func (p *Panel) withAuth(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if crossSiteWriteRejected(r) {
			// 不记 Authorization header：日志可能被转发/落盘，密钥不能入日志。
			log.Printf("WARN: panel: cross-site write rejected method=%s path=%s origin=%q sec-fetch-site=%q",
				r.Method, r.URL.Path, r.Header.Get("Origin"), r.Header.Get("Sec-Fetch-Site"))
			writeErr(w, http.StatusForbidden, "cross_site_write_rejected")
			return
		}
		if !httpauth.VerifyBearer(r, p.apiKey()) {
			writeErr(w, http.StatusUnauthorized, "invalid_api_key")
			return
		}
		next(w, r)
	}
}

// crossSiteWriteRejected 跨站写闸：仅检查写方法（GET/HEAD/OPTIONS 之外），真值表：
//   - Sec-Fetch-Site: cross-site（浏览器明确标注跨站）→ 拒绝；
//   - Origin 非空 → 解析其 host/port 与候选后端 Host（r.Host，以及反代传的
//     X-Forwarded-Host 第一段）比对，命中任一即放行，否则拒绝（same-site 兄弟子域
//     也走这一关，不因 same-site 直接放行）；
//   - Origin 为空且非 cross-site（同源浏览器请求，或 curl/脚本/API 客户端）→ 放行：
//     脚本不携带 Origin/Sec-Fetch-Site，不是 CSRF 向量；带 key 时另有 Bearer 鉴权保护。
//
// 反代场景：浏览器 Origin 常省略默认端口（https 无 :443 / http 无 :80），后端 r.Host
// 可能是 host:443、去端口的 $host、或外部映射端口经 X-Forwarded-Host 透传；比对时
// 按 Origin scheme 补全默认端口并允许候选 Host 不带端口（见 originMatchesHost）。
func crossSiteWriteRejected(r *http.Request) bool {
	switch r.Method {
	case http.MethodGet, http.MethodHead, http.MethodOptions:
		return false
	}
	if strings.EqualFold(r.Header.Get("Sec-Fetch-Site"), "cross-site") {
		return true
	}
	origin := r.Header.Get("Origin")
	if origin == "" {
		return false
	}
	u, err := url.Parse(origin)
	if err != nil || u.Host == "" {
		return true // Origin 不可解析（含 "null"）：无法确认同源，按跨站拒绝
	}
	scheme := strings.ToLower(u.Scheme)
	if scheme != "http" && scheme != "https" {
		return true
	}
	oHost := strings.ToLower(u.Hostname())
	if oHost == "" {
		return true
	}
	oPort := u.Port()
	if oPort == "" {
		if scheme == "https" {
			oPort = "443"
		} else {
			oPort = "80"
		}
	}
	hosts := []string{r.Host}
	if xfh := r.Header.Get("X-Forwarded-Host"); xfh != "" {
		// 多级反代常用逗号分隔，取最靠近客户端的首段；不信任 Forwarded 头。
		if first := strings.TrimSpace(strings.Split(xfh, ",")[0]); first != "" {
			hosts = append(hosts, first)
		}
	}
	for _, h := range hosts {
		if originMatchesHost(oHost, oPort, h) {
			return false
		}
	}
	return true
}

// originMatchesHost 报告 Origin 的规范化 (oHost, oPort) 是否匹配候选后端 Host。
//
// 候选 host 显式带端口时端口必须与 Origin 端口相等（Origin 默认端口已按 scheme 补
// 成 443/80）：例如 Origin https://example.com（443）vs Host example.com:80 → 不等；
// 候选 host 不带端口（反代 Host $host 或外部端口映射到内部口）时端口视为通配，仅要求
// hostname 相等——攻击者无法让受害浏览器的 Host 变成别的域名，不放松同源边界。
// rawHost 支持 host、host:port、[v6]:port、[v6] 与裸 IPv6。
func originMatchesHost(oHost, oPort, rawHost string) bool {
	h := strings.ToLower(strings.TrimSpace(rawHost))
	if h == "" {
		return false
	}
	var candHost, candPort string
	if host, port, err := net.SplitHostPort(h); err == nil {
		candHost, candPort = host, port
	} else {
		// 不带端口，或裸 IPv6 字面量（无方括号/无端口）：按整个 host 归一处理。
		candHost = strings.Trim(h, "[]")
	}
	candHost = strings.ToLower(strings.Trim(candHost, "[]"))
	if candHost == "" || candHost != strings.ToLower(oHost) {
		return false
	}
	if candPort == "" {
		return true
	}
	return candPort == oPort
}

// apiKey 当前生效密钥（Live 优先，回落静态字段）。
func (p *Panel) apiKey() string {
	if p.cfg.Live != nil {
		return p.cfg.Live.Load().APIKey
	}
	return p.cfg.APIKey
}

// expiringSoonWindow 返回调度器当前生效的快过期路由窗口；测试面板无调度器时返回 0。
func (p *Panel) expiringSoonWindow() time.Duration {
	if p.cfg.Scheduler == nil {
		return 0
	}
	return p.cfg.Scheduler.ExpiringSoonWindow()
}

// poolExpiryBuckets 把 upstream 的按日到期批次转换为 pool 结构。两个包字段同构，
// 手工转换是为了不让底层 pool 反向依赖 upstream。
func poolExpiryBuckets(in []upstream.ExpiryBucket) []pool.ExpiryBucket {
	if len(in) == 0 {
		return nil
	}
	out := make([]pool.ExpiryBucket, len(in))
	for i, b := range in {
		out[i] = pool.ExpiryBucket{Date: b.Date, ExpireAt: b.ExpireAt, Remain: b.Remain}
	}
	return out
}

// ---------------------------------------------------------------------------
// 只读接口
// ---------------------------------------------------------------------------

// overview 总览：池计数 + 每账号状态 + 面板元信息。
func (p *Panel) overview(w http.ResponseWriter, r *http.Request) {
	// 用 WithPaused 而不是 CountsDetailed：后者把暂停号并进 disabled（/status 的
	// 「不可用」口径），而概况卡片要分开展示（issue #125）。
	total, healthy, cooling, disabled, paused, inFlightFull := p.cfg.Pool.CountsDetailedWithPaused()
	sticky := 0
	if p.cfg.StickyCount != nil {
		sticky = p.cfg.StickyCount()
	}
	dailyLimitCN, dailyLimitGlobal := p.cfg.Pool.DailyCreditLimits()
	writeJSON(w, http.StatusOK, map[string]any{
		"version":               p.cfg.Version,
		"daily_credit_defaults": map[string]int64{"cn": dailyLimitCN, "global": dailyLimitGlobal},
		"uptime_sec":            int(time.Since(p.started).Seconds()),
		"auth_required":         p.apiKey() != "",
		"redis_mode":            p.cfg.RedisMode,
		"sticky_sessions":       sticky,
		"total":                 total,
		"healthy":               healthy,
		"cooling":               cooling,
		"disabled":              disabled,
		"paused":                paused,
		"in_flight_full":        inFlightFull,
		"accounts":              p.cfg.Pool.List(),
		// credit_today 每个账号「今天」的获取/消耗积分汇总（uid → {in,out}）。
		// 数据源 = 积分变动账本（每次真实查到余额与上次比对留痕），零值账号不出现。
		"credit_today": p.creditToday(),
		// credit_models_today 今日消耗的按模型明细（uid → {model: credit}），供卡片悬停。
		"credit_models_today": p.creditModelsToday(),
		// model_locks 模型级限流全清单（哪些模型不能用、锁了几个号、还要锁多久）：
		// 与 accounts 的账号池视图互补，前端「模型锁池」表直接渲染。无锁时为 null。
		"model_locks": p.cfg.Pool.ModelLockView(),
		// 到期提醒快照的节奏与年龄：界面轮询是 5 秒级，但卡片数据只随余额后台刷新
		// 更新（默认每 5 分钟）——把这两个数透出，前端才能如实标注「x 分钟前更新」。
		"balance_refresh_sec":  p.balanceRefreshSec(),
		"balance_refreshed_at": p.balanceRefreshedAt(),
	})
}

// creditToday 汇总每个账号「今天」的获取/消耗积分（账本为空时返回 nil）。
// 只读账本，不发任何上游请求；时区取进程本地时区（部署机 = CST）。
func (p *Panel) creditToday() map[string]credithist.DayDelta {
	if p.cfg.CreditHistory == nil {
		return nil
	}
	rows := p.cfg.CreditHistory.TodayByUID(time.Now())
	if len(rows) == 0 {
		return nil
	}
	return rows
}

// creditModelsToday 今日每个账号按模型的积分消耗（上游 usage.credit 口径）。
// 与 creditToday 的「余额口径消耗」是两个观测量：一个来自逐请求 credit，
// 一个来自余额差值——面板把明细标成「按模型」以免读者误当成精确对账。
func (p *Panel) creditModelsToday() map[string]map[string]float64 {
	if p.cfg.Usage == nil {
		return nil
	}
	return p.cfg.Usage.CreditByAccountModelToday(time.Now())
}

// balanceRefreshSec 余额后台刷新间隔（秒）；无调度器/未开启时为 0。
func (p *Panel) balanceRefreshSec() int {
	if p.cfg.Scheduler == nil {
		return 0
	}
	return int(p.cfg.Scheduler.BalanceInterval() / time.Second)
}

// balanceRefreshedAt 最近一次后台余额刷新完成时刻；无调度器或尚未跑过为零值。
func (p *Panel) balanceRefreshedAt() time.Time {
	if p.cfg.Scheduler == nil {
		return time.Time{}
	}
	return p.cfg.Scheduler.BalanceRefreshedAt()
}

// logsHandler 返回日志环形缓冲快照（时间升序，含频道标记 chat/task/sys）。
func (p *Panel) logsHandler(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"entries": p.logs.Snapshot()})
}

// requestMetrics 返回进程内请求指标、最近 100 条与归档状态。
func (p *Panel) requestMetrics(w http.ResponseWriter, r *http.Request) {
	if p.cfg.RequestLog == nil {
		writeErr(w, http.StatusNotImplemented, "request logger not available")
		return
	}
	writeJSON(w, http.StatusOK, p.cfg.RequestLog.Snapshot())
}

// requestLogs 从 JSONL 归档读取最近请求；limit 默认 200、最大 1000。
// 支持按 outcome/account/model/client_ip/user_agent 过滤（字符串字段为包含匹配）
// 与 from/to 时间区间（闭区间，unix 秒或 RFC3339）——面板「运行日志」的筛选框、
// 来源查询与「今天 / 自定义区间」都走这里。
func (p *Panel) requestLogs(w http.ResponseWriter, r *http.Request) {
	if p.cfg.RequestLog == nil {
		writeErr(w, http.StatusNotImplemented, "request logger not available")
		return
	}
	limit := 200
	if v := r.URL.Query().Get("limit"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			limit = n
		}
	}
	if limit > 1000 {
		limit = 1000
	}
	q := r.URL.Query()
	rows, err := p.cfg.RequestLog.ReadArchive(limit, reqlog.Filter{
		Outcome:   q.Get("outcome"),
		Account:   q.Get("account"),
		Model:     q.Get("model"),
		ClientIP:  q.Get("client_ip"),
		UserAgent: q.Get("user_agent"),
		From:      parseTimeParam(q.Get("from")),
		To:        parseTimeParam(q.Get("to")),
	})
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	// 空结果回 []（而不是 JSON null）：前端把 null 与"归档关闭"混在一起会走错分支，
	// 显示成不满足筛选条件的最近请求。
	if rows == nil {
		rows = []reqlog.Event{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"entries": rows, "limit": limit})
}

// creditHistory 返回积分变动流水（新的在前），供「运行日志 → 积分历史」展示。
// limit 默认 200、上限 1000（与 requestLogs 同口径）；可带 uid 精确过滤。
// 账号昵称在读取时用池快照填充——账本只存 uid，上游改名后旧流水也跟着更新，
// 且留痕路径不必碰 auth 的昵称锁。
func (p *Panel) creditHistory(w http.ResponseWriter, r *http.Request) {
	if p.cfg.CreditHistory == nil {
		writeErr(w, http.StatusNotImplemented, "credit history not available")
		return
	}
	limit := 200
	if v := r.URL.Query().Get("limit"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			limit = n
		}
	}
	if limit > 1000 {
		limit = 1000
	}
	uid := r.URL.Query().Get("uid")
	nicks := p.nicknames()
	// 有 uid 过滤时必须先全量取回（账本上限默认 2000 条）：先截断再过滤会让
	// 筛选后的条数看起来像历史缺失。无过滤时只取 limit 条，不为一次展示拷贝整个账本。
	readLimit := limit
	if uid != "" {
		readLimit = 0
	}
	all := p.cfg.CreditHistory.Read(readLimit)
	out := make([]map[string]any, 0, limit)
	for _, e := range all {
		if uid != "" && e.UID != uid {
			continue
		}
		out = append(out, map[string]any{
			"time":    e.Time,
			"uid":     e.UID,
			"account": nicks[e.UID],
			"delta":   e.Delta,
			"before":  e.Before,
			"after":   e.After,
		})
		if len(out) >= limit {
			break
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{"entries": out, "limit": limit})
}

// nicknames 池内 uid → 昵称映射（仅展示用，不含任何凭证）。
func (p *Panel) nicknames() map[string]string {
	nicks := map[string]string{}
	if p.cfg.Pool == nil {
		return nicks
	}
	for _, s := range p.cfg.Pool.List() {
		if s.Nickname != "" {
			nicks[s.UID] = s.Nickname
		}
	}
	return nicks
}

// models 实时查询上游模型列表与 reasoning 实际档位（直连上游，不读路由层 1h 缓存）：
// 回答"该模型到底支持哪几档思考"。顺带刷新 client 的 effort 降级能力缓存。
// 与 /v1/models 同口径的双域输出：CN 域模型加 "cn:" 前缀、global 域加 "global:" 前缀
// （gateway 路由协议，前端显示的 id 就是调用时要填的完整 model 值）。
// 各域独立探测、独立容错：某域无可用账号则整域跳过；两域全空时才报错
// （有错误明细回 502，一个账号都没有回 503）。
func (p *Panel) models(w http.ResponseWriter, r *http.Request) {
	out := make([]map[string]any, 0)
	var fetchErrs []string

	// CN 域：有可用 CN 账号才查（此前无条件 Pool.Pick()+FetchModels——选中 global
	// 账号时打 CN 端点必然失败，混合池表现为偶发 502，纯 global 池必炸）。
	if uids := p.cfg.Pool.AvailableUIDsForRealm("cn"); len(uids) > 0 {
		if acct := p.cfg.Pool.AuthByUID(uids[0]); acct != nil {
			infos, err := p.cfg.Upstream.FetchModels(acct)
			if err != nil {
				fetchErrs = append(fetchErrs, "cn: "+err.Error())
			} else {
				for _, mi := range infos {
					out = append(out, panelModelEntry("cn", mi, mi.Efforts, mi.DefaultEffort, p.cfg.Upstream.HTTP))
				}
			}
		}
	}

	// global 域：路由开关开且有可用 global 账号才查（独立目录端点，FetchGlobalModelInfos；
	// Upstream.GlobalEnabled 是探测侧同一道闸，与 main 装配的 config global.enabled 一致）。
	if p.cfg.Upstream.GlobalEnabled {
		if uids := p.cfg.Pool.AvailableUIDsForRealm("global"); len(uids) > 0 {
			if acct := p.cfg.Pool.AuthByUID(uids[0]); acct != nil {
				infos := p.cfg.Upstream.FetchGlobalModelInfos(acct)
				if len(infos) == 0 {
					fetchErrs = append(fetchErrs, "global: 上游未返回可用模型")
				} else {
					efforts, defaults := p.cfg.Upstream.GlobalEffortSnapshot()
					for _, mi := range infos {
						out = append(out, panelModelEntry("global", mi, efforts[mi.ID], defaults[mi.ID], p.cfg.Upstream.HTTP))
					}
				}
			}
		}
	}

	if len(out) == 0 {
		if len(fetchErrs) > 0 {
			writeErr(w, http.StatusBadGateway, "fetch models: "+strings.Join(fetchErrs, "; "))
			return
		}
		writeErr(w, http.StatusServiceUnavailable, "没有可用账号：请先在面板添加账号再查询")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "models": out})
}

// panelModelEntry 构造单个模型条目（两域共用）：id 带 realm 前缀（调用值即显示值），
// context_length / max_output_tokens 走四级查找链，effort 档位按 realm 域取
// EffortListing（远端权威 ∪ 静态兜底表）——与 /v1/models 同一口径，两侧不再漂移。
func panelModelEntry(realm string, mi upstream.ModelInfo, remoteEfforts []string, remoteDefault string, httpc *http.Client) map[string]any {
	entry := map[string]any{
		"id":                   realm + ":" + mi.ID,
		"name":                 mi.Name,
		"default_effort":       mi.DefaultEffort,
		"supported_efforts":    mi.Efforts,
		"can_disable_thinking": mi.CanDisableThinking,
		"supports_reasoning":   mi.SupportsReasoning,
		"supports_images":      mi.SupportsImages,
		"credits":              mi.Credits,
		"description":          mi.Description,
		"tags":                 mi.Tags,
		"vendor":               mi.Vendor,
		"is_default":           mi.IsDefault,
		"supports_tool_call":   mi.SupportsToolCall,
		"only_reasoning":       mi.OnlyReasoning,
		"reasoning_effort":     mi.ReasoningEffort,
		"reasoning_summary":    mi.ReasoningSummary,
	}
	// 限时优惠（modelPromotions）：credits 是牌价，promo_* 是当前生效折扣
	//（WorkBuddy 客户端显示的就是这个生效价）。前端据此显示「生效价+标签+划线牌价」。
	if mi.PromoFactor != nil {
		entry["promo_factor"] = *mi.PromoFactor
		entry["promo_credits"] = mi.PromoCredits
	}
	if mi.PromoLabel != "" {
		entry["promo_label"] = mi.PromoLabel
	}
	if mi.PromoNote != "" {
		entry["promo_note"] = mi.PromoNote
	}
	if mi.MaxAllowedSize > 0 {
		entry["max_allowed_size"] = mi.MaxAllowedSize
	}
	entry["context_length"] = upstream.ContextWindowListingV4(mi.ID, mi.ContextWindow, httpc)
	if mo, ok := upstream.MaxOutputTokensListingV4(mi.ID, mi.MaxTokens, httpc); ok {
		entry["max_output_tokens"] = mo
	}
	if efforts, def := upstream.EffortListing(realm, mi.ID, remoteEfforts, remoteDefault); efforts != nil {
		entry["supported_efforts"] = efforts
		if def != "" {
			entry["default_effort"] = def
		}
	}
	return entry
}

// modelProbes 返回模型输出上限的探测结果（scripts/probe_max_tokens.py --panel-out
// 写入的契约文件），供前端在「模型与档位」的实测列做风险标注。
//
// 设计边界：纯只读透传——文件缺失/未配置返回空集（面板退化为无标注，与历史行为
// 一致），网关自身不解析字段语义、不据此做任何路由或出站决策；上游改了限制后
// 重跑一次工具、下次查询即刷新，无需重启网关。
func (p *Panel) modelProbes(w http.ResponseWriter, r *http.Request) {
	out := map[string]any{"probes": map[string]json.RawMessage{}, "exists": false}
	if p.cfg.ProbeFile == "" {
		writeJSON(w, http.StatusOK, out)
		return
	}
	raw, err := os.ReadFile(p.cfg.ProbeFile)
	if err != nil {
		if os.IsNotExist(err) {
			writeJSON(w, http.StatusOK, out)
			return
		}
		writeErr(w, http.StatusInternalServerError, "read probes: "+err.Error())
		return
	}
	var f struct {
		Version int                        `json:"version"`
		Probes  map[string]json.RawMessage `json:"probes"`
	}
	if err := json.Unmarshal(raw, &f); err != nil {
		writeErr(w, http.StatusBadGateway, "parse probes: "+err.Error())
		return
	}
	if f.Probes == nil {
		f.Probes = map[string]json.RawMessage{}
	}
	out["probes"] = f.Probes
	out["exists"] = true
	if fi, err := os.Stat(p.cfg.ProbeFile); err == nil {
		out["updated_at"] = fi.ModTime().Format(time.RFC3339)
	}
	writeJSON(w, http.StatusOK, out)
}

// ---------------------------------------------------------------------------
// 账号运维
// ---------------------------------------------------------------------------

// accountRevive 手动复活：清禁用 + 冷却 + 熔断（运维口径无条件恢复）。
func (p *Panel) accountRevive(w http.ResponseWriter, r *http.Request) {
	uid := r.PathValue("uid")
	if _, ok := p.cfg.Pool.Status(uid); !ok {
		writeErr(w, http.StatusNotFound, "account not found")
		return
	}
	p.cfg.Pool.Revive(uid)
	log.Printf("panel: revive uid=%s（人工清除禁用/冷却/熔断/连败降权）", uid)
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

// accountDisable 人工禁用（不再参与选号，需面板 revive 或重登恢复）。
func (p *Panel) accountDisable(w http.ResponseWriter, r *http.Request) {
	uid := r.PathValue("uid")
	if _, ok := p.cfg.Pool.Status(uid); !ok {
		writeErr(w, http.StatusNotFound, "account not found")
		return
	}
	p.cfg.Pool.Disable(uid, "manual disable (panel)")
	log.Printf("panel: disable uid=%s（人工禁用）", uid)
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

// accountPause 暂停选号：账号退出选号候选，但**照常参与**签到 / 活跃上报 / 保活 /
// 余额刷新。与 disable 的区别：不写 reason、不清冷却域、不重置计数——账号是「临时
// 让位」而非「判死」，点「恢复选号」即可立刻回到池子（无需重登或解冻）。
func (p *Panel) accountPause(w http.ResponseWriter, r *http.Request) {
	uid := r.PathValue("uid")
	if !p.cfg.Pool.Pause(uid) {
		writeErr(w, http.StatusNotFound, "account not found")
		return
	}
	log.Printf("panel: pause uid=%s（暂停选号，保号任务照常）", uid)
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

// accountResume 解除暂停选号（幂等，对未暂停账号为空操作）。
func (p *Panel) accountResume(w http.ResponseWriter, r *http.Request) {
	uid := r.PathValue("uid")
	if !p.cfg.Pool.Resume(uid) {
		writeErr(w, http.StatusNotFound, "account not found")
		return
	}
	log.Printf("panel: resume uid=%s（恢复参与选号）", uid)
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

// accountDailyLimit 设置单号日消耗积分上限：limit>0 自定义、0 跟随全局默认、
// -1 不限。生效上限按账号域默认（CN/global）解析；回读池状态返回生效值与
// 单号覆盖原值，前端据此提示。
func (p *Panel) accountDailyLimit(w http.ResponseWriter, r *http.Request) {
	uid := r.PathValue("uid")
	if _, ok := p.cfg.Pool.Status(uid); !ok {
		writeErr(w, http.StatusNotFound, "account not found")
		return
	}
	var req struct {
		Limit *int64 `json:"limit"`
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<16)).Decode(&req); err != nil || req.Limit == nil {
		writeErr(w, http.StatusBadRequest, "invalid limit（需整数：>0 自定义，0 跟随默认，-1 不限）")
		return
	}
	if *req.Limit < -1 || *req.Limit > 1_000_000 {
		writeErr(w, http.StatusBadRequest, "limit 超出范围（允许 -1、0 或 1~1000000）")
		return
	}
	if !p.cfg.Pool.SetDailyCreditLimit(uid, *req.Limit) {
		writeErr(w, http.StatusBadRequest, "设置失败")
		return
	}
	st, _ := p.cfg.Pool.Status(uid)
	log.Printf("panel: set daily credit limit uid=%s custom=%d effective=%d", uid, st.DailyCreditLimitCustom, st.DailyCreditLimit)
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":                        true,
		"daily_credit_limit":        st.DailyCreditLimit,
		"daily_credit_limit_custom": st.DailyCreditLimitCustom,
	})
}

// accountCheckin 单号签到：DailyCheckin + 余额查询解冻（已签到等业务错误不阻塞余额刷新），
// 与 scheduler.RunCheckinNow 的单号语义一致。
func (p *Panel) accountCheckin(w http.ResponseWriter, r *http.Request) {
	uid := r.PathValue("uid")
	a := p.cfg.Pool.AuthByUID(uid)
	if a == nil {
		writeErr(w, http.StatusNotFound, "account not found")
		return
	}
	checkinMsg := ""
	checkinDone := false
	// 企业版无签到体系（上游 400 code 10001「企业账号不支持该操作」）：不发起该调用，
	// 端点退化为「刷新额度」——企业额度走 get-enterprise-user-usage 口径（见 upstream）。
	// 前端对企业号不渲染「签到」按钮；此处是 API 侧防御（外部脚本/旧缓存前端仍可能调用）。
	if a.IsEnterprise() {
		checkinMsg = "企业账号无签到体系（已跳过签到，仅刷新额度）"
	} else {
		proceed := true
		if p.cfg.Scheduler != nil {
			// 与随机计划/立即尝试/RunCheckinNow 共用同一张 inflight 互斥表：
			// 该号正在签到中时不重复发上游请求，仅刷新余额并返回。
			if !p.cfg.Scheduler.TryBeginAccountCheckin(uid) {
				proceed = false
				checkinMsg = "该账号正在签到中，本次未重复发起"
				if st, ok := p.cfg.Pool.Status(uid); ok {
					checkinDone = st.CheckinDone
				}
			} else {
				defer p.cfg.Scheduler.EndAccountCheckin(uid)
			}
		}
		if proceed {
			// 跨零点防护：请求前先取北京时间自然日，完成后按请求日标记（而非完成时刻）。
			reqDay := pool.CheckinDayNow()
			if err := p.cfg.Upstream.DailyCheckin(a); err != nil {
				checkinMsg = err.Error() // "今天已签到"等业务错误照常查余额
				// 幂等拒绝同样是「今日已签」，标记后按钮显示「已签」。
				if upstream.IsAlreadyCheckin(err) {
					p.cfg.Pool.NoteCheckinDoneOn(uid, reqDay)
					checkinDone = true
				}
			} else {
				p.cfg.Pool.NoteCheckinDoneOn(uid, reqDay)
				checkinDone = true
			}
		}
	}
	resp := map[string]any{"ok": true, "checkin_done": checkinDone}
	if a.IsEnterprise() {
		resp["enterprise"] = true
	}
	if checkinMsg != "" {
		resp["checkin_message"] = checkinMsg
	}
	remain, total, err := p.refreshAccountCredits(a)
	if err != nil {
		resp["balance_error"] = err.Error()
		writeJSON(w, http.StatusOK, resp)
		return
	}
	resp["credits"] = remain
	resp["credits_total"] = total
	log.Printf("panel: checkin uid=%s msg=%q credits=%d/%d", uid, checkinMsg, remain, total)
	writeJSON(w, http.StatusOK, resp)
}

// refreshAccountCredits 查一次完整余额快照（含到期批次与快过期窗口）并写回池：
// ReenableIfCredits 解冻 + SetCreditsSnapshot 同口径。accountCheckin 与新号后台收尾共用。
func (p *Panel) refreshAccountCredits(a *auth.Auth) (remain, total int64, err error) {
	remain, total, expiring, earliestAt, earliestRemaining, buckets, err :=
		p.cfg.Upstream.UserResourceSnapshot(a, p.expiringSoonWindow())
	if err != nil {
		return 0, 0, err
	}
	p.cfg.Pool.ReenableIfCredits(a.UID, remain, total)
	p.cfg.Pool.SetCreditsSnapshot(a.UID, pool.CreditsSnapshot{
		Remain:            remain,
		Total:             total,
		Expiring:          expiring,
		EarliestAt:        earliestAt,
		EarliestRemaining: earliestRemaining,
		ExpiryBuckets:     poolExpiryBuckets(buckets),
	})
	return remain, total, nil
}

// tryBeginAddTask 新号后台收尾防重入：同一 uid 同时只允许一个收尾任务在跑。
func (p *Panel) tryBeginAddTask(uid string) bool {
	p.addTaskMu.Lock()
	defer p.addTaskMu.Unlock()
	if p.addTasks == nil {
		p.addTasks = map[string]bool{}
	}
	if p.addTasks[uid] {
		return false
	}
	p.addTasks[uid] = true
	return true
}

// endAddTask 释放新号后台收尾防重入标记（与 tryBeginAddTask 配对）。
func (p *Panel) endAddTask(uid string) {
	p.addTaskMu.Lock()
	delete(p.addTasks, uid)
	p.addTaskMu.Unlock()
}

// importGap 批量导入后台任务账号间的间隔：默认随机 2s~6s（防齐射）；
// 测试可通过 importGapFn 置 0 避免等待。
func (p *Panel) importGap() time.Duration {
	if p.importGapFn != nil {
		return p.importGapFn()
	}
	return time.Duration(2+rand.IntN(5)) * time.Second
}

// completeGlobalNewAccount global 新号注册激活 + trial 领取（幂等）。
// tag 仅用于日志区分来源（登录/导入）。
func (p *Panel) completeGlobalNewAccount(a *auth.Auth, tag string) {
	if a == nil || p.cfg.Upstream == nil {
		return
	}
	// 注册激活（幂等）：region required 时自动补地区（白名单首个，HK）后重新激活。
	// 失败不阻断登录/导入结果（auth 已落盘），只记日志。
	if activated, err := p.cfg.Upstream.GlobalCompleteRegistration(a); err != nil {
		log.Printf("%s 注册激活 uid=%s: %v", tag, a.UID, err)
	} else if activated {
		log.Printf("%s 注册激活 uid=%s 完成", tag, a.UID)
	}
	// trial 加油包（幂等 14051 = 已领过，非错误）。
	if claimed, err := p.cfg.Upstream.ClaimTrial(a); err != nil {
		log.Printf("%s trial uid=%s: %v", tag, a.UID, err)
	} else if claimed {
		log.Printf("%s trial uid=%s 已领", tag, a.UID)
	}
}

// triggerNewAccountCheckin 新号入池后的后台签到/刷余额统一入口（login 与 import 共用）。
//
// 企业版无签到体系：只刷新额度；个人号优先交给调度器的 NoteAddedPersonalAccount
// （异步串行 + 去重 + NoteCheckinDone + 余额刷新由调度器统一负责），
// 无调度器时降级为本地 DailyCheckin + 刷余额兜底。
func (p *Panel) triggerNewAccountCheckin(a *auth.Auth) {
	if a == nil || p.cfg.Pool == nil || p.cfg.Upstream == nil {
		return
	}
	if a.IsEnterprise() {
		if _, _, err := p.refreshAccountCredits(a); err != nil {
			log.Printf("panel: 企业号余额刷新 uid=%s: %v", a.UID, err)
		}
		return
	}
	if p.cfg.Scheduler != nil {
		p.cfg.Scheduler.NoteAddedPersonalAccount(a.UID, a)
		return
	}
	// 无调度器降级路径：本地立即签到一次并刷余额。
	if err := p.cfg.Upstream.DailyCheckin(a); err != nil {
		if upstream.IsAlreadyCheckin(err) {
			p.cfg.Pool.NoteCheckinDone(a.UID)
			log.Printf("panel: 新号签到 uid=%s: 今天已签到（幂等）", a.UID)
		} else {
			log.Printf("panel: 新号签到 uid=%s: %v", a.UID, err)
		}
	} else {
		p.cfg.Pool.NoteCheckinDone(a.UID)
		log.Printf("panel: 新号签到 uid=%s: 签到成功", a.UID)
	}
	if _, _, err := p.refreshAccountCredits(a); err != nil {
		log.Printf("panel: 新号余额刷新 uid=%s: %v", a.UID, err)
	}
}

// finishAddedAccount 新号后台收尾：防重入 → 重新取池内凭证 → global 激活+trial →
// 签到/刷余额。loginPoll 与 importCockpit 的后台 goroutine 共用。
func (p *Panel) finishAddedAccount(uid, realm, globalLogTag string) {
	if !p.tryBeginAddTask(uid) {
		log.Printf("panel: 新号后台收尾已在执行 uid=%s，跳过重复触发", uid)
		return
	}
	defer p.endAddTask(uid)
	if p.cfg.Pool == nil {
		return
	}
	a := p.cfg.Pool.AuthByUID(uid)
	if a == nil {
		return
	}
	if realm == "global" || a.IsGlobal() {
		p.completeGlobalNewAccount(a, globalLogTag)
	}
	p.triggerNewAccountCheckin(a)
}

// accountBalance 单号余额刷新：更新余额与到期快照，不触碰冷却状态。
func (p *Panel) accountBalance(w http.ResponseWriter, r *http.Request) {
	uid := r.PathValue("uid")
	a := p.cfg.Pool.AuthByUID(uid)
	if a == nil {
		writeErr(w, http.StatusNotFound, "account not found")
		return
	}
	remain, total, expiring, earliestAt, earliestRemaining, buckets, err := p.cfg.Upstream.UserResourceSnapshot(a, p.expiringSoonWindow())
	if err != nil {
		writeErr(w, http.StatusBadGateway, "user resource: "+err.Error())
		return
	}
	p.cfg.Pool.SetCreditsSnapshot(uid, pool.CreditsSnapshot{
		Remain:            remain,
		Total:             total,
		Expiring:          expiring,
		EarliestAt:        earliestAt,
		EarliestRemaining: earliestRemaining,
		ExpiryBuckets:     poolExpiryBuckets(buckets),
	})
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "credits": remain, "credits_total": total})
}

// accountRemove 移除账号：先出池（立即落盘 state），再删 auth 文件。
func (p *Panel) accountRemove(w http.ResponseWriter, r *http.Request) {
	uid := r.PathValue("uid")
	a := p.cfg.Pool.Remove(uid)
	if a == nil {
		writeErr(w, http.StatusNotFound, "account not found")
		return
	}
	fileMsg := ""
	if a.FilePath != "" {
		if err := os.Remove(a.FilePath); err != nil && !os.IsNotExist(err) {
			fileMsg = err.Error()
		}
	}
	if fileMsg != "" {
		log.Printf("panel: remove uid=%s（auth 文件删除失败: %s）", uid, fileMsg)
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "file_error": fileMsg})
		return
	}
	log.Printf("panel: remove uid=%s（已出池并删除凭证文件）", uid)
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

// ---------------------------------------------------------------------------
// 批量任务
// ---------------------------------------------------------------------------

// checkinAll 手动触发全量签到（异步执行，进度看日志区/账号状态变化）。
func (p *Panel) checkinAll(w http.ResponseWriter, r *http.Request) {
	if p.cfg.Scheduler == nil {
		writeErr(w, http.StatusNotImplemented, "scheduler not available")
		return
	}
	if !p.checkinAllRunning.CompareAndSwap(false, true) {
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "started": false, "message": "全量签到正在执行中，请稍候"})
		return
	}
	go func() {
		defer p.checkinAllRunning.Store(false)
		p.cfg.Scheduler.RunCheckinNow()
	}()
	log.Printf("panel: 手动全量签到已触发")
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "started": true})
}

// travelAll 手动触发全量猫猫旅行巡检（异步执行）。
func (p *Panel) travelAll(w http.ResponseWriter, r *http.Request) {
	if p.cfg.Scheduler == nil {
		writeErr(w, http.StatusNotImplemented, "scheduler not available")
		return
	}
	go p.cfg.Scheduler.RunTravelNow()
	log.Printf("panel: 手动全量旅行巡检已触发")
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "started": true})
}

// activityAll 手动触发全量活跃上报（异步执行；点亮连登 + 解锁领养前置）。
func (p *Panel) activityAll(w http.ResponseWriter, r *http.Request) {
	if p.cfg.Scheduler == nil {
		writeErr(w, http.StatusNotImplemented, "scheduler not available")
		return
	}
	go p.cfg.Scheduler.RunActivityNow()
	log.Printf("panel: 手动全量活跃上报已触发")
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "started": true})
}

// keepaliveAll 手动触发全量 token 保活（异步执行）。
func (p *Panel) keepaliveAll(w http.ResponseWriter, r *http.Request) {
	if p.cfg.Scheduler == nil {
		writeErr(w, http.StatusNotImplemented, "scheduler not available")
		return
	}
	if !p.keepaliveStarted.CompareAndSwap(false, true) {
		// 连点：返回 200 + ok/started 保持前端 app.js 既有提示（它只看状态码），
		// 附加 already_running 标记且不再起第二个协程，避免后台叠加。
		log.Printf("panel: 手动全量保活已在执行，忽略重复触发")
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "started": true, "already_running": true})
		return
	}
	go func() {
		defer p.keepaliveStarted.Store(false)
		p.cfg.Scheduler.RunKeepaliveNow()
	}()
	log.Printf("panel: 手动全量保活已触发")
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "started": true})
}

// balanceAll 手动全量刷新余额：并发查上游、写回池内 credits（含解冻语义），
// 完成后返回——面板紧接着拉 overview 即是最新值。账号量小（个位数），
// 同步等待（上限受短 RPC 超时约束）比"触发后盲刷"体验更确定。
func (p *Panel) balanceAll(w http.ResponseWriter, r *http.Request) {
	if p.cfg.Scheduler == nil {
		writeErr(w, http.StatusNotImplemented, "scheduler not available")
		return
	}
	p.cfg.Scheduler.RunBalanceRefreshNow()
	p.syncNicknames()
	log.Printf("panel: 手动全量余额刷新完成")
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "accounts": p.cfg.Pool.List()})
}

// compensation 查询全部账号的补偿活动状态（**只读**，不发起任何领取）。
//
// 与 balanceAll 同构：同步等待而非「触发后盲刷」——账号量小（个位数），
// 面板拿到响应即可直接渲染横幅，不用再轮询。
func (p *Panel) compensation(w http.ResponseWriter, r *http.Request) {
	if p.cfg.Scheduler == nil {
		writeErr(w, http.StatusNotImplemented, "scheduler not available")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":       true,
		"accounts": p.cfg.Scheduler.CompensationStatusAll(),
	})
}

// accountCompensationClaim 单号领取补偿：查状态 → 待领才领（幂等）。
// 领完顺带刷一次余额，面板上的积分数字立即反映到账。
func (p *Panel) accountCompensationClaim(w http.ResponseWriter, r *http.Request) {
	if p.cfg.Scheduler == nil {
		writeErr(w, http.StatusNotImplemented, "scheduler not available")
		return
	}
	uid := r.PathValue("uid")
	res, err := p.cfg.Scheduler.ClaimCompensationFor(uid)
	if err != nil {
		writeErr(w, http.StatusNotFound, err.Error())
		return
	}
	if res.Claimed {
		p.refreshCreditsQuiet(uid)
	}
	// ok 反映「是否拿到确定结论」：error 非空即 false。注意前端 api() 只看
	// HTTP 状态码，这个字段是给日志/调用方看的，真正的分流依据是 result.error。
	writeJSON(w, http.StatusOK, map[string]any{"ok": res.Error == "", "result": res})
}

// compensationAll 手动全量领取补偿（逐号查状态后领取；无待领的号静默跳过）。
func (p *Panel) compensationAll(w http.ResponseWriter, r *http.Request) {
	if p.cfg.Scheduler == nil {
		writeErr(w, http.StatusNotImplemented, "scheduler not available")
		return
	}
	results := p.cfg.Scheduler.ClaimCompensationNow()
	for _, res := range results {
		if res.Claimed {
			p.refreshCreditsQuiet(res.UID)
		}
	}
	summary := scheduler.SummarizeCompensation(results)
	log.Printf("panel: 手动全量补偿领取完成 合计=%d 领取=%d(+%dc) 跳过=%d 失败=%d",
		summary.Total, summary.Claimed, summary.Credit, summary.Skipped, summary.Errored)
	// ok=false 表示有账号没拿到确定结论；前端据此提示「查询失败」而不是
	// 「没有待领补偿」——两者语义完全相反，不能混。
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":      summary.OK(),
		"summary": summary,
		"results": results,
	})
}

// b2i bool → int（汇总计数用）。
func b2i(b bool) int {
	if b {
		return 1
	}
	return 0
}

// refreshCreditsQuiet 领取成功后刷新该号余额，失败不影响领取结果回传。
//
// 失败只记日志不返回：领取本身已经成功并落到上游，余额刷新失败只是展示滞后，
// 前端紧接着还会拉一次 overview。静默吞掉会让「积分没变」看起来像没领到。
func (p *Panel) refreshCreditsQuiet(uid string) {
	a := p.cfg.Pool.AuthByUID(uid)
	if a == nil {
		return
	}
	remain, total, expiring, earliestAt, earliestRemaining, err :=
		p.cfg.Upstream.UserResourceDetailedWithExpiry(a, p.expiringSoonWindow())
	if err != nil {
		log.Printf("panel: compensation 后刷新余额失败 uid=%s: %v", uid, err)
		return
	}
	p.cfg.Pool.SetCreditsDetailed(uid, remain, total, expiring, earliestAt, earliestRemaining)
}

// syncNicknames 手动刷新时的昵称同步（issue #94：上游改名免重登）。
// 只在面板手动「刷新」路径调用——后台余额定时器不触发（用户明确要求资料接口
// 仅手动触达）。逐号拉 /console/account，只取 nickname（手机号等敏感字段在
// upstream.FetchAccountProfile 内即被丢弃）；单号失败静默跳过，不打断余额刷新
// 的既有结果。
func (p *Panel) syncNicknames() {
	type job struct {
		uid string
		a   *auth.Auth
	}
	var jobs []job
	for _, st := range p.cfg.Pool.List() {
		if st.Disabled {
			continue
		}
		if a := p.cfg.Pool.AuthByUID(st.UID); a != nil && a.AccessTokenValue() != "" {
			jobs = append(jobs, job{uid: st.UID, a: a})
		}
	}
	if len(jobs) == 0 {
		return
	}
	var (
		mu      sync.Mutex
		updated int
		failed  int
		sem     = make(chan struct{}, 3)
		wg      sync.WaitGroup
	)
	for _, j := range jobs {
		wg.Add(1)
		go func(j job) {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			nick, err := p.cfg.Upstream.FetchAccountProfile(j.a)
			if err != nil {
				mu.Lock()
				failed++
				mu.Unlock()
				return
			}
			if p.cfg.Pool.SetNickname(j.uid, nick) {
				mu.Lock()
				updated++
				mu.Unlock()
			}
		}(j)
	}
	wg.Wait()
	if updated > 0 || failed > 0 {
		log.Printf("panel: 昵称同步：更新 %d 个，失败 %d 个（未变化不计数）", updated, failed)
	}
}

// ---------------------------------------------------------------------------
// helpers
// ---------------------------------------------------------------------------

// usage 返回逐请求用量聚合。统计窗口三选一：
//   - from/to（unix 秒）：显式区间，用于「今天」与「自定义」——区间由浏览器按
//     本地时区算好再发，服务端时区与浏览器不一致时「今天」才不会被算错；
//   - hours：滚动窗口（默认 72，上限 1440=60 天），卡片汇总/按域/按账号/按模型/
//     时序**全部**按该窗口统计；显式 hours=0 表示全部历史（含 90 天前折叠出的日桶）；
//   - 都不给：等同于 hours=72（保持旧调用方行为）。
func (p *Panel) usage(w http.ResponseWriter, r *http.Request) {
	if p.cfg.Usage == nil {
		writeErr(w, http.StatusNotImplemented, "usage recorder not available")
		return
	}
	q := r.URL.Query()
	win := usage.Window{}
	win.From = parseTimeParam(q.Get("from"))
	win.To = parseTimeParam(q.Get("to"))
	if win.From.IsZero() && win.To.IsZero() {
		win.Hours = 72
		if v := q.Get("hours"); v != "" {
			if n, err := strconv.Atoi(v); err == nil && n >= 0 {
				win.Hours = n
			}
		}
		if win.Hours > 1440 {
			win.Hours = 1440
		}
	}
	// 昵称仅用于展示，取自池快照（不含任何凭证）。
	nicks := p.nicknames()
	var currentRate func(realm, model string) string
	if p.cfg.Upstream != nil {
		currentRate = p.cfg.Upstream.ModelRate
	}
	writeJSON(w, http.StatusOK, p.cfg.Usage.SnapshotWindow(win, nicks, currentRate))
}

// parseTimeParam 解析时间查询参数：unix 秒（前端默认）或 RFC3339（便于手工调
// 接口/写脚本）。空串与非法值都返回零值 = 该侧不设界，不报错——区间参数是可选
// 增强，拼错一个 from 不该让整页用量打不开。
func parseTimeParam(v string) time.Time {
	v = strings.TrimSpace(v)
	if v == "" {
		return time.Time{}
	}
	if n, err := strconv.ParseInt(v, 10, 64); err == nil {
		if n <= 0 {
			return time.Time{}
		}
		// 兼容秒与毫秒（前端可能直接把 Date.now() 传上来）。
		if n > 1e12 {
			return time.UnixMilli(n)
		}
		return time.Unix(n, 0)
	}
	if t, err := time.Parse(time.RFC3339, v); err == nil {
		return t
	}
	if t, err := time.ParseInLocation("2006-01-02T15:04", v, time.Local); err == nil {
		return t
	}
	return time.Time{}
}

// usageSave 立即把内存中的用量桶落盘（正常由后台 30s 防抖刷新负责）。
func (p *Panel) usageSave(w http.ResponseWriter, r *http.Request) {
	if p.cfg.Usage == nil {
		writeErr(w, http.StatusNotImplemented, "usage recorder not available")
		return
	}
	p.cfg.Usage.Save()
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

// packages 返回全部账号的积分包构成，供「积分构成」视图对比。
//
// 逐个账号向上游查（并发有上限，避免瞬时打满上游限流），失败只在对应账号上
// 标 error，不影响其它账号——一个号 token 失效不该让整页空白。
func (p *Panel) packages(w http.ResponseWriter, r *http.Request) {
	accts := p.cfg.Pool.List()
	type row struct {
		UID      string                   `json:"uid"`
		Nickname string                   `json:"nickname"`
		Realm    string                   `json:"realm"`
		Remain   int64                    `json:"remain"`
		Size     int64                    `json:"size"`
		Packages []upstream.CreditPackage `json:"packages"`
		Error    string                   `json:"error,omitempty"`
	}
	out := make([]row, len(accts))

	sem := make(chan struct{}, 3)
	var wg sync.WaitGroup
	for i, s := range accts {
		wg.Add(1)
		go func(i int, s pool.Status) {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()

			it := row{UID: s.UID, Nickname: s.Nickname, Realm: s.Realm}
			a := p.cfg.Pool.AuthByUID(s.UID)
			if a == nil {
				it.Error = "account not loaded"
				out[i] = it
				return
			}
			packs, remain, size, err := p.cfg.Upstream.CreditPackages(a)
			if err != nil {
				it.Error = err.Error()
				out[i] = it
				return
			}
			it.Packages = packs
			it.Remain = remain
			it.Size = size
			out[i] = it
		}(i, s)
	}
	wg.Wait()

	// 余额降序：多的在前，便于和少的对比。
	sort.SliceStable(out, func(i, j int) bool { return out[i].Remain > out[j].Remain })
	writeJSON(w, http.StatusOK, map[string]any{"accounts": out})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	raw, _ := json.Marshal(v)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(raw)
}

func writeErr(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]any{"ok": false, "error": msg})
}
