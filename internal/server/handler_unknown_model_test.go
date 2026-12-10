package server

import (
	"testing"
	"time"

)

// 未知模型前置拒绝：目录就绪时拒绝目录外的模型；目录未拉取/已过期时一律放行
// （绝不把目录抖动变成全站 400）。裸名走两域并集（跨域回退可能由另一域兜住），
// 显式前缀只认该域。
func TestRejectUnknownModel(t *testing.T) {
	dynamicModelsCache.Lock()
	origIDs, origFetched := dynamicModelsCache.ids, dynamicModelsCache.fetched
	dynamicModelsCache.Unlock()
	knownModels.Lock()
	origCN, origCNAt := knownModels.cn, knownModels.cnAt
	knownModels.Unlock()
	modelsWarm.Lock()
	origWarm := modelsWarm.at
	modelsWarm.at = time.Now() // 抑制后台刷新，避免污染同包其它用例
	modelsWarm.Unlock()
	defer func() {
		dynamicModelsCache.Lock()
		dynamicModelsCache.ids, dynamicModelsCache.fetched = origIDs, origFetched
		dynamicModelsCache.Unlock()
		knownModels.Lock()
		knownModels.cn, knownModels.cnAt = origCN, origCNAt
		knownModels.Unlock()
		modelsWarm.Lock()
		modelsWarm.at = origWarm
		modelsWarm.Unlock()
	}()

	h := &Handler{} // cfg.GlobalEnabled=false：global 域不参与判据

	// 1) 快照为空（冷启动）→ 放行
	knownModels.Lock()
	knownModels.cn, knownModels.cnAt = nil, time.Time{}
	knownModels.Unlock()
	if h.rejectUnknownModel("cn", "ds-flash", false) {
		t.Fatal("快照未建立时必须放行（fail-open）")
	}

	// 2) 快照就绪 → 目录外的拒绝、目录内的放行
	knownModels.Lock()
	knownModels.cn = map[string]struct{}{"deepseek-v4.1-flash": {}, "glm-5.3-flash": {}}
	knownModels.cnAt = time.Now()
	knownModels.Unlock()
	if !h.rejectUnknownModel("cn", "ds-flash", false) {
		t.Fatal("不在目录里的模型应被拒绝（裸名）")
	}
	if h.rejectUnknownModel("cn", "deepseek-v4.1-flash", false) {
		t.Fatal("目录里的模型必须放行")
	}
	if h.rejectUnknownModel("cn", "deepseek-v4.1-flash", true) {
		t.Fatal("显式 cn: 前缀的目录内模型必须放行")
	}

	// 3) 快照过期 → 放行（不能拿过期目录拦真实流量）
	knownModels.Lock()
	knownModels.cnAt = time.Now().Add(-2 * dynamicModelsTTL)
	knownModels.Unlock()
	if h.rejectUnknownModel("cn", "ds-flash", false) {
		t.Fatal("快照过期时必须放行")
	}
}
