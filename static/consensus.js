/* 共识分析页面前端逻辑 */
(function () {
    'use strict';

    const SCOPE = window.CONSENSUS_PAGE_SCOPE || 'user';
    const LOTTERY_TYPE = document.body.dataset.lotteryType || 'jingcai_football';
    const LOTTERY_SLUG = LOTTERY_TYPE.replace(/_/g, '-');
    const LS_AI_CONFIG_KEY = 'consensus_ai_config';
    const LS_INTRO_DISMISSED_KEY = 'consensus_intro_dismissed_v2';

    let currentAnalysis = null;
    let currentTodayDetail = null;  // /api/consensus/today-detail 返回的明细
    let chatHistory = [];
    let analysisGeneration = 0;

    // ---------- DOM 引用 ----------
    const $ = (id) => document.getElementById(id);
    const poolMeta = $('poolMeta');
    const poolChips = $('poolChips');
    const todayList = $('todayList');
    const windowSelect = $('windowSelect');
    const refreshBtn = $('consensusRefreshBtn');
    const exportBtn = $('consensusExportBtn');
    const copyBtn = $('consensusCopyBtn');
    const minAgreeSlider = $('minAgreeSlider');
    const minAgreeLabel = $('minAgreeLabel');
    const minRateSlider = $('minRateSlider');
    const minRateLabel = $('minRateLabel');
    const pairTableBody = $('pairTableBody');
    const byCountTableBody = $('byCountTableBody');
    const segmentTableBody = $('segmentTableBody');
    const pairSegmentTableBody = $('pairSegmentTableBody');
    const perPredictorTableBody = $('perPredictorTableBody');
    const predictorSegmentTableBody = $('predictorSegmentTableBody');
    const historyPanelToggle = $('historyPanelToggle');
    const historyPanelBody = $('historyPanelBody');
    const historyPanelToggleIcon = $('historyPanelToggleIcon');

    const aiPanelToggle = $('aiPanelToggle');
    const aiPanelBody = $('aiPanelBody');
    const aiPanelToggleIcon = $('aiPanelToggleIcon');
    const aiPredictorPicker = $('aiPredictorPicker');
    const aiPredictorSelect = $('aiPredictorSelect');
    const aiManualForm = $('aiManualForm');
    const aiKeyInput = $('aiKeyInput');
    const aiUrlInput = $('aiUrlInput');
    const aiModelInput = $('aiModelInput');
    const aiModeSelect = $('aiModeSelect');
    const aiRememberInput = $('aiRememberInput');
    const aiChatBox = $('aiChatBox');
    const aiChatInput = $('aiChatInput');
    const aiChatSendBtn = $('aiChatSendBtn');

    // ---------- 工具 ----------
    function escapeHtml(text) {
        return String(text == null ? '' : text)
            .replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;')
            .replace(/"/g, '&quot;').replace(/'/g, '&#39;');
    }
    function fmtRate(rate) {
        if (rate == null) return '-';
        return rate.toFixed(1) + '%';
    }
    function rateSortValue(rate) {
        return rate == null ? 100 : rate;
    }
    function lowHitClass(level) {
        if (level === 'strong') return 'strong';
        if (level === 'weak') return 'weak';
        return 'watch';
    }
    function lowHitTypeLabel(type) {
        if (type === 'consensus_count') return '共识方案数';
        if (type === 'combo_2') return '两方案组合';
        if (type === 'combo_3') return '三方案组合';
        return type || '低命中风险';
    }
    function predictorNameById(pid) {
        if (!currentAnalysis) return '#' + pid;
        const p = currentAnalysis.predictors.find(x => x.id === pid);
        return p ? p.name : '#' + pid;
    }

    // 字段 key 转可读标签：优先查 currentAnalysis.fields，回退到 fallback
    function fieldLabelByKey(key) {
        const fields = (currentAnalysis && currentAnalysis.fields) || [];
        const f = fields.find(x => x.key === key);
        if (f) return f.label;
        // 内置回退（兼容历史规则数据可能引用其它字段）
        const fallback = { spf: '胜平负', rqspf: '让球胜平负', combo: '组合投注', big_small: '大/小', odd_even: '单/双', number: '单点' };
        return fallback[key] || key;
    }

    // ---------- 加载分析数据 ----------
    async function loadAnalysis() {
        const window_ = windowSelect.value;
        const generation = ++analysisGeneration;
        if ($('consensusValidation')) $('consensusValidation').textContent = '点击验证后比较三种方法。';
        poolMeta.textContent = '加载中...';
        resetChatHistory();
        try {
            const res = await fetch(`/api/consensus/analysis?scope=${SCOPE}&lottery_type=${LOTTERY_TYPE}&window=${window_}`);
            if (!res.ok) {
                const err = await res.json().catch(() => ({}));
                throw new Error(err.error || `HTTP ${res.status}`);
            }
            const analysis = await res.json();
            if (generation !== analysisGeneration) return;
            currentAnalysis = analysis;
            renderAll();
            setupPairCopyEvents();
        } catch (e) {
            poolMeta.textContent = '加载失败：' + e.message;
            todayList.innerHTML = `<div class="empty-panel">加载失败：${escapeHtml(e.message)}</div>`;
        }
    }

    async function loadTodayDetail() {
        try {
            const res = await fetch(`/api/consensus/today-detail?scope=${SCOPE}&lottery_type=${LOTTERY_TYPE}`);
            if (!res.ok) return;
            currentTodayDetail = await res.json();
        } catch (e) {
            console.warn('today-detail 加载失败', e);
        }
    }

    // ---------- 渲染 ----------
    function renderAll() {
        if (!currentAnalysis) return;
        renderEvidence();
        renderPoolMeta();
        renderPoolChips();
        renderFieldChips();   // 必须在 renderPair / renderByCount 之前
        renderToday();
        renderPair();
        renderByCount();
        renderSegment();
        renderPairSegment();
        renderPerPredictor();
        renderPredictorSegment();
        renderAIPredictorOptions();
    }

    function renderPoolMeta() {
        const a = currentAnalysis;
        const windowText = a.window_days == null ? '保留窗口内全部' : `最近 ${a.window_days} 天`;
        const archiveNote = a.archive_used
            ? ' · <span style="color:#ffa726;">部分历史已归档为日聚合，单方案命中率已合并归档数据；两两组合/共识指标只反映明细样本</span>'
            : '';
        poolMeta.classList.remove('empty-panel');
        poolMeta.innerHTML = `
            <div>
                <strong>${a.predictors.length}</strong> 个方案 ·
                <strong>${a.sample_count}</strong> 个独立事件 ·
                <strong>${a.settled_item_count}</strong> 条已结算预测 ·
                <strong>${a.pending_item_count}</strong> 条待结算
                <span style="color:var(--muted,#888);margin-left:8px;">（窗口：${windowText}${archiveNote}）</span>
            </div>
        `;
    }

    function renderPoolChips() {
        if (!currentAnalysis.predictors.length) {
            poolChips.innerHTML = '<div class="empty-panel">该范围内没有可分析的方案。请先创建该彩种的方案并启用。</div>';
            return;
        }
        const fields = currentAnalysis.fields || [];
        const parts = currentAnalysis.predictors.map(p => {
            const stat = currentAnalysis.per_predictor.find(x => x.predictor_id === p.id);
            // 按当前彩种的字段动态生成"字段:样本数"
            const sampleParts = fields.map(f => {
                const m = stat && stat.metrics ? (stat.metrics[f.key] || {}) : {};
                return `${f.key}:${m.total || 0}`;
            });
            const engineClass = ['machine', 'external'].includes(p.engine_type) ? p.engine_type : 'ai';
            return `
                <span class="consensus-chip">
                    <strong>${escapeHtml(p.name)}</strong>
                    <span class="badge ${engineClass}">${engineLabel(engineClass)}</span>
                    <span class="sample">${escapeHtml(sampleParts.join(' / '))}</span>
                </span>
            `;
        });
        poolChips.innerHTML = parts.join('');
    }

    const EVIDENCE_LABELS = {
        insufficient_sample: '独立样本不足', baseline_missing: '缺少比较基准',
        positive_edge: '历史优势候选', negative_edge: '历史低于基准', no_edge: '暂无已证实优势'
    };
    const METHOD_LABELS = {majority: '多数票', quality: '质量加权', diversified: '相似度降权'};
    function methodEntries(methods) { return ['majority', 'quality', 'diversified'].filter(key => methods[key]).map(key => [key, methods[key]]); }
    function evidenceLabel(row) { return EVIDENCE_LABELS[row.evidence_status] || '待验证'; }
    function evidenceClass(row) { return row.edge_confirmed ? 'good' : (row.evidence_status === 'negative_edge' ? 'low' : 'weak'); }
    function intervalText(row) {
        return row.ci_lower == null ? '区间暂无' : `95% 区间 ${fmtRate(row.ci_lower)}–${fmtRate(row.ci_upper)}`;
    }
    function evidenceCell(row) {
        return `<span class="segment-rate ${evidenceClass(row)}">${fmtRate(row.rate)}</span>
            <small class="evidence-caption">${intervalText(row)}<br>${evidenceLabel(row)}</small>`;
    }
    function renderEvidence() {
        const coverage = currentAnalysis.market_snapshot_coverage;
        $('consensusEvidenceNote').textContent = coverage
            ? `预测时赔率快照：${coverage.available}/${coverage.total} 条。缺失快照的旧数据不用于赔率分层和优势判断。`
            : '组合基准：小单／大双 26.9%，小双／大单 23.1%；大小、单双 50%。基于三球独立均匀假设。';
        const recorded = currentAnalysis.recorded_performance || {};
        const rows = [];
        Object.entries(recorded.fields || {}).forEach(([field, methods]) => {
            methodEntries(methods).forEach(([method, row]) => rows.push(`<tr><td>${escapeHtml(fieldLabelByKey(field))}</td>
                <td>${METHOD_LABELS[method]}</td><td>${row.total}/${row.settled}</td><td>${fmtRate(row.rate)}</td>
                <td>${fmtRate(row.baseline_rate)}</td><td>${intervalText(row)}</td></tr>`));
        });
        $('consensusRecorded').innerHTML = rows.length
            ? `<p>实际记录 · 首次记录 ${escapeHtml(recorded.first_recorded_at)} UTC · 仅覆盖页面捕获事件</p>
               <div class="table-wrap"><table class="data-table"><thead><tr><th>玩法</th><th>方法</th><th>有方向／已结算</th><th>命中率</th><th>方向基准</th><th>区间</th></tr></thead><tbody>${rows.join('')}</tbody></table></div>`
            : '尚无实际记录。截止前打开页面后会保存首次共识，结果公布后在这里核对。';
        const similarities = Object.entries(currentAnalysis.predictor_similarity || {}).flatMap(([field, pairs]) =>
            pairs.filter(p => p.highly_similar).slice(0, 5).map(p => `<li>${escapeHtml(fieldLabelByKey(field))}：
                ${escapeHtml(p.pair.map(predictorNameById).join(' + '))} · ${p.total} 个共同样本，${fmtRate(p.agreement_rate)} 预测相同</li>`));
        $('consensusSimilarity').innerHTML = similarities.length ? `<ul>${similarities.join('')}</ul>` : '<p>暂未发现共同样本达 100 且一致率达 90% 的方案对。</p>';
    }
    async function runValidation() {
        const button = $('consensusValidateBtn');
        const target = $('consensusValidation');
        const generation = analysisGeneration;
        const params = new URLSearchParams({scope: SCOPE, lottery_type: LOTTERY_TYPE, window: windowSelect.value, evaluation_days: '7'});
        button.disabled = true;
        target.textContent = '正在逐期验证…';
        try {
            const res = await fetch(`/api/consensus/validation?${params}`);
            const data = await res.json();
            if (!res.ok) throw new Error(data.error || `HTTP ${res.status}`);
            if (generation !== analysisGeneration) return;
            const rows = Object.entries(data.fields || {}).flatMap(([field, info]) => methodEntries(info.methods).map(([method, row]) =>
                `<tr><td>${escapeHtml(fieldLabelByKey(field))}</td><td>${METHOD_LABELS[method]}</td><td>${row.total}</td>
                <td>${fmtRate(row.coverage * 100)}</td><td>${evidenceCell(row)}</td><td>${fmtRate(row.baseline_rate)}</td>
                <td>${row.excess_rate == null ? '—' : (row.excess_rate >= 0 ? '+' : '') + row.excess_rate.toFixed(2) + ' 个百分点'}</td></tr>`));
            target.innerHTML = `<p>历史回放 · 训练窗口 ${data.training_window_days} 天 · 计算截至 ${escapeHtml(data.as_of)} UTC</p>
                <div class="table-wrap"><table class="data-table"><thead><tr><th>玩法</th><th>方法</th><th>信号数</th><th>覆盖率</th><th>实际命中率</th><th>方向基准</th><th>相对基准</th></tr></thead><tbody>${rows.join('')}</tbody></table></div>
                <p>使用当前方案池的已保存预测；样本预热和票数并列会跳过。缺少历史赔率时，竞彩的基准与优势留空。</p>`;
        } catch (e) {
            if (generation === analysisGeneration) target.textContent = '验证失败：' + e.message;
        } finally { button.disabled = false; }
    }

    function renderToday() {
        const recs = currentAnalysis.today_recommendations || [];
        const minAgree = parseInt(minAgreeSlider.value, 10);
        const minRate = parseInt(minRateSlider.value, 10);
        if (!recs.length) {
            todayList.innerHTML = '<div class="empty-panel">当前暂无待结算预测。</div>';
            return;
        }
        todayList.innerHTML = recs.map(rec => {
            const highlight = rec.fields.some(f => f.consensus_value && f.edge_confirmed && f.agree_count >= minAgree && (f.historical_rate || 0) >= minRate);
            const fieldRows = rec.fields.map(f => {
                const pb = f.pair_breakdown || {};
                const status = f.decision_status === 'market_conflict' ? '让球盘口不一致' : f.decision_status === 'tied' ? '票数并列' : evidenceLabel(f);
                const pairHtml = pb.pairs && pb.pairs.length ? `<details class="pair-breakdown">
                    <summary>实际方案对 · 去重后 ${pb.total_sample || 0} 个事件 · 命中 ${fmtRate(pb.avg_rate)}</summary>
                    <p class="evidence-caption">${intervalText(pb)}。同一事件被多对方案引用时只计算一次；这些统计仍需后续验证。</p>
                    <ul class="pair-list">${pb.pairs.map(p => `<li><span class="pair-names">${escapeHtml((p.names || []).join(' + '))}</span><span>${fmtRate(p.rate)} <small>(n=${p.total})</small></span></li>`).join('')}</ul>
                </details>` : '';
                const candidates = methodEntries(f.candidate_methods || {}).map(([method, choice]) => `${METHOD_LABELS[method]}：${choice.value || '无明确共识'}`).join(' · ');
                const risks = Object.values(f.low_hit_by_value || {}).map(r => `<span>${escapeHtml(r.value)}：${escapeHtml(r.level_label)}，历史低于对应基准</span>`).join('；');
                const distribution = Object.entries(f.all_predictions || {}).map(([v, info]) => `${v} ${info.count}票`).join(' · ');
                return `<div class="field-row">
                    <div class="field-row-head"><div><span class="field-label">${escapeHtml(f.field_label)}</span>
                        <div class="field-supporters">${escapeHtml(distribution)}</div>
                        <div class="field-supporters">${escapeHtml(f.market_segment_label || '全部样本')}</div></div>
                        <div class="consensus-pick"><span>${escapeHtml(f.consensus_value || '无明确共识')}</span>
                        <span class="agree">${escapeHtml(status)}</span></div></div>
                    <div class="field-rate-row"><span class="rate-label">同类历史 · ${f.historical_sample || 0} 个独立事件</span>
                        <span>${fmtRate(f.historical_rate)}</span></div>
                    <p class="evidence-caption">${intervalText(f)} · 对应基准 ${fmtRate(f.baseline_rate)} · 尚未证明下一场优势</p>
                    ${pairHtml}<p class="evidence-caption">比较观察：${escapeHtml(candidates)}</p>
                    ${risks ? `<div class="low-hit-panel">${risks}</div>` : ''}
                </div>`;
            }).join('');
            return `<div class="consensus-match-card ${highlight ? 'highlight' : ''}"><div class="match-title">${escapeHtml(rec.title || rec.event_key)}</div>${fieldRows}</div>`;
        }).join('');
    }

    // ---------- 历史规律：tab 切换 ----------
    let activeTab = 'pair';
    // 字段切换的当前选中项；默认在 loadAnalysis 后根据 fields[0]/fields[1] 设
    let pairField = null;
    let byCountField = null;
    let segmentField = null;
    let pairSegmentField = null;
    let predictorSegmentField = null;

    function setupTabs() {
        const syncTabPanels = () => {
            document.querySelectorAll('[data-tab-panel]').forEach(panel => {
                const isActive = panel.dataset.tabPanel === activeTab;
                panel.hidden = !isActive;
                panel.classList.toggle('active', isActive);
            });
        };
        document.querySelectorAll('.consensus-tabs .tab-btn').forEach(btn => {
            btn.addEventListener('click', () => {
                activeTab = btn.dataset.tab;
                document.querySelectorAll('.consensus-tabs .tab-btn').forEach(b => b.classList.toggle('active', b === btn));
                syncTabPanels();
            });
        });
        syncTabPanels();
        // 字段切换 chip 在 renderFieldChips 里动态生成（按 currentAnalysis.fields 来）
    }

    // 根据当前彩种的字段动态生成 chip 按钮
    function renderFieldChips() {
        const fields = currentAnalysis.fields || [];
        if (!fields.length) return;
        // 默认选中：竞彩优先 rqspf，PC28 优先 combo。
        const findDefault = () => {
            if (fields.find(f => f.key === 'rqspf')) return 'rqspf';
            return fields.some(f => f.key === 'combo') ? 'combo' : fields[0].key;
        };
        if (!pairField || !fields.find(f => f.key === pairField)) pairField = findDefault();
        if (!byCountField || !fields.find(f => f.key === byCountField)) byCountField = findDefault();
        if (!segmentField || !fields.find(f => f.key === segmentField)) segmentField = findDefault();
        if (!pairSegmentField || !fields.find(f => f.key === pairSegmentField)) pairSegmentField = findDefault();
        if (!predictorSegmentField || !fields.find(f => f.key === predictorSegmentField)) predictorSegmentField = findDefault();

        // pair tab chip
        const pairChips = document.querySelector('[data-tab-panel="pair"] .consensus-field-tabs');
        if (pairChips) {
            pairChips.innerHTML = fields.map(f =>
                `<button class="chip-btn ${f.key === pairField ? 'active' : ''}" data-field="${escapeHtml(f.key)}">${escapeHtml(f.label)}</button>`
            ).join('');
            pairChips.querySelectorAll('[data-field]').forEach(btn => {
                btn.addEventListener('click', () => {
                    pairField = btn.dataset.field;
                    pairChips.querySelectorAll('[data-field]').forEach(b => b.classList.toggle('active', b === btn));
                    renderPair();
                });
            });
        }

        // byCount tab chip
        const byCountChips = document.querySelector('[data-tab-panel="byCount"] .consensus-field-tabs');
        if (byCountChips) {
            byCountChips.innerHTML = fields.map(f =>
                `<button class="chip-btn ${f.key === byCountField ? 'active' : ''}" data-field-bycount="${escapeHtml(f.key)}">${escapeHtml(f.label)}</button>`
            ).join('');
            byCountChips.querySelectorAll('[data-field-bycount]').forEach(btn => {
                btn.addEventListener('click', () => {
                    byCountField = btn.dataset.fieldBycount;
                    byCountChips.querySelectorAll('[data-field-bycount]').forEach(b => b.classList.toggle('active', b === btn));
                    renderByCount();
                });
            });
        }

        // segment tab chip
        const segmentChips = document.querySelector('[data-tab-panel="segment"] .consensus-field-tabs');
        if (segmentChips) {
            segmentChips.innerHTML = fields.map(f =>
                `<button class="chip-btn ${f.key === segmentField ? 'active' : ''}" data-field-segment="${escapeHtml(f.key)}">${escapeHtml(f.label)}</button>`
            ).join('');
            segmentChips.querySelectorAll('[data-field-segment]').forEach(btn => {
                btn.addEventListener('click', () => {
                    segmentField = btn.dataset.fieldSegment;
                    segmentChips.querySelectorAll('[data-field-segment]').forEach(b => b.classList.toggle('active', b === btn));
                    renderSegment();
                });
            });
        }

        // pair segment tab chip
        const pairSegmentChips = document.querySelector('[data-tab-panel="pairSegment"] .consensus-field-tabs');
        if (pairSegmentChips) {
            pairSegmentChips.innerHTML = fields.map(f =>
                `<button class="chip-btn ${f.key === pairSegmentField ? 'active' : ''}" data-field-pair-segment="${escapeHtml(f.key)}">${escapeHtml(f.label)}</button>`
            ).join('');
            pairSegmentChips.querySelectorAll('[data-field-pair-segment]').forEach(btn => {
                btn.addEventListener('click', () => {
                    pairSegmentField = btn.dataset.fieldPairSegment;
                    pairSegmentChips.querySelectorAll('[data-field-pair-segment]').forEach(b => b.classList.toggle('active', b === btn));
                    renderPairSegment();
                });
            });
        }

        // predictor segment tab chip
        const predictorSegmentChips = document.querySelector('[data-tab-panel="predictorSegment"] .consensus-field-tabs');
        if (predictorSegmentChips) {
            predictorSegmentChips.innerHTML = fields.map(f =>
                `<button class="chip-btn ${f.key === predictorSegmentField ? 'active' : ''}" data-field-predictor-segment="${escapeHtml(f.key)}">${escapeHtml(f.label)}</button>`
            ).join('');
            predictorSegmentChips.querySelectorAll('[data-field-predictor-segment]').forEach(btn => {
                btn.addEventListener('click', () => {
                    predictorSegmentField = btn.dataset.fieldPredictorSegment;
                    predictorSegmentChips.querySelectorAll('[data-field-predictor-segment]').forEach(b => b.classList.toggle('active', b === btn));
                    renderPredictorSegment();
                });
            });
        }

        // 单字段时彩种把 chip 行隐藏（PC28 只有 combo，没必要给个孤零零的 chip）
        const singleField = fields.length <= 1;
        if (pairChips) pairChips.style.display = singleField ? 'none' : '';
        if (byCountChips) byCountChips.style.display = singleField ? 'none' : '';
        if (segmentChips) segmentChips.style.display = singleField ? 'none' : '';
        if (pairSegmentChips) pairSegmentChips.style.display = singleField ? 'none' : '';
        if (predictorSegmentChips) predictorSegmentChips.style.display = singleField ? 'none' : '';
    }

    function renderPair() {
        const rows = (currentAnalysis.pair_combinations[pairField] || []);
        if (!rows.length) {
            const archiveNote = currentAnalysis.archive_used
                ? '当前窗口内没有足够的明细样本。归档机制保留的是日聚合,无法重建两两组合指标,需要新明细积累一段时间后再查看。'
                : '没有足够样本';
            pairTableBody.innerHTML = `<tr><td colspan="4" class="empty-cell">${escapeHtml(archiveNote)}</td></tr>`;
            return;
        }
        const poolIds = (currentAnalysis.predictors || []).map(p => p.id);
        const windowDays = currentAnalysis.window_days || 7;
        pairTableBody.innerHTML = rows.map(r => {
            const [p1, p2] = r.pair;
            const pairIds = [p1, p2].filter(id => id != null).sort((a, b) => a - b);
            const predictorIds = pairIds.length === 2 ? pairIds : poolIds;
            const url = LOTTERY_TYPE === 'pc28' ? buildBestPairConsensusUrl(predictorIds, pairField === 'combo' ? 28 : 52, 300, windowDays, pairField) : null;
            return `
                <tr>
                    <td>
                        ${escapeHtml(predictorNameById(p1))} + ${escapeHtml(predictorNameById(p2))}
                        ${url ? `<button type="button" class="btn compact pair-copy-btn" data-url="${escapeHtml(url)}" title="复制此${escapeHtml(fieldLabelByKey(pairField || 'combo'))}共识导出链接（供 pc28touzhu 来源导入）">
                            <i class="bi bi-link-45deg"></i> 复制
                        </button>` : ''}
                    </td>
                    <td>${r.total}</td>
                    <td>${r.hit}</td>
                    <td>${evidenceCell(r)}</td>
                </tr>
            `;
        }).join('');
    }

    // 事件委托：只需绑定一次，切换字段/重渲染后按钮依然存在且可用
    let pairCopyEventsBound = false;
    function setupPairCopyEvents() {
        if (!pairTableBody || pairCopyEventsBound) return;
        pairCopyEventsBound = true;
        pairTableBody.addEventListener('click', function (e) {
            const btn = e.target.closest('.pair-copy-btn');
            if (!btn) return;
            const url = btn.dataset.url;
            if (!url) return;
            copyToClipboard(url, btn);
        });
    }

    function renderByCount() {
        const rows = (currentAnalysis.consensus_by_count[byCountField] || [])
            .filter(r => (r.market_segment || 'all') === 'all');
        if (!rows.length) {
            const archiveNote = currentAnalysis.archive_used
                ? '当前窗口内没有足够的明细样本。归档机制保留的是日聚合，无法重建共识强度指标，需要新明细积累一段时间后再查看。'
                : '没有足够样本';
            byCountTableBody.innerHTML = `<tr><td colspan="5" class="empty-cell">${escapeHtml(archiveNote)}</td></tr>`;
            return;
        }
        const sorted = rows.slice().sort((a, b) => a.agree_count - b.agree_count || (b.rate || 0) - (a.rate || 0));
        byCountTableBody.innerHTML = sorted.map(r => `
            <tr>
                <td>${r.agree_count}</td>
                <td>${escapeHtml(r.value)}</td>
                <td>${r.match_total ?? r.total}</td>
                <td>${r.match_hit ?? r.hit}</td>
                <td>${evidenceCell(r)}</td>
            </tr>
        `).join('');
    }

    function renderSegment() {
        if (!segmentTableBody) return;
        const rows = (currentAnalysis.consensus_by_count[segmentField] || [])
            .filter(r => (r.market_segment || 'all') !== 'all');
        if (!rows.length) {
            const archiveNote = currentAnalysis.archive_used
                ? '当前窗口内没有可重建的盘口类型明细。归档日聚合无法还原赔率/让球信息，需要新明细积累后再查看。'
                : '没有盘口类型样本';
            segmentTableBody.innerHTML = `<tr><td colspan="6" class="empty-cell">${escapeHtml(archiveNote)}</td></tr>`;
            return;
        }
        const sorted = rows.slice().sort((a, b) => {
            const labelCompare = String(a.market_segment_label || '').localeCompare(String(b.market_segment_label || ''), 'zh-Hans-CN');
            if (labelCompare !== 0) return labelCompare;
            return a.agree_count - b.agree_count || String(a.value || '').localeCompare(String(b.value || ''), 'zh-Hans-CN');
        });
        segmentTableBody.innerHTML = sorted.map(r => {
            const sample = r.match_total == null ? r.total : r.match_total;
            const hit = r.match_hit == null ? r.hit : r.match_hit;
            const rate = r.match_rate == null ? r.rate : r.match_rate;
            const rateClass = evidenceClass(r);
            return `
                <tr>
                    <td><span class="segment-chip">${escapeHtml(r.market_segment_label || r.market_segment || '未分类')}</span></td>
                    <td>${r.agree_count}</td>
                    <td>${escapeHtml(r.value)}</td>
                    <td>${sample || 0}</td>
                    <td>${hit || 0}</td>
                    <td><span class="segment-rate ${rateClass}">${fmtRate(rate)}</span></td>
                </tr>
            `;
        }).join('');
    }

    function renderPairSegment() {
        if (!pairSegmentTableBody) return;
        const rows = ((currentAnalysis.pair_segment_combinations || {})[pairSegmentField] || []);
        if (!rows.length) {
            const archiveNote = currentAnalysis.archive_used
                ? '当前窗口内没有可重建的组合盘口明细。归档日聚合无法还原具体方案组合与盘口信息，需要新明细积累后再查看。'
                : '没有组合盘口样本';
            pairSegmentTableBody.innerHTML = `<tr><td colspan="6" class="empty-cell">${escapeHtml(archiveNote)}</td></tr>`;
            return;
        }
        pairSegmentTableBody.innerHTML = rows.map(r => {
            const [p1, p2] = r.pair || [];
            const rateClass = evidenceClass(r);
            return `
                <tr>
                    <td>${escapeHtml(predictorNameById(p1))} + ${escapeHtml(predictorNameById(p2))}</td>
                    <td><span class="segment-chip">${escapeHtml(r.market_segment_label || r.market_segment || '未分类')}</span></td>
                    <td>${escapeHtml(r.value)}</td>
                    <td>${r.total || 0}</td>
                    <td>${r.hit || 0}</td>
                    <td><span class="segment-rate ${rateClass}">${fmtRate(r.rate)}</span></td>
                </tr>
            `;
        }).join('');
    }

    // 单方案命中率表：按 currentAnalysis.fields 动态生成"<字段>命中率 / <字段>样本"两列
    function renderPerPredictor() {
        const rows = currentAnalysis.per_predictor || [];
        const fields = currentAnalysis.fields || [];
        // 表头
        const perPredictorTableHead = document.querySelector('[data-tab-panel="perPredictor"] thead tr');
        if (perPredictorTableHead) {
            const fieldHeaders = fields.flatMap(f => [
                `<th>${escapeHtml(f.label)}命中率</th>`,
                `<th>${escapeHtml(f.label)}场次</th>`
            ]).join('');
            perPredictorTableHead.innerHTML = `<th>方案</th><th>引擎</th>${fieldHeaders}`;
        }
        const colspan = 2 + fields.length * 2;
        if (!rows.length) {
            perPredictorTableBody.innerHTML = `<tr><td colspan="${colspan}" class="empty-cell">没有数据</td></tr>`;
            return;
        }
        perPredictorTableBody.innerHTML = rows.map(p => {
            const fieldCells = fields.map(f => {
                const m = (p.metrics && p.metrics[f.key]) || { rate: null, hit: 0, total: 0 };
                return `<td>${evidenceCell(m)}<small class="evidence-caption">方向基准 ${fmtRate(m.baseline_rate)}</small></td><td>${m.hit || 0}/${m.total || 0}</td>`;
            }).join('');
            return `
                <tr>
                    <td>${escapeHtml(p.predictor_name)}</td>
                    <td>${engineLabel(p.engine_type)}</td>
                    ${fieldCells}
                </tr>
            `;
        }).join('');
    }

    function renderPredictorSegment() {
        if (!predictorSegmentTableBody) return;
        const rows = ((currentAnalysis.per_predictor_segments || {})[predictorSegmentField] || []);
        if (!rows.length) {
            const archiveNote = currentAnalysis.archive_used
                ? '当前窗口内没有可重建的单方案盘口明细。归档日聚合无法还原赔率/让球信息，需要新明细积累后再查看。'
                : '没有单方案盘口样本';
            predictorSegmentTableBody.innerHTML = `<tr><td colspan="6" class="empty-cell">${escapeHtml(archiveNote)}</td></tr>`;
            return;
        }
        predictorSegmentTableBody.innerHTML = rows.map(r => {
            const rateClass = evidenceClass(r);
            return `
                <tr>
                    <td>${escapeHtml(r.predictor_name || predictorNameById(r.predictor_id))}</td>
                    <td><span class="segment-chip">${escapeHtml(r.market_segment_label || r.market_segment || '未分类')}</span></td>
                    <td>${escapeHtml(r.value)}</td>
                    <td>${r.total || 0}</td>
                    <td>${r.hit || 0}</td>
                    <td><span class="segment-rate ${rateClass}">${fmtRate(r.rate)}</span></td>
                </tr>
            `;
        }).join('');
    }

    // ---------- 复制共识方案链接（供 pc28touzhu 导入） ----------
    // 把当前单方案/组合命中率一键生成 AITradingSimulator 公开导出链接，
    // 复制后可直接作为 pc28touzhu 的「方案来源」导入地址。
    function consensusApiOrigin() {
        return window.location.origin;
    }

    // 组合命中率最优方案对导出：pc28touzhu 最常用来建档「单双共识」这类来源
    function engineLabel(type) {
        if (type === 'external') return '外部预测';
        return type === 'machine' ? '机器算法' : 'AI';
    }

    function buildBestPairConsensusUrl(predictorIds, rateFloor, sampleFloor, windowDays, field) {
        const p = new URLSearchParams();
        if (predictorIds && predictorIds.length) p.set('predictor_ids', predictorIds.join(','));
        p.set('field', field || 'combo');
        p.set('min_historical_rate', rateFloor);
        p.set('min_historical_sample', sampleFloor);
        p.set('window', windowDays);
        return `${consensusApiOrigin()}/api/export/consensus/pc28/best-pair-signals?${p.toString()}`;
    }

    // 共识执行信号导出：field / min_agreement 方式
    function buildExecutionConsensusUrl(predictorIds, field, minAgreement, windowDays) {
        const p = new URLSearchParams();
        if (predictorIds && predictorIds.length) p.set('predictor_ids', predictorIds.join(','));
        p.set('field', field || 'combo');
        p.set('min_agreement', minAgreement);
        p.set('window', windowDays);
        return `${consensusApiOrigin()}/api/export/consensus/pc28/signals?${p.toString()}`;
    }

    async function copyToClipboard(text, btn, successText) {
        try {
            await navigator.clipboard.writeText(text);
            const old = btn.innerHTML;
            btn.innerHTML = successText || '<i class="bi bi-check2"></i> 已复制';
            setTimeout(() => { btn.innerHTML = old; }, 1600);
        } catch (e) {
            alert('复制失败，请手动复制：\n' + text);
        }
    }

    // pc28touzhu 的来源导入当前只认 execution 导出地址（/api/export/predictors/<id>/signals 等），
    // 共识导出口径不同，此函数给出一段可粘贴到「来源管理」的说明 + 链接，而非直接导入。
    // ---------- 复制共识方案链接（供 pc28touzhu 导入） ----------
    function copyConsensusSourceHint(predictorIds, rateFloor, sampleFloor, windowDays) {
        const currentField = pairField || 'combo';
        const bestPair = buildBestPairConsensusUrl(predictorIds, rateFloor, sampleFloor, windowDays, currentField);
        const windowDaysCurrent = (currentAnalysis && currentAnalysis.window_days) || windowDays;
        const exec = buildExecutionConsensusUrl(predictorIds, currentField, 2, windowDaysCurrent);
        const text =
            `【最优方案对共识（${fieldLabelByKey(currentField)}，field=${currentField}）】\n${bestPair}\n` +
            `\n【共识执行信号】\n${exec}\n` +
            `\n在 pc28touzhu「来源管理 → 方案来源」导入时：\n` +
            `- source_type 选 ai_trading_simulator_export\n` +
            `- config.fetch.url 填上面任意一条（公开无需登录）\n` +
            `- 来源名称建议类似「PC28方案单双共识」\n` +
            `若提示链接不合法，请确认该链接为 AITradingSimulator 的公开导出地址（域名需可外网访问）。`;
        return text;
    }

    // ---------- 导出 JSON ----------
    function buildExportUrl() {
        return `/api/export/consensus/${LOTTERY_TYPE}?scope=${SCOPE}&window=${windowSelect.value}`;
    }

    async function downloadExport() {
        const url = buildExportUrl();
        const res = await fetch(url);
        if (!res.ok) {
            const err = await res.json().catch(() => ({}));
            alert('导出失败：' + (err.error || res.status));
            return;
        }
        const data = await res.json();
        const blob = new Blob([JSON.stringify(data, null, 2)], { type: 'application/json' });
        const a = document.createElement('a');
        a.href = URL.createObjectURL(blob);
        const stamp = new Date().toISOString().replace(/[:T]/g, '-').slice(0, 16);
        a.download = `consensus-${SCOPE}-${LOTTERY_TYPE}-${stamp}.json`;
        a.click();
        URL.revokeObjectURL(a.href);
    }

    async function copyExport() {
        const url = buildExportUrl();
        const res = await fetch(url);
        if (!res.ok) {
            alert('复制失败：HTTP ' + res.status);
            return;
        }
        const text = JSON.stringify(await res.json(), null, 2);
        try {
            await navigator.clipboard.writeText(text);
            copyBtn.innerHTML = '<i class="bi bi-check2"></i> 已复制';
            setTimeout(() => copyBtn.innerHTML = '<i class="bi bi-clipboard"></i> 复制 JSON', 1600);
        } catch (e) {
            alert('复制失败，请手动复制：\n' + text.slice(0, 200) + '...');
        }
    }

    // ---------- AI 聊天 ----------
    function setupCollapsiblePanel(toggleEl, bodyEl, iconEl, onOpen) {
        if (!toggleEl || !bodyEl || !iconEl) return;
        function toggle() {
            const opening = bodyEl.hidden;
            bodyEl.hidden = !opening;
            iconEl.className = opening ? 'bi bi-chevron-up' : 'bi bi-chevron-down';
            if (opening && typeof onOpen === 'function') {
                onOpen(opening);
            }
        }
        toggleEl.addEventListener('click', toggle);
        toggleEl.addEventListener('keydown', (e) => {
            if (e.key === 'Enter' || e.key === ' ') {
                e.preventDefault();
                toggle();
            }
        });
    }

    function setupHistoryToggle() {
        setupCollapsiblePanel(historyPanelToggle, historyPanelBody, historyPanelToggleIcon);
    }

    function renderAIPredictorOptions() {
        if (!currentAnalysis) return;
        const aiCandidates = (currentAnalysis.predictors || []).filter(p => p.engine_type === 'ai');
        if (!aiCandidates.length) {
            aiPredictorSelect.innerHTML = '<option value="">（当前方案池没有 AI 类型方案，请用自定义 API）</option>';
            // 自动切到 manual
            const manualRadio = document.querySelector('input[name="aiSource"][value="manual"]');
            if (manualRadio) {
                manualRadio.checked = true;
                aiPredictorPicker.hidden = true;
                aiManualForm.hidden = false;
            }
            return;
        }
        aiPredictorSelect.innerHTML = aiCandidates.map(p =>
            `<option value="${p.id}">${escapeHtml(p.name)}</option>`
        ).join('');
    }

    function setupAIToggle() {
        setupCollapsiblePanel(aiPanelToggle, aiPanelBody, aiPanelToggleIcon, (opening) => {
            if (opening && !currentTodayDetail) {
                loadTodayDetail();
            }
        });

        document.querySelectorAll('input[name="aiSource"]').forEach(r => {
            r.addEventListener('change', () => {
                const useManual = r.value === 'manual' && r.checked;
                if (r.checked) {
                    aiPredictorPicker.hidden = useManual;
                    aiManualForm.hidden = !useManual;
                }
            });
        });

        // 加载本地保存的 AI 配置
        try {
            const saved = JSON.parse(localStorage.getItem(LS_AI_CONFIG_KEY) || '{}');
            if (saved.api_key) aiKeyInput.value = saved.api_key;
            if (saved.api_url) aiUrlInput.value = saved.api_url;
            if (saved.model_name) aiModelInput.value = saved.model_name;
            if (saved.api_mode) aiModeSelect.value = saved.api_mode;
            // 如果有保存的自定义配置，自动切到"自定义 API"单选项，
            // 让用户刷新后能直接看到自己填过的内容
            if (saved.api_key || saved.api_url || saved.model_name) {
                const manualRadio = document.querySelector('input[name="aiSource"][value="manual"]');
                if (manualRadio) {
                    manualRadio.checked = true;
                    aiPredictorPicker.hidden = true;
                    aiManualForm.hidden = false;
                }
            }
        } catch (e) { /* ignore */ }

        // 实时保存自定义 API 配置：用户输入或勾选/取消"保存到本地"时立即同步 localStorage，
        // 不必等到点击"发送"或"生成规则"才保存
        function persistManualConfigIfNeeded() {
            if (!aiRememberInput.checked) {
                localStorage.removeItem(LS_AI_CONFIG_KEY);
                return;
            }
            const cfg = {
                api_key: aiKeyInput.value.trim(),
                api_url: aiUrlInput.value.trim(),
                model_name: aiModelInput.value.trim(),
                api_mode: aiModeSelect.value
            };
            // 至少有一个字段非空才写入，避免覆盖成全空
            if (cfg.api_key || cfg.api_url || cfg.model_name) {
                localStorage.setItem(LS_AI_CONFIG_KEY, JSON.stringify(cfg));
            }
        }
        [aiKeyInput, aiUrlInput, aiModelInput].forEach(el => {
            el.addEventListener('input', persistManualConfigIfNeeded);
        });
        aiModeSelect.addEventListener('change', persistManualConfigIfNeeded);
        aiRememberInput.addEventListener('change', persistManualConfigIfNeeded);

        document.querySelectorAll('.chip-btn.suggest').forEach(btn => {
            btn.addEventListener('click', () => {
                aiChatInput.value = btn.dataset.prompt;
                aiChatInput.focus();
            });
        });

        aiChatInput.addEventListener('keydown', (e) => {
            if (e.key === 'Enter' && !e.shiftKey) {
                e.preventDefault();
                sendChatMessage();
            }
        });
        aiChatSendBtn.addEventListener('click', sendChatMessage);
    }

    function appendChatMessage(role, content, meta) {
        // 清空 empty-panel
        const empty = aiChatBox.querySelector('.empty-panel');
        if (empty) empty.remove();
        const div = document.createElement('div');
        div.className = 'chat-message ' + role;
        if (meta) {
            const metaEl = document.createElement('div');
            metaEl.className = 'meta';
            metaEl.textContent = meta;
            div.appendChild(metaEl);
        }
        const body = document.createElement('div');
        body.textContent = content;
        div.appendChild(body);
        aiChatBox.appendChild(div);
        aiChatBox.scrollTop = aiChatBox.scrollHeight;
    }

    function resetChatHistory() {
        chatHistory = [];
        aiChatBox.innerHTML = '<div class="empty-panel">向 AI 提问，例如：「今天哪场最稳？」「为什么 6 个方案一致时反而错？」</div>';
    }

    // 公共：从 AI 配置表单读取设置；返回 {api_key,...} 或 {predictor_id}，失败返回 null（已 alert）
    function readAIConfigFromForm() {
        const useManual = document.querySelector('input[name="aiSource"][value="manual"]').checked;
        if (useManual) {
            const cfg = {
                api_key: aiKeyInput.value.trim(),
                api_url: aiUrlInput.value.trim(),
                model_name: aiModelInput.value.trim(),
                api_mode: aiModeSelect.value
            };
            if (!cfg.api_key || !cfg.api_url || !cfg.model_name) {
                alert('请填写完整的 API Key / URL / 模型名');
                expandAIPanel();
                return null;
            }
            if (aiRememberInput.checked) {
                localStorage.setItem(LS_AI_CONFIG_KEY, JSON.stringify(cfg));
            } else {
                localStorage.removeItem(LS_AI_CONFIG_KEY);
            }
            return cfg;
        }
        const pid = aiPredictorSelect.value;
        if (!pid) {
            alert('请先在下方"AI 深度分析"面板选择一个 AI 方案，或切换到自定义 API');
            expandAIPanel();
            return null;
        }
        return { predictor_id: parseInt(pid, 10) };
    }

    function expandAIPanel() {
        if (aiPanelBody && aiPanelBody.hidden) {
            aiPanelBody.hidden = false;
            aiPanelToggleIcon.className = 'bi bi-chevron-up';
            if (!currentTodayDetail) loadTodayDetail();
            aiPanelBody.scrollIntoView({ behavior: 'smooth', block: 'start' });
        }
    }

    async function sendChatMessage() {
        const message = aiChatInput.value.trim();
        if (!message) return;

        const config = readAIConfigFromForm();
        if (!config) return;  // readAIConfigFromForm 内部已 alert

        const payload = {
            message: message,
            chat_history: chatHistory,
            scope: SCOPE,
            lottery_type: LOTTERY_TYPE,
            window: windowSelect.value,
            ...config
        };

        appendChatMessage('user', message);
        chatHistory.push({ role: 'user', content: message });
        aiChatInput.value = '';
        aiChatSendBtn.disabled = true;
        const thinking = document.createElement('div');
        thinking.className = 'chat-message assistant';
        thinking.textContent = 'AI 正在思考...';
        aiChatBox.appendChild(thinking);
        aiChatBox.scrollTop = aiChatBox.scrollHeight;

        try {
            const res = await fetch('/api/consensus/chat', {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify(payload)
            });
            thinking.remove();
            if (!res.ok) {
                const err = await res.json().catch(() => ({}));
                if (chatHistory.length && chatHistory[chatHistory.length - 1].role === 'user') {
                    chatHistory.pop();
                }
                appendChatMessage('error', '调用失败：' + (err.error || res.status));
                return;
            }
            const data = await res.json();
            const reply = data.reply || '（无回复）';
            const meta = `${data.response_model || ''} · ${data.latency_ms || '-'}ms`;
            appendChatMessage('assistant', reply, meta);
            chatHistory.push({ role: 'assistant', content: reply });
        } catch (e) {
            if (chatHistory.length && chatHistory[chatHistory.length - 1].role === 'user') {
                chatHistory.pop();
            }
            thinking.remove();
            appendChatMessage('error', '请求失败：' + e.message);
        } finally {
            aiChatSendBtn.disabled = false;
        }
    }

    // ---------- 事件绑定 ----------
    function setupEvents() {
        refreshBtn.addEventListener('click', loadAnalysis);
        windowSelect.addEventListener('change', loadAnalysis);
        exportBtn.addEventListener('click', downloadExport);
        copyBtn.addEventListener('click', copyExport);

        minAgreeSlider.addEventListener('input', () => {
            minAgreeLabel.textContent = minAgreeSlider.value;
            renderToday();
        });
        minRateSlider.addEventListener('input', () => {
            minRateLabel.textContent = minRateSlider.value;
            renderToday();
        });
    }

    // ============= "我的规则" 模块 =============
    $('consensusValidateBtn')?.addEventListener('click', runValidation);

    const rulesPanel = $('myRulesPanel');
    const rulesGenerateBtn = $('rulesGenerateBtn');
    const rulesGenerateBtnText = $('rulesGenerateBtnText');
    const rulesDeleteBtn = $('rulesDeleteBtn');
    const rulesEmptyState = $('rulesEmptyState');
    const rulesContent = $('rulesContent');
    const rulesDriftBanner = $('rulesDriftBanner');
    const rulesSummary = $('rulesSummary');
    const rulesList = $('rulesList');
    const rulesTodayMatches = $('rulesTodayMatches');
    const rulesTodayMatchesHeader = $('rulesTodayMatchesHeader');
    const rulesTodayMatchesCount = $('rulesTodayMatchesCount');

    async function loadMyRules() {
        if (!rulesPanel) return;  // admin 视角没有这个 panel
        try {
            const res = await fetch('/api/consensus/rules?lottery_type=' + LOTTERY_TYPE);
            if (!res.ok) {
                const err = await res.json().catch(() => ({}));
                console.warn('加载规则失败:', err);
                showRulesEmptyState();
                return;
            }
            const data = await res.json();
            if (!data.has_rules) {
                showRulesEmptyState();
                return;
            }
            renderRules(data);
            // 同时拉评分
            loadRulesScore();
        } catch (e) {
            console.warn('加载规则异常:', e);
            showRulesEmptyState();
        }
    }

    function showRulesEmptyState() {
        rulesEmptyState.hidden = false;
        rulesContent.hidden = true;
        rulesDeleteBtn.hidden = true;
        rulesDriftBanner.hidden = true;
        rulesGenerateBtnText.textContent = '用 AI 生成规则';
    }

    function renderRules(data) {
        const rules = data.rules || {};
        const drift = data.drift || {};

        rulesEmptyState.hidden = true;
        rulesContent.hidden = false;
        rulesDeleteBtn.hidden = false;
        rulesGenerateBtnText.textContent = '重新生成';

        // 漂移提示
        if (drift.is_drifted) {
            rulesDriftBanner.hidden = false;
            rulesDriftBanner.className = 'rules-drift-banner severity-' + (drift.severity || 'minor');
            const addedNames = (drift.added || []).map(p => p.name).join('、');
            const removedNames = (drift.removed || []).map(p => p.name).join('、');
            const parts = [];
            if (addedNames) parts.push(`新增了 ${addedNames}`);
            if (removedNames) parts.push(`移除了 ${removedNames}`);
            rulesDriftBanner.innerHTML = `
                <i class="bi bi-exclamation-triangle"></i>
                <div>
                    <strong>方案池已变化（漂移 ${(drift.drift_ratio * 100).toFixed(0)}%）</strong>：${escapeHtml(parts.join('，'))}。
                    规则的统计基础已不完整，建议点击右上角"重新生成"。
                </div>
            `;
        } else {
            rulesDriftBanner.hidden = true;
        }

        // Summary
        const summary = rules.summary || '（AI 未生成整体描述）';
        const meta = `更新于 ${rules.updated_at || rules.created_at || ''} · 模型 ${rules.generated_by_model || '未知'} · 基于 ${rules.sample_count || 0} 条样本`;
        rulesSummary.innerHTML = `
            <div>${escapeHtml(summary)}</div>
            <div class="rules-meta">${escapeHtml(meta)}</div>
        `;

        // 规则卡片
        const ruleItems = rules.rules || [];
        if (!ruleItems.length) {
            rulesList.innerHTML = '<div class="empty-panel">规则集为空</div>';
            return;
        }
        rulesList.innerHTML = ruleItems.map(rule => {
            const conf = rule.confidence || 'medium';
            const action = rule.action || '参考';
            const actionClass =
                /反向|警惕|降低|忽略/.test(action) ? 'warn' :
                /禁止|拒绝|危险/.test(action) ? 'danger' : '';
            const fieldLabel = fieldLabelByKey(rule.field);
            const confLabel = {high:'高', medium:'中', low:'低'}[conf] || conf;
            const scorableBadge = rule.auto_scorable
                ? '<span class="rule-badge scorable" title="可对今日自动评分">可评分</span>'
                : '<span class="rule-badge not-scorable" title="自定义类型，不参与自动评分">仅展示</span>';
            return `
                <div class="rule-card confidence-${escapeHtml(conf)}">
                    <div class="rule-card-header">
                        <span class="rule-title">${escapeHtml(rule.title || '未命名规则')}</span>
                        <span class="rule-badges">
                            <span class="rule-badge field">${escapeHtml(fieldLabel)}</span>
                            <span class="rule-badge confidence-${escapeHtml(conf)}">${escapeHtml(confLabel)}</span>
                            ${scorableBadge}
                            <span class="rule-badge">${rule.needs_revalidation ? '需重新验证' : '尚未前向验证'}</span>
                        </span>
                    </div>
                    <div class="rule-condition">${escapeHtml(rule.condition_natural || '')}</div>
                    <div class="rule-action ${actionClass}">→ ${escapeHtml(action)}</div>
                    ${rule.rationale ? `<div class="rule-rationale">${escapeHtml(rule.rationale)}</div>` : ''}
                </div>
            `;
        }).join('');
    }

    async function loadRulesScore() {
        try {
            const res = await fetch('/api/consensus/rules/score?lottery_type=' + LOTTERY_TYPE);
            if (!res.ok) return;
            const data = await res.json();
            renderRulesScore(data);
        } catch (e) {
            console.warn('规则评分加载失败:', e);
        }
    }

    function renderRulesScore(data) {
        const matches = data.matched_matches || [];
        const total = data.total_today_matches || 0;
        if (!matches.length) {
            rulesTodayMatchesHeader.hidden = true;
            rulesTodayMatches.innerHTML = total > 0
                ? `<div class="empty-panel">今天 ${total} 场未结算比赛中没有命中你的规则</div>`
                : '';
            return;
        }
        rulesTodayMatchesHeader.hidden = false;
        rulesTodayMatchesCount.textContent = `${matches.length} / ${total} 场`;
        rulesTodayMatches.innerHTML = matches.map(m => {
            const ruleLines = m.matched_rules.map(r => {
                const fieldLabel = fieldLabelByKey(r.field);
                const valueChip = r.consensus_value
                    ? `<span class="small-chip">${escapeHtml(r.consensus_value)}</span>`
                    : '';
                return `
                    <div class="matched-rule">
                        <strong>${escapeHtml(r.rule_title)}</strong>
                        <span class="small-chip">${escapeHtml(fieldLabel)}</span>
                        ${valueChip}
                        <span>→ ${escapeHtml(r.action || '')}</span>
                    </div>
                `;
            }).join('');
            return `
                <div class="rules-match-card">
                    <div class="match-title">${escapeHtml(m.title || m.event_key)}</div>
                    ${ruleLines}
                </div>
            `;
        }).join('');
    }

    async function generateRules() {
        if (!rulesPanel) return;
        const config = readAIConfigFromForm();
        if (!config) return;

        rulesGenerateBtn.disabled = true;
        const oldText = rulesGenerateBtnText.textContent;
        rulesGenerateBtnText.textContent = '生成中...';

        try {
            const res = await fetch('/api/consensus/rules', {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({
                    lottery_type: LOTTERY_TYPE,
                    window_days: windowSelect.value,
                    ...config
                })
            });
            if (!res.ok) {
                const err = await res.json().catch(() => ({}));
                alert('生成失败：' + (err.error || `HTTP ${res.status}`));
                return;
            }
            const data = await res.json();
            renderRules(data);
            loadRulesScore();
        } catch (e) {
            alert('请求失败：' + e.message);
        } finally {
            rulesGenerateBtn.disabled = false;
            rulesGenerateBtnText.textContent = oldText;
        }
    }

    async function deleteRules() {
        if (!confirm('确认清空当前规则？这个操作不可撤销，但你随时可以让 AI 重新生成。')) {
            return;
        }
        try {
            const res = await fetch('/api/consensus/rules?lottery_type=' + LOTTERY_TYPE, { method: 'DELETE' });
            if (!res.ok) {
                alert('删除失败');
                return;
            }
            showRulesEmptyState();
        } catch (e) {
            alert('删除失败：' + e.message);
        }
    }

    function setupRulesEvents() {
        if (!rulesPanel) return;
        rulesGenerateBtn.addEventListener('click', generateRules);
        rulesDeleteBtn.addEventListener('click', deleteRules);
    }

    // ============= 新手指南 =============
    function setupIntroGuide() {
        const introGuide = $('introGuide');
        const introCloseBtn = $('introCloseBtn');
        if (!introGuide || !introCloseBtn) return;

        // 检查 localStorage 决定是否显示
        if (localStorage.getItem(LS_INTRO_DISMISSED_KEY) === '1') {
            introGuide.hidden = true;
            return;
        }
        introCloseBtn.addEventListener('click', () => {
            introGuide.hidden = true;
            localStorage.setItem(LS_INTRO_DISMISSED_KEY, '1');
        });
    }

    // ---------- 启动 ----------
    function init() {
        setupIntroGuide();
        setupTabs();
        setupEvents();
        setupHistoryToggle();
        setupAIToggle();
        setupRulesEvents();
        loadAnalysis();
        loadMyRules();
    }

    if (document.readyState === 'loading') {
        document.addEventListener('DOMContentLoaded', init);
    } else {
        init();
    }
})();
