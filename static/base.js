function getCurrentTheme() {
    return document.documentElement.getAttribute('data-theme') === 'dark' ? 'dark' : 'light';
}
function applyTheme(theme) {
    const nextTheme = theme === 'dark' ? 'dark' : 'light';
    document.documentElement.setAttribute('data-theme', nextTheme);
    try {
        localStorage.setItem('yemat-theme', nextTheme);
    } catch (error) {}
    const btn = document.getElementById('themeToggleBtn');
    const icon = document.getElementById('themeToggleIcon');
    const text = document.getElementById('themeToggleText');
    if (btn) {
        btn.setAttribute('aria-label', nextTheme === 'dark' ? '기본 모드로 전환' : '다크 모드로 전환');
        btn.title = nextTheme === 'dark' ? '기본 모드' : '다크모드';
    }
    if (icon) icon.textContent = nextTheme === 'dark' ? '☀️' : '🌙';
    if (text) text.textContent = nextTheme === 'dark' ? '기본모드' : '다크모드';
}
function toggleTheme() {
    applyTheme(getCurrentTheme() === 'dark' ? 'light' : 'dark');
}
function toggleMenu() {
    const menu = document.getElementById('navMenu');
    document.querySelector('.menu-toggle').setAttribute('aria-expanded', String(menu.classList.toggle('active')));
}
function closeMenu() {
    const menu = document.getElementById('navMenu');
    menu.classList.remove('active');
    document.querySelector('.menu-toggle').setAttribute('aria-expanded', 'false');
}
function toggleNotifyMenu(event) {
    event.stopPropagation();
    const menu = document.getElementById('navNotifyMenu');
    if (menu) menu.classList.toggle('open');
}
function openTodoMessenger() {
    const modal = document.getElementById('todoMessengerBg');
    if (modal) modal.style.display = 'flex';
    if (window.location.hash !== '#todo-messenger') {
        history.replaceState(null, '', `${window.location.pathname}${window.location.search}#todo-messenger`);
    }
}
function openTodoMessengerForItem(todoId) {
    openTodoMessenger();
    currentTodoListFilter = 'all';
    document.querySelectorAll('.todo-filter-stat').forEach((el) => {
        el.classList.toggle('active', (el.dataset.filter || '') === 'all');
    });
    applyTodoListFilter();
    const row = Array.from(document.querySelectorAll('#todoMessengerList [data-todo-row="1"]'))
        .find((item) => String(item.dataset.todoId || '') === String(todoId || ''));
    if (!row) return;
    document.querySelectorAll('#todoMessengerList .todo-message-row.is-focused').forEach((item) => item.classList.remove('is-focused'));
    row.classList.add('is-focused');
    row.scrollIntoView({ behavior: 'smooth', block: 'center' });
    window.setTimeout(() => row.classList.remove('is-focused'), 3200);
}
function closeTodoMessenger(event) {
    if (event && event.target && event.target.id !== 'todoMessengerBg') return;
    const modal = document.getElementById('todoMessengerBg');
    if (modal) modal.style.display = 'none';
    resetTodoForm(false);
    collapseTodoComposer(false);
    if (window.location.hash === '#todo-messenger' || window.location.hash === '#todo-completed') {
        history.replaceState(null, '', `${window.location.pathname}${window.location.search}`);
    }
}
function setTodoComposerExpanded(expanded) {
    const dock = document.getElementById('todoComposerDock');
    const shell = document.querySelector('#todoMessengerBg .todo-messenger-shell');
    const rail = document.getElementById('todoComposerRail');
    if (dock) dock.classList.toggle('is-expanded', !!expanded);
    if (shell) shell.classList.toggle('composer-open', !!expanded);
    if (rail) {
        rail.setAttribute('aria-expanded', expanded ? 'true' : 'false');
        const text = rail.querySelector('.todo-composer-rail-text');
        if (text) text.textContent = expanded ? '접기' : '등록 열기';
    }
}
function collapseTodoComposer(shouldReset = true) {
    if (shouldReset) resetTodoForm(false);
    setTodoComposerExpanded(false);
}
function expandTodoComposer(focusTitle = false) {
    setTodoComposerExpanded(true);
    if (focusTitle) {
        document.getElementById('messengerTodoTitle')?.focus();
    }
}
function startTodoCreate() {
    const dock = document.getElementById('todoComposerDock');
    if (dock && dock.classList.contains('is-expanded')) {
        collapseTodoComposer();
        return;
    }
    resetTodoForm(false);
    expandTodoComposer(true);
}
function resetTodoForm(keepComposerOpen = false) {
    const form = document.getElementById('dashboardTodoForm');
    if (!form) return;
    form.action = '/dashboard/todos';
    form.reset();
    const title = document.getElementById('todoComposerTitle');
    const submit = document.getElementById('dashboardTodoSubmit');
    const cancel = document.getElementById('todoComposerCancel');
    const importance = document.getElementById('messengerTodoImportance');
    const announcement = document.getElementById('messengerTodoAnnouncement');
    const privateMemo = document.getElementById('messengerTodoPrivate');
    if (title) title.textContent = '해야 할 일 등록';
    if (submit) submit.textContent = '업무 등록';
    if (cancel) cancel.style.display = 'none';
    if (importance) importance.value = '';
    if (announcement) announcement.checked = false;
    if (privateMemo) privateMemo.checked = false;
    const statusInput = document.getElementById('dashboardTodoStatus');
    if (statusInput) statusInput.value = 'processing';
    if (!keepComposerOpen) {
        setTodoComposerExpanded(false);
    }
}
function startTodoEditFromButton(button) {
    if (!button) return;
    startTodoEdit(
        button.dataset.todoId || '',
        button.dataset.todoTitle || '',
        button.dataset.todoDetail || '',
        button.dataset.todoDueDate || '',
        button.dataset.todoImportance || '',
        button.dataset.todoStatus || 'processing',
        button.dataset.todoIsAnnouncement === '1',
        button.dataset.todoIsPrivate === '1'
    );
}
function startTodoEdit(todoId, title, detail, dueDate, importance, status, isAnnouncement = false, isPrivate = false) {
    openTodoMessenger();
    expandTodoComposer(false);
    const form = document.getElementById('dashboardTodoForm');
    const titleEl = document.getElementById('messengerTodoTitle');
    const detailEl = document.getElementById('messengerTodoDetail');
    const dueDateEl = document.getElementById('messengerTodoDueDate');
    const importanceEl = document.getElementById('messengerTodoImportance');
    const announcementEl = document.getElementById('messengerTodoAnnouncement');
    const privateEl = document.getElementById('messengerTodoPrivate');
    const statusInput = document.getElementById('dashboardTodoStatus');
    const composerTitle = document.getElementById('todoComposerTitle');
    const submit = document.getElementById('dashboardTodoSubmit');
    const cancel = document.getElementById('todoComposerCancel');
    if (!form || !titleEl || !detailEl || !dueDateEl) return;
    if (!todoId) return;
    form.action = `/dashboard/todos/${todoId}/edit`;
    titleEl.value = title || '';
    detailEl.value = detail || '';
    dueDateEl.value = dueDate || '';
    if (importanceEl) importanceEl.value = importance || '';
    if (announcementEl) announcementEl.checked = Boolean(isAnnouncement);
    if (privateEl) privateEl.checked = Boolean(isPrivate);
    if (statusInput) statusInput.value = status || 'processing';
    if (composerTitle) composerTitle.textContent = '등록된 업무 수정';
    if (submit) submit.textContent = '업무 수정';
    if (cancel) cancel.style.display = 'inline-flex';
    titleEl.focus();
}
function syncTodoVisibilityOptions(changed) {
    const announcement = document.getElementById('messengerTodoAnnouncement');
    const privateMemo = document.getElementById('messengerTodoPrivate');
    if (changed === 'announcement' && announcement?.checked && privateMemo) privateMemo.checked = false;
    if (changed === 'private' && privateMemo?.checked && announcement) announcement.checked = false;
}
let currentTodoListFilter = 'all';
function applyTodoListFilter() {
    const rows = Array.from(document.querySelectorAll('#todoMessengerList [data-todo-row="1"]'));
    const empty = document.getElementById('todoFilterEmpty');
    let visibleCount = 0;

    rows.forEach((row) => {
        const status = row.dataset.status || '';
        const isDueSoon = row.dataset.dueSoon === '1';
        const isOverdue = row.dataset.overdue === '1';
        const isAnnouncement = row.dataset.announcement === '1';
        const isPrivate = row.dataset.private === '1';
        // Private memos belong exclusively to the "나만보기" tab. They must
        // not appear in the all/status/announcement views.
        let visible = !isPrivate;

        if (currentTodoListFilter === 'processing' || currentTodoListFilter === 'info_needed' || currentTodoListFilter === 'completed') {
            visible = !isPrivate && status === currentTodoListFilter;
        } else if (currentTodoListFilter === 'announcement') {
            visible = !isPrivate && isAnnouncement;
        } else if (currentTodoListFilter === 'private') {
            visible = isPrivate;
        }

        row.style.display = visible ? '' : 'none';
        if (visible) visibleCount += 1;
    });

    if (empty) {
        empty.classList.toggle('is-visible', rows.length > 0 && visibleCount === 0);
    }
}
function toggleTodoListFilter(button) {
    const nextFilter = button?.dataset?.filter || 'all';
    currentTodoListFilter = nextFilter === 'all' || currentTodoListFilter === nextFilter ? 'all' : nextFilter;
    document.querySelectorAll('.todo-filter-stat').forEach((el) => {
        el.classList.toggle('active', (el.dataset.filter || '') === currentTodoListFilter);
    });
    applyTodoListFilter();
}
function openCompletedTodoModal() {
    const modal = document.getElementById('completedTodoModal');
    if (modal) modal.style.display = 'flex';
    if (window.location.hash !== '#todo-completed') {
        history.replaceState(null, '', `${window.location.pathname}${window.location.search}#todo-completed`);
    }
}
function closeCompletedTodoModal(event) {
    if (event && event.target && event.target.id !== 'completedTodoModal') return;
    const modal = document.getElementById('completedTodoModal');
    if (modal) modal.style.display = 'none';
    if (window.location.hash === '#todo-completed') {
        history.replaceState(null, '', `${window.location.pathname}${window.location.search}#todo-messenger`);
    }
}
// 메뉴 외부 클릭 시 닫기
document.addEventListener('click', function(e) {
    const nav = document.querySelector('nav');
    const menu = document.getElementById('navMenu');
    if (menu?.classList.contains('active') && !nav.contains(e.target)) {
        closeMenu();
    }
    const notifyWrap = document.getElementById('navNotifyWrap');
    const notifyMenu = document.getElementById('navNotifyMenu');
    if (notifyMenu && notifyWrap && !notifyWrap.contains(e.target)) {
        notifyMenu.classList.remove('open');
    }
});

// 모달 배경 클릭은 창을 닫지 않는다. 화면별 배경 클릭 핸들러보다 먼저 처리한다.
function isModalBackdrop(el) {
    if (!el || el.nodeType !== 1 || !/modal/i.test(`${el.id} ${el.className}`)) return false;
    const style = window.getComputedStyle(el);
    if (style.position !== 'fixed' || style.display === 'none' || style.visibility === 'hidden') return false;
    const rect = el.getBoundingClientRect();
    return rect.width >= window.innerWidth * 0.8 && rect.height >= window.innerHeight * 0.8;
}

document.addEventListener('click', function(event) {
    if (isModalBackdrop(event.target)) {
        event.preventDefault();
        event.stopImmediatePropagation();
    }
}, true);

document.addEventListener('keydown', function(event) {
    if (event.key !== 'Escape' || event.isComposing) return;
    const backdrops = Array.from(document.querySelectorAll('[id*=modal i], [class*=modal i]')).filter(isModalBackdrop);
    backdrops.sort((a, b) => (parseInt(getComputedStyle(a).zIndex, 10) || 0) - (parseInt(getComputedStyle(b).zIndex, 10) || 0));
    const modal = backdrops[backdrops.length - 1];
    if (!modal) return;
    const close = modal.querySelector('button[onclick*="close"], button[class*="close"], button[aria-label="닫기"], .close[onclick], [role="button"][onclick*="close"]');
    if (!close) return;
    event.preventDefault();
    event.stopImmediatePropagation();
    close.click();
}, true);

function isVisibleModal(el) {
    if (!el) return false;
    if (!(el.classList.contains('modal') || el.classList.contains('modal-bg'))) return false;
    const style = window.getComputedStyle(el);
    return style.display !== 'none' && style.visibility !== 'hidden';
}

function getOpenModals() {
    return Array.from(document.querySelectorAll('.modal, .modal-bg')).filter(isVisibleModal);
}

function focusFirstModalField(modal) {
    if (!modal) return;
    const selector = 'input:not([type=\"hidden\"]):not([disabled]), select:not([disabled]), textarea:not([disabled]), button:not([disabled])';
    const firstField = modal.querySelector(selector);
    if (firstField) {
        firstField.focus();
        if (firstField.tagName && firstField.tagName.toLowerCase() === 'input' && firstField.type !== 'date') {
            firstField.select?.();
        }
    }
}

function closeModalElement(modal) {
    if (!modal) return;
    const closeTrigger = modal.querySelector('.close, [onclick*="closeModal"], [onclick*="closeAddModal"], [onclick*="closeSearchModal"], [onclick*="closeCopyModal"], [onclick*="closeEditModal"], [onclick*="closeMaterialDetailModal"], [onclick*="closeRawLotModal"], [onclick*="closeRawActivityModal"], [onclick*="closeStatsDetailModal"]');
    if (closeTrigger && typeof closeTrigger.click === 'function') {
        closeTrigger.click();
        return;
    }
    modal.style.display = 'none';
}

let lastFocusedModal = null;

function refreshModalFocus() {
    const openModals = getOpenModals();
    const topModal = openModals.length ? openModals[openModals.length - 1] : null;
    if (topModal && topModal !== lastFocusedModal) {
        lastFocusedModal = topModal;
        setTimeout(() => focusFirstModalField(topModal), 0);
    }
    if (!topModal) {
        lastFocusedModal = null;
    }
}

document.addEventListener('keydown', function(e) {
    if (e.key !== 'Escape') return;
    closeCompletedTodoModal();
    closeTodoMessenger();
    const openModals = getOpenModals();
    if (!openModals.length) return;
    e.preventDefault();
    closeModalElement(openModals[openModals.length - 1]);
});



function escapeGlobalProductionSearchHtml(value) {
    return String(value == null ? '' : value)
        .replace(/&/g, '&amp;')
        .replace(/</g, '&lt;')
        .replace(/>/g, '&gt;')
        .replace(/"/g, '&quot;')
        .replace(/'/g, '&#039;');
}

function openGlobalProductionSearch() {
    const modal = document.getElementById('globalProductionSearchModal');
    if (!modal) return;
    modal.style.display = 'flex';
    window.setTimeout(() => document.getElementById('globalProductionSearchKeyword')?.focus(), 0);
}

function closeGlobalProductionSearch() {
    const modal = document.getElementById('globalProductionSearchModal');
    if (modal) modal.style.display = 'none';
}

function resetGlobalProductionSearch() {
    document.getElementById('globalProductionSearchKeyword').value = '';
    document.getElementById('globalProductionSearchStart').value = '';
    document.getElementById('globalProductionSearchEnd').value = '';
    document.getElementById('globalProductionSearchApplyDate').checked = false;
    document.getElementById('globalProductionSearchResults').innerHTML = '<p style="color:#9ca3af;text-align:center;padding:2rem;font-size:.85rem;">검색 조건을 입력하고 검색 버튼을 눌러주세요</p>';
    window.globalProductionSearchResults = [];
}

function getGlobalProductionSearchParams() {
    const params = new URLSearchParams();
    const keyword = document.getElementById('globalProductionSearchKeyword').value.trim();
    const start = document.getElementById('globalProductionSearchStart').value;
    const end = document.getElementById('globalProductionSearchEnd').value;
    const applyDate = document.getElementById('globalProductionSearchApplyDate').checked;
    if (keyword) params.append('keyword', keyword);
    if (start) params.append('start', start);
    if (end) params.append('end', end);
    if (applyDate) params.append('apply_date', '1');
    return params;
}

function exportGlobalProductionSearchExcel() {
    if (!(window.globalProductionSearchResults || []).length) {
        alert('먼저 검색 결과를 확인해주세요.');
        return;
    }
    const params = getGlobalProductionSearchParams();
    params.append('format', 'xlsx');
    window.location.href = `/production/search?${params.toString()}`;
}

function printGlobalProductionSearch() {
    const results = window.globalProductionSearchResults || [];
    if (!results.length) {
        alert('먼저 검색 결과를 확인해주세요.');
        return;
    }
    const keyword = document.getElementById('globalProductionSearchKeyword').value.trim() || '전체';
    const rows = results.map((production) => {
        const yieldRate = production.yield_rate == null ? '-' : `${Number(production.yield_rate).toFixed(1)}%`;
        const boxes = production.actual_boxes || production.planned_boxes || 0;
        return `<tr><td>PROD-${escapeGlobalProductionSearchHtml(production.id)}</td><td>${escapeGlobalProductionSearchHtml(production.production_date || '-')}</td><td>${escapeGlobalProductionSearchHtml(production.product_name || '-')}</td><td>${escapeGlobalProductionSearchHtml(production.product_code || '')}</td><td>${escapeGlobalProductionSearchHtml(production.work_time || '-')}</td><td>${Number(production.total_people || 0)}명</td><td>${yieldRate}</td><td>${boxes} BOX</td></tr>`;
    }).join('');
    const printWindow = window.open('', '_blank');
    if (!printWindow) {
        alert('인쇄 창을 열 수 없습니다. 팝업 차단을 해제해주세요.');
        return;
    }
    printWindow.document.write(`<!doctype html><html lang="ko"><head><meta charset="utf-8"><title>완료 생산 통합 검색</title><style>@page{size:A4 landscape;margin:12mm}body{font-family:Arial,'Malgun Gothic',sans-serif;color:#111827;font-size:10pt}h1{margin:0 0 4px;font-size:17pt}p{margin:0 0 14px;color:#475569}table{width:100%;border-collapse:collapse}th,td{border:1px solid #94a3b8;padding:7px 6px;text-align:left}th{background:#e2e8f0;font-weight:700}td:nth-child(6),td:nth-child(7),td:nth-child(8){text-align:right}</style></head><body><h1>완료 생산 통합 검색</h1><p>검색어: ${escapeGlobalProductionSearchHtml(keyword)} · 총 ${results.length}건</p><table><thead><tr><th>생산번호</th><th>일자</th><th>상품</th><th>상품코드</th><th>작업 시간</th><th>총인원</th><th>수율</th><th>박스</th></tr></thead><tbody>${rows}</tbody></table><script>window.onload=()=>window.print();<\/script></body></html>`);
    printWindow.document.close();
}

async function runGlobalProductionSearch() {
    const keyword = document.getElementById('globalProductionSearchKeyword').value.trim();
    const start = document.getElementById('globalProductionSearchStart').value;
    const end = document.getElementById('globalProductionSearchEnd').value;
    const applyDate = document.getElementById('globalProductionSearchApplyDate').checked;
    const resultsEl = document.getElementById('globalProductionSearchResults');
    const params = getGlobalProductionSearchParams();
    resultsEl.innerHTML = '<p style="color:#64748b;text-align:center;padding:1rem;">검색 중...</p>';
    try {
        const response = await fetch(`/production/search?${params.toString()}`);
        if (!response.ok) throw new Error('search failed');
        const data = await response.json();
        window.globalProductionSearchResults = data.results || [];
        if (!data.results || !data.results.length) {
            resultsEl.innerHTML = '<p style="color:#9ca3af;text-align:center;padding:2rem;font-size:.85rem;">검색 결과 없음</p>';
            return;
        }
        let html = '<div class="table-container"><table><thead><tr><th>생산번호</th><th>일자</th><th>상품</th><th>작업 시간</th><th>총인원</th><th>수율</th><th>박스</th><th>관리</th></tr></thead><tbody>';
        data.results.forEach((production) => {
            const productName = escapeGlobalProductionSearchHtml(production.product_name || '-');
            const productCode = escapeGlobalProductionSearchHtml(production.product_code || '');
            const workTime = escapeGlobalProductionSearchHtml(production.work_time || '-');
            const totalPeople = Number(production.total_people || 0);
            const yieldRate = production.yield_rate == null ? '-' : `${Number(production.yield_rate).toFixed(1)}%`;
            const boxes = production.actual_boxes || production.planned_boxes || 0;
            html += `<tr><td>PROD-${escapeGlobalProductionSearchHtml(production.id)}</td><td>${escapeGlobalProductionSearchHtml(production.production_date || '-')}</td><td><strong>${productName}</strong>${productCode ? `<br><small>${productCode}</small>` : ''}</td><td>${workTime}</td><td>${escapeGlobalProductionSearchHtml(totalPeople)}명</td><td>${escapeGlobalProductionSearchHtml(yieldRate)}</td><td>${escapeGlobalProductionSearchHtml(boxes)} BOX</td><td><a href="/production/${encodeURIComponent(production.id)}" class="btn btn-small btn-secondary">조회</a></td></tr>`;
        });
        html += '</tbody></table></div>';
        const scope = data.date_limited ? '기간 필터 적용' : (data.keyword ? '전체 기간 검색' : '기간 검색');
        resultsEl.innerHTML = `${html}<p style="text-align:center;margin:.75rem 0 0;color:#64748b;font-size:.85rem;">${scope} · 총 ${data.results.length}건</p>`;
    } catch (error) {
        resultsEl.innerHTML = '<p style="color:#dc2626;text-align:center;padding:2rem;font-size:.85rem;">검색 중 오류가 발생했습니다.</p>';
    }
}

const globalProductionSearchModal = document.getElementById('globalProductionSearchModal');
globalProductionSearchModal?.addEventListener('click', function(event) {
    if (event.target === this) closeGlobalProductionSearch();
});
globalProductionSearchModal?.addEventListener('keydown', function(event) {
    if (event.key === 'Enter' && (event.target.tagName || '').toLowerCase() === 'input') {
        event.preventDefault();
        runGlobalProductionSearch();
    }
});

document.addEventListener('keydown', function(event) {
    if (!(event.ctrlKey && event.shiftKey && !event.altKey && event.code === 'KeyQ')) return;
    event.preventDefault();
    // 생산관리 화면에서는 기존 모달을 재사용하고, 나머지 화면에서는 공용 모달을 연다.
    if (typeof window.openSearchModal === 'function' && document.getElementById('searchModal')) {
        window.openSearchModal();
        return;
    }
    openGlobalProductionSearch();
});

document.addEventListener('keydown', function(e) {
    const body = document.body;
    if (!body) return;
    const username = (body.dataset.username || '').trim().toLowerCase();
    const isAdmin = body.dataset.isAdmin === '1';
    if (!(isAdmin && username === 'admin')) return;
    if (!(e.ctrlKey && e.altKey && e.shiftKey && (e.key === 'L' || e.key === 'l'))) return;
    e.preventDefault();
    window.location.href = '/integrated-management?tab=audit_logs&hidden_audit=1';
});

// Ignore table edits, animations and filter changes outside modal containers.
const modalObserver = new MutationObserver(records => {
    if (records.some(({target}) => target === lastFocusedModal || target.matches('.modal, .modal-bg'))) {
        refreshModalFocus();
    }
});
modalObserver.observe(document.body, {
    subtree: true,
    attributes: true,
    attributeFilter: ['style', 'class']
});
if (window.location.hash === '#todo-messenger') {
    openTodoMessenger();
}
if (window.location.hash === '#todo-completed') {
    openTodoMessenger();
    openCompletedTodoModal();
}
applyTodoListFilter();
applyTheme(getCurrentTheme());
