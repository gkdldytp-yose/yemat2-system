(() => {
    const root = document.getElementById('ic');
    const $ = id => document.getElementById('ic' + id);
    const data = JSON.parse($('Data').textContent);
    const {events, workplaces, work, month, today, notes} = data;
    const days = data.days.filter(Boolean).map(n => month + '-' + String(n).padStart(2, '0'));
    const sources = {direct:'직접 등록',export:'수출',set:'세트',set_assembly:'세트 조립',set_manual:'세트 수동'};
    const states = [...new Set(['예정','진행중','완료', ...events.map(e => e.status)])];
    const categories = [...new Set(events.map(e => e.category))].sort((a,b) => a.localeCompare(b,'ko'));
    const units = ['박스','세트','봉','캔','EA'].filter(u => events.some(e => e.unit === u));
    if (!units.length) units.push('박스');
    const params = new URLSearchParams(location.search);
    const filters = {
        site: new Set(params.getAll('site')),
        state: new Set(params.getAll('state')),
        category: new Set(params.getAll('category')),
    };
    const views = {calendar:'전체 작업장 일정', list:'일정 목록', analysis:'생산 분석'};
    let view = Object.hasOwn(views, params.get('view')) ? params.get('view') : 'calendar';
    let unit = units.includes(params.get('unit')) ? params.get('unit') : units[0];
    let expanded = params.get('products') === '1';
    let overdue = params.get('late') === '1';
    function preference(key, value) {
        try {
            if (value !== undefined) localStorage.setItem(key, value);
            return localStorage.getItem(key);
        } catch { return null; }
    }
    let collapsed = preference('ic-graphs') === 'closed';
    let scale = Math.max(80, Math.min(150, Number(preference('integrated-calendar-zoom')) || 100));
    let sort = 'date';
    let reverse = false;
    let filtered = [], siteNames = [];
    const fmt = n => Number(n).toLocaleString('ko-KR',{maximumFractionDigits:2});
    const esc = value => String(value ?? '').replace(/[&<>"']/g, c => ({
        '&':'&amp;', '<':'&lt;', '>':'&gt;', '"':'&quot;', "'":'&#39;'
    })[c]);
    const norm = text => text.normalize('NFKC').toLowerCase().replace(/\s/g,'');
    const pct = (a,b) => b > 0 ? (a * 100 / b).toFixed(1) + '%' : '–';
    const sum = (rows,key) => rows.reduce((n,e) => n + e[key],0);
    const count = (rows,status) => rows.filter(e => e.status === status).length;
    const late = e => e.date < today && ['예정','진행중'].includes(e.status);
    const siteClass = site => 'ic-site-' + (workplaces.indexOf(site) % 6);
    const stateClass = s => s === '완료' ? 'done' : s === '진행중' ? 'running' : 'planned';
    const byUnit = (rows,u) => rows.filter(e => e.unit === u);
    const onDate = day => filtered.filter(e => e.date === day);
    const dayNotes = day => notes.filter(n => n.date === day && siteNames.includes(n.workplace));
    const value = (e,key) => key === 'actual' && e.status !== '완료' ? '–' : fmt(e[key]) + ' ' + e.unit;
    const rate = rows => pct(sum(rows,'actual'),sum(rows,'plan'));
    $('Search').value = params.get('find') || '';

    function syncUrl() {
        const p = new URLSearchParams({tab:'integrated_calendar',calendar_month:month,view,unit});
        for (const [key,values] of Object.entries(filters)) values.forEach(v => p.append(key,v));
        if ($('Search').value.trim()) p.set('find',$('Search').value.trim());
        if (expanded) p.set('products','1');
        if (overdue) p.set('late','1');
        history.replaceState(history.state,'','?' + p);
    }
    function changeMonth(token) {
        if (!/^\d{4}-\d{2}$/.test(token) || token === month) return;
        const url = new URL(location.href);
        url.searchParams.set('calendar_month',token);
        location.assign(url);
    }
    function buttons(container,key,choices,allText) {
        const selected = filters[key];
        const options = new Set([...choices, ...selected]);
        container.innerHTML = ['',...options].map(v => {
            const checked = v ? selected.has(v) : !selected.size;
            const label = v === '진행중' ? '진행 중' : v;
            return `<button type="button" data-filter="${key}" data-key="${esc(v)}" aria-pressed="${checked}"
                class="${key === 'site' && v ? siteClass(v) : ''}">${esc(label || allText)}</button>`;
        }).join('');
    }
    function renderFilters() {
        buttons($('Sites'),'site',workplaces,'전체 작업장');
        buttons($('States'),'state',states,'전체 상태');
        buttons($('Categories').querySelector('div'),'category',categories,'전체 분류');
        $('Categories').querySelector('summary').textContent = filters.category.size ? [...filters.category].join(' · ') : '상품 분류';
        $('Units').innerHTML = units.map(u => {
            const group = byUnit(filtered,u);
            return `<button type="button" data-unit="${u}" aria-pressed="${unit === u}" title="${u} 기준으로 그래프와 생산 분석 보기">
                ${u} <b>${fmt(sum(group,'actual'))}</b></button>`;
        }).join('');
        root.querySelectorAll('[data-view]').forEach(b => b.setAttribute('aria-pressed',String(b.dataset.view === view)));
    }
    function metrics() {
        const selected = byUnit(filtered,unit);
        const complete = count(filtered,'완료');
        const pending = filtered.filter(late).length;
        const plan = sum(selected,'plan'), actual = sum(selected,'actual');
        $('Metrics').innerHTML = `
            <div><small>생산 일정${overdue ? ' · 기한 경과' : ''}</small><strong>${filtered.length}건</strong>
                <span>완료 ${complete} · 진행 중 ${count(filtered,'진행중')} · 예정 ${count(filtered,'예정')}</span></div>
            <div><small>일정 완료율</small><strong>${pct(complete,filtered.length)}</strong>
                <button type="button" data-late aria-pressed="${overdue}" class="${pending ? 'ic-warn' : ''}">기한 지난 미완료 ${pending}건 ›</button></div>
            <div><small>생산 계획 · ${unit}</small><strong>${fmt(plan)}</strong>
                <span>${selected.length}건 기준</span></div>
            <div><small>완료 실적 · ${unit}</small><strong class="ic-highlight">${fmt(actual)}</strong>
                <span>계획 대비 ${rate(selected)}</span></div>`;
    }
    function graphs() {
        $('Collapse').textContent = collapsed ? '그래프 펼치기' : '그래프 접기';
        $('Collapse').setAttribute('aria-expanded', String(!collapsed));
        $('Graphs').hidden = collapsed;
        if (collapsed) return;
        const rows = byUnit(filtered,unit);
        const series = (keys,field) => keys.map(key => {
            const group = rows.filter(e => e[field] === key);
            return {key, plan:sum(group,'plan'),actual:sum(group,'actual'),n:group.length,done:count(group,'완료')};
        });
        const sites = series(siteNames,'workplace');
        const trend = series(days,'date');
        const max = items => Math.max(1,...items.map(s => Math.max(s.plan,s.actual)));
        const bars = (item,limit,axis) => ['plan','actual'].map(key =>
            `<i style="${axis}:${item[key] * 100 / limit}%"></i>`).join('');
        const siteMax = max(sites), dayMax = max(trend);
        $('WorkChart').innerHTML = `<div class="ic-plot-title"><b>작업장별 생산량</b><small>완료 / 전체 · 계획 / 실적 (${unit})</small></div>` +
            sites.map(s => `<div class="ic-bar-row"><span class="${siteClass(s.key)}">${esc(s.key)}</span><small>${s.n ? s.done + '/' + s.n : '–'}</small>
            <div>${bars(s,siteMax,'width')}</div><span>${fmt(s.plan)} / <b>${fmt(s.actual)}</b></span></div>`).join('');
        $('Trend').innerHTML = `<div class="ic-plot-title"><b>일별 생산 추이</b><small id="icReadout"></small></div>
            <div class="ic-columns">${trend.map(t => {
                const text = t.key.slice(5) + ' · 계획 ' + fmt(t.plan) + ' / 실적 ' + fmt(t.actual) + ' ' + unit;
                const day = Number(t.key.slice(-2));
                return `<button type="button" data-day="${t.key}" title="${text}" aria-label="${text}">
                    <span>${bars(t,dayMax,'height')}</span><small>${day % 2 ? day : ''}</small></button>`;
            }).join('')}</div>`;
        const peak = trend.reduce((a,b) => a.actual >= b.actual ? a : b);
        const hint = peak.actual ? '최고 실적 ' + peak.key.slice(5) + ' · ' + fmt(peak.actual) + ' ' + unit : '완료 실적 없음';
        $('Readout').textContent = hint;
        $('Trend').querySelectorAll('button').forEach(b => {
            b.onmouseenter = b.onfocus = () => $('Readout').textContent = b.title;
            b.onmouseleave = b.onblur = () => $('Readout').textContent = hint;
        });
    }
    function workInfo(day) {
        const marker = work[day];
        return marker ? `<small class="ic-work ${marker.type}" title="${esc(marker.holiday_caption || marker.note)}">${esc(marker.label)}</small>` : '';
    }
    function calendarView() {
        const weekday = [...'일월화수목금토'].map(d => '<b>'+d+'</b>').join('');
        return `<div class="ic-scroll"><div class="ic-grid" style="--scale:${scale/100}">${weekday}` + data.days.map(n => {
            if (!n) return '<div class="ic-blank"></div>';
            const day = days[n-1], rows = onDate(day), memos = dayNotes(day);
            const groups = siteNames.map(site => {
                const group = rows.filter(e => e.workplace === site);
                if (!group.length) return '';
                const detail = expanded ? group.map(e => `<span class="ic-event ${stateClass(e.status)}" title="${esc(e.name)}">
                    <span>${e.status === '완료' ? '✓' : e.status === '진행중' ? '◐' : '○'} ${esc(e.name)}</span>
                    <b>${value(e,e.status === '완료' ? 'actual' : 'plan')}</b></span>`).join('') : '';
                return `<span class="ic-site ${siteClass(site)}"><span>${esc(site)}</span>
                    <span>${count(group,'완료')}/${group.length}</span></span>${detail}`;
            }).join('');
            const flags = [rows.some(late) ? '기한 경과' : '', count(rows,'진행중') ? '진행 중' : '',memos.length ? '메모 '+memos.length : ''].filter(Boolean);
            return `<button type="button" data-day="${day}" class="ic-day ${day === today ? 'today' : ''} ${work[day]?.type || ''}" aria-label="${day} 일정 ${rows.length}건">
                <span class="ic-day-top"><b>${n}</b>${workInfo(day)}${rows.length ? '<small>'+rows.length+'건</small>' : ''}</span>
                ${groups}${flags.length ? '<span class="ic-flags">'+flags.join(' · ')+'</span>' : ''}
            </button>`;
        }).join('') + '</div></div>';
    }
    function rowTable(rows, sortable) {
        const headers = [['date','생산일'],['workplace','작업장'],['name','상품 / 코드'],['status','상태'],['plan','계획'],['actual','실적'],['line','라인']];
        const label = ([key,title]) => sortable ? `<button type="button" data-sort="${key}">${title}${sort === key ? reverse ? ' ↓' : ' ↑' : ''}</button>` : title;
        const list = [...rows];
        if (sortable) list.sort((a,b) => (reverse ? -1 : 1) * (['plan','actual'].includes(sort)
            ? (a.unit.localeCompare(b.unit) || a[sort]-b[sort]) : String(a[sort]).localeCompare(String(b[sort]),'ko',{numeric:true})));
        return `<table class="ic-list"><thead><tr>${headers.map(h => '<th>'+label(h)+'</th>').join('')}</tr></thead>
        <tbody>${list.map(e => `<tr>
            <td data-label="생산일">${sortable ? '<button type="button" data-day="'+e.date+'">'+e.date+'</button>' : e.date}</td>
            <td data-label="작업장"><span class="${siteClass(e.workplace)}">${esc(e.workplace)}</span></td>
            <td class="ic-product">${e.id ? '<a href="/production/'+e.id+'">'+esc(e.name)+' ↗</a>' : esc(e.name)}
                <small>${esc(e.category)} · ${esc(e.code || '코드 없음')} · ${e.id ? 'PROD-'+e.id : '일정 '+e.schedule}${Object.hasOwn(sources,e.source) ? ' · '+sources[e.source] : ''}</small>
                ${e.note ? '<small class="ic-memo">'+esc(e.note)+'</small>' : ''}</td>
            <td data-label="상태"><span class="ic-badge ${stateClass(e.status)}">${esc(e.status)}</span>
                ${late(e) ? '<small class="ic-warn">기한 경과</small>' : ''}</td>
            <td data-label="계획">${value(e,'plan')}</td><td data-label="실적">${value(e,'actual')}</td>
            <td data-label="라인">${esc(e.line || '–')}</td>
        </tr>`).join('')}</tbody></table>`;
    }
    function analysisView() {
        const selected = byUnit(filtered,unit);
        const total = sum(selected,'actual');
        function comparison(title,field) {
            const keys = [...new Set(selected.map(e => e[field]))];
            const items = keys.map(key => {
                const group = selected.filter(e => e[field] === key);
                return {key, plan:sum(group,'plan'), actual:sum(group,'actual'), rate:rate(group), n:group.length};
            }).sort((a,b) => b.actual-a.actual || b.plan-a.plan);
            return `<section><h3>${title} <small>· ${unit}</small></h3>
                <div class="ic-compare"><span>구분</span><span>계획</span><span>실적</span><span>달성률</span></div>
                ${items.map(item => `<div class="ic-compare"><span>${esc(item.key)}<small>${item.n}건</small></span>
                    <span>${fmt(item.plan)}</span><strong>${fmt(item.actual)}</strong><span>${item.rate}</span></div>`).join('')}
                </section>`;
        }
        const groups = new Map();
        for (const row of selected) {
            const key = row.code || row.name;
            if (!groups.has(key)) groups.set(key,[]);
            groups.get(key).push(row);
        }
        return `<div class="ic-analysis">${comparison('작업장별','workplace')}${comparison('상품 분류별','category')}</div>
            <section class="ic-ranking"><h3>상품별 생산 비중 <small>· 완료 실적 기준</small></h3>` +
            [...groups.values()].sort((a,b) => sum(b,'actual') - sum(a,'actual')).map(group => {
                const e = group[0], amount = sum(group,'actual');
                return `<div class="ic-rank"><span>${esc(e.name)} <small>${esc(e.code)}</small></span>
                    <span><i style="width:${total ? amount * 100 / total : 0}%"></i></span>
                    <b>${fmt(amount)} ${unit}</b><span>${pct(amount,total)}</span></div>`;
            }).join('') + '</section>';
    }
    function render() {
        const terms = $('Search').value.trim().split(/\s+/).map(norm);
        siteNames = workplaces.filter(w => !filters.site.size || filters.site.has(w));
        filtered = events.filter(e => siteNames.includes(e.workplace) &&
            (!filters.state.size || filters.state.has(e.status)) &&
            (!filters.category.size || filters.category.has(e.category)) &&
            (!overdue || late(e)) &&
            terms.every(t => norm([e.name,e.code,e.id ? 'PROD-'+e.id : ''].join(' ')).includes(t)));
        if (filtered.length && !filtered.some(e => e.unit === unit)) unit = filtered[0].unit;
        renderFilters();
        root.querySelectorAll('[data-unit]').forEach(b => b.disabled = !filtered.some(e => e.unit === b.dataset.unit));
        metrics();
        graphs();
        $('Heading').innerHTML = `<h2>${views[view]} <small>${view === 'analysis' ? byUnit(filtered,unit).length : filtered.length}건</small></h2>` +
            (view === 'calendar' ? `<small>${expanded ? '✓ 완료 실적 · ◐ 진행 중 / ○ 예정은 계획량' : '완료 / 전체 건수 · 날짜를 눌러 상세 보기'}</small>
            <button type="button" data-expand aria-pressed="${expanded}">${expanded ? '요약 보기' : '상품 펼치기'}</button>
            <div class="ic-scale"><button type="button" data-zoom="-10" aria-label="축소">−</button><button type="button" data-zoom="0">${scale}%</button><button type="button" data-zoom="10" aria-label="확대">＋</button></div>`
            : view === 'analysis' ? '<small>선택 단위 기준 · 달성률 = 완료 실적 ÷ 생산 계획</small>'
            : '<small>상품명으로 생산 상세 보기</small>');
        if (view === 'calendar') $('Heading').insertAdjacentHTML('beforeend', '<span class="ic-mobile-hint">날짜로 상세 보기 · 주황색 점은 진행 중, 기한 경과 또는 메모</span>');
        const empty = '<p class="ic-empty">조건에 맞는 일정이 없습니다. <button type="button" data-reset>필터 초기화</button></p>';
        $('Body').innerHTML = (filtered.length ? '' : empty) + (view === 'calendar' ? calendarView() :
            !filtered.length ? '' : view === 'list' ? rowTable(filtered,true) : analysisView());
        syncUrl();
    }
    function openDay(day) {
        const rows = onDate(day);
        const memos = dayNotes(day);
        $('DayTitle').textContent = day + ' · 생산 일정 ' + rows.length + '건';
        $('DayContent').innerHTML = `<div class="ic-daily">${workInfo(day)}
            ${esc(work[day]?.holiday_caption || '')}
            ${units.map(u => {
                const group = byUnit(rows,u);
                return group.length ? '<span>계획 '+fmt(sum(group,'plan'))+' / 실적 '+fmt(sum(group,'actual'))+' '+u+'</span>' : '';
            }).join('')}</div>` +
            (work[day]?.note ? `<details><summary>근무일 메모</summary><p>${esc(work[day].note)}</p></details>` : '') +
            memos.map(n => {
                const content = (n.content || '').trim();
                const body = content.startsWith(n.title + '\n') ? content.slice(n.title.length).trim() : content;
                return `<article><b>${esc(n.workplace)} · ${esc(n.title)}</b>${body && body !== n.title ? '<p>'+esc(body)+'</p>' : ''}</article>`;
            }).join('') +
            (rows.length ? rowTable(rows,false) : '<p class="ic-empty">해당 날짜에 조회된 생산 일정이 없습니다.</p>');
        $('Day').showModal();
        $('Day').scrollTop = 0;
    }
    root.addEventListener('click', event => {
        const b = event.target.closest('button');
        if (!b) return;
        const d = b.dataset;
        if (b.id === 'icClose') return $('Day').close();
        if (d.day) return openDay(d.day);
        if ('month' in d) return changeMonth(d.month);
        if (d.filter) {
            const set = filters[d.filter];
            if (!d.key) set.clear();
            else if (set.has(d.key)) set.delete(d.key);
            else set.add(d.key);
            if (d.filter === 'state') overdue = false;
        } else if (d.view) view = d.view;
        else if (d.unit) unit = d.unit;
        else if ('expand' in d) expanded = !expanded;
        else if ('late' in d) {
            overdue = !overdue;
            if (overdue) view = 'list';
        } else if (d.sort) {
            reverse = sort === d.sort && !reverse;
            sort = d.sort;
        } else if (d.zoom) {
            scale = d.zoom === '0' ? 100 : Math.max(80,Math.min(150,scale+Number(d.zoom)));
            preference('integrated-calendar-zoom',String(scale));
        } else if (b.id === 'icCollapse') {
            collapsed = !collapsed;
            preference('ic-graphs',collapsed ? 'closed' : 'open');
        } else if (b.id === 'icReset' || 'reset' in d) {
            Object.values(filters).forEach(s => s.clear());
            $('Search').value = '';
            overdue = false;
            unit = units[0];
            $('Categories').open = false;
        } else return;
        render();
    });
    $('Month').onchange = event => {
        if (event.target.value) changeMonth(event.target.value);
        else event.target.value = month;
    };
    $('Search').oninput = render;
    document.addEventListener('click',event => {
        if (!$('Categories').contains(event.target) && !event.target.closest('[data-filter="category"]')) $('Categories').open = false;
    });
    render();
})();
