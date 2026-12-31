(() => {
    const root = document.getElementById('statsView');
    const el = id => root.querySelector('#ss-' + id);
    const fmt = n => Number(n || 0).toLocaleString('ko-KR', {maximumFractionDigits: 4});
    const rate = (n, d) => d ? (100 * n / d).toLocaleString('ko-KR',{minimumFractionDigits:1, maximumFractionDigits:1}) + '%' : '–';
    const sum = (rows, key) => rows.reduce((v, r) => v + Number(r[key] || 0), 0);
    const completed = r => r.status === '완료';
    const esc = value => escapeHtml(String(value ?? ''));
    const matches = text => el('search').value.trim().toLowerCase().split(/[\s,]+/).every(word=>text.toLowerCase().replace(/\s/g,'').includes(word));
    let data, unit, units, loading, rows, daily, tab = 'product', selectedDay = '';

    function group(list, key) {
        const map = new Map();
        for (const r of list) {
            const k = key(r);
            if (!map.has(k)) map.set(k, []);
            map.get(k).push(r);
        }
        return Array.from(map.values());
    }
    function totals(list) {
        return {count:list.length, done:list.filter(completed).length,
            actual:sum(list,'actual'), plan:sum(list,'plan')};
    }
    function metric(label, value, note) {
        return `<div><small>${label}</small><b>${value}</b><small>${note}</small></div>`;
    }
    function sidebar() {
        const block = document.querySelector('#pc-shell .ord-summary-main');
        if (!block) return;
        const panel = document.createElement('section');
        panel.className = 'pc-summary ss-sidebar';
        panel.innerHTML = '<h3>단위별 달성률</h3>' + units.map(u=>{
            const r = totals(data.rows.filter(row=>row.unit===u));
            return `<div><b>${u}</b><em>${rate(r.actual,r.plan)}</em></div>`;
        }).join('');
        block.after(panel);
    }
    function summary() {
        const done = data.rows.filter(completed);
        const raw = data.usage.filter(r => r.material_id == null);
        const input = sum(raw,'used'), finished = sum(raw,'expected');
        el('summary').innerHTML =
            metric('전체 일정 완료', fmt(done.length) + ' / ' + fmt(data.rows.length) + '건',
                '남은 일정 ' + (data.rows.length - done.length) + '건') +
            metric('생산 상품', new Set(done.map(r=>r.product_id)).size + '종',
                '생산일 ' + new Set(done.map(r=>r.date)).size + '일') +
            metric('원초 투입', fmt(input.toFixed(1)) + '속', '전체 단위 합산') +
            metric('완제 환산', fmt(finished.toFixed(1)) + '속', '수율 ' + rate(finished,input) + ' · 완제 ÷ 투입');
    }
    function chart() {
        rows = data.rows.filter(r => r.unit === unit);
        daily = group(rows, r=>r.date).map(list => ({date:list[0].date, ...totals(list)}));
        const monthly = totals(rows);
        el('units').innerHTML = units.map(u => {
            const total = totals(data.rows.filter(r => r.unit === u));
            return `<button data-unit="${esc(u)}" aria-pressed="${u===unit}">${esc(u)} <b>${fmt(total.actual)}</b></button>`;
        }).join('');
        el('chart-title').textContent = `일별 생산량 · ${unit}　 계획 ${fmt(monthly.plan)}　 실적 ${fmt(monthly.actual)}　 달성률 ${rate(monthly.actual,monthly.plan)}`;
        const peak = Math.max(1, ...daily.flatMap(d=>[d.actual,d.plan]));
        const bar = value => `<i style="height:${value ? Math.max(3, value * 100 / peak) : 0}%"></i>`;
        el('chart').innerHTML = Array.from({length:Number(root.dataset.days)}, (_,i)=>{
            const date = root.dataset.month + '-' + String(i+1).padStart(2,'0');
            const day = daily.find(d=>d.date===date);
            const hint = day ? dayHint(day) : date + ' 일정 없음';
            return `<button data-day="${date}" title="${hint}" aria-label="${hint}" ${day?'':'disabled'}>
                <span>${bar(day?.plan)}${bar(day?.actual)}</span>${i+1}</button>`;
        }).join('');
        const best = [...daily].sort((a,b)=>b.actual-a.actual)[0];
        el('info').textContent = (best?.actual ? '최대 실적　' + dayHint(best) : '완료 실적 없음') + '　·　날짜를 선택하면 상품별 내역을 볼 수 있습니다.';
    }
    function dayHint(d) {
        return `${d.date.slice(5).replace('-','/')}　계획 ${fmt(d.plan)} · 실적 ${fmt(d.actual)}${unit} · 완료 ${d.done}/${d.count}건`;
    }
    function table(title, headings, body) {
        el('caption').textContent = title + ' · ' + body.length + '개';
        el('result').innerHTML = body.length ?
            `<table><thead><tr>${headings.map(h=>`<th>${h}</th>`).join('')}</tr></thead>
             <tbody>${body.map(cols=>`<tr>${cols.map(v=>`<td>${v}</td>`).join('')}</tr>`).join('')}</tbody></table>` :
            '<p>해당 조건에 맞는 내역이 없습니다.</p>';
    }
    function comparison() {
        const sites = Object.entries(data.comparison);
        const peaks = units.map(u=>Math.max(1,...sites.map(([,values])=>values[u]?.actual || 0)));
        const body = sites.sort((a,b)=>(b[1][unit]?.actual||0)-(a[1][unit]?.actual||0)).map(([name,values])=>{
            const records = Object.values(values);
            const quantities = units.map((u,i)=>{
                const r = values[u];
                if (!r) return '–';
                return `<b>${fmt(r.actual)}</b> / ${fmt(r.plan)}
                    <div class="ss-track"><div style="width:${r.actual*100/peaks[i]}%"></div></div>
                    <small>${rate(r.actual,r.plan)}</small>`;
            });
            return [esc(name)+(name===data.workplace?' <small>현재</small>':''),
                    sum(records,'done')+' / '+sum(records,'count'), ...quantities];
        });
        table('작업장별 실적 / 계획 · 단위별 달성률', ['작업장','완료 / 전체',...units],body);
    }
    function output() {
        const product = tab === 'product';
        const status = el('status').value;
        const source = rows.filter(r=>(!selectedDay || r.date===selectedDay) && (!status || r.status===status));
        let items;
        if (product) {
            items = group(source,r=>r.product_id).map(list=>({...list[0],...totals(list)}))
                .sort((a,b)=>b.actual-a.actual || b.plan-a.plan);
        } else items = group(source,r=>r.date).map(list=>({date:list[0].date,...totals(list)}));
        const peak = Math.max(1, ...items.map(r=>r.actual));
        const body = [];
        items.forEach((r,i)=>{
            let label;
            if (product) {
                if (!matches(r.name + ' ' + r.code)) return;
                const title = r.done && r.product_id ?
                    `<button data-product="${Number(r.product_id)}">${esc(r.name)} ›</button>` : esc(r.name);
                label = `<div class="ss-product"><span>${i+1}</span><div>${title}<small>${esc(r.code)}</small></div></div>`;
            } else label = `<button data-day="${r.date}">${r.date} ›</button>`;
            const actual = `<b>${fmt(r.actual)}</b><div class="ss-track"><div style="width:${r.actual*100/peak}%"></div></div>`;
            const diff = r.actual-r.plan;
            body.push([label, r.done+' / '+r.count, fmt(r.plan),actual,
                (diff>0?'+':'')+fmt(diff), rate(r.actual,r.plan)]);
        });
        const title = product?'상품별 실적 순위':'일자별 실적';
        table(title+' ('+unit+')', [product?'상품명 / 코드':'일자','완료 / 일정','계획','실적','실적 − 계획','달성률'], body);
    }
    function usage() {
        const raw = tab === 'raw';
        const list = data.usage.filter(r=>(r.material_id==null)===raw);
        const body = group(list, r=> raw ? JSON.stringify([r.raw_material_id,r.code,r.name,r.lot,r.received]) : r.material_id)
            .map(group=>({...group[0], count:new Set(group.map(r=>r.id)).size,
                used:sum(group,'used'), expected:sum(group,'expected')}))
            .filter(r=>matches([r.name,r.code,r.lot,r.category,r.received].join(' ')))
            .sort((a,b)=>String(a.unit||'').localeCompare(String(b.unit||'')) || b.used-a.used)
            .map(r=>[esc(r.name||'미등록') + ' <small>'+esc(r.code)+'</small>', esc((raw?r.lot:r.category)||'–') + (raw?' <small>'+esc(r.received)+'</small>':''),
                r.count, fmt(r.used)+esc(raw?'속':r.unit), fmt(r.expected)+esc(raw?'속':r.unit),
                raw?rate(r.expected,r.used):fmt(r.used-r.expected)+esc(r.unit)]);
        table((raw?'원초 투입':'부자재 사용')+' · 전체 완료 일정',
            [raw?'원초명':'부자재명',raw?'자호 / 입고일':'분류','생산 건수','실사용',raw?'완제 환산':'기준량',raw?'수율':'실사용 − 기준'], body);
    }
    function render() {
        const input = el('search');
        el('status').hidden = !['product','date'].includes(tab);
        input.hidden = ['site','date'].includes(tab);
        input.placeholder = {raw:'원초명 · 자호 · 입고일 검색', material:'부자재명 · 코드 · 분류 검색'}[tab] || '상품명 또는 코드 검색';
        root.querySelectorAll('[data-tab]').forEach(b=>b.setAttribute('aria-pressed', b.dataset.tab===tab));
        el('chart').querySelectorAll('button').forEach(b=>b.setAttribute('aria-pressed', b.dataset.day===selectedDay));
        if (['raw','material'].includes(tab)) usage();
        else if (tab === 'site') comparison();
        else output();
        if (selectedDay) el('caption').insertAdjacentHTML('afterbegin',`<button data-tab="product">${selectedDay} ×</button> `);
    }
    root.addEventListener('click', event=>{
        const b = event.target.closest('button');
        if (!b) return;
        const d = b.dataset;
        if (d.product) {
            openStatsDetailModal(d.product, rows.find(r=>r.product_id===Number(d.product)).name, selectedDay);
            return;
        }
        if (d.unit) {
            unit = d.unit;
            if (['raw','material'].includes(tab)) tab='product';
            chart();
        } else if (d.day) tab='product';
        else if (d.tab) tab=d.tab;
        else return;
        const url = new URL(location.href);
        url.searchParams.set('statsTab',tab);
        url.searchParams.set('statsUnit',unit);
        history.replaceState(history.state,'',url);
        selectedDay = d.day && d.day!==selectedDay ? d.day : '';
        el('search').value='';
        if (!d.day || !b.closest('#ss-result')) el('status').value='';
        render();
        if (d.day && el('caption').getBoundingClientRect().top < 80)
            el('caption').scrollIntoView({block:'center'});
    });
    el('status').onchange=render;
    el('search').addEventListener('input',render);
    window.loadScheduleStats = async () => {
        if (loading || data) return;
        loading = true;
        try {
            const response = await fetch('/schedules/statistics?month='+root.dataset.month);
            if (!response.ok) throw new Error();
            data = await response.json();
            units = ['박스','세트','봉','캔','EA'].filter(u=>Object.values(data.comparison).some(site=>site[u]));
            if (!units.length) units.push('박스');
            unit = units.find(u=>data.rows.some(r=>r.unit===u)) || units[0];
            const params = new URLSearchParams(location.search);
            if (units.includes(params.get('statsUnit'))) unit=params.get('statsUnit');
            if (Array.from(el('tabs').children).some(b=>b.dataset.tab===params.get('statsTab')))
                tab=params.get('statsTab');
            sidebar();
            summary();
            chart();
            render();
            el('body').hidden=false;
            el('message').hidden=true;
        } catch(error) {
            data=null;
            el('message').innerHTML='통계를 불러오지 못했습니다. <button>다시 시도</button>';
            el('message').querySelector('button').onclick=window.loadScheduleStats;
            console.error(error);
        } finally { loading=false; }
    };

})();
