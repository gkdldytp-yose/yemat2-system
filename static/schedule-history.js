(() => {
    const dialog = document.getElementById('statsDetailModal');
    const get = id => document.getElementById(id);
    const sh = key => get('sh-'+key);
    const detail = key => get('statsDetail'+key);
    const products = JSON.parse(sh('products').textContent);
    const search = detail('ProductSearch'), choices = detail('ProductResults');
    const start = detail('DateFrom'), end = detail('DateTo'), content = detail('Content');
    const {start:first,end:last} = dialog.dataset;
    const num = value => Number(value).toLocaleString('ko-KR',{maximumFractionDigits:4});
    const esc = escapeHtml;
    let selected, rows, request, filtered;
    const matches = (query, text) => query.trim().toLowerCase().split(/[\s,]+/).every(word =>
        text.toLowerCase().replace(/\s/g,'').includes(word));

    function list() {
        filtered = products.filter(p=>matches(search.value,p.name+' '+p.code));
        filtered.sort((a,b)=> (sh('order').value==='recent' &&
            b.latest_production_date.localeCompare(a.latest_production_date)) || a.name.localeCompare(b.name,'ko'));
        sh('count').textContent = '상품 '+filtered.length+'개';
        choices.innerHTML = filtered.map(p=>`<button data-id="${p.id}">
            <span>${esc(p.name)}<small>${esc(p.code)}</small></span>
            <small>최근 생산　${esc(p.latest_production_date || '–')}</small><b>›</b></button>`).join('') ||
            '<p>일치하는 상품이 없습니다.</p>';
        choices.scrollTop=0;
    }

    function mode(picking) {
        request?.abort();
        dialog.querySelector('.sh-frame').scrollTop=0;
        sh('picker').hidden = choices.hidden = !picking;
        sh('selection').hidden = content.hidden = sh('apply').hidden = picking;
        sh('tools').hidden = true;
        sh('back').hidden = !selected;
        dialog.querySelector('[data-period=latest]').hidden = picking || !selected?.latest_production_date;
        if (picking) {
            search.value='';
            list();
            search.focus();
        } else {
            detail('ProductName').textContent = selected.name;
            if (selected.code) {
                const code=document.createElement('small');
                code.textContent=selected.code;
                detail('ProductName').append(code);
            }
            sh('change').focus();
            load();
        }
    }
    function open(id, name, day) {
        selected = id ? products.find(p=>p.id===Number(id)) || {id,name} : null;
        start.value=day||first;
        end.value=day||last;
        sh('query').value='';
        sh('sort').value='desc';
        dialog.showModal();
        mode(!id);
    }
    window.openStatsSearchModal = () => open();
    window.openStatsDetailModal = open;
    window.closeStatsDetailModal = () => dialog.close();
    sh('close').onclick=window.closeStatsDetailModal;
    dialog.addEventListener('close',()=>request?.abort());
    dialog.addEventListener('click',event=>{
        if(event.target===dialog) dialog.close();
    });
    sh('change').onclick=()=>mode(true);
    sh('back').onclick=()=>mode(false);
    search.oninput=sh('order').onchange=list;
    search.onkeydown=e=>{
        if(e.isComposing) return;
        if(e.key==='ArrowDown') choices.querySelector('button')?.focus();
        if(e.key==='Enter' && filtered.length===1) choices.querySelector('button')?.click();
    };
    choices.onclick=e=>{
        const btn=e.target.closest('button');
        if(!btn) return;
        selected=products.find(p=>p.id===Number(btn.dataset.id));
        sh('query').value='';
        mode(false);
    };
    function show(message) {
        sh('tools').hidden=true;
        content.innerHTML=`<p role="status">${esc(message)}</p>`;
    }
    async function load() {
        request?.abort();
        if (!start.value || !end.value) return show('시작일과 종료일을 입력해 주세요.');
        if (start.value>end.value) return show('시작일이 종료일보다 늦습니다. 기간을 확인해 주세요.');
        show('생산 이력을 불러오는 중입니다.');
        const params=new URLSearchParams({product_id:selected.id, workplace:CURRENT_SCHEDULE_WORKPLACE,
            date_from:start.value,date_to:end.value});
        request=new AbortController();
        const {signal}=request;
        try {
            const response=await fetch('/schedules/stats-product-data?'+params,{signal});
            const payload=await response.json();
            if(signal.aborted) return;
            if(!response.ok || !payload.ok) return show(payload.message || '조회에 실패했습니다.');
            rows=payload.rows;
            if(!rows.length) return show('이 기간에 완료된 생산 이력이 없습니다.' +
                (selected.latest_production_date?' 최근 생산일은 '+selected.latest_production_date+'입니다.':''));
            sh('tools').hidden=false;
            render();
        } catch(error) {
            if(!signal.aborted) show('이력을 가져오지 못했습니다. 다시 조회해 주세요.');
        }
    }
    sh('apply').onclick=load;
    for (const input of [start,end]) {
        input.oninput=()=>{
            if (!content.hidden) {
                request?.abort();
                show('변경한 기간으로 조회해 주세요.');
            }
        };
        input.onkeydown=e=>{if(e.key==='Enter' && !content.hidden) load();};
    }
    dialog.querySelectorAll('[data-period]').forEach(button=>button.onclick=()=>{
        const period=button.dataset.period;
        const date=period==='latest'?selected.latest_production_date:first;
        const [year,month]=date.split('-').map(Number);
        const iso=(m,d)=>new Date(Date.UTC(year,m,d)).toISOString().slice(0,10);
        start.value=iso(month-(period==='quarter'?3:1),1);
        end.value=iso(month,0);
        if(!content.hidden) load();
    });

    function render() {
        const result=rows.filter(r=>matches(sh('query').value,
            [r.production_no,r.production_date,r.raw_material_name,r.car_number,r.expiry_date].join(' ')));
        const sort=sh('sort').value;
        if(sort==='asc') result.reverse();
        if(sort==='qty') result.sort((a,b)=>a.unit.localeCompare(b.unit)||b.production_boxes-a.production_boxes);
        if(sort==='yield') result.sort((a,b)=>(b.yield_rate??-1)-(a.yield_rate??-1));
        const totals=new Map();
        result.forEach(r=>totals.set(r.unit,(totals.get(r.unit)||0)+r.production_boxes));
        detail('Count').textContent=`${result.length} / ${rows.length}건`;
        detail('Boxes').textContent=Array.from(totals,([u,n])=>num(n)+' '+u).join(' · ');
        const heads=['생산일','생산번호','생산량','작업시간','원초명','자호','수율','소비기한','생산일지'];
        content.innerHTML=result.length ? `<table><thead><tr>${heads.map(h=>'<th>'+h+'</th>').join('')}</tr></thead>
            <tbody>${result.map(r=>{
                const cells=[esc(r.production_date),
                    `<a href="/production/${Number(r.production_id)}" target="_blank" rel="noopener">${esc(r.production_no)} ↗</a>`,
                    `<b>${num(r.production_boxes)} ${esc(r.unit)}</b>`,esc(r.work_time),
                    esc(r.raw_material_name),esc(r.car_number),
                    r.yield_rate==null?'–':`<strong>${num(r.yield_rate)}%</strong>`,esc(r.expiry_date),
                    `<a href="${esc(r.journal_url)}" target="_blank" rel="noopener" aria-label="${esc(r.production_no)} 일지 미리보기">미리보기</a>`];
                return '<tr>'+cells.map((cell,i)=>`<td data-label="${heads[i]}">${cell}</td>`).join('')+'</tr>';
            }).join('')}</tbody></table>` : '<p>검색 조건에 맞는 이력이 없습니다.</p>';
        content.scrollTop=0;
    }
    sh('query').oninput=sh('sort').onchange=render;
    sh('reset').onclick=()=>{
        sh('query').value='';
        sh('sort').value='desc';
        render();
        sh('query').focus();
    };
})();
