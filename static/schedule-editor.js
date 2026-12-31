(() => {
    const dialog = document.getElementById('scheduleEditor');
    const form = dialog.querySelector('form');
    const context = document.getElementById('detailScheduleData');
    const detail = context ? JSON.parse(context.textContent) : null;
    const catalog = detail ? detail.products : allProducts;
    const entries = detail ? [detail.row] : schedules;
    let usageChanged = false;
    if (detail) {
        const usage = document.getElementById('productionUsageForm');
        for (const event of ['input','change']) {
            usage?.addEventListener(event, () => { usageChanged = true; });
        }
        document.getElementById('editProductionPlan').onclick = () => open(detail.row.scheduled_date,detail.row);
    }
    const el = key => document.getElementById('se-' + key);
    const lines = [...el('lines').querySelectorAll('input')];
    const pad = n => String(n).padStart(2, '0');
    const normalize = text => text.toLowerCase().replace(/\s/g,'');
    let row, product, month, dates, saving = false;
    function button(text, click) {
        const b = document.createElement('button');
        b.type = 'button';
        b.textContent = text;
        b.onclick = click;
        return b;
    }
    function total() {
        const count = dates.size;
        const qty = Number(el('qty').value);
        el('unit').textContent = product?.unit || '박스';
        el('total').textContent = count + '일 선택' + (count && qty > 0 ?
            ' · 총 ' + (count * qty).toLocaleString('ko-KR') + el('unit').textContent : '');
        el('error').textContent = '';
    }
    function products() {
        const query = normalize(el('search').value);
        const matches = catalog.filter(p => normalize([p.name,p.code,p.category].join(' ')).includes(query));
        el('count').textContent = el('picker').hidden ? '' : matches.length + '개';
        el('product').textContent = product ? [product.name,product.code].filter(Boolean).join(' · ') : '아래 목록에서 상품을 선택해 주세요';
        el('items').replaceChildren();
        if (!matches.length) el('items').textContent = '검색 결과가 없습니다.';
        for (const p of matches) {
            const b = button(p.name, () => {
                product = p;
                el('product').textContent = [p.name,p.code].filter(Boolean).join(' · ');
                for (const item of el('items').children) item.setAttribute('aria-pressed',item === b);
                total();
            });
            b.setAttribute('aria-pressed',product?.id === p.id);
            const meta = document.createElement('small');
            meta.textContent = [p.code,p.category].filter(Boolean).join(' · ');
            b.append(meta);
            el('items').append(b);
        }
        el('items').scrollTop = 0;
    }
    function calendar() {
        const year = month.getFullYear(), m = month.getMonth();
        el('month').textContent = year + '년 ' + (m + 1) + '월';
        const days = el('days');
        days.replaceChildren();
        for (const weekday of '일월화수목금토') {
            const label = document.createElement('small');
            label.textContent = weekday;
            days.append(label);
        }
        for (let d = 1; d <= new Date(year,m + 1,0).getDate(); d++) {
            const date = [year,pad(m + 1),pad(d)].join('-');
            const b = button(d, () => {
                if (!el('many').checked) dates.clear();
                if (dates.has(date)) dates.delete(date);
                else dates.add(date);
                calendar();
                days.querySelector('[aria-label="' + date + '"]').focus({preventScroll:true});
            });
            if (d === 1) b.style.gridColumnStart = month.getDay() + 1;
            b.setAttribute('aria-label',date);
            b.setAttribute('aria-pressed',dates.has(date));
            days.append(b);
        }
        el('dates').replaceChildren();
        for (const date of [...dates].sort()) {
            if (!el('many').checked) el('dates').textContent = date;
            else el('dates').append(button(date + ' ×', () => { dates.delete(date); calendar(); }));
        }
        if (!dates.size) el('dates').textContent = '날짜를 선택해 주세요';
        total();
    }
    function syncLines() {
        lines.forEach(l => l.disabled = el('none').checked);
        el('error').textContent = '';
    }
    function open(date, entry) {
        if ((!detail && !ensureScheduleAdminPermission()) || entry?.is_completed || saving) return;
        form.reset();
        row = entry;
        product = row ? {...catalog.find(p => p.id === row.product_id), id:row.product_id,
            name:row.product_name, unit:row.quantity_unit} : null;
        const linked = row && (row.source !== 'manual' || row.set_schedule_id || row.export_schedule_id);
        const fixed = Boolean(linked || row?.status === '진행중' || row?.actual_boxes);
        el('hint').hidden = !fixed;
        el('hint').textContent = linked ? '수출·세트 연동 일정입니다. 상품, 날짜, 수량은 원본 일정에서 변경해 주세요.' :
            '생산 기록이 있어 상품과 예정일이 고정됩니다.';
        el('picker').hidden = el('calendar').hidden = fixed;
        el('qty').readOnly = Boolean(linked);
        el('multi').hidden = Boolean(row);
        el('delete').hidden = Boolean(detail) || !row;
        el('note').hidden = Boolean(detail);
        el('title').textContent = row ? '스케줄 수정' : '스케줄 추가';
        el('save').textContent = row ? '변경 저장' : '일정 등록';
        dates = new Set(date ? [date] : []);
        month = date ? new Date(date + 'T00:00:00') : new Date(currentYear,currentMonth - 1,1);
        month.setDate(1);
        el('qty').value = row?.planned_boxes ?? '';
        el('memo').value = row?.note || '';
        el('none').checked = !!row?.line_usage_disabled;
        const selected = (row?.line || '').split(',').map(x => x.trim());
        lines.forEach(l => l.checked = selected.includes(l.value));
        syncLines();
        products();
        calendar();
        dialog.showModal();
        dialog.querySelector('.se-body').scrollTop = 0;
        (fixed ? el('memo') : el('search')).focus({preventScroll:true});
    }
    if (!detail) window.openAddModal = date => open(date,null);
    window.openScheduleEditor = id => {
        const entry = entries.find(item => item.id === id);
        if (entry) open(entry.scheduled_date,entry);
    };
    el('prev').onclick = () => { month.setMonth(month.getMonth()-1); calendar(); };
    el('next').onclick = () => { month.setMonth(month.getMonth()+1); calendar(); };
    el('many').onchange = () => {
        if (!el('many').checked && dates.size > 1) dates = new Set([[...dates][0]]);
        calendar();
    };
    el('none').onchange = syncLines;
    el('search').oninput = products;
    el('qty').oninput = total;
    el('search').onkeydown = event => {
        if (event.key !== 'Enter' || event.isComposing) return;
        event.preventDefault();
        el('items').firstElementChild?.click();
    };
    el('close').onclick = el('cancel').onclick = () => { if (!saving) dialog.close(); };
    dialog.oncancel = event => { if (saving) event.preventDefault(); };
    el('note').onclick = () => openSpecialNoteModalFromScheduleModal([...dates]);
    async function submit(remove) {
        if (saving || row?.is_completed) return;
        const error = el('error');
        if (remove) {
            if (!row || !confirm(row.scheduled_date + ' · ' + row.product_name +
                (row.source === 'manual' ? ' 일정을 삭제할까요?' : ' 일정을 삭제하고 연동 일정에서 이 날짜를 제외할까요?'))) return;
        } else {
            if (!product) return error.textContent = '상품을 선택해 주세요.';
            if (!dates.size) return error.textContent = '예정일을 선택해 주세요.';
            if (!el('none').checked && !lines.some(l => l.checked)) return error.textContent = '라인 또는 사용 안 함을 선택해 주세요.';
        }
        if (detail && usageChanged && !confirm('계획을 저장하면 상세 화면이 새로고침되어 저장하지 않은 생산 입력 내용이 사라집니다. 계속할까요?')) return;
        const data = new FormData(form);
        if (row) data.set('original',JSON.stringify(row));
        if (product) data.set('product_id',product.id);
        dates.forEach(date => data.append('scheduled_dates',date));
        const path = remove ? 'delete/' + row.id : row ? 'update/' + row.id : 'add';
        saving = el('save').disabled = el('delete').disabled = true;
        try {
            const response = await fetch('/schedules/' + path,{method:'POST',body:data,headers:{Accept:'application/json'}});
            const result = await response.json();
            if (!result.ok) throw new Error(result.message);
            if (detail) {
                location.reload();
                return;
            }
            const target = [...dates][0];
            const url = new URL(location.href);
            url.searchParams.set('view','calendar');
            url.searchParams.set('year',target.slice(0,4));
            url.searchParams.set('month',target.slice(5,7));
            url.searchParams.set('focus_date',target);
            if (url.href === location.href) location.reload();
            else location.assign(url);
        } catch (err) {
            error.textContent = err instanceof SyntaxError ? '저장 결과를 확인할 수 없습니다. 새로고침해 주세요.' : err.message;
            saving = el('save').disabled = el('delete').disabled = false;
        }
    }
    el('delete').onclick = () => submit(true);
    form.onsubmit = event => { event.preventDefault(); submit(false); };
})();
