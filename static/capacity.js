// The schedule page provides escapeHtml and normalizeReqUnit.
(() => {
    const el = id => document.getElementById('cap' + id);
    const products = Array.from(el('Products').children);
    const normalize = text => text.normalize('NFKC').toLowerCase().replace(/\s+/g, '');
    const searchKeys = products.map(button => normalize(button.dataset.category + button.textContent));
    const integer = new Intl.NumberFormat('ko-KR', {maximumFractionDigits: 0});
    const decimal = new Intl.NumberFormat('ko-KR', {maximumFractionDigits: 1});
    function quantity(value, item) {
        const raw = item.group_key === 'raw';
        const unit = escapeHtml(normalizeReqUnit(item.unit));
        const text = (raw ? integer : decimal).format(value);
        // A small nonzero requirement or shortage should never read as zero.
        if (value > 0 && text === '0') return (raw ? '1' : '0.1') + ' ' + unit + ' 미만';
        return text + ' ' + unit;
    }
    function perBox(item) {
        const exact = item.per_box_qty + ' ' + normalizeReqUnit(item.unit);
        return `<span title="박스당 ${escapeHtml(exact)}">박스당 ${quantity(item.per_box_qty, item)}</span>`;
    }
    let category = '';
    let request;
    let items = [];
    let basis = null;
    let onlyShort = false;

    // Keep category order consistent with the product list, including new categories.
    const groups = new Map();
    for (const product of products) {
        const name = product.dataset.category;
        if (!groups.has(name)) {
            const section = document.createElement('section');
            section.dataset.category = name;
            const heading = document.createElement('h4');
            heading.textContent = name;
            heading.id = 'capGroup' + groups.size;
            section.setAttribute('aria-labelledby', heading.id);
            const count = document.createElement('span');
            heading.append(count);
            const grid = document.createElement('div');
            grid.className = 'cap-product-grid';
            section.append(heading, grid);
            el('Products').append(section);
            groups.set(name, {section, grid, count});
        }
        groups.get(name).grid.append(product);
    }

    for (const name of ['', ...groups.keys()]) {
        const button = document.createElement('button');
        button.type = 'button';
        button.textContent = name || '전체';
        button.append(document.createElement('span'));
        button.dataset.category = name;
        button.onclick = () => { category = name; filterProducts(); };
        el('Categories').append(button);
    }

    function filterProducts() {
        const words = el('Search').value.trim().split(/\s+/).map(normalize);
        const counts = new Map([['', 0]]);
        products.forEach((button, i) => {
            const name = button.dataset.category;
            const match = words.every(word => searchKeys[i].includes(word));
            if (match) {
                counts.set(name, (counts.get(name) || 0) + 1);
                counts.set('', counts.get('') + 1);
            }
            button.hidden = !match || Boolean(category && name !== category);
        });
        for (const [name, group] of groups) {
            group.section.hidden = !counts.has(name) || Boolean(category && name !== category);
            group.count.textContent = (counts.get(name) || 0) + '개';
        }
        for (const button of el('Categories').children) {
            const name = button.dataset.category;
            button.firstElementChild.textContent = counts.get(name) || 0;
            button.setAttribute('aria-pressed', String(name === category));
        }
        const count = counts.get(category) || 0;
        el('Count').textContent = `총 ${count}개`;
        el('Empty').hidden = count !== 0;
    }
    el('Search').oninput = filterProducts;
    el('Search').onkeydown = event => {
        if (event.isComposing) return;
        const first = el('Products').querySelector('button:not([hidden])');
        if (event.key === 'Enter') first?.click();
        if (event.key === 'ArrowDown' && first) {
            event.preventDefault();
            first.focus();
        }
        if (event.key === 'Escape' && !el('Selected').hidden) showPicker(false);
    };
    function showPicker(open) {
        el('Picker').hidden = !open;
        if (items.length) el('Workspace').hidden = open;
        el('Change').setAttribute('aria-expanded', String(open));
        el('Change').textContent = open ? '닫기' : '상품 변경';
        if (open) {
            category = '';
            el('Search').value = '';
            filterProducts();
            el('Search').focus();
        }
    }
    el('Change').onclick = () => showPicker(el('Picker').hidden);
    function clearCalculation() {
        request?.abort();
        items = [];
        basis = null;
        onlyShort = false;
        el('Workspace').hidden = true;
        el('Entry').hidden = true;
        // Keep the shared input panel when rebuilding the material list.
        el('Workspace').firstElementChild.append(el('Entry'));
        el('Choices').replaceChildren();
        el('Results').replaceChildren();
        el('Summary').replaceChildren();
        el('Message').textContent = '';
    }
    el('Reset').onclick = () => {
        clearCalculation();
        el('Selected').hidden = true;
        products.forEach(button => button.removeAttribute('aria-current'));
        showPicker(true);
    };
    el('Products').onclick = async event => {
        const button = event.target.closest('button[data-id]');
        if (!button) return;
        clearCalculation();
        products.forEach(item => item.removeAttribute('aria-current'));
        button.setAttribute('aria-current', 'true');
        el('ProductName').textContent = button.querySelector('strong').textContent;
        el('ProductMeta').textContent = button.dataset.category + ' · ' + button.querySelector('code').textContent;
        el('Selected').hidden = false;
        showPicker(false);
        if (el('Selected').getBoundingClientRect().top < 140) {
            el('Selected').scrollIntoView({block: 'start'});
        }
        el('Message').textContent = '자재 목록과 재고를 확인하고 있습니다…';
        request = new AbortController();
        const {signal} = request;
        try {
            const response = await fetch('/schedules/material-capacity-bom?product_id=' + button.dataset.id,
                {signal, cache: 'no-store'});
            const data = await response.json();
            if (signal.aborted) return;
            if (!response.ok || !data.ok) throw new Error('BOM');
            items = data.items;
            if (!items.length) {
                el('Message').textContent = '이 상품에 등록된 자재가 없습니다. 다른 상품을 선택해 주세요.';
                return;
            }
            el('Message').textContent = '';
            renderChoices();
            el('Workspace').hidden = !el('Picker').hidden;
            update();
        } catch (error) {
            if (!signal.aborted) el('Message').textContent = '자재 정보를 가져오지 못했습니다. 상품 변경에서 다시 선택해 주세요.';
        }
    };

    function renderChoices() {
        let html = `<label class="cap-choice cap-direct">
            <input type="checkbox" value="boxes"><strong>생산 박스 수 직접 입력</strong>
        </label>`;
        let group = '';
        items.forEach((item, i) => {
            if (group !== item.group_key) {
                group = item.group_key;
                html += `<h5>${escapeHtml(item.group_label)}</h5>`;
            }
            html += `<label class="cap-choice">
                <input type="checkbox" value="${i}">
                <span><strong>${escapeHtml(item.name)}</strong>
                <small>${escapeHtml(item.code)} · ${perBox(item)}</small></span>
                <span class="cap-stock"><small>현재고</small>${quantity(item.stock, item)}</span>
            </label>`;
        });
        el('Choices').innerHTML = html;
    }
    el('Choices').onchange = ({target}) => {
        if (!target.matches('.cap-choice input')) return;
        for (const input of el('Choices').querySelectorAll('.cap-choice input:checked')) {
            if (input !== target) input.checked = false;
        }
        basis = target.checked ? target.value : null;
        const item = items[basis];
        const entry = el('Entry');
        entry.hidden = basis === null;
        el('Qty').value = '';
        el('YieldOn').checked = false;
        el('Yield').value = '';
        el('Yield').hidden = true;
        el('YieldArea').hidden = item?.group_key !== 'raw';
        el('QtyLabel').textContent = item ? '사용 가능 수량' : '목표 박스 수';
        el('Unit').textContent = item ? normalizeReqUnit(item.unit) : 'BOX';
        if (!entry.hidden) {
            target.closest('label').after(entry);
            el('Qty').focus();
        }
        onlyShort = false;
        update();
    };
    el('YieldOn').onchange = () => {
        el('Yield').hidden = !el('YieldOn').checked;
        if (!el('Yield').hidden) el('Yield').focus();
        update();
    };
    el('Entry').oninput = event => {
        if (event.target.type === 'number') update();
    };
    el('ShortOnly').onclick = () => { onlyShort = !onlyShort; update(); };
    el('Jump').onclick = () => {
        el('Output').focus({preventScroll: true});
        el('Output').scrollIntoView({block: 'start'});
    };
    el('Back').onclick = () => {
        const selected = el('Choices').querySelector('input:checked') || el('Choices').querySelector('input');
        selected.focus({preventScroll: true});
        selected.closest('label').scrollIntoView({block: 'center'});
    };
    el('Entry').onkeydown = event => {
        if (event.key === 'Enter' && event.target.type === 'number') el('Jump').click();
    };

    function update() {
        const item = items[basis];
        const direct = basis === 'boxes';
        const qty = el('Qty').valueAsNumber;
        const useYield = item?.group_key === 'raw' && el('YieldOn').checked;
        const rate = useYield ? el('Yield').valueAsNumber : 100;
        const rawBoxes = direct ? qty : qty * (rate / 100) / item?.per_box_qty;
        // Keep the existing two-decimal BOM calculation independent of display rounding.
        const scaled = rawBoxes * 100;
        const boxes = Math.floor(scaled + Math.abs(scaled) * Number.EPSILON) / 100;
        const valid = basis !== null && qty > 0 && rate > 0 && rate <= 100 && Number.isFinite(boxes);
        const belowOne = boxes > 0 && boxes < 1;
        const boxText = belowOne ? '1' : integer.format(boxes);
        const boxUnit = belowOne ? 'BOX 미만' : 'BOX';
        const rows = items.map(part => {
            const need = part.per_box_qty * boxes;
            const delta = part.stock - need;
            return {part, need, delta, short: valid && delta < -0.000001};
        });
        const count = rows.filter(row => row.short).length;
        if (!count) onlyShort = false;
        el('ShortOnly').disabled = !count;
        el('ShortOnly').setAttribute('aria-pressed', String(onlyShort));
        el('ShortOnly').textContent = onlyShort ? '전체 보기' : '부족만 보기';
        el('Jump').disabled = !valid;
        let note = '계산 기준을 선택하세요.';
        if (basis !== null) note = '0보다 큰 수량을 입력하세요.';
        if (useYield && !(rate > 0 && rate <= 100)) note = '수율을 0% 초과 100% 이하로 입력하세요.';
        el('Jump').textContent = valid ? `${boxText} ${boxUnit} · 필요 자재 보기 ↓` : note;
        if (valid) note = direct ? '직접 입력한 박스 수 기준' :
            `${escapeHtml(item.name)} ${quantity(qty, item)} 기준${useYield ? ' · 수율 ' + decimal.format(rate) + '%' : ''}`;
        el('Summary').innerHTML = `<strong>${direct ? '목표 박스 수' : '생산 가능 박스 수'}</strong>
            <div>${valid && boxes >= 1 && !Number.isInteger(boxes) ? '약 ' : ''}<b>${valid ? boxText : '—'}</b> ${boxUnit}</div>
            <span>${note}</span>
            ${valid ? `<div class="cap-verdict ${count ? 'is-short' : ''}">${boxes === 0 ? '입력한 수량으로는 한 박스를 만들 수 없습니다' : count ? '현재고 부족 ' + count + '개 품목' : '모든 자재의 현재고가 충분합니다'}</div>` : ''}`;
        el('Total').textContent = (onlyShort ? count : items.length) + '개';
        el('Results').innerHTML = rows.filter(row => !onlyShort || row.short).map(({part, need, delta, short}) =>
            `<div class="cap-row ${short ? 'is-short' : ''}">
                <div><strong>${escapeHtml(part.name)}</strong>
                    <small>${escapeHtml(part.category || part.group_label)} · ${escapeHtml(part.code)} · ${perBox(part)}</small></div>
                <div><small>필요 수량</small><b>${valid ? quantity(need, part) : '—'}</b></div>
                <div><small>현재고 ${quantity(part.stock, part)}</small>
                    <strong>${valid ? (short ? '추가 필요 ' : '여유 ') + quantity(Math.abs(delta), part) : '—'}</strong></div>
            </div>`
        ).join('');
    }
    filterProducts();
})();
