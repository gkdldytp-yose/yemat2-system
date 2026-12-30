// One independent draft per request tab. The form retains the existing bulk POST contract.
(() => {
    const esc = escapeHtml;
    const num = value => Number(value).toLocaleString('ko-KR', {maximumFractionDigits: 8});
    const round = value => Number(value.toFixed(8));
    const norm = value => String(value || '').normalize('NFKC').toLowerCase().replace(/\s+/g, '');
    const lotsFor = id => getMaterialLots(id).filter(lot => lot.current_quantity > 0);
    const available = lot => Math.round((Number(lot.current_quantity) + 1e-9) * 10) / 10;
    const stock = id => num(lotsFor(id).reduce((sum, lot) => sum + available(lot), 0));
    const action = (name, text, cls = '') => `<button type="button" data-action="${name}" class="${cls}">${text}</button>`;

    // Carry only the opposite tab's unsent form across the POST redirect, once.
    const drafts = new Map();
    const draftKey = 'yemat-material-request-redirect-';
    function setup(root) {
        const {kind, title} = root.dataset;
        const issue = kind === 'issue';
        const source = issue ? ISSUE_MATERIAL_ROWS : EXPORT_MATERIAL_ROWS;
        const products = REQUEST_PRODUCTS[kind];
        const bom = issue ? ISSUE_BOM_MAP : EXPORT_BOM_MAP;
        const materials = new Map(source.map(item => [String(item.id), item]));
        const find = selector => root.querySelector(selector);
        const form = find('form');
        const rows = find('.mr-rows');
        const browser = find('.mr-browser');
        const search = find('input[type=search]');
        const filters = find('.mr-filters');
        const list = find('.mr-list');
        const preview = find('.mr-bom');
        const review = find('.mr-review');
        const feedback = text => { find('.mr-feedback').textContent = text; };
        const entries = () => Array.from(rows.children);
        const matches = id => entries().filter(row => row.dataset.id === String(id));
        let mode = 'material';
        let category = '';
        let catalog = [];
        let selectedProduct = null;
        let sending = false;

        function setMode(next) {
            mode = next;
            selectedProduct = null;
            category = '';
            search.value = '';
            const label = mode === 'material' ? '부자재' : '상품';
            search.placeholder = label + '명 또는 코드 검색';
            search.setAttribute('aria-label', title + ' ' + label + ' 검색');
            browser.hidden = false;
            preview.hidden = true;
            preview.replaceChildren();
            feedback('');
            for (const button of root.querySelectorAll('[data-mode]')) {
                button.setAttribute('aria-pressed', String(button.dataset.mode === mode));
            }
            catalog = (mode === 'material' ? source : products).map(item => ({
                item, group: item.category?.trim() || '기타',
                key: norm([item.code, item.name, item.category, item.unit].join(' '))
            }));
            const groups = [...new Set(catalog.map(entry => entry.group))];
            filters.innerHTML = ['', ...groups].map(group =>
                `<button type="button" data-filter="${esc(group)}">${esc(group || '전체')}</button>`
            ).join('');
            renderList();
        }

        function renderList() {
            const tokens = search.value.split(/[,\s]+/).map(norm).filter(Boolean);
            const filtered = catalog.filter(entry => (!category || category === entry.group)
                && tokens.every(word => entry.key.includes(word)));
            for (const button of filters.children) {
                button.setAttribute('aria-pressed', String(button.dataset.filter === category));
            }
            find('.mr-meta').textContent = `${mode === 'product' ? '상품' : '부자재'} ${filtered.length}개 · ${mode === 'product' ? '상품을 눌러 자재 확인' : '항목을 눌러 담기'}`;
            list.innerHTML = filtered.map(({item, group}) => {
                const extra = mode === 'product' ? 'BOM 보기 ›' :
                    issue ? item.unit || '' : '잔량 ' + stock(item.id) + ' ' + (item.unit || '');
                return `<button type="button" class="mr-option" data-item="${item.id}">
                    <span><strong>${esc(item.name)}</strong><small>${esc(item.code || '코드 없음')} · ${esc(group)}</small></span>
                    <span class="mr-side">${esc(extra)}<b>${mode === 'product' ? '' : '＋ 담기'}</b></span>
                </button>`;
            }).join('') || '<p class="mr-empty">일치하는 항목이 없습니다. 분류나 검색어를 바꿔 보세요.</p>';
            list.scrollTop = 0;
            syncPicked();
        }

        function syncPicked() {
            const chosen = new Set(entries().map(row => row.dataset.id));
            if (mode === 'material') {
                for (const button of list.querySelectorAll('[data-item]')) {
                    const picked = chosen.has(button.dataset.item);
                    button.classList.toggle('mr-picked', picked);
                    button.querySelector('b').textContent = picked ? '✓ 담김' : '＋ 담기';
                }
            }
            if (selectedProduct) {
                for (const box of preview.querySelectorAll('[data-bom-id]')) {
                    const picked = chosen.has(box.dataset.bomId);
                    if (picked) box.checked = false;
                    box.disabled = picked;
                    box.closest('label').classList.toggle('mr-picked', picked);
                    box.closest('label').querySelector('em').textContent = picked ? '담김' : '';
                }
                syncBom();
            }
        }

        function openProduct(id) {
            selectedProduct = products.find(p => String(p.id) === id);
            const parts = new Map();
            for (const part of bom[id] || []) {
                const key = String(part.material_id);
                if (materials.has(key)) parts.set(key, (parts.get(key) || 0) + Number(part.quantity_per_box));
            }
            browser.hidden = true;
            preview.hidden = false;
            feedback('');
            preview.innerHTML = `<div class="mr-head"><strong>${esc(selectedProduct.name)}</strong>${action('back','상품 변경')}</div>
                ${issue ? '<label class="mr-boxes">생산 박스 수<input type="number" value="1" min="1" step="1" inputmode="numeric"> BOX</label>' :
                    '<p>작업장에 재고가 있는 자재입니다. 담은 후 로트와 수량을 확인하세요.</p>'}
                <div class="mr-head">${action('select','전체 선택','mr-link')}${action('unselect','선택 해제','mr-link')}</div>
                <div class="mr-bom-parts">${Array.from(parts, ([key, factor]) => {
                    const item = materials.get(key);
                    return `<label><input type="checkbox" checked data-bom-id="${key}" data-factor="${factor}">
                        <span>${esc(item.name)}<small>${esc(item.code)} · ${issue ? '박스당 ' + num(factor) : '잔량 ' + stock(key)} ${esc(item.unit)}</small></span>
                        <span><em></em><b></b></span></label>`;
                }).join('')}</div>
                ${issue ? '' : '<label class="mr-full"><input type="checkbox"> 각 자재의 모든 로트를 전량으로 담기</label>'}
                ${action('add-bom','선택 자재 담기','mr-primary')}`;
            syncPicked();
        }
        function syncBom() {
            const boxes = preview.querySelector('.mr-boxes input');
            const valid = !boxes || (boxes.valueAsNumber > 0 && boxes.validity.valid);
            const selected = preview.querySelectorAll('[data-bom-id]:checked');
            for (const box of preview.querySelectorAll('[data-bom-id]')) {
                const item = materials.get(box.dataset.bomId);
                box.closest('label').querySelector('b').textContent = issue && valid && !box.disabled ?
                    num(box.dataset.factor * boxes.valueAsNumber) + ' ' + (item.unit || '') : '';
            }
            const button = preview.querySelector('[data-action=add-bom]');
            button.disabled = !valid || !selected.length;
            button.textContent = valid ? `선택 자재 ${selected.length}개 담기` : '박스 수를 1 이상 정수로 입력하세요';
        }
        function addBom() {
            const count = entries().length;
            const full = preview.querySelector('.mr-full input')?.checked;
            for (const box of preview.querySelectorAll('[data-bom-id]:checked:not(:disabled)')) {
                const item = materials.get(box.dataset.bomId);
                if (matches(item.id).length) continue;
                if (full) {
                    for (const lot of lotsFor(item.id)) addRow(item, {lotId: lot.id, qty: available(lot)});
                } else {
                    const qty = issue ? round(box.dataset.factor * preview.querySelector('.mr-boxes input').valueAsNumber) : '';
                    addRow(item, {qty});
                }
            }
            syncDraft();
            feedback(`${entries().length - count}건을 담았습니다. 요청 목록에서 수량을 확인하세요.`);
        }

        function addRow(item, defaults = {}) {
            const row = document.createElement('article');
            row.className = 'mr-row';
            row.dataset.id = item.id;
            const upper = issue && item.upper_unit && Number(item.upper_unit_qty) > 0;
            const unit = esc(item.unit || '');
            const lots = issue ? [] : lotsFor(item.id);
            const qty = `<label class="mr-field">요청 수량<input type="number" class="mr-qty" inputmode="decimal"
                min="${issue ? '0.00000001' : '0.1'}" step="${issue ? 'any' : '0.1'}" required placeholder="수량"></label>`;
            const issueFields = `<div class="mr-fields">${qty}
                ${upper ? `<label class="mr-field">입력 단위<select class="mr-unit">
                    <option value="1">${unit}</option><option value="${Number(item.upper_unit_qty)}">${esc(item.upper_unit)}</option>
                </select></label>` : `<span class="mr-unit-text">${unit}</span>`}
                <input name="requested_quantity[]" type="hidden">
                <output></output></div>`;
            const exportFields = issue ? '' : `<label class="mr-field">로트 · 입고일 · 잔량
                <select name="material_lot_id[]" required>${lots.map(lot =>
                    `<option value="${lot.id}">${esc(formatLotWithoutMaterialCode(lot.lot, item.code))} · ${esc(lot.receiving_date || '-')} · ${num(available(lot))} ${unit}</option>`
                ).join('')}</select></label>
                <div class="mr-fields">${qty}<span class="mr-unit-text">${unit}</span>${action('all','전량')}</div>
                <div class="mr-reasons"><label class="mr-field">반출 사유
                    <select name="reason[]" required><option value="">사유 선택</option><option>정리</option><option>불량</option><option>기타</option></select>
                </label>${action('copy','빈 항목에 사유 적용','mr-link')}</div>
                <label class="mr-field mr-detail" hidden>상세 사유<input name="reason_detail[]" maxlength="200" placeholder="상세 사유 입력"></label>`;
            row.innerHTML = `<div class="mr-head"><div><small>${esc(item.code)} · ${esc(item.category || '기타')}</small>
                <strong>${esc(item.name)}</strong></div>${action('remove','삭제','mr-link')}</div>
                <input type="hidden" name="material_id[]" value="${item.id}">
                ${issue ? issueFields : exportFields}
                <div class="mr-fields"><input type="text" maxlength="200" aria-label="비고" name="note[]" placeholder="비고 (선택)">
                ${!issue && lots.length > 1 ? action('lot','＋ 로트 추가') : ''}</div>`;
            const input = row.querySelector('.mr-qty');
            input.value = defaults.qty ?? '';
            row.querySelector('[name="note[]"]').value = defaults.note || '';
            if (upper && defaults.upper) row.querySelector('.mr-unit').selectedIndex = 1;
            if (!issue) {
                input.name = 'requested_quantity[]';
                const lotField = row.querySelector('[name="material_lot_id[]"]');
                if (defaults.lotId) lotField.value = defaults.lotId;
                row.querySelector('[name="reason[]"]').value = defaults.reason || '';
                row.querySelector('[name="reason_detail[]"]').value = defaults.detail || '';
            }
            for (const field of row.querySelectorAll('input,select')) field.autocomplete = 'off';
            rows.append(row);
            syncRow(row);
            return row;
        }
        function syncRow(row) {
            const item = materials.get(row.dataset.id);
            const qty = row.querySelector('.mr-qty');
            if (issue) {
                const multiplier = Number(row.querySelector('.mr-unit')?.value || 1);
                const value = round(Number(qty.value) * multiplier);
                row.querySelector('[name="requested_quantity[]"]').value = value > 0 ? value : '';
                row.querySelector('output').textContent = value > 0 ? '불출 ' + num(value) + ' ' + (item.unit || '') : '';
                return;
            }
            const lotSelect = row.querySelector('[name="material_lot_id[]"]');
            const lot = lotsFor(item.id).find(entry => String(entry.id) === lotSelect.value);
            const max = lot ? available(lot) : 0;
            qty.max = max;
            qty.setCustomValidity(qty.valueAsNumber > max ? '선택한 로트 잔량은 ' + num(max) + ' ' + (item.unit || '') + '입니다.' : '');
            row.querySelector('[data-action=all]').textContent = '전량 ' + num(max);
            const reason = row.querySelector('[name="reason[]"]').value;
            const detail = row.querySelector('[name="reason_detail[]"]');
            detail.required = reason === '불량' || reason === '기타';
            detail.closest('label').hidden = !detail.required;
            if (!detail.required) detail.value = '';
            detail.setCustomValidity(detail.required && !detail.value.trim() ? '상세 사유를 입력하세요.' : '');
            row.querySelector('[data-action=copy]').disabled = !reason || (detail.required && !detail.value.trim());
        }
        function syncDraft() {
            const count = rows.childElementCount;
            for (const badge of root.querySelectorAll('[data-count]')) badge.textContent = count + '건';
            find('[data-action=clear]').disabled = !count;
            find('[data-action=jump]').disabled = !count;
            form.querySelector('.mr-empty').hidden = count > 0;
            find('.mr-footer').hidden = count === 0;
            if (!issue) {
                const used = new Set(entries().map(row => row.querySelector('select').value));
                for (const row of entries()) {
                    const select = row.querySelector('select');
                    for (const option of select.options) option.disabled = !option.selected && used.has(option.value);
                    const add = row.querySelector('[data-action=lot]');
                    if (add) add.disabled = !Array.from(select.options).some(opt => !opt.disabled && !opt.selected);
                    row.querySelector('[data-action=copy]').hidden = count < 2;
                }
            }
            syncPicked();
        }

        function rememberOtherTab() {
            const other = drafts.get(issue ? 'export' : 'issue');
            if (!other) return true;
            const pending = other();
            if (!pending.rows.length) return true;
            try {
                sessionStorage.setItem(draftKey+pending.kind, JSON.stringify(pending));
                return true;
            } catch {
                return confirm('다른 탭의 작성 내용을 보관할 수 없습니다. 내용을 지우고 등록할까요?');
            }
        }
        drafts.set(kind, () => ({
            kind, user: document.body.dataset.username, workplace: root.dataset.workplace, time: Date.now(),
            rows: entries().map(row => ({
                id: row.dataset.id,
                qty: row.querySelector('.mr-qty').value,
                upper: row.querySelector('.mr-unit')?.selectedIndex === 1,
                note: row.querySelector('[name="note[]"]').value,
                lotId: row.querySelector('[name="material_lot_id[]"]')?.value,
                reason: row.querySelector('[name="reason[]"]')?.value,
                detail: row.querySelector('[name="reason_detail[]"]')?.value
            }))
        }));
        function recoverDraft() {
            let pending;
            try {
                pending = JSON.parse(sessionStorage.getItem(draftKey+kind));
                if (!pending || pending.kind !== kind) return;
                sessionStorage.removeItem(draftKey+kind);
            } catch { return; }
            if (pending.user !== document.body.dataset.username || pending.workplace !== root.dataset.workplace ||
                Date.now() - pending.time > 180000 || !Array.isArray(pending.rows)) return;
            let restored = 0;
            for (const saved of pending.rows) {
                const item = materials.get(saved.id);
                if (!item || (issue && matches(item.id).length)) continue;
                if (!issue && !lotsFor(item.id).some(lot => String(lot.id) === saved.lotId)) continue;
                addRow(item, saved);
                restored++;
            }
            feedback(restored === pending.rows.length ? '작성 중이던 요청을 유지했습니다.' : '재고가 변경된 자재는 다시 확인해 주세요.');
        }

        function goToRow(row) {
            if (!row) return;
            row.scrollIntoView({block: 'center'});
            const input = row.querySelector('.mr-qty');
            input.focus({preventScroll:true});
            input.select();
        }
        function choose(button) {
            if (mode === 'product') {
                openProduct(button.dataset.item);
                return;
            }
            const item = materials.get(button.dataset.item);
            const existing = matches(item.id)[0];
            if (existing) return goToRow(existing);
            const row = addRow(item);
            syncDraft();
            feedback(item.name + ' 담음');
            if (row.getBoundingClientRect().bottom > innerHeight || row.getBoundingClientRect().top < 125) {
                goToRow(row);
            } else {
                row.querySelector('.mr-qty').focus({preventScroll:true});
            }
        }
        function copyReason(row) {
            const reason = row.querySelector('[name="reason[]"]').value;
            const detail = row.querySelector('[name="reason_detail[]"]').value;
            for (const other of entries()) {
                const field = other.querySelector('[name="reason[]"]');
                if (field.value) continue;
                field.value = reason;
                other.querySelector('[name="reason_detail[]"]').value = detail;
                syncRow(other);
            }
        }
        root.addEventListener('click', event => {
            const button = event.target.closest('button');
            if (!button) return;
            const {action, item, filter, mode: next} = button.dataset;
            if (next) { if (next !== mode || selectedProduct) setMode(next); return; }
            if (filter !== undefined) {
                category = filter;
                renderList();
                button.scrollIntoView({block: 'nearest', inline: 'nearest'});
                return;
            }
            if (item) return choose(button);
            const row = button.closest('.mr-row');
            switch (action) {
                case 'back':
                    preview.hidden = true;
                    selectedProduct = null;
                    browser.hidden = false;
                    feedback('');
                    search.focus();
                    break;
                case 'select':
                case 'unselect':
                    for (const box of preview.querySelectorAll('[data-bom-id]:not(:disabled)')) box.checked = action === 'select';
                    syncBom();
                    break;
                case 'add-bom': {
                    const firstNew = rows.childElementCount;
                    addBom();
                    goToRow(rows.children[firstNew]);
                    break;
                }
                case 'clear':
                    if (!confirm(title + ' 요청 목록을 모두 비울까요?')) return;
                    rows.replaceChildren();
                    feedback('');
                    syncDraft();
                    break;
                case 'remove': row.remove(); feedback(''); syncDraft(); break;
                case 'pick':
                    find('.mr-picker').scrollIntoView({block:'start'});
                    if (!browser.hidden) search.focus({preventScroll:true});
                    break;
                case 'jump': goToRow(rows.querySelector('.mr-qty:invalid')?.closest('.mr-row') || rows.firstElementChild); break;
                case 'all': {
                    const input = row.querySelector('.mr-qty');
                    input.value = input.max;
                    syncRow(row);
                    break;
                }
                case 'copy': copyReason(row); break;
                case 'lot': {
                    const nextLot = Array.from(row.querySelector('select').options).find(opt => !opt.disabled && !opt.selected);
                    if (!nextLot) return;
                    const sibling = addRow(materials.get(row.dataset.id), {
                        lotId: nextLot.value,
                        reason: row.querySelector('[name="reason[]"]').value,
                        detail: row.querySelector('[name="reason_detail[]"]').value,
                        note: row.querySelector('[name="note[]"]').value
                    });
                    row.after(sibling);
                    syncDraft();
                    goToRow(sibling);
                    break;
                }
                case 'cancel': review.close(); break;
                case 'send':
                    if (sending || !form.reportValidity() || !rememberOtherTab()) return;
                    sending = true;
                    button.disabled = true;
                    form.submit();
                    break;
            }
        });
        search.oninput = renderList;
        search.onkeydown = event => {
            if (event.key === 'Enter' && !event.isComposing && list.querySelectorAll('button').length === 1) {
                list.querySelector('button').click();
            }
        };
        preview.oninput = syncBom;
        rows.oninput = event => syncRow(event.target.closest('.mr-row'));
        rows.onchange = event => {
            syncRow(event.target.closest('.mr-row'));
            if (event.target.name === 'material_lot_id[]') syncDraft();
        };
        rows.onkeydown = event => {
            if (event.key !== 'Enter' || event.isComposing || event.target.tagName !== 'INPUT') return;
            event.preventDefault();
            const next = event.target.closest('.mr-row').nextElementSibling;
            if (next) goToRow(next);
            else form.requestSubmit();
        };
        form.onsubmit = event => {
            event.preventDefault();
            if (!rows.childElementCount || sending) return;
            const summary = entries().map(row => {
                const item = materials.get(row.dataset.id);
                const field = name => row.querySelector('[name="' + name + '[]"]')?.value || '';
                const extra = issue ? '' : [row.querySelector('select').selectedOptions[0].textContent,
                    field('reason'),field('reason_detail')].filter(Boolean).join(' · ');
                return `<div><strong>${esc(item.name)} · ${num(field('requested_quantity'))} ${esc(item.unit)}</strong>
                    <small>${esc([item.code,extra,field('note')].filter(Boolean).join(' / '))}</small></div>`;
            }).join('');
            const other = document.querySelector('.mr:not([data-kind="' + kind + '"]) .mr-row');
            find('.mr-summary').innerHTML = summary + (other ?
                '<p>다른 탭에서 작성 중인 항목은 이번 요청에 포함되지 않습니다.</p>' : '');
            find('[data-action=send]').textContent = title + ' ' + rows.childElementCount + '건 등록';
            review.showModal();
        };
        window.addEventListener('pageshow', () => {
            if (sending) {
                sending = false;
                review.close();
                find('[data-action=send]').disabled = false;
            }
        });
        setMode('material');
        if (issue && DASHBOARD_ISSUE_PREFILL?.length) {
            switchReqTab('issue');
            setRequestPanelExpanded(true);
            for (const part of DASHBOARD_ISSUE_PREFILL) {
                const item = materials.get(String(part.material_id));
                if (item && !matches(item.id).length) addRow(item, {qty: part.requested_quantity || '', note: part.note});
            }
        }
        recoverDraft();
        syncDraft();
    }
    document.querySelectorAll('#requestCard .mr').forEach(setup);
    // Preserve both open drafts when completing or correcting a different request.
    document.addEventListener('submit',event=>{
        if(!event.target.matches('#receiptCompleteForm,#exportCompleteModalForm,.mc form,.issue-date-pane form,.receipt-history-card form')) return;
        try {
            for(const [kind,read] of drafts){
                const pending=read();
                if(pending.rows.length) sessionStorage.setItem(draftKey+kind,JSON.stringify(pending));
            }
        } catch {}
    },true);
})();
