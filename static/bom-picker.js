(() => {
    const picker = document.getElementById('bomPicker');
    const form = document.getElementById('bomForm');
    const tabs = [...picker.querySelectorAll('[data-tab]')];
    const rows = [...picker.querySelectorAll('.pick-row')];
    const search = document.getElementById('pickQuery');
    const category = document.getElementById('pickCategory');
    const lines = document.getElementById('pickLines');
    const review = document.getElementById('pickReview');
    const save = document.getElementById('pickSave');
    const error = document.getElementById('pickError');
    const chosen = new Map();
    const queries = {};
    const normalize = text => text.normalize('NFKC').toLowerCase().replace(/\s/g, '');
    const index = rows.map(row => [row, normalize(row.textContent + row.dataset.category)]);
    let active;
    let saving = false;

    function filter() {
        const terms = search.value.trim().split(/\s+/).map(normalize);
        let visible = 0;
        for (const [row, text] of index) {
            row.hidden = row.dataset.kind !== active ||
                (active === 'mat' && category.value && row.dataset.category !== category.value) ||
                !terms.every(term => text.includes(term));
            if (!row.hidden) visible++;
        }
        document.getElementById('pickCount').textContent = visible + '개';
        document.getElementById('pickEmpty').hidden = visible > 0;
        picker.querySelector('.pick-list').scrollTop = 0;
    }
    function selectTab(kind) {
        if (active) queries[active] = search.value;
        active = kind;
        tabs.forEach(tab => tab.setAttribute('aria-pressed', String(tab.dataset.tab === kind)));
        category.hidden = kind !== 'mat';
        search.value = queries[kind] || '';
        search.placeholder = {raw:'원초명, 코드, 사용 상품 검색',mat:'부자재명, 코드, 공급처 검색',component:'반제품명 또는 코드 검색'}[kind];
        document.getElementById('pickHelp').textContent = kind === 'raw'
            ? (Number(lines.dataset.raw) > 0 ? '대표 코드 1개 선택 · 박스당 ' + lines.dataset.raw + '속' : '상품 정보에서 박스당 원초량을 먼저 설정하세요.')
            : '여러 개 선택 가능 · 등록된 품목은 수량 수정';
        filter();
    }
    tabs.forEach(tab => tab.onclick = () => selectTab(tab.dataset.tab));
    search.oninput = category.onchange = filter;
    search.onkeydown = event => {
        if (event.key === 'Enter') event.preventDefault();
    };
    function showReview(open) {
        picker.classList.toggle('reviewing', open);
        review.textContent = open ? '목록으로' : '선택 확인 · ' + chosen.size + '건';
        review.disabled = !chosen.size;
    }
    review.onclick = () => showReview(!picker.classList.contains('reviewing'));
    function refresh() {
        const count = chosen.size;
        document.getElementById('pickTotal').textContent = count;
        document.getElementById('pickBlank').hidden = count > 0;
        save.disabled = !count || saving;
        save.textContent = saving ? '저장 중…' : count ? count + '건 저장' : '저장';
        showReview(count > 0 && picker.classList.contains('reviewing'));
        error.hidden = true;
    }
    function remove(row) {
        row.querySelector('input').checked = false;
        chosen.get(row).remove();
        chosen.delete(row);
        refresh();
    }
    function add(row) {
        const {kind, title, code, edit, unit, existingQty: qty, category} = row.dataset;
        const raw = kind === 'raw';
        if (raw) {
            for (const other of chosen.keys()) {
                if (other.dataset.kind === 'raw') remove(other);
            }
        }
        const line = document.getElementById('pickLine').content.firstElementChild.cloneNode(true);
        const input = line.querySelector('input');
        const button = line.querySelector('button');
        line.querySelector('strong').textContent = title;
        line.querySelector('small').textContent = [category,code,edit ? '수정 · 기존 ' + qty + ' ' + unit : '신규'].filter(Boolean).join(' · ');
        button.setAttribute('aria-label', title + ' 선택 제외');
        button.onclick = () => remove(row);
        input.setAttribute('aria-label', title + ' 사용량');
        input.value = raw ? lines.dataset.raw : qty;
        input.readOnly = raw;
        line.querySelector('label span').textContent = raw ? '속 · 상품 설정값' : unit;
        if (!raw) {
            input.name = kind + '_quantities[]';
            for (const [suffix, value] of [['ids',row.querySelector('input').value],['edits',edit]]) {
                const hidden = document.createElement('input');
                hidden.type = 'hidden';
                hidden.name = kind + '_' + suffix + '[]';
                hidden.value = value;
                line.append(hidden);
            }
        }
        lines.append(line);
        chosen.set(row, line);
        lines.scrollTop = lines.scrollHeight;
        refresh();
    }
    for (const row of rows) {
        const input = row.querySelector('input');
        input.onchange = () => input.checked ? add(row) : remove(row);
    }
    document.getElementById('bomAdd').onclick = () => {
        selectTab(tabs.length === 2 ? 'component' : Number(lines.dataset.raw) ? 'raw' : 'mat');
        refresh();
        picker.showModal();
        if (window.innerWidth > 760) search.focus();
    };
    function close() {
        if (saving || (chosen.size && !confirm('선택한 품목과 입력한 수량을 취소할까요?'))) return;
        for (const row of chosen.keys()) remove(row);
        form.reset();
        active = null;
        tabs.forEach(tab => delete queries[tab.dataset.tab]);
        picker.close();
    }
    picker.oncancel = event => { event.preventDefault(); close(); };
    picker.querySelectorAll('[data-close]').forEach(button => button.onclick = close);

    function validQuantity(text) {
        const value = text.replace(/\s/g, '');
        if (/^\d+\/\d+$/.test(value)) {
            const [a,b] = value.split('/').map(Number);
            return a > 0 && b > 0 && Number.isFinite(a / b);
        }
        return /^(\d+\.?\d*|\.\d+)(e[+-]?\d+)?$/i.test(value) && Number.isFinite(+value) && +value > 0;
    }
    form.noValidate = true;
    form.onsubmit = async event => {
        event.preventDefault();
        if (!chosen.size || saving) return;
        for (const input of lines.querySelectorAll('input[type=text]')) {
            if (!validQuantity(input.value)) {
                showReview(true);
                input.focus();
                input.setCustomValidity('0보다 큰 숫자 또는 분수를 입력하세요. 예: 0.5, 1/3');
                input.oninput = () => input.setCustomValidity('');
                input.reportValidity();
                return;
            }
        }
        saving = true;
        refresh();
        const body = new FormData(form);
        form.inert = true;
        try {
            const response = await fetch(form.action, {method:'POST', body});
            const data = await response.json();
            if (response.ok && data.saved === chosen.size) {
                location.reload();
                return;
            }
            error.textContent = data.error || '저장 결과를 확인해 주세요.';
        } catch {
            error.textContent = '저장 여부를 확인할 수 없습니다. 연결과 로그인 상태를 확인하세요.';
        }
        form.inert = false;
        saving = false;
        refresh();
        error.hidden = false;
    };

    const deletion = document.getElementById('bomDeleteDialog');
    deletion.querySelector('.btn-secondary').onclick = () => deletion.close();
    document.querySelectorAll('[data-delete-bom]').forEach(button => {
        button.form.onsubmit = event => {
            event.preventDefault();
            const row = button.closest('tr');
            const name = row.querySelector('strong').textContent.trim();
            const type = row.querySelector('.bom-category-badge').textContent.trim();
            const qty = row.querySelector('[data-label]').innerText.split('\n')[0].trim();
            deletion.querySelector('strong').textContent = '[' + type + '] ' + name;
            deletion.querySelector('small').textContent = qty ? '기준 사용량 ' + qty : '사용량 미설정';
            deletion.querySelector('.btn-danger').onclick = () => {
                deletion.close();
                button.form.submit();
            };
            deletion.showModal();
        };
    });
    for (const input of document.querySelectorAll('.bom-inline-edit [name=quantity_per_box]')) {
        input.oninput = () => input.setCustomValidity(validQuantity(input.value) ? '' : '0보다 큰 숫자 또는 분수를 입력하세요.');
    }
})();