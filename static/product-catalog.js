(() => {
    const root = document.getElementById('catalog');
    const search = document.getElementById('catalogSearch');
    const status = document.getElementById('catalogStatus');
    const categories = root.querySelector('.catalog-categories');
    const groups = [...root.querySelectorAll('.catalog-group')];
    const rows = [...root.querySelectorAll('article')];
    const url = new URL(location.href);
    const normalize = value => value.normalize('NFKC').toLowerCase().replace(/\s+/g, '');
    const records = rows.map(row => ({
        row, category: row.closest('section').dataset.cat,
        text: normalize(row.dataset.name + '|' + row.dataset.code),
    }));
    const options = new Map([...categories.children].map(button => [button.dataset.cat, button]));
    for (const group of groups) {
        const key = group.dataset.cat;
        if (!options.has(key)) {
            const button = document.createElement('button');
            button.type = 'button';
            button.dataset.cat = key;
            button.append(key + ' ', document.createElement('b'));
            categories.append(button);
            options.set(key, button);
        }
        options.get(key).hidden = false;
    }
    let selected = url.searchParams.get('category') || '';
    if (selected && options.get(selected)?.hidden !== false) selected = '';
    const filters = {
        '': () => true,
        bom: data => data.bom === '0',
        raw: data => data.raw === '1',
        spec: data => data.spec === '0',
        variant: data => Number(data.variant) > 0,
    };
    let active = url.searchParams.get('status') || '';
    if (!Object.hasOwn(filters, active)) active = '';

    function filter() {
        const terms = normalize(search.value).split(',').filter(Boolean);
        const counts = new Map();
        const totals = Object.fromEntries(Object.keys(filters).map(key => [key, 0]));
        let total = 0;
        let shown = 0;
        for (const {row, category, text} of records) {
            const data = row.dataset;
            const found = terms.every(term => text.includes(term));
            if (found && (!selected || selected === category)) {
                for (const key of Object.keys(filters)) {
                    if (filters[key](data)) totals[key]++;
                }
            }
            const matches = found && filters[active](data);
            if (matches) {
                counts.set(category, (counts.get(category) || 0) + 1);
                total++;
            }
            row.hidden = !matches || Boolean(selected && selected !== category);
            if (!row.hidden) shown++;
        }
        for (const button of status.children) {
            const key = button.dataset.status;
            button.setAttribute('aria-pressed', String(key === active));
            button.querySelector('b').textContent = totals[key];
        }
        for (const [key, button] of options) {
            button.setAttribute('aria-pressed', String(key === selected));
            button.querySelector('b').textContent = key ? counts.get(key) || 0 : total;
        }
        for (const group of groups) {
            const visible = group.querySelectorAll('article:not([hidden])').length;
            group.hidden = !visible;
            group.querySelector('h2 small').textContent = visible + '개';
        }
        root.querySelector('.catalog-summary').textContent = (selected || '전체 상품') + ' · ' + shown + '개 표시';
        root.querySelector('.catalog-empty').hidden = shown > 0;
        const params = new URLSearchParams();
        if (search.value.trim()) params.set('search', search.value.trim());
        if (selected) params.set('category', selected);
        if (active) params.set('status', active);
        const current = location.pathname + (params.size ? '?' + params : '');
        if (current !== location.pathname + location.search) history.replaceState(null, '', current);
        params.set('product_ui', 'classic');
        document.getElementById('catalogClassic').href = '/products?' + params;
        root.querySelectorAll('.catalog-name,.catalog-bom').forEach(link => {
            link.href = link.pathname + '?return_to=' + encodeURIComponent(current);
        });
    }
    categories.addEventListener('click', event => {
        const button = event.target.closest('button');
        if (!button) return;
        selected = button.dataset.cat;
        filter();
    });
    search.addEventListener('input', filter);
    status.addEventListener('click', event => {
        const button = event.target.closest('button');
        if (!button) return;
        active = button.dataset.status === active ? '' : button.dataset.status;
        filter();
    });
    document.getElementById('catalogReset').onclick = () => {
        selected = search.value = active = '';
        filter();
        search.focus();
    };
    filter();

    const dialog = document.getElementById('catalogDialog');
    if (!dialog) return;
    const form = document.getElementById('catalogForm');
    const fields = form.elements;
    const remove = document.getElementById('catalogDelete');
    const deleteForm = document.getElementById('catalogDeleteForm');
    let editing;
    function showField(field, visible) {
        field.disabled = !visible;
        field.closest('label').hidden = !visible;
    }
    function updateFields() {
        const set = fields.category.value === '세트';
        if (!set) fields.set_item_type.value = '';
        showField(fields.set_item_type, set);
        const finished = set && fields.set_item_type.value === 'finished';
        for (const name of ['box_quantity','sheets_per_pack','cuts_per_sheet']) {
            showField(fields[name], !finished);
        }
        showField(fields.sok_per_box, !finished);
    }
    function openForm(button) {
        form.reset();
        editing = !!button;
        const row = button?.closest('article');
        const data = row?.dataset;
        const specs = button?.dataset;
        document.getElementById('catalogFormTitle').textContent = editing ? data.name + ' · 기본정보 수정' : '상품 추가';
        form.action = editing ? '/products/' + data.id + '/quick-update' : '/products/add';
        fields.return_to.value = location.pathname + location.search;
        fields.namedItem('name').value = data?.name || '';
        fields.code.value = data?.code || '';
        for (const name of ['name','code']) fields.namedItem(name).readOnly = editing;
        fields.category.value = row?.closest('section').dataset.cat || selected;
        if (editing && fields.category.selectedIndex < 0) {
            const category = row.closest('section').dataset.cat;
            fields.category.add(new Option(category, category, false, true));
        }
        fields.set_item_type.value = specs?.type || '';
        if (editing) {
            fields.box_quantity.value = specs.box;
            fields.sheets_per_pack.value = specs.sheets;
            const cuts = Number(specs.cuts);
            const cutValue = cuts === 0 ? 'none' : String(cuts);
            if (!fields.cuts_per_sheet.querySelector('option[value="' + cutValue + '"]')) {
                fields.cuts_per_sheet.add(new Option(cutValue + '절', cutValue));
            }
            fields.cuts_per_sheet.value = cutValue;
            fields.sok_per_box.value = specs.sok;
            fields.expiry_months.value = specs.expiry;
            deleteForm.action = '/products/' + data.id + '/delete';
        }
        remove.hidden = !editing;
        updateFields();
        dialog.showModal();
        (editing ? fields.category : fields.namedItem('name')).focus();
    }
    fields.category.onchange = fields.set_item_type.onchange = updateFields;
    document.getElementById('catalogAdd').onclick = () => openForm(null);
    root.querySelectorAll('.catalog-edit').forEach(button => button.onclick = () => openForm(button));
    document.getElementById('catalogCancel').onclick = () => dialog.close();
    remove.onclick = () => {
        if (editing && confirm(fields.namedItem('name').value + ' 상품을 삭제할까요? 연결된 BOM, 재고 기록과 사양서도 삭제됩니다.')) deleteForm.requestSubmit();
    };
})();
