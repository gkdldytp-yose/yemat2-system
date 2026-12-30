(() => {
    const schedule = document.getElementById('db-schedule');
    const tabs = schedule.querySelectorAll('[data-filter]');
    const entries = [...schedule.querySelectorAll('[data-day]')];
    tabs.forEach(button => button.addEventListener('click', () => {
        tabs.forEach(tab => tab.setAttribute('aria-pressed', String(tab === button)));
        const filter = button.dataset.filter;
        entries.forEach(row => row.hidden = filter !== 'all' && row.dataset.day !== filter);
        schedule.querySelector('.db-empty').hidden = entries.some(row => !row.hidden);
        schedule.querySelector('.db-list').scrollTop = 0;
    }));

    const form = document.getElementById('db-request');
    if (!form) return;
    const query = document.getElementById('db-query');
    const zero = document.getElementById('db-zero');
    const all = document.getElementById('db-all');
    const clear = document.getElementById('db-clear');
    const hiddenCount = document.getElementById('db-hidden-count');
    const submit = form.querySelector('[type=submit]');
    const rows = [...form.querySelectorAll('.db-stock')];
    function sync() {
        let visible = 0;
        let count = 0;
        let visibleChecked = 0;
        for (const row of rows) {
            const checked = row.querySelector('input[type=checkbox]').checked;
            if (!row.hidden) visible++;
            if (checked) count++;
            if (checked && !row.hidden) visibleChecked++;
            // Keep each selected ID paired with its own quantity, name and unit.
            row.querySelectorAll('input[type=hidden]').forEach(field => field.disabled = !checked);
        }
        all.disabled = visible === 0;
        all.checked = visible > 0 && visible === visibleChecked;
        all.indeterminate = visibleChecked > 0 && visibleChecked < visible;
        clear.hidden = !count;
        hiddenCount.hidden = count === visibleChecked;
        hiddenCount.textContent = '검색 결과 밖의 선택 품목 ' + (count - visibleChecked) + '개도 포함됩니다.';
        form.querySelector('.db-empty').hidden = visible > 0;
        submit.disabled = !count;
        submit.textContent = (count ? count + '개 ' : '') + '불출 목록에 담기';
    }
    function filter() {
        const term = query.value.trim().toLowerCase();
        const emptyOnly = zero.getAttribute('aria-pressed') === 'true';
        for (const row of rows) {
            row.hidden = !row.dataset.search.toLowerCase().includes(term) || (emptyOnly && row.dataset.zero !== '1');
        }
        form.querySelector('.db-list').scrollTop = 0;
        sync();
    }
    zero.onclick = () => {
        zero.setAttribute('aria-pressed', String(zero.getAttribute('aria-pressed') !== 'true'));
        filter();
    };
    query.addEventListener('keydown', event => {
        if (event.key === 'Enter') event.preventDefault();
    });
    query.addEventListener('input', filter);
    all.addEventListener('change', () => {
        for (const row of rows) {
            if (!row.hidden) row.querySelector('input[type=checkbox]').checked = all.checked;
        }
    });
    clear.onclick = () => {
        for (const row of rows) row.querySelector('input[type=checkbox]').checked = false;
        sync();
    };
    form.addEventListener('change', sync);
    window.addEventListener('pageshow', filter);
    filter();
})();
