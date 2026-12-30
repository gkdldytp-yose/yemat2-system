(() => {
    const board = document.getElementById('materialsListCard');
    const form = document.getElementById('materialsFilterForm');
    const rows = Array.from(board.querySelectorAll('tr[data-state]'));
    const table = document.getElementById('mi-table');
    const sortButtons = table.querySelectorAll('.mi-sort');
    const collator = new Intl.Collator('ko', {numeric: true, sensitivity: 'base'});
    function sortBy(button) {
        const header = button.closest('th');
        const ascending = header.getAttribute('aria-sort') !== 'ascending';
        const index = header.cellIndex;
        const numeric = button.dataset.sort === 'number';
        for (const other of sortButtons) other.closest('th').removeAttribute('aria-sort');
        header.setAttribute('aria-sort', ascending ? 'ascending' : 'descending');

        const sorted = [...rows].sort((left, right) => {
            const a = left.cells[index];
            const b = right.cells[index];
            const first = a.dataset.sortValue ?? a.textContent.trim();
            const second = b.dataset.sortValue ?? b.textContent.trim();
            const comparison = numeric ? Number(first) - Number(second) : collator.compare(first, second);
            return ascending ? comparison : -comparison;
        });
        table.tBodies[0].append(...sorted);
    }
    for (const button of sortButtons) {
        button.addEventListener('click', () => sortBy(button));
    }
    sortBy(sortButtons[0]);
    const totals = new Map();
    const counts = {all:rows.length,normal:0,low:0,order:0};
    for(const {dataset:r} of rows){
        counts[r.state]++;
        const value = totals.get(r.unit) || {stock:0, used:0, count:0};
        value.stock += Number(r.total);
        value.used += Number(r.used);
        value.count++;
        totals.set(r.unit, value);
    }
    const select = document.getElementById('mi-unit');
    for(const [unit] of [...totals].sort((a,b)=>b[1].count-a[1].count)){
        select.add(new Option(unit,unit));
    }
    if(totals.has('롤')) select.value = '롤';
    function showUnit(){
        const unit = select.value;
        const sum = totals.get(unit);
        select.hidden = !sum;
        for(const key of ['stock','used']){
            document.getElementById('mi-'+key).textContent = sum ? sum[key].toLocaleString('ko-KR',{maximumFractionDigits:1})+' '+unit : '–';
        }
    }
    select.onchange = showUnit;
    showUnit();

    const buttons = board.querySelectorAll('[data-mi]');
    function showStatus(status){
        form.elements.stock_status.value = status;
        for (const button of buttons) button.setAttribute('aria-pressed',button.dataset.mi===status);
        for (const row of rows) row.hidden = status!=='all' && row.dataset.state!==status;
        document.getElementById('mi-empty').hidden = counts[status]>0;
        const url = new URL(location.href);
        url.searchParams.set('stock_status',status);
        url.hash = '';
        url.searchParams.set('download','xlsx');
        document.getElementById('mi-download').href = url;
    }
    for (const button of buttons){
        button.querySelector('[data-count]').textContent = counts[button.dataset.mi];
        button.onclick = () => {
            showStatus(button.dataset.mi);
            const url = new URL(location.href);
            url.searchParams.set('stock_status',button.dataset.mi);
            history.replaceState(history.state,'',url);
            const back = document.getElementById('edit_return_url');
            if(back) back.value = url.pathname + url.search;
        };
    }
    showStatus(form.elements.stock_status.value);
})();
