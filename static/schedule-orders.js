function openOrderDetail(item) {
    const detail = item.querySelector('.ord-detail');
    detail.hidden = !detail.hidden;
    const expanded = !detail.hidden;
    item.querySelector('.ord-name').setAttribute('aria-expanded',String(expanded));
    const link = item.querySelector('.ord-actions [data-detail]');
    if (link) {
        link.setAttribute('aria-expanded', String(expanded));
        link.querySelector('span').textContent = expanded ? '상세 접기' : '상세보기';
    }
    if (!expanded && detail.contains(document.activeElement)) item.querySelector('.ord-name').focus({preventScroll:true});
    const target = expanded ? detail : item;
    if (target.getBoundingClientRect().bottom > innerHeight || target.getBoundingClientRect().top < 130) {
        target.scrollIntoView({block:'start'});
    }
}

document.querySelectorAll('.order-board').forEach(board => {
    const form = board.querySelector('.ord-search');
    const {product, state, basis, from, to, term, month} = form.elements;
    const tabs = [...board.querySelectorAll('[data-status]')];
    const calendar = form.querySelector('.ord-calendar');
    const days = form.querySelector('.ord-days');
    const output = form.querySelector('output');
    const normalize = text => text.toLowerCase().replace(/\s+/g,'');
    const products = new Set();
    const records = [...board.querySelectorAll('.ord-item')].map(item => {
        const data = item.dataset;
        const names = JSON.parse(data.products);
        names.filter(Boolean).forEach(name => products.add(name));
        const text = [...item.querySelectorAll('.ord-product,.ord-units,.ord-plan')].map(el=>el.textContent).join(' ');
        return {item, data, names, text:normalize(text)};
    });
    [...products].sort((a,b)=>a.localeCompare(b,'ko')).forEach(name=>product.add(new Option(name,name)));
    board.addEventListener('click', event => {
        const target = event.target;
        const item = target.closest('.ord-item');
        if (!item) return;
        if (target.closest('.ord-name,[data-detail]') ||
            (target.closest('.ord-row') && !target.closest('button,a,input,form,[data-set-stock-deduct]'))) {
            openOrderDetail(item);
        }
    });

    function drawCalendar() {
        calendar.hidden = basis.value !== 'complete';
        if (calendar.hidden) return;
        const [year, m] = (month.value || month.defaultValue).split('-').map(Number);
        const count = new Map();
        for (const {data} of records) {
            if (data.complete) count.set(data.complete,(count.get(data.complete)||0)+1);
        }
        days.replaceChildren();
        for (let i=1; i<=new Date(year,m,0).getDate(); i++) {
            const key = month.value + '-' + String(i).padStart(2,'0');
            const button = document.createElement('button');
            button.type='button';
            button.textContent = i;
            button.title = key + ' 완료 ' + (count.get(key)||0) + '건';
            button.disabled = !count.has(key);
            button.setAttribute('aria-pressed',String(from.value===key && to.value===key));
            button.onclick = () => {
                from.value = to.value = from.value===key && to.value===key ? '' : key;
                filter();
            };
            days.append(button);
        }
    }

    function filter() {
        to.setCustomValidity(from.value && to.value && from.value>to.value ? '종료일을 시작일 이후로 선택하세요.' : '');
        if (!form.reportValidity()) return;
        const terms = term.value.split(',').map(normalize).filter(Boolean);
        const counts = {all:0,active:0,done:0};
        const inRange = date => date && (!from.value || date>=from.value) && (!to.value || date<=to.value);
        let visible = 0;
        for (const {item,data,names,text} of records) {
            const status = data.state==='done' ? 'done':'active';
            let match = (!product.value || names.includes(product.value)) && terms.every(q=>text.includes(q));
            if (match && (from.value || to.value)) {
                if (basis.value==='period') {
                    const start = data.start || data.end, end = data.end || data.start;
                    match = start && (!from.value || end>=from.value) && (!to.value || start<=to.value);
                } else {
                    match = data[basis.value].split(',').some(inRange);
                }
            }
            if (match) { counts.all++; counts[status]++; }
            item.hidden = !match || !['all',status,data.state].includes(state.value);
            if (!item.hidden) visible++;
        }
        tabs.forEach(tab=>{
            const value = tab.dataset.status;
            tab.setAttribute('aria-pressed',String(value === (['started','waiting'].includes(state.value)?'active':state.value)));
            tab.querySelector('b').textContent = counts[value];
        });
        output.hidden = visible===records.length;
        output.textContent = '검색 결과 ' + visible + '건 / 전체 ' + records.length + '건';
        board.querySelector('.ord-empty').hidden = visible>0;
        drawCalendar();
    }

    tabs.forEach(tab=>tab.onclick=()=>{
        state.value = tab.dataset.status;
        if (basis.value==='complete' && state.value!=='done') {
            basis.value='period';
            from.value=to.value='';
        }
        filter();
    });
    function applyMonth(delta) {
        if (delta===0 || !month.value) month.value=month.defaultValue;
        else if (delta) month.stepUp(delta);
        if (!month.value) return;
        const [year,m]=month.value.split('-').map(Number);
        from.value=month.value+'-01';
        to.value=month.value+'-'+new Date(year,m,0).getDate();
        filter();
    }
    calendar.querySelectorAll('[data-month]').forEach(b=>b.onclick=()=>applyMonth(Number(b.dataset.month)));
    month.onchange=()=>applyMonth();
    form.onsubmit=event=>{event.preventDefault();filter();};
    form.onreset=()=>setTimeout(filter,0);
    form.addEventListener('input',()=>to.setCustomValidity(''));
    for (const field of [state,product,basis,from,to]) field.onchange=filter;
    term.addEventListener('input', () => { if (!term.value) filter(); });
    filter();
});
