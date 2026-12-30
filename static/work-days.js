(() => {
    const find = id => document.getElementById('wd-' + id);
    const days = [...document.querySelectorAll('#wd .wd-day')];
    const dialog = document.querySelector('#wd dialog');
    const form = dialog.querySelector('form');
    const {type, overtime_hours: hours, note, date} = form.elements;
    const selected = new Set();
    let multi = false;

    find('month').onchange = event => {
        const [year, month] = event.target.value.split('-');
        if (month) location.search = new URLSearchParams({year,month});
    };
    const sorted = () => [...selected].sort();
    function refresh() {
        days.forEach(day => {
            if (multi) day.setAttribute('aria-pressed', selected.has(day.dataset.date));
            else day.removeAttribute('aria-pressed');
        });
        find('multi').setAttribute('aria-pressed', multi);
        find('multi').textContent = multi ? '선택 종료' : '☑ 여러 날짜 선택';
        find('multi').classList.toggle('primary', !multi);
        find('selected').hidden = find('clear').hidden = find('apply').hidden = !multi;
        find('clear').disabled = find('apply').disabled = !selected.size;
        find('apply').textContent = selected.size + '일 일괄 설정';
        find('selected').textContent = selected.size ? sorted().map(d => Number(d.slice(-2))+'일').join(', ') : '변경할 날짜를 선택하세요.';
    }
    find('multi').onclick = () => { multi = !multi; selected.clear(); refresh(); };
    find('clear').onclick = () => { selected.clear(); refresh(); };

    function updateHours() {
        const extra = type.value === 'extra';
        hours.disabled = find('duration').hidden = !extra && type.value !== 'overtime';
        hours.required = !hours.disabled && !extra;
        find('duration').querySelector('span').textContent = extra ? '특근 중 8시간 초과분 (시간, 선택)' : '잔업 시간 (필수)';
        hours.setCustomValidity('');
    }
    form.onchange = event => { if (event.target.name === 'type') updateHours(); };
    hours.oninput = () => hours.setCustomValidity('');
    function edit(data) {
        form.reset();
        find('error').hidden = true;
        date.value = data?.date || '';
        type.value = data?.type || '';
        hours.value = Number(data?.hours) || '';
        note.value = data?.note || '';
        find('title').textContent = multi ? selected.size + '일 일괄 설정' : date.value + ' 근무 설정';
        find('list').textContent = multi ? sorted().join(', ') + ' · 기존 설정과 메모가 교체됩니다.' : '';
        find('delete').hidden = data?.registered !== '1';
        find('save').textContent = multi ? '일괄 저장' : '저장';
        updateHours();
        dialog.showModal();
    }
    days.forEach(day => day.onclick = () => {
        if (!multi) return edit(day.dataset);
        const key = day.dataset.date;
        if (!selected.delete(key)) selected.add(key);
        refresh();
    });
    find('apply').onclick = () => { if (selected.size) edit(); };
    find('close').onclick = find('cancel').onclick = () => dialog.close();
    find('delete').onclick = () => {
        if (confirm('이 날짜의 설정과 메모를 삭제하고 기본 근무일 또는 휴일로 복원할까요?')) {
            submitChanges(find('delete').dataset.url);
        }
    };
    form.onsubmit = event => {
        event.preventDefault();
        if (type.value === 'overtime' && Number(hours.value) <= 0) {
            hours.setCustomValidity('잔업 시간을 0보다 크게 입력하세요.');
            hours.reportValidity();
            return;
        }
        submitChanges(multi ? form.dataset.batch : form.action);
    };
    async function submitChanges(url) {
        const body = new FormData(form);
        sorted().forEach(key => body.append('dates', key));
        const save = find('save');
        const label = save.textContent;
        form.inert = true;
        dialog.oncancel = event => event.preventDefault();
        save.textContent = '저장 중…';
        try {
            const response = await fetch(url, {method:'POST',body,headers:{Accept:'application/json'}});
            const result = await response.json().catch(() => ({}));
            if (!response.ok || !result.ok) throw new Error(result.message || '저장하지 못했습니다. 로그인 상태를 확인하세요.');
            location.href = result.redirect_url;
        } catch (error) {
            find('error').textContent = error.message;
            find('error').hidden = false;
            form.inert = false;
            dialog.oncancel = null;
            save.textContent = label;
        }
    };
})();
