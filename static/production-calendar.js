const productionCalendar = (() => {
    const root = document.getElementById('calendarView');
    const dates = [...root.querySelectorAll('.pc-date')];
    const cells = [...root.querySelector('#calendarDays').children];
    const today = root.dataset.today;
    const params = new URLSearchParams(location.search);
    const modes = [...root.querySelectorAll('button[data-mode]')];
    let mode = modes.some(b => b.dataset.mode === params.get('period')) ? params.get('period') : 'month';
    const find = key => dates.find(d => d.dataset.date === key);
    let focus = find(params.get('focus_date')) || find(today) || dates[0];
    const week = el => Math.floor(cells.indexOf(el) / 7);

    function display() {
        root.dataset.mode = mode;
        const inWeek = dates.filter(d => week(d) === week(focus));
        const day = el => Number(el.dataset.date.slice(-2));
        const title = currentYear + '년 ' + currentMonth + '월';
        document.getElementById('currentMonth').textContent = title + (mode === 'day' ? ' ' + day(focus) + '일' :
            mode === 'week' ? ' ' + day(inWeek[0]) + '–' + day(inWeek.at(-1)) + '일' : '');
        modes.forEach(b => b.setAttribute('aria-pressed', String(mode === b.dataset.mode)));
        for (const cell of cells) {
            cell.hidden = mode === 'week' ? week(cell) !== week(focus) :
                mode === 'day' ? cell !== focus : mode === 'list' ? !cell.querySelector('.pc-job,.pc-notes button') : false;
        }
        document.getElementById('pc-empty').hidden = mode !== 'list' || dates.some(d => !d.hidden);
    }

    function select(next, target = focus) {
        mode = next;
        focus = target;
        const url = new URL(location.href);
        url.searchParams.set('period', mode);
        url.searchParams.set('focus_date', focus.dataset.date);
        history.replaceState({}, '', url);
        display();
    }

    function jump(key) {
        const target = find(key);
        if (target) {
            select(mode, target);
            if (!target.hidden) target.scrollIntoView({block:'center'});
            return;
        }
        const url = new URL(location.href);
        url.searchParams.set('year', key.slice(0,4));
        url.searchParams.set('month', key.slice(5,7));
        url.searchParams.set('focus_date', key);
        url.searchParams.set('period', mode);
        url.searchParams.set('view','calendar');
        if (key === today) url.hash = 'pc-current';
        location.assign(url);
    }

    modes.forEach(b => b.onclick = () => select(b.dataset.mode));
    root.querySelectorAll('[data-step]').forEach(b => b.onclick = () => {
        const step = Number(b.dataset.step);
        if (mode === 'month' || mode === 'list') {
            jump(new Date(Date.UTC(currentYear, currentMonth - 1 + step, 1)).toISOString().slice(0,10));
        } else {
            const portion = mode === 'day' ? [focus] : dates.filter(d => week(d) === week(focus));
            const edge = step < 0 ? portion[0] : portion.at(-1);
            const date = new Date(edge.dataset.date);
            date.setUTCDate(date.getUTCDate() + step);
            jump(date.toISOString().slice(0,10));
        }
    });
    document.getElementById('pc-today').onclick = () => {
        if (mode === 'list') mode = 'day';
        jump(today);
    };
    const defaultDate = () => ['week','day'].includes(mode) ? focus.dataset.date : '';
    const add = document.getElementById('pc-add');
    if (add) {
        add.onclick = () => openAddModal(defaultDate() || null);
        document.getElementById('pc-note').onclick = () => openSpecialNoteModal(defaultDate());
    }
    for (const cell of dates) {
        cell.onclick = event => {
            const edit = event.target.closest('.pc-edit');
            if (edit) openScheduleEditor(Number(edit.dataset.id));
            else if (event.target.closest('.pc-new')) openAddModal(cell.dataset.date);
            else if (event.target.closest('.pc-top button')) select('day',cell);
            else if (add && !event.target.closest('.pc-job,.pc-notes button')) openAddModal(cell.dataset.date);
        };
    }

    function refreshNotes() {
        for (const cell of dates) {
            const host = cell.querySelector('.pc-notes');
            host.replaceChildren();
            for (const note of getSpecialNotesForDate(cell.dataset.date)) {
                const button = document.createElement('button');
                const color = getSpecialNoteColorMeta(note.note_color);
                button.className = 'pc-note';
                button.dataset.color = color.key;
                button.title = [color.label, note.title, note.content].filter(Boolean).join('\n');
                button.setAttribute('aria-label',color.label+' · '+note.title);
                button.textContent = note.title;
                button.onclick = () => openSpecialNoteModalById(note.id);
                host.append(button);
            }
        }
        display();
    }
    refreshNotes();
    if (find(today)) find(today).id = 'pc-current';
    if (location.hash === '#pc-current') find(today)?.scrollIntoView({block:'center'});
    return { refreshNotes };
})();
