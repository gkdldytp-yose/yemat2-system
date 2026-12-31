(() => {
    const colors = {blue:'일반',amber:'주의',rose:'중요',green:'입고',cyan:'출고',violet:'점검'};
    window.getSpecialNoteColorMeta = value => {
        const key = value==='red' ? 'rose' : Object.hasOwn(colors,value) ? value : 'blue';
        return {key,label:colors[key]};
    };
    const sn = name => document.getElementById('sn-'+name);
    const modal = document.getElementById('specialNoteModal');
    const form = document.getElementById('specialNoteForm');
    const title = document.getElementById('specialNoteTitle');
    const content = document.getElementById('specialNoteContent');
    const submit = document.getElementById('specialNoteSubmitBtn');
    const today = document.getElementById('calendarView').dataset.today;
    const pad = n => String(n).padStart(2,'0');
    const calendarMonth=String(currentYear).padStart(4,'0')+'-'+pad(currentMonth);
    const sorted = () => [...dates].sort();
    const fingerprint = () => JSON.stringify([title.value,content.value,color,sorted()]);
    const dateLabel = key => key+' ('+'일월화수목금토'[new Date(key).getUTCDay()]+')';
    let note, mode, color, dates, multi, month, initial, busy=false, toastTimer;
    function button(text,click) {
        const b=document.createElement('button');
        b.type='button';
        b.textContent=text;
        b.onclick=click;
        return b;
    }
    function preview(){
        sn('preview').dataset.color=color;
        sn('preview').textContent=title.value.trim()||'제목을 입력하세요';
        for(const b of sn('colors').children)b.setAttribute('aria-pressed',b.dataset.color===color);
    }
    for(const [key,label] of Object.entries(colors)){
        const b=button(label,()=>{color=key;preview();});
        b.dataset.color=key;
        sn('colors').append(b);
    }
    title.oninput=preview;
    function summary(){
        sn('count').textContent=dates.size+'일 선택';
        sn('clear').disabled=!dates.size;
        sn('single').setAttribute('aria-pressed',!multi);
        sn('multi').setAttribute('aria-pressed',multi);
        sn('dates').replaceChildren(...sorted().map(key=>{
            const b=button(dateLabel(key)+' ×',()=>{dates.delete(key);summary();});
            b.setAttribute('aria-label',key+' 선택 해제');
            return b;
        }));
        for(const b of sn('days').children)b.setAttribute('aria-pressed',dates.has(b.dataset.date));
        sn('hint').textContent=mode==='edit'?'선택한 특이사항 한 건만 변경됩니다.':
            multi?'날짜별로 각각 등록되며, 이후 개별 수정할 수 있습니다.':'달력에서 등록할 날짜를 선택하세요.';
        if(submit)submit.textContent=mode==='edit'?'수정 저장':dates.size>1?dates.size+'일 등록':'등록';
    }
    function calendar(){
        sn('month').value=month;
        sn('prev').disabled=month==='0001-01';
        sn('next').disabled=month==='9998-12';
        const date=new Date(month+'-01');
        const first=date.getUTCDay();
        date.setUTCMonth(date.getUTCMonth()+1,0);
        sn('days').replaceChildren();
        for(let day=1;day<=date.getUTCDate();day++){
            const key=month+'-'+pad(day);
            const b=button(day,()=>{
                if(multi && dates.has(key))dates.delete(key);
                else{
                    if(!multi)dates.clear();
                    dates.add(key);
                }
                sn('error').textContent='';
                summary();
            });
            if(day===1)b.style.gridColumnStart=first+1;
            b.dataset.date=key;
            b.dataset.weekday=(day+first-1)%7;
            b.setAttribute('aria-label',dateLabel(key));
            if(key===today)b.setAttribute('aria-current','date');
            sn('days').append(b);
        }
        summary();
    }
    function move(delta){
        const date=new Date(month+'-01');
        date.setUTCMonth(date.getUTCMonth()+delta);
        month=date.toISOString().slice(0,7);
        calendar();
    }
    sn('prev').onclick=()=>move(-1);
    sn('next').onclick=()=>move(1);
    sn('month').onchange=e=>{
        if(e.target.value && e.target.validity.valid)month=e.target.value;
        calendar();
    };
    sn('today').onclick=()=>{
        if(!multi)dates.clear();
        dates.add(today);
        month=today.slice(0,7);
        calendar();
    };
    sn('clear').onclick=()=>{dates.clear();summary();};
    sn('single').onclick=()=>{
        if(dates.size>1){
            const keep=sorted()[0];
            if(!confirm(keep+'만 남기고 다른 날짜를 해제할까요?'))return;
            dates=new Set([keep]);
            month=keep.slice(0,7);
        }
        multi=false;
        calendar();
    };
    sn('multi').onclick=()=>{multi=true;summary();};

    function display(next){
        mode=next;
        const view=mode==='view';
        sn('heading').textContent={view:'특이사항 상세',edit:'특이사항 수정',create:'특이사항 등록',copy:'특이사항 복사'}[mode];
        modal.dataset.mode=mode;
        sn('view').hidden=!view;
        form.hidden=view;
        sn('modes').hidden=mode==='edit';
        sn('cancel').textContent=view?'닫기':'취소';
        sn('error').textContent='';
        if(submit){
            for(const key of ['edit','delete','copy'])sn(key).hidden=!view;
            sn('shortcut').hidden=submit.hidden=view;
        }
        if(!modal.open)modal.showModal();
        if(view)sn('cancel').focus();
        else title.focus({preventScroll:true});
        (view?sn('view'):form).scrollTop=0;
    }
    function view(item){
        note=item;
        const meta=getSpecialNoteColorMeta(note.note_color);
        sn('badge').dataset.color=meta.key;
        sn('badge').textContent=meta.label;
        sn('date').textContent=dateLabel(note.note_date);
        sn('subject').textContent=note.title;
        sn('text').hidden=!note.content;
        sn('text').textContent=note.content;
        sn('author').textContent=[note.created_by && '등록 '+note.created_by,
            note.updated_at!==note.created_at && note.updated_by && '수정 '+note.updated_by].filter(Boolean).join(' · ');
        display('view');
    }
    function compose(next,keys){
        if(!ensureScheduleAdminPermission())return;
        dates=new Set(keys.filter(Boolean));
        multi=dates.size>1;
        month=sorted()[0]?.slice(0,7)||calendarMonth;
        title.value=note?.title||'';
        content.value=note?.content||'';
        color=getSpecialNoteColorMeta(note?.note_color).key;
        display(next);
        calendar();
        preview();
        initial=fingerprint();
    }
    window.openSpecialNoteModal=(day='')=>{
        note=null;
        compose('create',[day || (calendarMonth===today.slice(0,7)?today:'')]);
    };
    window.openSpecialNoteModalById=id=>{
        const item=getSpecialNoteById(id);
        if(item)view(item);
    };
    window.openSpecialNoteModalFromScheduleModal=(keys)=>{
        if(!ensureScheduleAdminPermission())return;
        note=null;
        compose('create',keys);
    };
    function cancel(closeAll=false){
        if(busy)return;
        if(mode!=='view' && initial!==fingerprint()&&!confirm('저장하지 않은 변경 사항을 버릴까요?'))return;
        if(!closeAll && (mode==='edit'||mode==='copy'))view(note);
        else modal.close();
    }
    sn('cancel').onclick=()=>cancel();
    sn('close').onclick=()=>cancel(true);
    modal.oncancel=e=>{e.preventDefault();cancel();};
    modal.onclick=e=>{if(e.target===modal)cancel();};
    if(!submit)return;
    sn('edit').onclick=()=>compose('edit',[note.note_date]);
    sn('copy').onclick=()=>compose('copy',[]);
    function notify(text){
        clearTimeout(toastTimer);
        sn('toast').hidden=false;
        sn('toast').textContent=text;
        toastTimer=setTimeout(()=>sn('toast').hidden=true,4000);
    }
    async function commit(path,body,message){
        if(busy)return;
        busy=true;
        form.inert=true;
        sn('bottom').inert=true;
        sn('error').textContent='';
        try{
            const response=await fetch('/schedules/special-notes/'+path,{
                method:'POST',headers:{'Content-Type':'application/json'},
                body:JSON.stringify({...body,workplace:CURRENT_SCHEDULE_WORKPLACE})
            });
            if(response.redirected || !response.headers.get('content-type')?.includes('application/json'))
                throw new Error('로그인 상태와 작업장 권한을 확인해 주세요.');
            const result=await response.json();
            if(!response.ok||!result.ok)throw new Error(result.message||'저장에 실패했습니다.');
            if(mode==='edit'||mode==='view')specialNotes=specialNotes.filter(n=>n.id!==note.id);
            specialNotes.push(...(result.notes||[]));
            modal.close();
            productionCalendar.refreshNotes();
            notify(message);
        }catch(error){sn('error').textContent=error.message;}
        finally{busy=false;form.inert=false;sn('bottom').inert=false;}
    }
    sn('delete').onclick=()=>{
        if(confirm(note.note_date+'의 “'+note.title+'” 특이사항을 삭제할까요?'))
            commit('delete/'+note.id,{original:note},'특이사항을 삭제했습니다.');
    };
    form.onsubmit=e=>{
        e.preventDefault();
        if(!dates.size){
            sn('error').textContent='등록 날짜를 선택해 주세요.';
            sn('days').querySelector('button').focus();
            return;
        }
        if(!title.value.trim()){
            sn('error').textContent='제목을 입력해 주세요.';
            title.focus();
            return;
        }
        const edit=mode==='edit';
        const label=dates.size===1?sorted()[0]:dates.size+'일';
        commit('save',{note_id:edit?note.id:null, original:edit?note:null, note_color:color,
            title:title.value.trim(),content:content.value.trim(),dates:sorted()},
            label+' 특이사항을 '+(edit?'수정':'등록')+'했습니다.');
    };
    form.onkeydown=e=>{
        if(e.key==='Enter'&&(e.ctrlKey||e.metaKey)&&!e.isComposing){
            e.preventDefault();form.requestSubmit();
        }
    };
})();
