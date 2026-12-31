(() => {
    const board = document.getElementById('taskBoard');
    const el = key => document.getElementById('tb-'+key);
    const form = el('form');
    const username = document.body.dataset.username;
    const base = '/dashboard/todos';
    const priorities = {high:'상',medium:'중',low:'하'};
    const esc = value => String(value ?? '').replaceAll('&','&amp;').replaceAll('<','&lt;').replaceAll('>','&gt;').replaceAll('"','&quot;');
    let data, current, tab='active', busy=false, snapshot, editor, seq=0, originalHash='';
    const scope = t => t.is_private?'private':t.is_announcement?'notice':'site';
    const msg = text => {el(form.hidden?'feedback':'error').textContent=text;};
    async function api(url, body) {
        const res=await fetch(base+url,{method:body?'POST':'GET',headers:{Accept:'application/json'},body,cache:'no-store'});
        if(res.redirected || !res.headers.get('content-type')?.includes('application/json'))
            throw new Error('로그인 상태를 확인하고 다시 시도해 주세요.');
        const result=await res.json();
        if(!res.ok)throw new Error(result.message || '요청을 처리하지 못했습니다.');
        return result;
    }
    function card(t) {
        const done=t.todo_status==='completed', mine=t.created_by===username;
        const author=t.created_by_name || t.created_by || '작성자 미상';
        const due=done?'':t.is_overdue?'기한 경과':t.due_date===data.today?'오늘 마감':t.is_due_soon?'마감 임박':'';
        const badge=t.is_private?'나만 보기':t.is_announcement?'전체 공지':'작업장 공유';
        const action=(value,label)=>`<button data-act="${value}">${label}</button>`;
        const toggle=t.todo_status==='processing'?action('info_needed','정보 보강 필요'):action('processing','처리중으로 변경');
        const controls=t.can_manage ? `<div class="tb-group tb-actions">
            ${done?action('processing','↶ 처리중 복귀'):action('completed','✓ 완료')}
            ${action('edit','수정')}
            <button data-more aria-expanded="false" aria-label="추가 작업" title="추가 작업">•••</button>
            <div class="tb-more" hidden>${done?'':toggle}${action('delete','삭제')}</div>
        </div>`:'';
        const avatar=Array.from(author.trim())[0]||'?';
        const date=t.created_at?.slice(0,10);
        const stamp=date===data.today?'오늘':date;
        const details=t.detail_html||t.detail;
        return `<article data-id="${t.id}" class="${mine?'tb-own':''} ${t.is_announcement?'tb-notice':''}">
            <span class="tb-avatar" aria-hidden="true" data-tone="${avatar.codePointAt(0)%4}">${esc(avatar)}</span>
            <div class="tb-thread">
                <div class="tb-author">
                    <strong>${esc(author)}${mine?' (나)':''}</strong>
                    <span>${badge}</span><time title="${esc(t.created_at)}">${esc(stamp)}</time>
                </div>
                <div class="tb-bubble">
                    <div class="tb-labels">
                        <b data-status="${t.todo_status}">${esc(t.status_label)}</b>
                        ${t.importance?`<span class="tb-${t.importance}">중요도 ${priorities[t.importance]}</span>`:''}
                        ${t.due_date?`<span class="tb-due ${due?'tb-alert':''}">${due||'마감'} ${esc(t.due_date)}</span>`:''}
                    </div>
                    <h3>${esc(t.title)}</h3>
                    ${details?`<div class="tb-body ${t.detail_html?'':'tb-plain'}">${t.detail_html||esc(t.detail)}</div>`:''}
                    <div class="tb-foot">
                    ${done?`<small>${esc(t.done_by_name||t.done_by)} · ${esc(t.done_at?.slice(0,16))} 완료</small>`:
                      t.updated_at?`<small>${esc(t.updated_at.slice(0,16))} 변경</small>`:''}
                    ${controls}
                    </div>
                </div>
            </div>
        </article>`;
    }
    function render(focusId) {
        if(!data)return;
        const done=tab==='done';
        el('range').hidden=!done;
        el('sort').hidden=done;
        const groups={active:data.active,done:data.done,
            processing:data.active.filter(t=>t.todo_status==='processing'),
            info_needed:data.active.filter(t=>t.todo_status==='info_needed'),
            overdue:data.active.filter(t=>t.is_overdue),soon:data.active.filter(t=>t.is_due_soon)};
        board.querySelectorAll('[data-list]').forEach(b=>{
            b.setAttribute('aria-pressed',tab===b.dataset.list);
            b.querySelector('b').textContent=groups[b.dataset.list].length;
        });
        const words=el('search').value.trim().toLowerCase().split(/\s+/);
        const filter=el('scope').value,rank=el('rank').value;
        const result=groups[tab].filter(t=>{
            const text=[t.title,t.detail,t.created_by,t.created_by_name,t.done_by_name,t.done_by].join(' ').toLowerCase();
            return words.every(w=>text.includes(w)) && (!rank||rank===t.importance) &&
                (!filter||(filter==='mine'?t.created_by===username:filter===scope(t)));
        });
        if(!done && el('sort').value==='recent')result.sort((a,b)=>b.id-a.id);
        if(!done && el('sort').value==='priority'){
            const weight={high:3,medium:2,low:1};
            result.sort((a,b)=>(weight[b.importance]||0)-(weight[a.importance]||0));
        }
        el('reset').hidden=!(filter||rank||el('search').value||el('sort').value!=='due');
        el('count').textContent=filter||rank||el('search').value ? '검색 결과 '+result.length+'건' :
            done?'완료일 최신순':tab==='soon'?'오늘부터 3일 이내':'';
        el('list').classList.toggle('tb-solo',result.every(t=>t.created_by===username));
        el('list').innerHTML=result.map(card).join('') || '<p>조건에 맞는 업무가 없습니다.</p>';
        el('list').querySelectorAll('.tb-body a').forEach(link=>{
            link.target='_blank';
            link.rel='noopener noreferrer';
        });
        el('list').querySelectorAll('.tb-body').forEach(body=>{
            if(body.scrollHeight<=225 || body.querySelector('table'))return;
            const button=document.createElement('button');
            button.className='tb-expand';
            button.textContent='더 보기 ↓';
            button.setAttribute('aria-expanded','false');
            body.classList.add('tb-clamped');
            button.onclick=()=>{
                const collapsed=body.classList.toggle('tb-clamped');
                button.textContent=collapsed?'더 보기 ↓':'접기 ↑';
                button.setAttribute('aria-expanded',String(!collapsed));
                if(collapsed)body.closest('article').scrollIntoView({block:'nearest'});
            };
            body.after(button);
        });
        const row=focusId && el('list').querySelector('[data-id="'+Number(focusId)+'"]');
        if(row){
            row.classList.add('tb-focus');
            row.querySelector('.tb-expand')?.click();
            row.scrollIntoView({block:'nearest'});
        }
    }
    function reset(){
        ['search','scope','rank'].forEach(k=>el(k).value='');
        el('sort').value='due';
    }
    async function refresh(focusId, notice='') {
        const start=el('start').value,end=el('end').value;
        if(Boolean(start) !== Boolean(end) || start>end){
            if(data){
                el('start').value=data.filters.completed_from;
                el('end').value=data.filters.completed_to;
            }
            return msg('완료일 범위를 확인해 주세요.');
        }
        const params=new URLSearchParams({todo_completed_from:start,todo_completed_to:end});
        const token=++seq;
        msg('불러오는 중…');
        try{
            const result=await api('/board?'+params);
            if(token!==seq)return;
            data=result;
            el('site').textContent=data.workplace;
            el('start').value=data.filters.completed_from;
            el('end').value=data.filters.completed_to;
            document.querySelectorAll('.nav-todo-count').forEach(n=>n.textContent=data.active.length);
            render(focusId);
            msg(notice);
        }catch(error){if(token===seq)msg(error.message);}
    }
    function open(id,completed=false){
        if(!board.open){
            originalHash=location.hash.startsWith('#todo-')?'':location.hash;
            board.showModal();
        }
        reset();
        tab=completed?'done':'active';
        history.replaceState(history.state,'',completed?'#todo-completed':'#todo-messenger');
        refresh(id);
    }
    window.openTodoMessenger=()=>open();
    window.openTodoMessengerForItem=id=>open(id);
    window.openCompletedTodoModal=()=>open(null,true);
    board.querySelectorAll('[data-list]').forEach(b=>b.onclick=()=>{
        tab=b.dataset.list;
        history.replaceState(history.state,'',tab==='done'?'#todo-completed':'#todo-messenger');
        render();
        el('list').scrollTop=0;
    });
    ['search','scope','rank','sort'].forEach(k=>el(k).oninput=()=>render());
    el('reset').onclick=()=>{reset();render();};
    el('refresh').onclick=el('period').onclick=()=>refresh();
    el('month').onclick=()=>{el('start').value=el('end').value='';refresh();};
    function values(){
        const body=new FormData(form);
        body.set('detail_format','html');
        body.set('detail',editor.read());
        body.set('is_private',Number(el('access').value==='private'));
        body.set('is_announcement',Number(el('access').value==='notice'));
        return body;
    }
    const fingerprint=()=>new URLSearchParams(values()).toString();
    const dirty=()=>!form.hidden && snapshot!==fingerprint();
    function browse(){
        form.hidden=true;
        editor?.destroy();
        editor=null;
        el('browser').hidden=el('add').hidden=el('refresh').hidden=false;
        el('add').focus();
    }
    function dismiss(){
        if(busy || (dirty()&&!confirm('저장하지 않은 내용을 버릴까요?')))return;
        if(!form.hidden)return browse();
        ++seq;
        board.close();
        history.replaceState(history.state,'',location.pathname+location.search+originalHash);
    }
    window.closeTodoMessenger=dismiss;
    board.oncancel=e=>{
        e.preventDefault();
        if(board.querySelector('[data-more][aria-expanded=true]'))closeMenus();
        else dismiss();
    };
    board.onclick=e=>{if(e.target===board)dismiss();};
    el('cancel').onclick=el('close').onclick=dismiss;
    window.addEventListener('beforeunload',e=>{if(dirty()){e.preventDefault();e.returnValue='';}});
    async function edit(item){
        if(!data||busy)return;
        const token=++seq;
        try{
            const module=await import('./todo-editor.bundle.js');
            if(token!==seq||!board.open)return;
            form.reset();
            editor=module.mount(item);
        }catch(error){
            console.error(error);
            msg('편집기를 열 수 없습니다. 새로고침 후 다시 시도해 주세요.');
            return;
        }
        current=item;
        el('browser').hidden=el('add').hidden=el('refresh').hidden=true;
        form.hidden=false;
        el('action').textContent=item?'업무 수정':'새 업무 등록';
        el('save').textContent=item?'수정 저장':'등록';
        el('title').value=item?.title||'';
        el('access').value=item?scope(item):'site';
        el('access').disabled=!!item && item.created_by!==username;
        el('importance').value=item?.importance||'';
        el('due').value=item?.due_date||'';
        el('status').value=item?.todo_status||'processing';
        snapshot=fingerprint();
        msg('');
        el('detail').scrollTop=0;
        el('title').focus();
    }
    el('add').onclick=()=>edit(null);
    async function save(action,item,body,notice){
        if(busy)return;
        busy=el('save').disabled=true;
        body.set('workplace',data.workplace);
        if(item)body.set('revision',item.revision);
        try{
            const result=await api(item?'/'+item.id+'/'+action:'',body);
            if(!form.hidden){
                browse();reset();
                tab=body.get('todo_status')==='completed'?'done':'active';
                if(tab==='done' && item?.todo_status!=='completed')el('start').value=el('end').value='';
                history.replaceState(history.state,'',tab==='done'?'#todo-completed':'#todo-messenger');
            }
            await refresh(result.id,notice);
        }catch(error){msg(error.message);}
        finally{busy=el('save').disabled=false;}
    }
    form.addEventListener('keydown',e=>{
        if(e.key==='Enter' && (e.ctrlKey || e.metaKey) && !e.isComposing){
            e.preventDefault();
            e.stopPropagation();
            form.requestSubmit();
        }
    },true);
    form.onsubmit=e=>{
        e.preventDefault();
        if(!el('title').value.trim())return msg('제목을 입력해 주세요.');
        save('edit',current,values(),current?'수정했습니다.':'등록했습니다.');
    };
    function closeMenus(){
        board.querySelectorAll('[data-more][aria-expanded=true]').forEach(btn=>{
            btn.setAttribute('aria-expanded','false');
            btn.nextElementSibling.hidden=true;
        });
    }
    board.addEventListener('click',e=>{
        const more=e.target.closest('[data-more]');
        const opening=more && more.nextElementSibling.hidden;
        closeMenus();
        if(opening){
            more.setAttribute('aria-expanded','true');
            more.nextElementSibling.hidden=false;
            more.nextElementSibling.scrollIntoView({block:'nearest'});
        }
    });
    el('list').onclick=e=>{
        const b=e.target.closest('[data-act]');
        if(!b||busy)return;
        const item=[...data.active,...data.done].find(t=>t.id===Number(b.closest('article').dataset.id));
        const action=b.dataset.act;
        if(action==='edit')return edit(item);
        if(action==='delete'){
            if(confirm('“'+item.title+'” 업무를 삭제할까요?'))save(action,item,new FormData(),'삭제했습니다.');
            return;
        }
        save('toggle',item,new URLSearchParams({todo_status:action}),action==='completed'?'완료 이력으로 이동했습니다.':'상태를 변경했습니다.');
    };
    if(['#todo-messenger','#todo-completed'].includes(location.hash))open(null,location.hash==='#todo-completed');
})();
