(() => {
    const byId = id => document.getElementById(id);
    const num = n => Number(n).toLocaleString('ko-KR', {maximumFractionDigits: 2});
    const today = () => getCurrentDateTimeLocalValue().slice(0,10);
    const storageKey = 'yemat-material-status';
    function remember(flow) {
        try { sessionStorage.setItem(storageKey, flow); } catch {}
    }
    const receipt = byId('receiptCompleteModal');
    const outbound = byId('exportCompleteModal');
    const actual = byId('receiptActualQty');
    const shipped = byId('exportCompleteActualQty');
    if (!receipt || !outbound) return;

    shipped.type = 'number';
    shipped.step = shipped.min = '0.1';
    shipped.className = 'receipt-actual-qty';
    byId('exportSummaryQty').after(shipped);
    for (const modal of [receipt, outbound]) {
        const incoming = modal === receipt;
        const qty = incoming ? actual : shipped;
        const form = modal.querySelector('form');
        const summary = modal.querySelector('.receipt-modal-summary');
        const help = modal.querySelector('.receipt-help');
        const submit = form.querySelector('[type=submit]');
        modal.setAttribute('role','dialog');
        modal.setAttribute('aria-modal','true');
        modal.setAttribute('aria-labelledby',incoming ? 'receiptModalTitle' : 'exportModalTitle');
        modal.querySelector('.receipt-modal-close').setAttribute('aria-label','닫기');
        qty.inputMode = 'decimal';
        qty.setAttribute('aria-label', incoming ? '실입고 수량' : '실반출 수량');
        summary.lastElementChild.querySelector('.receipt-summary-label').textContent = qty.getAttribute('aria-label');
        summary.insertAdjacentHTML('afterend', '<div class="mc-check"><button type="button"></button><output aria-live="polite"></output></div><div class="mc-context"></div>');
        const reset = form.querySelector('.mc-check button');
        const result = form.querySelector('output');
        const review = form.querySelector('.mc-context');
        const date = byId(incoming ? 'receiptProcessedDate' : 'exportProcessedDate');
        date.parentElement.classList.add('mc-time');
        date.nextElementSibling.setAttribute('aria-label','처리 시간');
        let requested, unit, bulk, edit;
        function refresh() {
            if (bulk) return;
            const delta = Math.round((Number(qty.value) - requested)*100)/100;
            let error = '';
            if (incoming) {
                const parts = [...form.querySelectorAll('.js-receipt-split-qty')];
                if (parts.some(el => !(Number(el.value)>0))) error = '각 로트에 수량을 남겨 주세요';
                if (parts.length && Math.abs(parts.reduce((s,el)=>s+Number(el.value),0)-Number(qty.value))>.001)
                    error = '로트 합계가 실입고 수량을 초과합니다';
                byId('receiptReceivingDate').required = !parts.length;
            } else if (delta>0) error = '요청 수량까지만 반출할 수 있습니다';
            qty.setCustomValidity(error);
            if (incoming) {
                if(error) byId('receiptSplitTotal').classList.add('mc-warn');
                else byId('receiptSplitTotal').classList.remove('mc-warn');
                if(error) byId('receiptSplitTotal').textContent=error;
            }
            result.textContent = error || (!qty.validity.valid ? '수량을 확인해 주세요' :
                delta ? '요청보다 '+num(Math.abs(delta))+' '+unit+(delta>0?' 많음':' 적음') : '요청과 동일');
            result.classList.toggle('mc-warn', !!error || !!delta);
            submit.textContent = !qty.validity.valid ? '수량 확인 필요' :
                num(qty.value)+' '+unit+(edit ? ' 수정 저장' : incoming ? ' 입고 완료' : ' 반출 완료');
        }
        function prepare(buttons) {
            const data = buttons[0].dataset;
            bulk = !incoming && byId('exportCompleteModalRequestIds').childElementCount>0;
            edit = data.mode==='edit';
            requested = Number(data.requested || data.qty);
            unit = data.unit;
            qty.setCustomValidity('');
            qty.disabled = bulk;
            qty.required = !bulk;
            summary.hidden = reset.parentElement.hidden = bulk;
            reset.textContent = '요청량 적용 · '+num(requested)+' '+unit;
            review.replaceChildren();
            for (const btn of buttons) {
                const card = btn.closest('article');
                const lines = [bulk ? btn.dataset.name+' · '+num(btn.dataset.qty)+' '+btn.dataset.unit : '',
                    card?.querySelector('.mc-lot')?.textContent, card?.querySelector('.mc-note')?.textContent].filter(Boolean);
                if (!lines.length) continue;
                const line = document.createElement('div');
                line.textContent = lines.join('  /  ');
                review.append(line);
            }
            if (incoming) {
                byId('receiptModalCaption').textContent = edit ? '저장하면 기존 입고 재고가 다시 계산됩니다.' :
                    '실제로 받은 수량과 자재에 표시된 날짜를 확인하세요.';
                help.textContent = edit ? '기존 로트 기준입니다.' : '최근 로트의 날짜를 불러왔습니다. 입고일은 자재 기준, 처리일은 작업 기록 기준입니다.';
                byId('receiptReceivingDate').closest('.receipt-field').classList.toggle('mc-old', !!data.receivingDate && data.receivingDate!==today() && !edit);
            } else {
                shipped.max = data.qty;
                byId('exportModalCaption').textContent = bulk ? '선택한 각 로트에서 아래 수량만큼 차감합니다.' : '해당 로트에서 실제 반출한 수량만 차감합니다.';
                help.textContent = bulk ? '모든 항목에 같은 처리 시각과 메모가 적용됩니다.' : '요청량보다 적게 반출해도 이 요청은 완료됩니다.';
                if (bulk) submit.textContent = buttons.length+'건 반출 완료';
            }
            refresh();
            requestAnimationFrame(()=>{
                modal.querySelector('.receipt-modal-body').scrollTop=0;
                (bulk ? date : qty).focus({preventScroll:true});
                if(!bulk) qty.select();
            });
        }
        reset.onclick = () => { qty.value=requested; qty.dispatchEvent(new Event('input',{bubbles:true})); };
        form.addEventListener('input', refresh);
        if (incoming) {
            const day = byId('receiptReceivingDate');
            const quick = document.createElement('button');
            quick.type='button';
            quick.textContent='오늘';
            quick.onclick=()=>{ day.value=today(); day.dispatchEvent(new Event('input',{bubbles:true})); };
            day.oninput=()=>day.closest('.receipt-field').classList.remove('mc-old');
            day.previousElementSibling.lastElementChild.replaceWith(quick);
            form.addEventListener('click',e=>{
                if(e.target.closest('#receiptSplitToggleBtn,.receipt-split-add,.receipt-split-remove')){
                    const split=byId('receiptSplitEnabled').value==='1';
                    form.classList.toggle('mc-divided',split);
                    refresh();
                    if(split) Array.from(form.querySelectorAll('.js-receipt-split-qty:not([readonly])')).pop()?.focus();
                }
            });
            // Disabled date fields must still occupy a slot in the server's parallel lists.
            form.addEventListener('formdata',e=>{
                for(const name of ['split_manufacture_date[]','split_expiry_date[]']){
                    e.formData.delete(name);
                    form.querySelectorAll('[name="'+name+'"]').forEach(el=>e.formData.append(name,el.value));
                }
            });
        }
        document.querySelectorAll(incoming ? '.js-open-receipt-complete' : '.js-open-export-complete').forEach(btn=>{
            btn.addEventListener('click',()=>{
                if(incoming) form.classList.toggle('mc-divided',byId('receiptSplitEnabled').value==='1');
                prepare([btn]);
            });
        });
        form.addEventListener('submit', e=>{
            if(submit.disabled){e.preventDefault();return;}
            submit.disabled=true;
            remember(incoming?'issue':'export');
        });
        window.addEventListener('pageshow',()=>submit.disabled=false);
        if (!incoming) {
            const many = document.querySelector('.mc-many');
            if(many) many.onclick=()=>{
                const buttons=[...document.querySelectorAll('.mc article input:checked')].map(el=>el.closest('article').querySelector('.mc-next'));
                if (!buttons.length) return;
                openExportCompleteModal({mode:'bulk',requestIds:buttons.map(b=>b.dataset.reqId),requestCount:buttons.length});
                prepare(buttons);
            };
        }
    }

    document.querySelectorAll('.mc').forEach(board=>{
        const search = board.querySelector('input[type=search]');
        if (!search) return;
        const cards=[...board.querySelectorAll('article')];
        const all=board.querySelector('.mc-all');
        const many=board.querySelector('.mc-many');
        const visible=()=>cards.filter(card=>!card.hidden);
        function sync(){
            const shown=visible();
            board.querySelector('.mc-empty').hidden=!!shown.length;
            if (!all) return;
            const count=board.querySelectorAll('article input:checked').length;
            many.disabled=!count;
            many.textContent='선택 '+count+'건 반출 검토';
            all.checked=!!count && count===shown.length;
            all.indeterminate=!!count && !all.checked;
            all.disabled=!shown.length;
        }
        search.oninput=()=>{
            const terms=search.value.toLowerCase().split(/[\s,]+/);
            cards.forEach(card=>{
                card.hidden=!terms.every(term=>card.textContent.toLowerCase().includes(term));
                if(card.hidden && all) card.querySelector('input').checked=false;
            });
            sync();
        };
        if (all) all.onchange=()=>visible().forEach(card=>card.querySelector('input').checked=all.checked);
        board.addEventListener('change',sync);
        board.addEventListener('click',e=>{
            const card=e.target.closest('article');
            if(!card || e.target.closest('input,button,form') || window.getSelection().toString()) return;
            card.querySelector(all?'input':'.mc-next')?.click();
        });
        sync();
    });
    document.addEventListener('click',e=>{
        const send=e.target.closest('.mr [data-action=send]');
        if(send?.disabled) remember(send.closest('.mr').dataset.kind);
        const jump=e.target.closest('[data-status-link]');
        if(jump){
            const target=byId(jump.dataset.statusLink);
            target.click();
            target.scrollIntoView({block:'start'});
            target.focus({preventScroll:true});
        }
    });
    try {
        const flow=sessionStorage.getItem(storageKey);
        sessionStorage.removeItem(storageKey);
        if(flow && new URLSearchParams(location.search).get('req_tab')===flow)
            window.addEventListener('load',()=>requestAnimationFrame(()=>byId(flow+'StatusPendingBtn')?.scrollIntoView({block:'start'})));
    } catch {}
})();
