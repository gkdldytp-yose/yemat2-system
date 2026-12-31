(() => {
    const root=document.getElementById('stocktake');
    const el=id=>document.getElementById('ia-'+id);
    const table=document.getElementById('inventoryAuditTable');
    const fmt=n=>n.toLocaleString('ko-KR',{maximumFractionDigits:9});
    const qs=new URLSearchParams(location.search);
    const fields={site:'wp',category:'category',product:'product_id',field:'search_field',search:'q'};
    const all=selector=>Array.from(root.querySelectorAll(selector));
    const rows=Array.from(table.tBodies[0].rows, tr=>{
        const [workplace,category,code,name,lot,date]=Array.from(tr.cells,c=>c.textContent.trim());
        const {id,type,stock,unit,products}=tr.dataset;
        const r={tr,workplace,category,code,name,lot,date,inv_id:Number(id),inv_type:type,unit,
            stock:Number(stock),products:products.split(','),input:tr.querySelector('input'),
            kind:type==='material'?'material':'raw'};
        r.all=[name,code,lot,date,category,workplace].join(' ');
        tr.cells[6].textContent=fmt(r.stock)+' '+unit;
        tr.querySelector('.ia-item').onclick=()=>r.kind==='raw'?openRawLotModal(r.inv_id):openMaterialDetailModal(r.inv_id,workplace);
        return r;
    });
    let kind=qs.get('inventory_type')||'all',state='all',sort='',dir=1,visible=[],changes=[],saving=false;
    if(!['raw','material'].includes(kind)) kind='all';
    for(const [id,param] of Object.entries(fields)){
        const value=qs.get('inventory_'+param);
        if(value) el(id).value=value;
        if(el(id).selectedIndex===-1) el(id).selectedIndex=0;
    }
    function measure(r) {
        const text=r.input?.value.trim()||'';
        const valid=/^(?:\d+|\d{1,3}(?:,\d{3})+)(?:\.\d{1,9})?$/.test(text);
        const value=Number(text.replaceAll(',',''));
        r.actual=text && valid && Number.isFinite(value) && value<=Number.MAX_SAFE_INTEGER ? value:null;
        r.delta=r.actual==null?null:Number((r.actual-r.stock).toFixed(9));
        r.state=!r.input?'view':!text?'empty':r.actual==null?'invalid':r.delta>0?'plus':r.delta<0?'minus':'same';
        r.tr.dataset.result=r.state;
        r.input?.setAttribute('aria-invalid',r.state==='invalid');
        r.tr.cells[8].textContent=r.state==='invalid'?'입력 확인':r.delta==null?'–':r.delta===0?'일치':(r.delta>0?'+':'')+fmt(r.delta);
    }
    rows.forEach(measure);
    const dirty=()=>rows.some(r=>r.input?.value.trim());
    window.addEventListener('beforeunload',e=>{
        if(dirty()){ e.preventDefault(); e.returnValue=''; }
    });
    function update(editing=null) {
        const site=el('site').value,product=el('product').value,category=el('category').value;
        const terms=el('search').value.trim().toLowerCase().split(/[\s,]+/);
        const matched=rows.filter(r=>(site==='all'?r.workplace!=='물류':site===r.workplace)
            && (!product||r.products.includes(product)) && (!category||r.category===category)
            && terms.every(word=>r[el('field').value].toLowerCase().includes(word)));
        for(const b of all('[data-kind]')){
            b.setAttribute('aria-pressed',kind===b.dataset.kind);
            b.querySelector('b').textContent=matched.filter(r=>b.dataset.kind==='all'||r.kind===b.dataset.kind).length;
        }
        const base=matched.filter(r=>kind==='all'||kind===r.kind);
        for(const b of all('[data-state]')){
            b.setAttribute('aria-pressed',state===b.dataset.state);
            b.querySelector('b').textContent=base.filter(r=>b.dataset.state==='all'||r.state===b.dataset.state).length;
            b.hidden=(!el('review')||site==='물류') && b.dataset.state!=='all';
        }
        visible=base.filter(r=>state==='all'||r.state===state||r===editing);
        const shown=new Set(visible);
        for(const r of rows) r.tr.hidden=!shown.has(r);
        el('empty').hidden=!!visible.length;
        table.hidden=!visible.length;
        root.classList.toggle('ia-material',kind==='material');
        const invalid=rows.filter(r=>r.state==='invalid');
        changes=rows.filter(r=>r.state==='plus'||r.state==='minus');
        const counted=rows.filter(r=>r.actual!=null).length;
        el('progress').textContent='표시 '+visible.length+'건'+(el('review')?'　전체 입력 '+counted+'건':'');
        el('hint').textContent=invalid.length?'잘못된 입력 '+invalid.length+'건 · 0 이상의 숫자를 입력하세요.':
            site==='물류'?'물류 재고는 조회 전용입니다.':el('review')?'현재고가 있는 항목만 표시 · 빈칸은 제외, 0은 재고 없음 · Enter로 다음 입력':'현재고가 있는 항목만 표시';
        if(el('review')){
            el('review').disabled=(!changes.length&&!invalid.length)||saving;
            el('review').textContent=invalid.length?'오류 확인':'실재고 반영 '+changes.length+'건';
            el('clear').disabled=!dirty()||saving;
            el('export').disabled=!visible.length||visible.some(r=>r.state==='invalid');
        }
        el('print').disabled=!visible.length||visible.some(r=>r.state==='invalid');
    }
    function filter() {
        state='all';
        const site=el('site').value;
        if(kind==='raw' && el('category').value && el('category').value!=='원초')kind='material';
        if(kind==='material' && el('category').value==='원초')kind='raw';
        for(const opt of el('product').options){
            opt.hidden=!!opt.value && !['all','공통','물류'].includes(site) && opt.dataset.site!==site && opt.dataset.site!=='공통';
            if(opt.hidden && opt.selected) el('product').value='';
        }
        update();
    }
    function reset() {
        for(const id of Object.keys(fields)) {
            if(id==='search') el(id).value='';
            else el(id).selectedIndex=0;
        }
        kind='all';
        filter();
    }
    for(const id of Object.keys(fields)) el(id).oninput=filter;
    el('reset').onclick=reset;
    all('[data-kind]').forEach(b=>b.onclick=()=>{kind=b.dataset.kind;el('category').value='';filter();});
    all('[data-state]').forEach(b=>b.onclick=()=>{state=b.dataset.state;update();});
    all('[data-sort]').forEach(b=>b.onclick=()=>{
        const key=b.dataset.sort;
        dir=sort===key?-dir:1;
        sort=key;
        all('[data-sort]').forEach(btn=>btn.parentElement.setAttribute('aria-sort',btn!==b?'none':dir===1?'ascending':'descending'));
        rows.sort((a,b)=>{
            if(a[key]==null || b[key]==null) return Number(a[key]==null)-Number(b[key]==null);
            return dir*(typeof a[key]==='number'?a[key]-b[key]:a[key].localeCompare(b[key],'ko',{numeric:true}));
        });
        table.tBodies[0].append(...rows.map(r=>r.tr));
        update();
    });
    for(const r of rows.filter(r=>r.input)){
        r.input.oninput=()=>{
            el('message').textContent='';
            measure(r);
            update(r);
        };
        r.input.onblur=()=>{
            if(state!=='all' && state!==r.state) {
                // Let the next field or action receive the click before the row disappears.
                setTimeout(()=>{if(document.activeElement!==r.input)update(rows.find(row=>row.input===document.activeElement));},150);
            }
        };
        r.input.onkeydown=e=>{
            if(e.key!=='Enter'||e.isComposing)return;
            e.preventDefault();
            if(r.state==='invalid')return;
            const next=visible[visible.indexOf(r)+(e.shiftKey?-1:1)]?.input;
            if(next){next.focus();next.select();}
        };
    }
    const payload=r=>({inv_id:r.inv_id,inv_type:r.inv_type,workplace:r.workplace,current_stock:r.stock,actual_stock:r.actual});
    const modal=el('confirm');
    if(el('review')){
        el('clear').onclick=()=>{
            if(!confirm('필터로 숨긴 항목까지 모든 입력값을 지울까요?'))return;
            rows.forEach(r=>{if(r.input)r.input.value='';measure(r);});
            state='all';update();
        };
        el('review').onclick=()=>{
            update();
            const bad=rows.find(r=>r.state==='invalid');
            if(bad){reset();bad.input.focus();return;}
            const body=modal.querySelector('tbody');
            body.replaceChildren();
            for(const r of changes){
                const tr=body.insertRow();
                tr.dataset.result=r.state;
                [r.workplace,r.name+' · '+r.code,r.lot+' / '+r.date,fmt(r.stock)+' '+r.unit,fmt(r.actual)+' '+r.unit,r.tr.cells[8].textContent]
                    .forEach(v=>tr.insertCell().textContent=v);
            }
            const hidden=changes.filter(r=>r.tr.hidden).length;
            el('warning').textContent=`총 ${changes.length}건을 반영합니다. ${hidden?'현재 필터 밖의 '+hidden+'건도 포함됩니다. ':''}실재고 0 입력은 ${changes.filter(r=>r.actual===0).length}건입니다.`;
            el('error').textContent='';
            modal.showModal();
        };
        el('cancel').onclick=()=>modal.close();
        modal.oncancel=e=>{if(saving)e.preventDefault();};
        el('apply').onclick=async()=>{
            if(saving)return;
            saving=el('apply').disabled=el('cancel').disabled=true;
            try{
                const response=await fetch('/integrated-management/inventory-audit/apply',{
                    method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({rows:changes.map(payload)})});
                const result=await response.json();
                if(!response.ok||!result.ok){el('error').textContent=result.message;return;}
                for(const r of rows){
                    if(r.actual==null)continue;
                    r.stock=r.actual;
                    r.tr.cells[6].textContent=fmt(r.stock)+' '+r.unit;
                    r.input.value='';measure(r);
                }
                for(const r of rows.filter(r=>r.stock===0))r.tr.remove();
                for(let i=rows.length-1;i>=0;i--)if(rows[i].stock===0)rows.splice(i,1);
                state='all';modal.close();
                el('message').textContent=result.applied_count+'건을 반영했습니다.';
            }catch{el('error').textContent='저장 결과를 확인할 수 없습니다. 재고를 다시 확인해 주세요.';}
            finally{saving=el('apply').disabled=el('cancel').disabled=false;update();}
        };
        el('export').onclick=async()=>{
            update();
            if(!visible.length)return;
            try{
                const response=await fetch('/integrated-management/inventory-audit/export',{
                    method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(visible.map(payload))});
                if(!response.ok)return alert((await response.json()).message);
                if(response.redirected)throw new Error();
                const a=document.createElement('a');
                a.href=URL.createObjectURL(await response.blob());
                a.download='재고조사_'+new Date().toLocaleDateString('sv-SE')+'.xlsx';
                a.click();
                setTimeout(()=>URL.revokeObjectURL(a.href),30000);
            }catch{alert('엑셀 다운로드에 실패했습니다. 로그인 상태를 확인해 주세요.');}
        };
    }
    el('print').onclick=()=>{
        update();
        if(!visible.length)return;
        const sheet=document.createElement('section');
        sheet.id='ia-paper';
        const pageStyle=document.createElement('style');
        pageStyle.textContent='@page { size: A4 landscape; margin: 10mm; }';
        sheet.innerHTML='<h2>재고 조사표</h2><table><thead><tr></tr></thead><tbody></tbody></table>';
        sheet.querySelector('h2').textContent+=' · '+new Date().toLocaleDateString('ko-KR')+' · '+visible.length+'건';
        for(const b of all('[data-sort]'))sheet.querySelector('tr').insertCell().textContent=b.textContent;
        for(const r of visible){
            const row=sheet.querySelector('tbody').insertRow();
            Array.from(r.tr.cells).forEach((c,i)=>row.insertCell().textContent=i===7?r.input?.value||'':i===8&&r.actual==null?'':c.textContent.trim());
        }
        sheet.append(pageStyle);
        document.body.append(sheet);
        window.print();
        sheet.remove();
    };
    filter();
})();
