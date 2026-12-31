import {Editor} from '@tiptap/core';
import StarterKit from '@tiptap/starter-kit';
import {TextStyle, FontFamily, FontSize, Color} from '@tiptap/extension-text-style';
import {TableKit} from '@tiptap/extension-table';
import TextAlign from '@tiptap/extension-text-align';
import Highlight from '@tiptap/extension-highlight';

export function mount(item) {
    const get = name => document.getElementById('tb-'+name);
    const panel = get('document');
    const grid = get('grid');
    const tableButton = get('table');
    const marks = panel.querySelectorAll('[data-mark]');
    const align = panel.querySelectorAll('[data-align]');
    const font = get('font'), size = get('size'), color = get('color');
    const plain = (item?.detail || '').split(/\r?\n/).map(line => ({
        type:'paragraph',content:line?[{type:'text',text:line}]:[]
    }));
    const editor = new Editor({
        element:get('detail'), injectCSS:false,
        extensions:[
            StarterKit.configure({codeBlock:false,heading:{levels:[2,3,4]},
                link:{openOnClick:false,autolink:false,linkOnPaste:false}}),
            TextStyle,FontFamily,FontSize,Color,Highlight,
            TextAlign.configure({types:['paragraph','heading']}),
            TableKit.configure({table:{resizable:false}})
        ],
        content:item?.detail_html || {type:'doc',content:plain},
        editorProps:{
            attributes:{role:'textbox','aria-label':'상세 내용','aria-multiline':'true',spellcheck:'false'},
            handleDOMEvents:{click:(_,event)=>{
                if(event.target.closest('a'))event.preventDefault();
                return false;
            }}
        }
    });
    function update() {
        const style = editor.getAttributes('textStyle');
        font.value = style.fontFamily || '';
        size.value = style.fontSize || '';
        if(font.selectedIndex<0)font.value='';
        if(size.selectedIndex<0)size.value='';
        if(style.color)color.value=style.color;
        marks.forEach(b=>b.setAttribute('aria-pressed',editor.isActive(b.dataset.mark)));
        align.forEach(b=>b.setAttribute('aria-pressed',editor.isActive({textAlign:b.dataset.align})));
        const inTable=editor.isActive('table');
        get('cell-tools').hidden=!inTable;
        tableButton.disabled=inTable;
        panel.querySelector('[data-cmd=undo]').disabled=!editor.can().undo();
        panel.querySelector('[data-cmd=redo]').disabled=!editor.can().redo();
        if(inTable)grid.hidden=true;
    }
    function gridOpen(open) {
        grid.hidden=!open;
        tableButton.setAttribute('aria-expanded',String(open));
        get('rows').disabled=get('cols').disabled=!open;
        if(open)get('rows').select();
        else editor.commands.focus();
    }
    panel.querySelectorAll('button').forEach(b=>{
        if(b.title)b.setAttribute('aria-label',b.title);
        b.onmousedown=e=>e.preventDefault();
        if(b.dataset.cmd)b.onclick=()=>editor.chain().focus()[b.dataset.cmd]().run();
        if(b.dataset.align)b.onclick=()=>editor.chain().focus().setTextAlign(b.dataset.align).run();
    });
    font.onchange=()=>font.value?editor.chain().focus().setFontFamily(font.value).run():editor.chain().focus().unsetFontFamily().run();
    size.onchange=()=>size.value?editor.chain().focus().setFontSize(size.value).run():editor.chain().focus().unsetFontSize().run();
    color.onchange=()=>editor.chain().focus().setColor(color.value).run();
    get('link').onclick=()=>{
        const value=prompt('링크 주소를 입력하세요. 빈칸으로 확인하면 링크가 해제됩니다.',editor.getAttributes('link').href||'https://');
        if(value===null)return;
        const href=value.trim();
        const chain=editor.chain().focus().extendMarkRange('link');
        if(!href)return chain.unsetLink().run();
        if(!/^https?:\/\/[^\s/]+/i.test(href))return alert('http:// 또는 https:// 주소를 입력하세요.');
        if(editor.state.selection.empty && !editor.isActive('link')){
            chain.insertContent({type:'text',text:href,marks:[{type:'link',attrs:{href}}]}).run();
        }else chain.setLink({href}).run();
    };
    tableButton.onclick=()=>gridOpen(grid.hidden);
    get('grid-close').onclick=()=>gridOpen(false);
    get('insert').onclick=()=>{
        const rows=Number(get('rows').value), cols=Number(get('cols').value);
        if(!Number.isInteger(rows)||!Number.isInteger(cols)||rows<1||rows>30||cols<1||cols>12)
            return alert('행은 1~30, 열은 1~12 사이의 정수로 입력하세요.');
        gridOpen(false);
        editor.chain().focus().insertTable({rows,cols,withHeaderRow:get('header').checked}).run();
    };
    grid.onkeydown=e=>{
        if(e.key==='Enter'||e.key==='Escape'){
            e.preventDefault();
            e.stopPropagation();
            if(e.key==='Enter')get('insert').click();
            else gridOpen(false);
        }
    };
    grid.hidden=true;
    get('rows').disabled=get('cols').disabled=true;
    tableButton.setAttribute('aria-expanded','false');
    editor.on('transaction',update);
    update();
    return {
        read(){
            if(editor.isEmpty && !editor.getHTML().includes('<table'))return '';
            const temp=document.createElement('template');
            temp.innerHTML=editor.getHTML();
            temp.content.querySelectorAll('colgroup').forEach(el=>el.remove());
            temp.content.querySelectorAll('table,td,th').forEach(el=>{
                el.removeAttribute('style');
                if(el.colSpan===1)el.removeAttribute('colspan');
                if(el.rowSpan===1)el.removeAttribute('rowspan');
            });
            return temp.innerHTML;
        },
        destroy(){editor.destroy();}
    };
}
