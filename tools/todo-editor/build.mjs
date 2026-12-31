import {build} from 'esbuild';
import {readFileSync, readdirSync, writeFileSync} from 'node:fs';
import {join} from 'node:path';

const output = process.argv[2] || '../../static';
const result = await build({
    entryPoints:['editor.js'], bundle:true, format:'esm', minify:true, metafile:true,
    outfile:join(output,'todo-editor.bundle.js'), legalComments:'inline',
    banner:{js:'/* Third-party notices: todo-editor.licenses.txt */'}
});
const packages = new Set(Object.keys(result.metafile.inputs).map(path =>
    path.match(/^node_modules\/(?:@[^/]+\/)?[^/]+/)?.[0]).filter(Boolean));
const notices = [...packages].sort().map(dir=>{
    const file = readdirSync(dir).find(name=>/^licen[cs]e(\.|$)/i.test(name));
    if(!file) throw Error('Missing license for '+dir);
    return dir.slice(13)+'\n'+readFileSync(join(dir,file),'utf8');
});
writeFileSync(join(output,'todo-editor.licenses.txt'),notices.join('\n\n'));
