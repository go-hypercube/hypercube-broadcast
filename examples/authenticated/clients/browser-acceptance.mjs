// Run every committed browser scenario and fail acceptance for missing/skipped
// coverage even when the runner itself would otherwise report success.
import {spawnSync} from 'node:child_process';
import {mkdtempSync,readFileSync,rmSync} from 'node:fs';
import {tmpdir} from 'node:os';
import path from 'node:path';
const directory=mkdtempSync(path.join(tmpdir(),'hypercube-browser-acceptance-'));
try{
 const file=path.join(directory,'results.json');
 const result=spawnSync('npm',['run','test:browser','--','--reporter=list,json'],{stdio:'inherit',timeout:600000,env:{...process.env,PLAYWRIGHT_JSON_OUTPUT_FILE:file}});
 if(result.error||result.status!==0)throw new Error('Browser runner failed');
 const report=JSON.parse(readFileSync(file,'utf8'));const counts=new Map();
 function visit(suite){for(const spec of suite.specs??[]){const name=path.basename(spec.file??suite.file??'');counts.set(name,(counts.get(name)??0)+(spec.tests?.length??0));}for(const child of suite.suites??[])visit(child);}
 for(const suite of report.suites??[])visit(suite);
 if(report.stats.unexpected!==0||report.stats.skipped!==0||report.stats.expected<7||(counts.get('sse.spec.mjs')??0)<5||(counts.get('websocket.spec.mjs')??0)<2)throw new Error('Required browser scenarios are missing, skipped or failing');
 console.log(`Browser acceptance: ${report.stats.expected} passed, 0 skipped.`);
}finally{rmSync(directory,{recursive:true,force:true});}
