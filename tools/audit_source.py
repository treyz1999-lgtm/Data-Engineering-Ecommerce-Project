"""Standard-library notebook inventory only; does not execute Spark or notebooks."""
import hashlib
import json
from pathlib import Path
import re
import subprocess
from datetime import datetime,timezone
ROOT=Path(__file__).resolve().parents[1];notebooks=[];targets=[];inputs=set();dedup=[]
for path in sorted(ROOT.rglob('*.ipynb')):
    notebook=json.loads(path.read_text(encoding='utf-8'));codes=0;outputs=0
    for index,cell in enumerate(notebook.get('cells',[])):
        if cell.get('cell_type')!='code':continue
        codes+=1;outputs+=len(cell.get('outputs',[]));source=''.join(cell.get('source',[]))
        for target in re.findall(r'saveAsTable\(f?[\'\"]([^\'\"]+)',source):targets.append({'path':str(path.relative_to(ROOT)),'cell':index,'table':target.replace('{catalog_name}','ecommerce'),'method':'saveAsTable'})
        for target in re.findall(r'CREATE\s+OR\s+REPLACE\s+TABLE\s+([\w.]+)',source,re.I):targets.append({'path':str(path.relative_to(ROOT)),'cell':index,'table':target,'method':'SQL CREATE OR REPLACE TABLE; catalog context-dependent'})
        inputs.update(re.findall(r'/Volumes/[^\'\"\s]+/\*\.csv',source))
        for key in re.findall(r'dropDuplicates\(([^\n]+)\)',source):dedup.append({'path':str(path.relative_to(ROOT)),'cell':index,'keysSource':key})
    notebooks.append({'path':str(path.relative_to(ROOT)),'codeCells':codes,'savedOutputEntries':outputs,'sha256':hashlib.sha256(path.read_bytes()).hexdigest()})
tables=sorted({t['table']for t in targets});report={'schemaVersion':1,'utc':datetime.now(timezone.utc).isoformat(),'baseRevision':subprocess.check_output(['git','rev-parse','HEAD'],cwd=ROOT,text=True).strip(),'layer':'static notebook extraction only; no Spark/Databricks execution','notebooks':notebooks,'configuredInputPatterns':sorted(inputs),'writeTargets':targets,'distinctWriteTargets':tables,'dedupCalls':dedup,'summary':{'notebooks':len(notebooks),'definedTargets':len(tables),'configuredInputPatterns':len(inputs),'savedOutputEntries':sum(n['savedOutputEntries']for n in notebooks),'inputCsvFilesPresent':len(list(ROOT.rglob('*.csv')))},'runtimeMetricsAvailable':False,'requiresWorkspaceOutputs':['Input/output row counts and source file bytes','Null/duplicate removals and join unmatched/multiplied rows','Order-item monetary reconciliation and actual date range','Spark/runtime settings and actual stage/run durations','Rerun behavior or orchestration evidence if claiming it']}
out=ROOT/'docs/evidence/source-inventory.json';out.parent.mkdir(parents=True,exist_ok=True);out.write_text(json.dumps(report,indent=2),encoding='utf-8');print(json.dumps(report['summary'],indent=2))
