"""Verify every executable module can show help without data or cloud access."""
import ast
import os
from pathlib import Path
import subprocess
import sys
import tempfile

root=Path(__file__).resolve().parents[1]
with tempfile.TemporaryDirectory(prefix='symas-cli-') as temp:
    env=dict(os.environ,MPLCONFIGDIR=temp,OPENBLAS_NUM_THREADS='2')
    count=0
    for group in ('processing','symmetry','graph'):
        for file in sorted((root/group).glob('*.py')):
            tree=ast.parse(file.read_text())
            if not any(isinstance(n,ast.If) and '__name__' in ast.unparse(n.test) for n in tree.body):continue
            module=group+'.'+file.stem
            run=subprocess.run([sys.executable,'-m',module,'--help'],cwd=root,env=env,capture_output=True,text=True,timeout=60)
            if run.returncode:
                raise SystemExit(module+' failed:\n'+run.stderr)
            count+=1
    print(f'{count} CLI entry points passed')
