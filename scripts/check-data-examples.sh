#!/bin/sh
# Build and execute the actual offline mains, including their child processes.
set -eu
repo=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
exec python3 - "$repo" <<'PY'
import os
from pathlib import Path
import signal
import subprocess
import sys
import tempfile

repo=Path(sys.argv[1])
expected={
 'pr-decisions':['tools=7 status=published','ledger=1'],
 'repository-rules':['branches=2 shared=true','removed=0'],
 'external-contributor':['tools=3 repaired=true approved=published revalidated=2'],
 'composition':['value="RUN TESTS" upstream-evidence=1'],
 'concurrent-workflows':['processes=2 records=3 shared_build=true modes=3 stale=rejected pin=protected'],
 'retention':['durable=protected named-pin=protected history=collected budget=rejected'],
}
with tempfile.TemporaryDirectory(prefix='data-examples-') as directory:
 command=['go','build']
 if os.environ.get('DATA_EXAMPLE_RACE')=='1':command.append('-race')
 subprocess.run(command+['-o',directory+'/']+['./examples/data/'+name for name in expected],cwd=repo,check=True,timeout=120)
 for name,assertions in expected.items():
  executable=Path(directory)/name
  child=subprocess.Popen([str(executable)],cwd=repo,stdout=subprocess.PIPE,stderr=subprocess.STDOUT,start_new_session=True)
  try:
   output,_=child.communicate(timeout=30)
  except subprocess.TimeoutExpired:
   os.killpg(child.pid,signal.SIGKILL)
   output,_=child.communicate()
   raise SystemExit(name+': timed out\n'+output.decode(errors='replace'))
  finally:
   try:os.killpg(child.pid,signal.SIGKILL)
   except ProcessLookupError:pass
  text=output.decode(errors='replace')
  print(text,end='' if text.endswith('\n') else '\n',flush=True)
  if child.returncode or any(assertion not in text for assertion in assertions):raise SystemExit(name+': failed')
print('data examples: 6 actual mains passed')
PY
