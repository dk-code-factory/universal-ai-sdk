#!/bin/sh
# Run actual offline public mains, with independent process bounds and assertions.
set -eu
repo=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
exec python3 - "$repo" <<'PY'
import datetime
import hashlib
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import time

repo = Path(sys.argv[1])
expected = {
    'recovery': [r'recovery old=1 fresh=1 old-ledger=1 fresh-ledger=1 borrowed-open=true content=false durability=false'],
    'recovery-bridge': [r'recovery old=1 fresh=1 old-ledger=1 fresh-ledger=1 borrowed-open=true content=false durability=false'],
    'recovery-content': [r'recovery old=1 fresh=1 old-ledger=1 fresh-ledger=1 borrowed-open=true content=true durability=false'],
    'recovery-bridge-content': [r'recovery old=1 fresh=1 old-ledger=1 fresh-ledger=1 borrowed-open=true content=true durability=false'],
    'checkpoint': [r'checkpoint admission=memory durability=confirmed generation=2 reopened=pending confirm=explicit read=inert content=off native=1 ledger=1'],
    'checkpoint-content': [r'checkpoint admission=memory durability=confirmed generation=2 reopened=pending confirm=explicit read=inert content=work_messages native=1 ledger=1'],
    'prebound': [r'prebound admission=accepted model_claim=refused native=evidence host=completed settled=true events=[1-9][0-9]*', r'ledger tasks=1 reported_usd=unknown'],
    'late-binding': [r'late-binding admission=accepted model_claim=refused native=evidence host=completed settled=true events=[1-9][0-9]*', r'ledger tasks=1 reported_usd=unknown'],
    'rooms': [r'rooms works=2 proposals=4 routes=4 same_name_instances=distinct host=completed', r'ledger tasks=4 reported_usd=unknown'],
    'code-coordinator': [r'code-coordinator stale=rejected stale_recipient_tasks=0 fresh=approved deadline=original native_slots=1 host=completed', r'ledger tasks=2 reported_usd=unknown'],
    'agent-coordinator': [r'policy=refuse suggestion=unchanged discussion=stopped aggregate=pending', r'policy=refuse supervisor=distinct supervisor_tasks=1 supervisor_usd=0\.500 aggregate=completed', r'policy=accept supervisor=distinct supervisor_tasks=1 supervisor_usd=0\.500 aggregate=completed', r'ledger tasks=2 reported_usd=0\.625', r'ledger tasks=2 reported_usd=unknown'],
    'joint-status': [r'joint-status reports=2 text=identical discussion=stopped aggregate=pending', r'joint-status native=finished aggregate=pending agents=open', r'joint-status host=completed settled=true caller_agents=closed', r'ledger tasks=2 reported_usd=unknown'],
    'overlap': [r'mode=fifo first_native=finished first_host=pending second_before_host=pending', r'mode=overlap first_native=finished first_host=pending second_before_host=active', r'mode=fifo works=2 native_tasks=3 shared_instance_max=1 host=completed', r'mode=overlap works=2 native_tasks=3 shared_instance_max=1 host=completed'],
    'review-revise': [r'cap=1 child=causal history=immutable revisions=1 host=completed', r'cap=0 further_repair=exhausted deadline=original host=cancelled', r'untyped_peer=rejected native_answers=evidence'],
    'pipeline': [*[rf'pipeline join={mode} branches=2 typed=structured\+text inputs={count} tasks=3 host=completed settled=true' for mode,count in [('all_successful',2),('all_settled',2),('partial',1)]], r'pipeline failed_branch=retained partial_reported_usd=0\.250 total_reported_usd=unknown', r'pipeline consumed=draft-join frozen=true late_branch=history no_replay=true', r'ledger tasks=3 reported_usd=unknown'],
    'streaming': [*[rf'work={work} event=delta text=hel state=hel correlation=matched' for work in ('first', 'second')], *[rf'work={work} event=delta text=lo state=hello correlation=matched' for work in ('first', 'second')], *[rf'work={work} event=message text=replacement state=replacement correlation=matched' for work in ('first', 'second')], *[rf'work={work} final=authoritative_final structured.count=2 aggregate=pending' for work in ('first', 'second')], r'streaming works=2 final_results=2 reports_from_output=0 host=completed'],
}
import re
receipt_dir = os.environ.get('COLLAB_EXAMPLE_RECEIPTS_DIR')
if receipt_dir:
    receipt_dir = Path(receipt_dir)
    receipt_dir.mkdir(parents=True, exist_ok=True)

def group_members(group):
    members = []
    for stat in Path('/proc').glob('[0-9]*/stat'):
        try:
            # The executable name in parentheses may contain spaces.
            fields = stat.read_text().rsplit(')', 1)[1].split()
            if int(fields[2]) == group:
                members.append(int(stat.parent.name))
        except (OSError, ValueError, IndexError):
            pass
    return members

def cancel_and_join(child):
    try:
        os.killpg(child.pid, signal.SIGINT)
    except ProcessLookupError:
        pass
    try:
        return child.communicate(timeout=5)[0]
    except subprocess.TimeoutExpired:
        try:
            os.killpg(child.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        return child.communicate()[0]

for name, patterns in expected.items():
    argv = ['go', 'run']
    if os.environ.get('COLLAB_EXAMPLE_RACE') == '1':
        argv.append('-race')
    argv.append('./examples/collaboration/' + ('recovery' if name.startswith('recovery') else 'checkpoint' if name == 'checkpoint-content' else name))
    if name.startswith('recovery') and 'bridge' in name:
        argv.append('-bridge')
    if name == 'checkpoint-content' or name.startswith('recovery') and 'content' in name:
        argv.append('-content')
    start = datetime.datetime.now(datetime.timezone.utc).isoformat()
    child = subprocess.Popen(argv, cwd=repo, stdout=subprocess.PIPE,
                             stderr=subprocess.STDOUT, start_new_session=True)
    observed = {child.pid}
    limit = time.monotonic() + 75
    timed_out = False
    try:
        while True:
            observed.update(group_members(child.pid))
            try:
                output, _ = child.communicate(timeout=min(.05, max(.001, limit-time.monotonic())))
                break
            except subprocess.TimeoutExpired:
                if time.monotonic() < limit:
                    continue
                timed_out = True
                output = cancel_and_join(child)
                break
    finally:
        if child.poll() is None:
            cancel_and_join(child)
    remaining = group_members(child.pid)
    if remaining:
        cancel_and_join(child)
        deadline = time.monotonic() + 5
        while group_members(child.pid) and time.monotonic() < deadline:
            time.sleep(.01)
        try:
            os.killpg(child.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
    text = output.decode('utf-8', errors='replace')
    missing = [pattern for pattern in patterns if re.search(pattern, text) is None]
    receipt = dict(name=name, argv=argv, cwd=str(repo), pid=child.pid,
                   pgid=child.pid, observed_pids=sorted(observed),
                   environment_overrides={key: os.environ[key] for key in ('GORACE', 'COLLAB_EXAMPLE_RACE') if key in os.environ},
                   start=start, end=datetime.datetime.now(datetime.timezone.utc).isoformat(),
                   exit=child.returncode, timed_out=timed_out,
                   remaining_group_members=remaining, missing_assertions=missing,
                   output_sha256=hashlib.sha256(output).hexdigest())
    if receipt_dir:
        (receipt_dir / (name + '.log')).write_bytes(output)
        (receipt_dir / (name + '.json')).write_text(json.dumps(receipt, indent=2) + '\n')
    print(text, end='' if text.endswith('\n') else '\n', flush=True)
    if child.returncode != 0 or timed_out or remaining or missing:
        raise SystemExit(f'{name}: exit={child.returncode}, timeout={timed_out}, remaining={remaining}, missing={missing}')
print(f'collaboration examples: {len(expected)} actual main executions passed')
PY
