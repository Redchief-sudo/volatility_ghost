"""SIMULATED: inject incomplete final account history in the real conformance runner."""
import asyncio, os, tempfile, json
from pathlib import Path
from dataclasses import replace
from scripts import kraken_conformance as kc
from execution.exchange.kraken import KrakenSpotClient
from tests.fixtures.fake_kraken import FakeKraken, API_KEY, SECRET
from tests.unit.test_kraken_conformance_harness import _args, LIMITS, _run_phase

async def main():
    os.environ['KRAKEN_SIM_API_KEY']=API_KEY;os.environ['KRAKEN_SIM_API_SECRET']=SECRET
    with tempfile.TemporaryDirectory() as t:
        os.environ['VG_ACCOUNT_LOCK_DIR']=t+'/locks'
        v=FakeKraken();v.ledger_path=Path(t)/'ledger.db';p=await v.start();v.base=f'http://127.0.0.1:{p}'
        real_reconcile=kc._reconcile_run; real_activity=KrakenSpotClient.account_activity
        async def incomplete(self,start,end):
            return replace(await real_activity(self,start,end), complete=False, incomplete_reason='injected final history gap')
        async def final(*a,**kw):
            KrakenSpotClient.account_activity=incomplete
            try: return await real_reconcile(*a,**kw)
            finally: KrakenSpotClient.account_activity=real_activity
        kc._reconcile_run=final
        try:
            r=await kc.run(_args(v,'--live','--confirm-live',*LIMITS))
            state=_run_phase(v)
            print('FINAL RECONCILIATION',json.dumps({'phase':state['phase'],'ok':r.ok,'failed':[x['check'] for x in r.checks if not x['ok']],'manual':r.observations.get('manual_action_required')},default=str),flush=True)
            assert not r.ok and state['phase']=='done'
            retry=await kc.run(_args(v,'--recover','--confirm-live'))
            print('RECOVERY RETRY',[x['check'] for x in retry.checks if not x['ok']],flush=True)
        finally:
            kc._reconcile_run=real_reconcile;KrakenSpotClient.account_activity=real_activity;await v.stop()
if __name__=='__main__':asyncio.run(main())
