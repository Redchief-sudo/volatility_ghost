"""SIMULATED audit probes. Run from extracted Rev.2.5.2 root: PYTHONPATH=. python /path/to/this.py.
Only local fake Kraken endpoints and temporary ledgers are used."""
import asyncio, os, tempfile, json
from pathlib import Path
from decimal import Decimal as D
from dataclasses import replace
from scripts import kraken_conformance as kc
from tests.fixtures.fake_kraken import FakeKraken, API_KEY, SECRET
from tests.unit.test_kraken_conformance_harness import _args, LIMITS, _run_phase
from execution.exchange.kraken import KrakenSpotClient
from core.constants import OrderStatus

async def probe_recover(v):
    real = kc._venue_state
    cleanup = kc._cleanup
    async def killed(s, sym, cid):
        if len(v.orders) >= 2:
            raise asyncio.CancelledError
        return await real(s,sym,cid)
    async def no_cleanup(*a,**kw):
        raise asyncio.CancelledError
    kc._venue_state, kc._cleanup = killed,no_cleanup
    try:
        await kc.run(_args(v,'--live','--confirm-live',*LIMITS))
    except asyncio.CancelledError:
        pass
    finally:
        kc._venue_state,kc._cleanup = real,cleanup
    r = await kc.run(_args(v,'--recover','--confirm-live'))
    state = _run_phase(v)
    print('RECOVERY',json.dumps({'ok':r.ok,'phase':state['phase'],'inventory':r.observations.get('recovered_run_inventory'),'manual':r.observations.get('manual_action_required')},default=str),flush=True)
    assert not r.ok and state['phase']=='recovered' and D(state['residual_inventory']['quantity'])>0
    r2=await kc.run(_args(v,'--recover','--confirm-live'))
    print('RECOVERY RETRY',[x['check'] for x in r2.checks if not x['ok']],flush=True)

async def probe_integrity(v):
    # Inject a contradictory point lookup for a known canceled order: the order manager
    # logs the invalid transition but conformance consumes the raw response anyway.
    real=KrakenSpotClient.get_order
    changed=[]
    async def corrupt(self,symbol,cid):
        result=await real(self,symbol,cid)
        if result.status==OrderStatus.CANCELED and result.exchange_order_id and not changed:
            changed.append(cid)
            return replace(result,exchange_order_id='CONTRADICTORY-ID')
        return result
    KrakenSpotClient.get_order=corrupt
    try:
        r=await kc.run(_args(v,'--live','--confirm-live',*LIMITS))
    finally:
        KrakenSpotClient.get_order=real
    print('CONTRADICTORY ID',json.dumps({'injected':changed,'ok':r.ok,'failures':[x['check'] for x in r.checks if not x['ok']],'orders':len(v.orders)},default=str),flush=True)

async def probe_unknown_cleanup(v):
    # Fault: the first cleanup IOC never appears to have settled, while the venue
    # actually keeps it open. Add pre-existing inventory so free balance is not a proxy
    # for the first order's outstanding reservation.
    v.balances['XXBT']=D('0.01')
    orig=v._p_AddOrder
    real_settle=kc._settle
    cleanup_ids=[]
    def add(p):
        if p.get('validate')!='true' and p.get('type')=='sell' and p.get('timeinforce')=='IOC':
            p=dict(p);p['timeinforce']='GTC';p['price']='100000.0'
            result=orig(p);cleanup_ids.append(result['txid'][0]);return result
        return orig(p)
    async def settle(s,sym,cid,timeout=20):
        # Poll actual venue state once to model a timeout without waiting 20 seconds.
        return await real_settle(s,sym,cid,timeout=0)
    v._p_AddOrder=add;kc._settle=settle
    try:
        r=await kc.run(_args(v,'--live','--confirm-live',*LIMITS))
    finally:
        kc._settle=real_settle
    print('CLEANUP LIVE',json.dumps({'cleanup_orders':cleanup_ids,'open_orders':[k for k,o in v.orders.items() if o['status']=='open'],'phase':_run_phase(v)['phase'],'failures':[x['check'] for x in r.checks if not x['ok']]},default=str),flush=True)

async def main():
    os.environ['KRAKEN_SIM_API_KEY']=API_KEY;os.environ['KRAKEN_SIM_API_SECRET']=SECRET
    for fn in (probe_recover,probe_integrity,probe_unknown_cleanup):
        with tempfile.TemporaryDirectory() as t:
            os.environ['VG_ACCOUNT_LOCK_DIR']=t+'/locks'
            v=FakeKraken();v.ledger_path=Path(t)/'ledger.db';p=await v.start();v.base=f'http://127.0.0.1:{p}'
            try: await fn(v)
            finally: await v.stop()
if __name__=='__main__': asyncio.run(main())
