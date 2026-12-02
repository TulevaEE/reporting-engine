"""KPI 2.6: intsidendid kuus olulisuse järgi, monorepo intsidentide registrist.

Allikas: ``knowledge/regulations/riskijuhtimine/intsidendid/intsidentide-register.csv``
(Riskijuhtimise raamistiku sisekord 17 p 7.2, omanik Vastavus- ja riskikontrolli juht).
Juhtum loetakse avastamise kuu järgi (p 6.1.10.3). Kriitiline juhtum on p 7.2.4 järgi
oluline juhtum, mille kohta FI on alustanud menetlust või mille potentsiaalne kahju
ületab 50 000 eurot.

Registris isikuandmeid ei ole, aga kuu andmefaili läheb ainult koondarv: kuu,
olulisus, near-miss. Fetch paneb selle ``data/YYYY-MM.yaml`` võtme ``intsidendid``
alla, et avaldatud kuu saaks samade numbritega uuesti ehitada.

Olemasolevale kuu andmefailile lisamine ilma kaarte uuesti tõmbamata:
    python3 incidents.py 2026 11
"""
import csv
import subprocess
import sys
from collections import Counter
from datetime import date
from pathlib import Path

import yaml

sys.path.insert(0, str(Path(__file__).parent))
from mission_kpis import monorepo

REGISTER = Path('knowledge/regulations/riskijuhtimine/intsidendid/intsidentide-register.csv')
OLULISUS = ['kriitiline', 'oluline', 'mitteoluline']
ALGUS = (2025, 1)        # register on täielik alates 2026; 2025 kirjeid on üksikuid


def _commit(repo: Path) -> str:
    try:
        return subprocess.run(['git', '-C', str(repo), 'log', '-1', '--format=%h %cs', '--',
                               str(REGISTER)], capture_output=True, text=True,
                              check=True).stdout.strip()
    except (OSError, subprocess.CalledProcessError):
        return ''


def aggregate(year: int, month: int) -> dict:
    repo = monorepo()
    p = repo / REGISTER
    if not p.exists():
        raise SystemExit(f'intsidentide register puudub: {p} (sea TULEVA_MONOREPO)')
    rows = list(csv.DictReader(p.open(encoding='utf-8')))
    lopp = f'{year}-{month:02d}'
    c = Counter()
    for r in rows:
        kuu, ol = r['avastamise_kuupaev'][:7], r['olulisus'].strip()
        if ol not in OLULISUS:
            raise SystemExit(f'{r["id"]}: tundmatu olulisus "{ol}"')
        if len(kuu) != 7 or kuu > lopp:
            continue
        c[(kuu, ol, r['near_miss'].strip() == 'jah')] += 1

    kuud = []
    y, m = ALGUS
    while (y, m) <= (year, month):
        k = f'{y}-{m:02d}'
        rida = {'kuu': k}
        for ol in OLULISUS:
            rida[ol] = c[(k, ol, False)] + c[(k, ol, True)]
            rida[f'{ol}_near_miss'] = c[(k, ol, True)]
        kuud.append(rida)
        y, m = (y + 1, 1) if m == 12 else (y, m + 1)
    vara = sum(v for (k, _, _), v in c.items() if k < kuud[0]['kuu'])
    if vara:
        raise SystemExit(f'registris on {vara} juhtumit enne {kuud[0]["kuu"]}: nihuta ALGUS')
    return {'allikas': str(REGISTER), 'registri_commit': _commit(repo),
            'loetud': date.today().isoformat(), 'kuud': kuud}


if __name__ == '__main__':
    y, m = int(sys.argv[1]), int(sys.argv[2])
    f = Path(__file__).parent / 'data' / f'{y}-{m:02d}.yaml'
    data = yaml.safe_load(f.read_text())
    data['intsidendid'] = aggregate(y, m)
    with open(f, 'w') as fh:
        yaml.dump(data, fh, default_flow_style=False, allow_unicode=True, sort_keys=False)
    print(f'intsidendid lisatud: {f}')
