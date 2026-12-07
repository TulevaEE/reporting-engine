"""
Fetch monthly KPI data from Metabase, through the Tuleva agent gateway.

The personal Metabase key is gone (internal rule 22 p 4.1). Cards are read with
the gateway tool `reports`, which answers only cards on the Monthly KPIs (74)
and Weekly (12) dashboards; see common/scripts/gateway_client.py. The first run
opens a browser to log in with your Tuleva Google account.

The primary source is the consolidated KPI card 2578 ("Mv Kpi New for Claude"):
a wide monthly time series (one row per month) covering AUM, active investors,
contributions, fund switching and outflows split by II/III pillar. YTD and YoY
figures are NOT columns on this card — they are computed downstream in Python
from the full series (build_monthly_report.py / kpi_2578.py).

A small set of "survivor" cards supply data that 2578 does not contain:
  - new-savers distinct-person counts + by-source splits (1518/418/1519/1520/1534/1535)
  - distinct III-pillar contributor YTD count (1657)
  - fund-level switching destination/source lists (1911/1912)
  - growth-source waterfalls (389/392)
  - TKF payments (2305)
  - the AUM chart itself (334): AUM incl. pending and TKF + pre-rounded growth %; its forecast rows are not shown

This replaces the previous approach of looping over every card pinned to
dashboard 74 (non-deterministic) plus a few hardcoded standalone cards.
"""
import sys
import yaml
from pathlib import Path
from datetime import datetime

# Add common scripts to path
sys.path.insert(0, str(Path(__file__).parent.parent.parent / 'common' / 'scripts'))

from gateway_client import GatewayClient
from unit_prices import fetch_unit_prices
import dashboard_cards
import incidents


# Consolidated KPI card — the primary data source (monthly time series).
PRIMARY_CARD_ID = 2578
PRIMARY_CARD_NAME = 'Mv Kpi New for Claude'

# 7. peatükk: kasumiaruande read valitud kuu kohta (tegelik, prognoos, eelmine aasta, YTD).
FINANCIALS_CARD_ID = 2839
FINANCIALS_CARD_NAME = 'Tuleva finantstulemused'
# 7. peatüki graafik: brutomarginaal, püsikulud ja EBITDA täisaastate ja viimase 12 kuu kaupa, brutomarginaal % mahust.
FINANCIALS_TREND_CARD_ID = 2866
FINANCIALS_TREND_CARD_NAME = 'Brutomarginaal ja püsikulud 12 kuud'
# 7. peatüki kulugraafik: kulud kokku täisaastate ja viimase 12 kuu kaupa, kulud % mahust.
COSTS_TREND_CARD_ID = 3637
COSTS_TREND_CARD_NAME = 'Kulud kokku 12 kuud'

# Kogumisfondi sissemaksed kuude kaupa liigiti (eraisikud, lapsed, ettevõtted), EUR.
TKF_BY_TYPE_CARD_ID = 2975
TKF_BY_TYPE_CARD_NAME = 'kogumisfondi sissemaksed kuus liigiti'

# Uute kogujate kaart, millega dashboard_cards.new_total peab klappima.
NEW_SAVERS_CARD_ID = 2750

# Cards 2578 cannot replace. The gateway answers only cards on dashboards 74 and 12,
# so these are the dashboard's own cards, adapted to the old survivor cards' rows
# (dashboard_cards.py) so the build and chart code read them as before.
# Card id -> (downstream name, display). The downstream name MUST match how
# build_monthly_report / generate_monthly_charts / mission_kpis look it up in data['cards'].
SURVIVOR_CARDS = {
    **{card_id: (name, 'adapted') for card_id, (name, _, _) in dashboard_cards.CARDS.items()},
    # Missiooni tabloo (mission_kpis.py): 2741 on sihikindluse trepp (2.4).
    2741: ('sihikindluse trepp', 'table'),
}


# Vahetusperioodi eesmärgikaardid (nädalane seeria, VP 2026 sügis). Nende siht on
# kaardi nimes; hoiame sihi siin, et aruanne saaks näidata vahet sihini.
VP_GOAL_CARDS = {
    2631: {
        'key': 'goal_1',
        'title': 'III samba avaldusega tuleb kaasa ka II sammas',
        'target': 30.0,
        'target_label': '30%',
        'unit': 'pct',
    },
    2632: {
        'key': 'goal_2',
        'title': 'Sissemakse teinud OÜd',
        'target': 500,
        'target_label': '500',
        'unit': 'count',
    },
    2633: {
        'key': 'goal_3',
        'title': 'Lapsed, kes koguvad püsimaksega',
        'target': 400,
        'target_label': '400',
        'unit': 'count',
    },
    # Kuu lõpu seis (järgmise kuu esimene snapshot). 2634 on nädalavaade ja selle
    # viimane rida on kuu viimase pühapäeva, mitte kuu lõpu seis.
    3460: {
        'key': 'goal_4',
        'title': 'Kõrge palgaga kogujad tõstavad II samba maksemäära',
        'target': 1000,
        'target_label': '1000',
        'unit': 'count',
    },
}


def fetch_monthly_data(year: int, month: int) -> dict:
    """
    Fetch monthly KPI data: the consolidated card 2578 plus the survivor cards.

    Args:
        year: Report year (e.g., 2026)
        month: Report month (1-12)

    Returns:
        Dictionary with a `kpi_2578` block (full monthly series) and a `cards`
        block (survivor cards keyed by their downstream Estonian name).
    """
    print(f"Fetching monthly data for {year}-{month:02d}...")

    client = GatewayClient()

    # Gateway annab ridu ainult agentidele antud kaartidelt: ütle kohe, mis puudu on.
    needed = {PRIMARY_CARD_ID, NEW_SAVERS_CARD_ID, TKF_BY_TYPE_CARD_ID, FINANCIALS_CARD_ID, FINANCIALS_TREND_CARD_ID, COSTS_TREND_CARD_ID, *SURVIVOR_CARDS, *VP_GOAL_CARDS}
    available = {card['id'] for card in client.cards() if card['grant'] == 'granted'}
    missing = sorted(needed - available)
    if missing:
        # Puuduva kaardiga jääks aruandest vaikselt peatükk välja: parem peatuda kohe.
        sys.exit(f"  ERROR: not granted to agents, ask with the gateway's metabase grant: {missing}")

    data = {
        'year': year,
        'month': month,
        'month_name': datetime(year, month, 1).strftime('%B'),
        'report_date': datetime.now().strftime('%Y-%m-%d'),
        'kpi_2578': {},
        'cards': {},
        'vp_goals': {},
        'unit_prices': [],
    }

    # Osakuhinna võrdlus avalikest allikatest (kaardi 2245 asemel), vt unit_prices.py.
    print("  Fetching unit prices (pensionikeskus, MSCI, Eurostat)...")
    data['unit_prices'] = fetch_unit_prices(year, month)

    # KPI 2.6: intsidendid kuus olulisuse järgi, monorepo intsidentide registrist (incidents.py).
    print("  Reading incident register (monorepo)...")
    data['intsidendid'] = incidents.aggregate(year, month)

    # Primary consolidated KPI card (full monthly time series).
    print(f"  Fetching [{PRIMARY_CARD_ID}] {PRIMARY_CARD_NAME} (primary)...")
    try:
        results = client.execute_card(PRIMARY_CARD_ID)
        data['kpi_2578'] = {
            'card_id': PRIMARY_CARD_ID,
            'display': 'table',
            'data': results,
        }
        print(f"    -> {len(results)} monthly rows")
    except Exception as e:
        print(f"    ERROR: {e}")
        data['kpi_2578'] = {'card_id': PRIMARY_CARD_ID, 'error': str(e)}

    # Survivor cards.
    for card_id, (card_name, display) in SURVIVOR_CARDS.items():
        print(f"  Fetching [{card_id}] {card_name}...")
        try:
            results = client.execute_card(card_id)
            if card_id in dashboard_cards.CARDS:
                results = dashboard_cards.CARDS[card_id][2](results, year)
            data['cards'][card_name] = {
                'card_id': card_id,
                'display': display,
                'data': results,
            }
            print(f"    -> {len(results)} rows")
        except Exception as e:
            print(f"    ERROR: {e}")
            data['cards'][card_name] = {'card_id': card_id, 'error': str(e)}

    # Kogumisfondi sissemaksed liigiti: aken lõpeb aruandekuuga, 13 kuud nagu teistel graafikutel.
    print(f"  Fetching [{TKF_BY_TYPE_CARD_ID}] {TKF_BY_TYPE_CARD_NAME}...")
    try:
        results = client.execute_card(TKF_BY_TYPE_CARD_ID,
                                      {'seisuga': f'{year}-{month:02d}-01', 'kuid': 13})
        data['cards'][TKF_BY_TYPE_CARD_NAME] = {'card_id': TKF_BY_TYPE_CARD_ID,
                                                'display': 'bar', 'data': results}
        print(f"    -> {len(results)} rows")
    except Exception as e:
        print(f"    ERROR: {e}")
        data['cards'][TKF_BY_TYPE_CARD_NAME] = {'card_id': TKF_BY_TYPE_CARD_ID, 'error': str(e)}

    # Finantstulemused ja nende graafik: kaartidel on parameetrid aasta ja kuu (andmekuu).
    for card_id, card_name, display in (
        (FINANCIALS_CARD_ID, FINANCIALS_CARD_NAME, 'table'),
        (FINANCIALS_TREND_CARD_ID, FINANCIALS_TREND_CARD_NAME, 'bar'),
        (COSTS_TREND_CARD_ID, COSTS_TREND_CARD_NAME, 'bar'),
    ):
        print(f"  Fetching [{card_id}] {card_name}...")
        try:
            results = client.execute_card(card_id, {'aasta': year, 'kuu': month})
            data['cards'][card_name] = {
                'card_id': card_id,
                'display': display,
                'data': results,
            }
            print(f"    -> {len(results)} rows")
        except Exception as e:
            print(f"    ERROR: {e}")
            data['cards'][card_name] = {'card_id': card_id, 'error': str(e)}

    # Uued kogujad (vanad 1518, 1519, 1520, 418, 1534, 1535): ainult II ja III sammas,
    # tabelist 2748, vt dashboard_cards.pillar_new_savers.
    conversions = data['cards'].get('uute kogujate arv kuus, kogu ajalugu', {}).get('data')
    if conversions:
        for name, rows in dashboard_cards.pillar_new_savers(conversions, year, month).items():
            data['cards'][name] = {'card_id': 2748, 'display': 'derived', 'data': rows}
        # Kokku-arv on kaardi 2750 valemiga: kontrolli, et kaart ise annab sama (SQL võib muutuda).
        print(f"  Checking [{NEW_SAVERS_CARD_ID}] uute kogujate arv kuus...")
        card = {str(r['kuu'])[:7]: r['uute kogujate arv']
                for r in client.execute_card(NEW_SAVERS_CARD_ID, {'kuid': 120})}
        ours = {r['kuu'][:7]: dashboard_cards.new_total(r) for r in conversions}
        diff = {m: (ours.get(m), v) for m, v in card.items() if ours.get(m) != v}
        if diff:
            sys.exit(f"  ERROR: card {NEW_SAVERS_CARD_ID} differs from dashboard_cards.new_total "
                     f"(ours, card): {diff}")
        print(f"    -> {len(card)} months match")

    # Kasvuallikad: kogumisfondi sissemaksed eraldi tulbaks (kuu ja aasta algusest).
    tkf_by_month = {str(r['Created At: Month'])[:7]: r['Sum of Amount'] or 0
                    for r in data['cards'].get('Täiendavasse Kogumisfondi tehtud maksed', {}).get('data') or []}
    for name, months in [('Kasvuallikad eelmisel kuul (tegelik), M EUR', [month]),
                         ('Kasvuallikad YTD (tegelik), M EUR', range(1, month + 1))]:
        card = data['cards'].get(name, {})
        if card.get('data') and tkf_by_month:
            tkf_eur = sum(tkf_by_month.get(f'{year}-{m:02d}', 0) for m in months)
            card['data'] = dashboard_cards.split_tkf_contributions(card['data'], tkf_eur)

    # AUM-i kasv sissemaksetest ja -vahetustest koos kogumisfondi sissemaksetega.
    aum_rows = data['cards'].get('AUM (koos ootel vahetuste ja väljumistega)', {}).get('data')
    tkf_rows = data['cards'].get('Täiendavasse Kogumisfondi tehtud maksed', {}).get('data')
    if aum_rows and tkf_rows:
        dashboard_cards.add_tkf_to_organic(aum_rows, tkf_rows)

    # Vahetusperioodi eesmärgikaardid.
    for card_id, spec in VP_GOAL_CARDS.items():
        print(f"  Fetching [{card_id}] {spec['title']}...")
        try:
            results = client.execute_card(card_id)
            data['vp_goals'][spec['key']] = {
                'card_id': card_id,
                **spec,
                'data': results,
            }
            print(f"    -> {len(results)} rows")
        except Exception as e:
            print(f"    ERROR: {e}")
            data['vp_goals'][spec['key']] = {'card_id': card_id, **spec, 'error': str(e)}

    return data


def save_monthly_data(year: int, month: int) -> Path:
    """
    Fetch monthly data and save to YAML file.

    Args:
        year: Report year
        month: Report month

    Returns:
        Path to saved file
    """
    data = fetch_monthly_data(year, month)

    # Determine output path
    output_dir = Path(__file__).parent / 'data'
    output_dir.mkdir(parents=True, exist_ok=True)
    output_file = output_dir / f'{year}-{month:02d}.yaml'

    # Save to YAML
    with open(output_file, 'w') as f:
        yaml.dump(data, f, default_flow_style=False, allow_unicode=True, sort_keys=False)

    print(f"\nSaved monthly data to: {output_file}")
    return output_file


if __name__ == "__main__":
    if len(sys.argv) < 3:
        # Default to current month
        now = datetime.now()
        year = now.year
        month = now.month
        print(f"No date specified, using current month: {year}-{month:02d}")
    else:
        year = int(sys.argv[1])
        month = int(sys.argv[2])

    path = save_monthly_data(year, month)

    # Vigane kaart jätaks aruandest vaikselt osa välja: ütle kohe, mis puudu, ja anna grandi käsk.
    with open(path) as f:
        saved = yaml.safe_load(f)
    failed = {block['card_id']: block['error']
              for section in ('cards', 'vp_goals') for block in saved.get(section, {}).values()
              if isinstance(block, dict) and block.get('error')}
    for key in ('kpi_2578',):
        if saved.get(key, {}).get('error'):
            failed[saved[key]['card_id']] = saved[key]['error']
    if failed:
        print("\nERROR: these cards did not load, the report would miss them:")
        for card_id, error in sorted(failed.items()):
            print(f"  [{card_id}] {error}")
        stale = sorted(c for c, e in failed.items() if 'earlier version' in e)
        if stale:
            print("Changed since the grant. Ask again and confirm in Slack:\n"
                  f"  .venv/bin/python3 common/scripts/gateway_client.py grant {' '.join(map(str, stale))}")
        print("Timeouts: just run the fetch again.")
        sys.exit(1)
