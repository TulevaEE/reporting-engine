"""
Build monthly board report from Metabase data.
"""
import re
import sys
import yaml
import markdown
import base64
from pathlib import Path
from jinja2 import Environment, FileSystemLoader
from generate_monthly_charts import generate_monthly_charts, ESTONIAN_MONTHS
import kpi_2578 as k2578
import vp_goals as vg
import mission_kpis as mk
import mission_charts as mc
# weasyprint is imported lazily in build_monthly_report() only when format='pdf'


def extract_comments_from_md(md_path: Path) -> dict:
    """Extract comments from an existing markdown report using comment markers."""
    if not md_path.exists():
        return {}
    text = md_path.read_text()
    comments = {}
    for match in re.finditer(
        r'<!-- comment:(\w+) -->\n(.*?)\n<!-- /comment:\1 -->',
        text, re.DOTALL
    ):
        key = match.group(1)
        value = match.group(2).strip()
        if value:
            comments[key] = value
    return comments


def embed_images_as_base64(html_content: str, base_path: Path) -> str:
    """Convert image paths to base64 data URIs for PDF embedding."""
    import re

    def replace_image(match):
        img_tag = match.group(0)
        src_match = re.search(r'src="([^"]+)"', img_tag)
        if not src_match:
            return img_tag

        src = src_match.group(1)

        # Skip if already a data URI
        if src.startswith('data:'):
            return img_tag

        # Resolve the path
        if src.startswith('../'):
            img_path = (base_path / src).resolve()
        else:
            img_path = base_path / src

        if not img_path.exists():
            print(f"  Warning: Image not found: {img_path}")
            return img_tag

        # Read and encode
        img_data = img_path.read_bytes()
        ext = img_path.suffix.lower()
        mime_type = {
            '.png': 'image/png',
            '.jpg': 'image/jpeg',
            '.jpeg': 'image/jpeg',
            '.gif': 'image/gif',
            '.svg': 'image/svg+xml',
        }.get(ext, 'image/png')

        b64 = base64.b64encode(img_data).decode('utf-8')
        new_src = f'data:{mime_type};base64,{b64}'

        return img_tag.replace(src, new_src)

    # Replace all img tags
    return re.sub(r'<img[^>]+>', replace_image, html_content)


def get_month_row(card_data, year, month):
    """Extract the row matching the target month from a time-series card."""
    target = f'{year}-{month:02d}-01'
    for row in card_data.get('data') or []:
        if row.get('kuu: Month') == target:
            return row
    return None


def get_ytd_row(card_data, year):
    """Extract current year's row from a YTD smartscalar card."""
    target = f'{year}-01-01'
    for row in card_data.get('data') or []:
        if row.get('reporting_year') == target:
            return row
    return None


def get_prev_ytd_row(card_data, year):
    """Extract previous year's row from a YTD smartscalar card."""
    target = f'{year - 1}-01-01'
    for row in card_data.get('data') or []:
        if row.get('reporting_year') == target:
            return row
    return None


def preprocess_data(data, year, month):
    """Extract report-month values from raw card data into a clean structure.

    Most monthly KPIs come from the consolidated card 2578 (``data['kpi_2578']``),
    with YTD/YoY computed in Python via ``kpi_2578``. A few sections stay on their
    own survivor cards in ``data['cards']`` — see fetch_monthly_data.SURVIVOR_CARDS.
    """
    cards = data.get('cards', {})
    series = data.get('kpi_2578', {}).get('data', []) or []
    row2578 = k2578.get_row(series, year, month)          # target month row, or None
    report = {}

    def m_eur(raw):
        """Raw EUR -> M EUR rounded to 1 decimal (mirrors the old YTD smartscalars)."""
        return round(raw / 1000000, 1)

    # --- AUM ---
    aum_card = cards.get('AUM (koos ootel vahetuste ja väljumistega)', {})
    aum_month_key = f"Jan-{year % 100:02d}" if month == 1 else \
        f"{'Jan Feb Mar Apr May Jun Jul Aug Sep Oct Nov Dec'.split()[month-1]}-{year % 100:02d}"
    for row in aum_card.get('data') or []:
        if row.get('month') == aum_month_key:
            report['aum'] = row
            break

    # --- Savers (kogujad) --- from card 2578
    if row2578:
        both = row2578['Total Active Investors Both Pillars']
        report['savers'] = {
            'kogujate arv': row2578['Total Active Investors'],
            'ainult II sammas': row2578['Active Investors Second Pillar'] - both,
            'ainult III sammas': row2578['Active Investors Third Pillar'] - both,
            'II ja III sammas': both,
            'YoY, %': k2578.yoy(series, year, month, 'Total Active Investors'),
        }

    row = get_month_row(cards.get('uute kogujate arv kuus', {}), year, month)
    if row:
        report['new_savers'] = row

    # YTD new savers
    report['new_savers_ytd'] = get_ytd_row(
        cards.get('uute kogujate arv YTD', {}), year)
    report['new_savers_ytd_prev'] = get_prev_ytd_row(
        cards.get('uute kogujate arv YTD', {}), year)
    report['new_savers_ii_ytd'] = get_ytd_row(
        cards.get('uute II samba kogujate arv YTD', {}), year)
    report['new_savers_iii_ytd'] = get_ytd_row(
        cards.get('uute III samba kogujate arv YTD', {}), year)

    # Monthly II/III new savers breakdown (cards 1519 + 1520)
    ii_joiners_row = get_month_row(
        cards.get('II sambaga liitujate arv kuus', {}), year, month)
    if ii_joiners_row:
        report['new_savers_ii_month'] = (
            ii_joiners_row['2'] + ii_joiners_row['2+3'] + ii_joiners_row['3>2'])

    iii_joiners_row = get_month_row(
        cards.get('III sambaga liitujate arv kuus', {}), year, month)
    if iii_joiners_row:
        report['new_savers_iii_month'] = (
            iii_joiners_row['3'] + iii_joiners_row['2+3'] + iii_joiners_row['2>3'])

    # --- Contributions (sissemaksed) --- from card 2578
    if row2578:
        report['ii_contributions'] = {
            'II samba sissemaksed, M EUR': row2578['Second Pillar Contributions Eur'],
            'YoY, %': k2578.yoy(series, year, month, 'Second Pillar Contributions Eur'),
        }
        report['iii_contributions'] = {
            'III samba sissemaksed, M EUR': row2578['Third Pillar Contributions Eur'],
            'YoY, %': k2578.yoy(series, year, month, 'Third Pillar Contributions Eur'),
        }

    # YTD contributions (M EUR, rounded to 1 decimal to mirror the old smartscalars)
    ii_ytd_cur = m_eur(k2578.ytd_sum(series, year, month, 'Second Pillar Contributions Eur'))
    iii_ytd_cur = m_eur(k2578.ytd_sum(series, year, month, 'Third Pillar Contributions Eur'))
    ii_ytd_prev = m_eur(k2578.ytd_prev_sum(series, year, month, 'Second Pillar Contributions Eur'))
    iii_ytd_prev = m_eur(k2578.ytd_prev_sum(series, year, month, 'Third Pillar Contributions Eur'))
    if row2578:
        report['ii_contributions_ytd'] = {'second_pillar_contributions_eur': ii_ytd_cur}
        report['iii_contributions_ytd'] = {'third_pillar_contributions_eur': iii_ytd_cur}
        if ii_ytd_prev:
            report['ii_contributions_ytd_yoy'] = (ii_ytd_cur - ii_ytd_prev) / ii_ytd_prev
        if iii_ytd_prev:
            report['iii_contributions_ytd_yoy'] = (iii_ytd_cur - iii_ytd_prev) / iii_ytd_prev

    # Contributions total row
    if row2578:
        ii_m = row2578['Second Pillar Contributions Eur']
        iii_m = row2578['Third Pillar Contributions Eur']
        total_month = (ii_m + iii_m) / 1000000
        prev = k2578.get_prev_year_row(series, year, month) or {}
        prev_total = ((prev.get('Second Pillar Contributions Eur') or 0) +
                      (prev.get('Third Pillar Contributions Eur') or 0))
        month_yoy = (ii_m + iii_m - prev_total) / prev_total if prev_total else 0

        ytd_total = ii_ytd_cur + iii_ytd_cur
        ytd_prev_total = ii_ytd_prev + iii_ytd_prev
        ytd_yoy = (ytd_total - ytd_prev_total) / ytd_prev_total if ytd_prev_total else 0

        report['contributions_total'] = {
            'month': total_month,
            'month_yoy': month_yoy,
            'ytd': ytd_total,
            'ytd_yoy': ytd_yoy,
        }

    # III pillar contributor count (from card 2578). Recurring-payment share =
    # active investors on a recurring payment / distinct contributors that month.
    if row2578:
        contributors = row2578['Third Pillar Contributors']
        report['iii_contributors'] = {
            'III samba sissemakse tegijate arv': contributors,
            'YoY, %': k2578.yoy(series, year, month, 'Third Pillar Contributors'),
            'püsimakse tegijate osakaal, %': (
                row2578['Active Investors Recurring Payment'] / contributors
                if contributors else 0),
        }

    # III pillar contributors YTD (card 1657 — scalar, distinct person count)
    iii_contributors_ytd_card = cards.get(
        'III s sissemakse tegijate arv YTD', {})
    iii_contributors_ytd_data = iii_contributors_ytd_card.get('data', [])
    if iii_contributors_ytd_data:
        report['iii_contributors_ytd'] = iii_contributors_ytd_data[0].get(
            'Distinct values of Personal ID')

    # Contribution rate changes, derived from 2578 (formerly card 1573), see
    # kpi_2578.rate_change_rows.
    rate_changes_card = {'data': k2578.rate_change_rows(series)}
    row = get_month_row(rate_changes_card, year, month)
    if row:
        report['rate_changes'] = row

    # Rate changes for the current collection period and YoY.
    # The rate-change application collection period runs 1 Dec -> 30 Nov each
    # year (a new period opens every 1 December). So we sum "alates detsembrist"
    # (since December) rather than calendar-YTD. Each month is floored at 0 so a
    # negative month (a correction in the source) cannot subtract from the count.
    rate_changes_data = rate_changes_card['data']
    # Period start = December of the report year if the report month is December
    # (a new period just opened), otherwise December of the previous year.
    period_start_year = year if month == 12 else year - 1
    cur_start = period_start_year * 12 + 12  # December of period_start_year
    cur_end = year * 12 + month
    prev_start, prev_end = cur_start - 12, cur_end - 12  # same window, one year back
    ytd_raised = ytd_lowered = 0
    ytd_prev_raised = ytd_prev_lowered = 0
    for rc_row in rate_changes_data:
        date_str = rc_row.get('kuu: Month', '')
        if len(date_str) < 7:
            continue
        month_key = int(date_str[:4]) * 12 + int(date_str[5:7])
        raised = max(0, rc_row.get('maksemäära tõstnute arv', 0))
        lowered = max(0, rc_row.get('maksemäära langetanute arv', 0))
        if cur_start <= month_key <= cur_end:
            ytd_raised += raised
            ytd_lowered += lowered
        elif prev_start <= month_key <= prev_end:
            ytd_prev_raised += raised
            ytd_prev_lowered += lowered
    if ytd_raised or ytd_lowered:
        report['rate_changes_ytd'] = {
            'raised': ytd_raised, 'lowered': ytd_lowered}
    if ytd_prev_raised or ytd_prev_lowered:
        report['rate_changes_ytd_prev'] = {
            'raised': ytd_prev_raised, 'lowered': ytd_prev_lowered}

    # Rate changes month YoY
    rate_changes_prev = get_month_row(rate_changes_card, year - 1, month)
    if rate_changes_prev:
        report['rate_changes_prev'] = rate_changes_prev

    # --- Fund switching --- monthly + YTD from card 2578
    if row2578:
        report['switchers'] = {
            'vahetajate arv': row2578['New Monthly Mandates'],
            'YoY, %': k2578.yoy(series, year, month, 'New Monthly Mandates'),
        }
        report['switchers_aum'] = {
            'vahetajate ületoodud varade maht, M EUR': row2578['New Monthly Mandates Eur'],
            'YoY, %': k2578.yoy(series, year, month, 'New Monthly Mandates Eur'),
        }

        sw_ytd = k2578.ytd_sum(series, year, month, 'New Monthly Mandates')
        sw_ytd_prev = k2578.ytd_prev_sum(series, year, month, 'New Monthly Mandates')
        report['switchers_ytd'] = {'IIs sissevahetajate arv': sw_ytd}
        if sw_ytd_prev:
            report['switchers_ytd_yoy'] = (sw_ytd - sw_ytd_prev) / sw_ytd_prev

        swa_ytd = m_eur(k2578.ytd_sum(series, year, month, 'New Monthly Mandates Eur'))
        swa_ytd_prev = m_eur(k2578.ytd_prev_sum(series, year, month, 'New Monthly Mandates Eur'))
        report['switchers_aum_ytd'] = {'IIs vahetustega ületoodav vara M EUR': swa_ytd}
        if swa_ytd_prev:
            report['switchers_aum_ytd_yoy'] = (swa_ytd - swa_ytd_prev) / swa_ytd_prev

    # Fund switching details (top 10)
    to_funds = cards.get('II samba vahetusavalduste arv pangafondidesse sel vahetusperioodil', {})
    report['switching_to'] = (to_funds.get('data') or [])[:10]

    from_funds = cards.get('II samba vahetusavalduste arv lähtefondi järgi sel vahetusperioodil', {})
    report['switching_from'] = (from_funds.get('data') or [])[:10]

    # --- Outflows --- from card 2578
    if row2578:
        report['ii_leavers'] = {
            'lahkujate varade maht, M EUR': row2578['New Monthly Leavers Eur'],
            'YoY, %': k2578.yoy(series, year, month, 'New Monthly Leavers Eur'),
        }
        report['ii_exiters'] = {
            'väljujate varade maht, M EUR': row2578['New Monthly Exiters Eur'],
            'YoY, %': k2578.yoy(series, year, month, 'New Monthly Exiters Eur'),
        }
        report['iii_withdrawals'] = {
            'III sambast väljavõetud varade maht, M EUR': row2578['New Monthly Withdrawals Third Pillar Eur'],
            'YoY, %': k2578.yoy(series, year, month, 'New Monthly Withdrawals Third Pillar Eur'),
        }
        report['ii_leavers_ytd'] = {'new_monthly_leavers_eur': m_eur(
            k2578.ytd_sum(series, year, month, 'New Monthly Leavers Eur'))}
        report['ii_exiters_ytd'] = {'new_monthly_exiters_eur': m_eur(
            k2578.ytd_sum(series, year, month, 'New Monthly Exiters Eur'))}
        report['iii_withdrawals_ytd'] = {'new_monthly_withdrawals_third_pillar_eur': m_eur(
            k2578.ytd_sum(series, year, month, 'New Monthly Withdrawals Third Pillar Eur'))}

    # --- Growth sources (waterfall) ---
    report['growth_actual'] = cards.get(
        'Kasvuallikad eelmisel kuul (tegelik), M EUR', {}).get('data', [])
    report['growth_ytd'] = cards.get(
        'Kasvuallikad YTD (tegelik), M EUR', {}).get('data', [])

    # --- Täiendav Kogumisfond contributions (card 2305) ---
    tkf_data = cards.get('Täiendavasse Kogumisfondi tehtud maksed', {}).get('data', [])
    target_month_iso = f'{year}-{month:02d}-01T00:00:00Z'
    prev_month_iso = f'{year - 1}-{month:02d}-01T00:00:00Z'
    tkf_month = None
    tkf_prev = None
    tkf_ytd_amount = 0
    tkf_ytd_contributors = set()
    tkf_prev_ytd_amount = 0
    tkf_prev_ytd_contributors = set()
    for row in tkf_data:
        dt = row.get('Created At: Month', '')
        if dt == target_month_iso:
            tkf_month = row
        if dt == prev_month_iso:
            tkf_prev = row
        # YTD: sum all months in target year up to report month
        if dt.startswith(str(year)) and dt <= target_month_iso:
            tkf_ytd_amount += row.get('Sum of Amount', 0)
        # Prev YTD
        if dt.startswith(str(year - 1)) and dt[5:7] <= f'{month:02d}':
            tkf_prev_ytd_amount += row.get('Sum of Amount', 0)

    if tkf_month:
        tkf = {
            'amount': tkf_month['Sum of Amount'],
            'contributors': tkf_month['Distinct values of Remitter ID Code'],
            'ytd_amount': tkf_ytd_amount,
        }
        if tkf_prev:
            tkf['amount_yoy'] = (tkf_month['Sum of Amount'] - tkf_prev['Sum of Amount']) / tkf_prev['Sum of Amount']
            tkf['contributors_yoy'] = (tkf_month['Distinct values of Remitter ID Code'] - tkf_prev['Distinct values of Remitter ID Code']) / tkf_prev['Distinct values of Remitter ID Code']
        if tkf_prev_ytd_amount:
            tkf['ytd_amount_yoy'] = (tkf_ytd_amount - tkf_prev_ytd_amount) / tkf_prev_ytd_amount
        # Aasta algusest sissemakse teinud inimesed (kaart 2612): kuude summa topeltloeks.
        for row in cards.get('kogumisfondi sissemakse tegijate arv YTD', {}).get('data', []):
            if str(row.get('Aasta', ''))[:4] == str(year):
                tkf['contributors_ytd'] = row['Sissemakse tegijaid YTD']
        report['tkf_contributions'] = tkf

    # --- Financial results ---
    # Kaart 2839 (fetch_monthly_data.FINANCIALS_CARD_ID): read juba kaardi 636 kujul.
    selected_rows = [
        'brutomarginaal pärast litsentsitasu',
        'tööjõukulud',
        'mitmesugused tegevuskulud',
        'EBITDA/ärikasum',
        'puhaskasum',
        'litsentsitasu',
    ]
    by_name = {row['Eur']: row for row in cards.get('Tuleva finantstulemused', {}).get('data') or []}
    selected = [by_name[name] for name in selected_rows if name in by_name]
    # Peatükk jääb välja ainult siis, kui mõni rida puudub.
    # YoY võib üksikul real puududa (märgivahetus), see peatükki maha ei võta.
    # Kuu 1. kuupäeval on kuu hinnang (tegelik AUM + teadaolevad kulud), raamatupidamise
    # tegelikud andmed tulevad kuu keskel; kuni Seis ei ole 'tegelik', näitab aruanne märkust.
    if len(selected) == len(selected_rows):
        report['financials'] = selected
        report['financials_estimate'] = any(row.get('Seis') != 'tegelik' for row in selected)
        if report['financials_estimate']:
            print("  Märkus: finantstulemuste kuu on veel hinnang — 7. peatükki lisandub märkus")
    elif selected:
        print("  Hoiatus: finantstulemuste read on puudulikud — 7. peatükk jääb välja")

    return report


def md_to_html(md_text: str, title: str) -> str:
    """Convert markdown text to a full HTML document."""
    html_content = markdown.markdown(
        md_text,
        extensions=['tables', 'fenced_code']
    )
    return f"""<!DOCTYPE html>
<html lang="en">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>{title}</title>
    <style>
        body {{ max-width: 900px; margin: 0 auto; padding: 20px; font-family: sans-serif; }}
        img {{ max-width: 100%; height: auto; }}
        table {{ border-collapse: collapse; }}
        th, td {{ border: 1px solid #ddd; padding: 6px 12px; text-align: left; }}
        th {{ background-color: #f5f5f5; }}
        /* Kolm põhisektsiooni: dashboard, VP eesmärgid, tulemuste ülevaade */
        h2.sektsioon {{ text-align: center; margin: 56px 0 28px; padding-top: 28px;
                        border-top: 3px solid #002F63; color: #002F63; }}
        .sisukord {{ text-align: center; }}
        .sisukord a {{ color: #0081EE; text-decoration: none; }}
        h3 {{ font-size: 1.2em; }}
        @media print {{ h2.sektsioon {{ break-before: page; border-top: none; margin-top: 0; }} }}
    </style>
</head>
<body>
{html_content}
</body>
</html>"""


def build_md(year: int, month: int) -> Path:
    """
    Step 1: Generate MD report from template + data.

    Comments are kept: the comment blocks of an existing MD file are read back and
    rendered into the new one (comments/YYYY-MM.yaml, if present, is the fallback).
    Only text inside <!-- comment:... --> blocks survives a re-render.
    """
    report_dir = Path(__file__).parent
    data_file = report_dir / 'data' / f'{year}-{month:02d}.yaml'
    template_dir = report_dir / 'content'
    output_dir = report_dir / 'output' / str(year)

    print(f"Loading data from: {data_file}")
    if not data_file.exists():
        print(f"ERROR: Data file not found: {data_file}")
        print(f"HINT: Run 'python fetch_monthly_data.py {year} {month}' first to fetch data.")
        return None

    with open(data_file, 'r') as f:
        data = yaml.safe_load(f)

    # Kommentaarid: comments/YYYY-MM.yaml, mille üle kirjutavad olemasoleva MD faili kommentaariplokid
    # (neid toimetatakse MD-s), et uus renderdus ei kaotaks käsitsi kirjutatud teksti.
    comments = {}
    comments_file = report_dir / 'comments' / f'{year}-{month:02d}.yaml'
    if comments_file.exists():
        with open(comments_file, 'r') as f:
            comments = yaml.safe_load(f) or {}
        print(f"Loaded comments from: {comments_file}")
    md_comments = extract_comments_from_md(output_dir / f'monthly_report_{year}-{month:02d}.md')
    if md_comments:
        comments.update(md_comments)
        print(f"Kept {len(md_comments)} comments from the existing MD file")

    print(f"Loaded data for {data.get('month_name', 'Unknown')} {data.get('year', year)}")

    # Generate charts
    print("Generating charts...")
    generate_monthly_charts(year, month)
    chart_paths = {
        'aum': 'charts/aum.png',
        'growth_waterfall': 'charts/growth_waterfall.png',
        'savers': 'charts/savers.png',
        'new_savers_pillar': 'charts/new_savers_pillar.png',
        'new_ii_savers_source': 'charts/new_ii_savers_source.png',
        'contributions': 'charts/contributions.png',
        'iii_contributors': 'charts/iii_contributors.png',
        'switching_volume': 'charts/switching_volume.png',
        'switching_sources': 'charts/switching_sources.png',
        'leavers': 'charts/leavers.png',
        'drawdowns': 'charts/drawdowns.png',
        'unit_price': 'charts/unit_price.png',
        'cumulative_returns': 'charts/cumulative_returns.png',
    }
    if data.get('cards', {}).get('kogumisfondi sissemaksed kuus liigiti', {}).get('data'):
        chart_paths['tkf_contributions'] = 'charts/tkf_contributions.png'
    # Kaust charts/ on kogu aasta peale ühine: lisa graafik ainult siis, kui selle kuu andmetes on kaart 2866.
    if data.get('cards', {}).get('Brutomarginaal ja püsikulud 12 kuud', {}).get('data'):
        chart_paths['financials_trend'] = 'charts/financials_trend.png'
    if data.get('cards', {}).get('Kulud kokku 12 kuud', {}).get('data'):
        chart_paths['costs_trend'] = 'charts/costs_trend.png'

    # Pre-process data first so the official active-investor count is available.
    report = preprocess_data(data, year, month)

    # Sihikindlus (kaart 2324 hetkeseis + tõmmiste ajalugu) oli siin eraldi peatükina;
    # nüüd on see missiooni tabloo KPI 2.4 (kaart 2741), vt mission_kpis.py.
    # saver_determination.py jääb poolaasta aruande jaoks alles.

    # Vahetusperioodi eesmärgid (kaardid 2631-2634) aruande algusesse.
    vp_data = data.get('vp_goals') or {}
    vp_rows = vg.summarise(vp_data, year, month)
    report['vp_goals'] = vp_rows
    chart_paths.update(vg.generate_charts(vp_data, output_dir / 'charts', year, month))

    # Missiooni tabloo (north star + viis KPI-d) aruande esilehele, VP eesmärkide ette.
    # Tekst tuleb monorepo kpi-tekstid.yaml-st, vt mission_kpis.py.
    mission = mk.scoreboard(data, year, month)
    report['mission'] = mission
    chart_paths.update(mc.generate_charts(mission['_kpi'], output_dir / 'charts'))
    env = Environment(loader=FileSystemLoader(template_dir))
    template = env.get_template('report.md')
    month_name_et = ESTONIAN_MONTHS.get(month, str(month))
    rendered_md = template.render(report=report, charts=chart_paths, comments=comments,
                                  month_name_et=month_name_et, **data)

    # Save Markdown
    output_dir.mkdir(parents=True, exist_ok=True)
    md_file = output_dir / f'monthly_report_{year}-{month:02d}.md'
    with open(md_file, 'w') as f:
        f.write(rendered_md)
    print(f"Markdown generated: {md_file}")
    print(f"\nNext step: edit the comment blocks in {md_file}, then run:")
    print(f"  python build_monthly_report.py {year} {month} html")
    return md_file


def build_html(year: int, month: int) -> Path:
    """
    Step 2: Re-render the MD (keeping its comments) and convert it to HTML.

    Re-rendering first means the HTML always matches the month's data and charts:
    charts/ is shared by the whole year, so converting an old MD would embed
    whichever month's charts were generated last.
    """
    if not build_md(year, month):
        return None
    report_dir = Path(__file__).parent
    data_file = report_dir / 'data' / f'{year}-{month:02d}.yaml'
    output_dir = report_dir / 'output' / str(year)
    md_file = output_dir / f'monthly_report_{year}-{month:02d}.md'

    if not md_file.exists():
        print(f"ERROR: Markdown report not found: {md_file}")
        print(f"HINT: Run 'python build_monthly_report.py {year} {month} md' first.")
        return None

    print(f"Reading markdown from: {md_file}")
    md_text = md_file.read_text()

    # Get month name for HTML title
    if data_file.exists():
        with open(data_file, 'r') as f:
            data = yaml.safe_load(f)
        month_name = data.get('month_name', f'{month:02d}')
    else:
        month_name = ESTONIAN_MONTHS.get(month, f'{month:02d}').capitalize()

    html_document = md_to_html(md_text, f"Tuleva Monthly Board Report - {month_name} {year}")

    # Embed images as base64 so the HTML is self-contained
    html_document = embed_images_as_base64(html_document, output_dir)

    html_file = output_dir / f'monthly_report_{year}-{month:02d}.html'
    with open(html_file, 'w') as f:
        f.write(html_document)
    print(f"HTML generated: {html_file}")
    return html_file


def build_pdf(year: int, month: int) -> Path:
    """
    Step 3 (optional): Re-render the MD (keeping its comments) and convert it to PDF.
    """
    if not build_md(year, month):
        return None
    base_dir = Path(__file__).parent.parent.parent
    report_dir = Path(__file__).parent
    data_file = report_dir / 'data' / f'{year}-{month:02d}.yaml'
    style_file = base_dir / 'common' / 'branding' / 'style.css'
    output_dir = report_dir / 'output' / str(year)
    md_file = output_dir / f'monthly_report_{year}-{month:02d}.md'

    if not md_file.exists():
        print(f"ERROR: Markdown report not found: {md_file}")
        print(f"HINT: Run 'python build_monthly_report.py {year} {month} md' first.")
        return None

    print(f"Reading markdown from: {md_file}")
    md_text = md_file.read_text()

    if data_file.exists():
        with open(data_file, 'r') as f:
            data = yaml.safe_load(f)
        month_name = data.get('month_name', f'{month:02d}')
    else:
        month_name = ESTONIAN_MONTHS.get(month, f'{month:02d}').capitalize()

    html_document = md_to_html(md_text, f"Tuleva Monthly Board Report - {month_name} {year}")

    print("Embedding images for PDF...")
    html_with_images = embed_images_as_base64(html_document, output_dir)

    pdf_file = output_dir / f'monthly_report_{year}-{month:02d}.pdf'
    print(f"Generating PDF with Tuleva branding...")

    from weasyprint import HTML, CSS
    html = HTML(string=html_with_images, base_url=str(report_dir))
    css = CSS(filename=str(style_file))
    html.write_pdf(pdf_file, stylesheets=[css])

    print(f"PDF generated: {pdf_file}")
    return pdf_file


def build_monthly_report(year: int, month: int, output_format: str = 'html') -> Path:
    """
    Build monthly board report.

    Workflow:
        1. `md`  — generate MD from template + data (existing comments are kept)
        2. Edit the comment blocks in the MD file
        3. `html` — re-render the MD and convert it to HTML
        4. `pdf`  — re-render the MD and convert it to PDF (optional)
        5. `publish` — `html`, then copy it to docs/latest-monthly-report.html (GitHub Pages)
    """
    if output_format == 'md':
        return build_md(year, month)
    elif output_format == 'html':
        return build_html(year, month)
    elif output_format == 'pdf':
        return build_pdf(year, month)
    elif output_format == 'publish':
        html_file = build_html(year, month)
        if html_file:
            docs_file = Path(__file__).parent.parent.parent / 'docs' / 'latest-monthly-report.html'
            docs_file.write_bytes(html_file.read_bytes())
            print(f"Published to: {docs_file} (commit and push to make it live)")
        return html_file


if __name__ == "__main__":
    if len(sys.argv) < 3:
        print("Usage: python build_monthly_report.py <year> <month> [format]")
        print("Example: python build_monthly_report.py 2025 01 html")
        print("Formats: md, html, pdf, publish (default: html)")
        sys.exit(1)

    year = int(sys.argv[1])
    month = int(sys.argv[2])
    output_format = sys.argv[3] if len(sys.argv) > 3 else 'html'

    if output_format not in ('md', 'html', 'pdf', 'publish'):
        print(f"Invalid format: {output_format}. Use 'md', 'html', 'pdf' or 'publish'")
        sys.exit(1)

    result = build_monthly_report(year, month, output_format)
    if result:
        print(f"\nReport generated successfully: {result}")
    else:
        sys.exit(1)
