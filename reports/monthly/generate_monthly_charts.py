"""
Generate charts for the monthly board report from YAML data.
"""
import yaml
import matplotlib.pyplot as plt
import matplotlib.ticker as mticker
import numpy as np
import textwrap
from pathlib import Path

# Import shared style setup
import sys
sys.path.insert(0, str(Path(__file__).parent))
sys.path.insert(0, str(Path(__file__).parent.parent.parent / 'common' / 'scripts'))
from generate_charts import setup_plot_style, TULEVA_BLUE, TULEVA_NAVY, TULEVA_MID_BLUE
import kpi_2578 as k2578

# Chart colors
POSITIVE_COLOR = '#51c26c'
NEGATIVE_COLOR = '#FF4800'
TOTAL_COLOR = TULEVA_NAVY
LIGHT_BLUE = '#B0D4F1'
ACTUAL_COLOR = TULEVA_BLUE

ESTONIAN_MONTHS = {
    1: 'jaanuar', 2: 'veebruar', 3: 'märts', 4: 'aprill',
    5: 'mai', 6: 'juuni', 7: 'juuli', 8: 'august',
    9: 'september', 10: 'oktoober', 11: 'november', 12: 'detsember',
}


# Card 334's organic growth ("sissemaksetest ja -vahetustest") = 12-month gross
# inflows from contributions + switch-in transfers, over AUM 12 months ago. Fitted
# against 334's own 13 months: 11/13 exact after rounding, rest within 1pp.
_ORGANIC_INFLOW_COLS = (
    'Second Pillar Contributions Eur', 'Third Pillar Contributions Eur',
    'New Monthly Mandates Eur', 'New Monthly Mandates Third Pillar Eur',
)


def _reconstruct_growth(idx, year, month):
    """Return (total_12m_growth_%, organic_12m_growth_%) rounded to int, from 2578.

    total   = (AUM - AUM 12m ago) / AUM 12m ago
    organic = 12m sum of contribution + switch-in inflows / AUM 12m ago
    Returns (None, None) components individually if the 12-months-ago base is absent.
    """
    row, base = idx.get((year, month)), idx.get((year - 1, month))
    base_aum = base.get('Current Aum') if base else None
    if not row or not base_aum:
        return None, None
    total = round((row['Current Aum'] - base_aum) / base_aum * 100)
    inflow = 0
    for j in range(12):
        i = year * 12 + (month - 1) - j
        r = idx.get((i // 12, i % 12 + 1))
        if r:
            inflow += sum((r.get(c) or 0) for c in _ORGANIC_INFLOW_COLS)
    organic = round(inflow / base_aum * 100)
    return total, organic


def _extend_aum_history(series, card334_rows, report_year, report_month, months_back=36):
    """Prepend older AUM history from card 2578 so the AUM chart spans `months_back`.

    Card 334 supplies only ~13 actual months but carries the exact published AUM
    bars (incl. pending switches/exits and, from 2026-02, TKF) and growth-% lines.
    Its forecast rows (``prog:``) are dropped: the report shows no forecast. For the
    older months we
    synthesize rows from 2578: the AUM bar from ``Current Aum`` (rounded M EUR to
    match 334's integer style) and both growth-% lines via ``_reconstruct_growth``.
    Card 334's actual rows are returned unchanged, so recent/published values stay intact.
    """
    idx = k2578.index_series(series)
    card334_rows = [r for r in card334_rows if not r['month'].startswith('prog:')]
    actual = [k2578.parse_label(r['month']) for r in card334_rows]
    earliest = min(y * 12 + (m - 1) for y, m in actual) if actual \
        else report_year * 12 + (report_month - 1)
    start = report_year * 12 + (report_month - 1) - (months_back - 1)
    prepend = []
    for i in range(start, earliest):
        y, m = i // 12, i % 12 + 1
        row = idx.get((y, m))
        if not row:
            continue
        total, organic = _reconstruct_growth(idx, y, m)
        prepend.append({
            'month': k2578.month_label(y, m),
            'kuu lõpu AUM (M EUR)': round(row['Current Aum'] / 1e6),
            'AUM 12 kuu kasv %': total,
            'AUM 12 kuu kasv sissemaksetest ja -vahetustest %': organic,
        })
    return prepend + card334_rows


def _month_xticks(ax, x, months, max_labels=15):
    """Set rotated month x-tick labels, thinning them when there are many months.

    A no-op thinning at ~13 months (step 1); at 36 months it shows every 3rd label.
    """
    step = max(1, (len(months) + max_labels - 1) // max_labels)
    ax.set_xticks(x[::step])
    ax.set_xticklabels([months[i] for i in range(0, len(months), step)],
                       rotation=45, ha='right', fontsize=8)


# Trailing months shown on the extended monthly charts (3 years).
CHART_WINDOW = 36


def _kpi_window_rows(series, report_year, report_month, builders, window=CHART_WINDOW):
    """Adapt the consolidated card 2578 series into old-style monthly card rows.

    Returns the trailing `window` months up to (report_year, report_month), each as
    a dict shaped like the retired combo cards: ``{'kuu: Month': 'YYYY-MM-01', ...}``.
    ``builders`` maps each output key to a function ``(row, year, month) -> value``,
    letting callers derive fields (splits, YoY) from the 2578 columns. This keeps the
    downstream chart builders unchanged (they still read 'kuu: Month' + value keys).
    """
    idx = k2578.index_series(series)
    end = report_year * 12 + (report_month - 1)  # 0-based month index
    out = []
    for i in range(end - (window - 1), end + 1):
        yy, mm = i // 12, i % 12 + 1
        row = idx.get((yy, mm))
        if not row:
            continue
        adapted = {'kuu: Month': f'{yy}-{mm:02d}-01'}
        for key, fn in builders.items():
            adapted[key] = fn(row, yy, mm)
        out.append(adapted)
    return out


def generate_aum_chart(aum_data, report_year, report_month, output_dir: Path):
    """Generate AUM bar chart with dual-axis growth lines (card 334).

    Left Y-axis: AUM columns (actual months only, no forecast).
    Right Y-axis: 12-month growth % and organic growth % as lines.
    """
    print("Generating AUM chart...")

    months = []
    aum_values = []
    growth_pct = []
    organic_pct = []

    for row in aum_data:
        months.append(row['month'])
        aum_values.append(row['kuu lõpu AUM (M EUR)'])
        growth_pct.append(row['AUM 12 kuu kasv %'])
        organic_pct.append(row['AUM 12 kuu kasv sissemaksetest ja -vahetustest %'])

    fig, ax_bar = plt.subplots(figsize=(14, 5.5))
    ax_line = ax_bar.twinx()

    x = np.arange(len(months))

    # AUM columns
    ax_bar.bar(x, aum_values, color=ACTUAL_COLOR, width=0.7, zorder=2)

    # Mark the report month
    report_month_abbr = (
        f"{'Jan Feb Mar Apr May Jun Jul Aug Sep Oct Nov Dec'.split()[report_month-1]}"
        f"-{report_year % 100:02d}"
    )
    if report_month_abbr in months:
        idx = months.index(report_month_abbr)
        ax_bar.annotate(
            f'{aum_values[idx]:,.0f} M',
            (idx, aum_values[idx]),
            textcoords="offset points", xytext=(0, 8),
            ha='center', fontweight='bold', fontsize=9, color=TULEVA_NAVY,
        )

    # Growth lines on secondary axis. Values may be None for older months
    # synthesized from card 2578 (organic growth can't be reconstructed there),
    # so plot each line only over the indices where it has a value.
    def plot_growth(values, color, marker, label):
        act = [i for i in range(len(values)) if values[i] is not None]
        if act:
            ax_line.plot(
                x[act], [values[i] for i in act],
                color=color, linewidth=2, marker=marker, markersize=3,
                label=label, zorder=4,
            )

    plot_growth(growth_pct, '#FF4800', 'o', 'AUM 12 kuu kasv %')
    plot_growth(organic_pct, '#51c26c', 's', 'sh orgaaniline kasv %')

    # Axes formatting
    ax_bar.set_ylabel('AUM (M EUR)')
    ax_bar.set_ylim(bottom=0)
    ax_bar.yaxis.set_major_formatter(mticker.FuncFormatter(lambda v, _: f'{v:,.0f}'))

    ax_line.set_ylabel('12 kuu kasv (%)')
    ax_line.set_ylim(bottom=0)
    ax_line.yaxis.set_major_formatter(mticker.FuncFormatter(lambda v, _: f'{v:.0f}%'))
    ax_line.tick_params(axis='y', length=0, pad=8)

    ax_bar.set_title('Varade maht (AUM)', fontweight='bold', color=TULEVA_NAVY)
    step = 3 if len(months) > 30 else 2
    ax_bar.set_xticks(x[::step])
    ax_bar.set_xticklabels(
        [months[i] for i in range(0, len(months), step)],
        rotation=45, ha='right', fontsize=8,
    )
    ax_bar.grid(axis='y', alpha=0.3, zorder=0)

    # Combined legend
    from matplotlib.patches import Patch
    from matplotlib.lines import Line2D
    legend_elements = [
        Patch(facecolor=ACTUAL_COLOR, label='AUM'),
        Line2D([0], [0], color='#FF4800', linewidth=2, label='AUM 12 kuu kasv %'),
        Line2D([0], [0], color='#51c26c', linewidth=2, label='sh orgaaniline kasv %'),
    ]
    ax_bar.legend(handles=legend_elements, loc='upper left', fontsize=8)

    plt.tight_layout()
    output_file = output_dir / 'aum.png'
    plt.savefig(output_file)
    plt.close()
    print(f"  Saved: {output_file}")


def generate_savers_chart(savers_data, report_year, report_month, output_dir: Path):
    """Generate savers stacked bar chart with YoY growth line (card 1515).

    Left Y-axis: stacked columns (ainult II, ainult III, II ja III).
    Right Y-axis: YoY growth % line.
    """
    print("Generating savers chart...")

    months = []
    only_ii = []
    only_iii = []
    both = []
    yoy = []

    for row in savers_data:
        date_str = row['kuu: Month']
        # Convert '2025-01-01' to 'Jan-25'
        parts = date_str.split('-')
        yr, mo = int(parts[0]), int(parts[1])
        abbr = 'Jan Feb Mar Apr May Jun Jul Aug Sep Oct Nov Dec'.split()[mo - 1]
        months.append(f'{abbr}-{yr % 100:02d}')
        only_ii.append(row['ainult II sammas'])
        only_iii.append(row['ainult III sammas'])
        both.append(row['II ja III sammas'])
        yoy.append(row['YoY, %'] * 100)

    fig, ax_bar = plt.subplots(figsize=(14, 5.5))
    ax_line = ax_bar.twinx()

    x = np.arange(len(months))
    width = 0.7

    # Stacked bars (bottom to top: II ja III, ainult II, ainult III)
    bars_both = ax_bar.bar(x, both, width, label='II ja III sammas',
                           color=TULEVA_MID_BLUE, zorder=2)
    bars_ii = ax_bar.bar(x, only_ii, width, bottom=both,
                         label='Ainult II sammas', color=TULEVA_NAVY, zorder=2)
    bottom_iii = [a + b for a, b in zip(both, only_ii)]
    bars_iii = ax_bar.bar(x, only_iii, width, bottom=bottom_iii,
                          label='Ainult III sammas', color=LIGHT_BLUE, zorder=2)

    # Mark the report month
    report_month_abbr = (
        f"{'Jan Feb Mar Apr May Jun Jul Aug Sep Oct Nov Dec'.split()[report_month - 1]}"
        f"-{report_year % 100:02d}"
    )
    if report_month_abbr in months:
        idx = months.index(report_month_abbr)
        total = only_ii[idx] + only_iii[idx] + both[idx]
        ax_bar.annotate(
            f'{total:,}',
            (idx, total),
            textcoords="offset points", xytext=(0, 8),
            ha='center', fontweight='bold', fontsize=9, color=TULEVA_NAVY,
        )

    # YoY growth line on secondary axis
    ax_line.plot(x, yoy, color='#FF4800', linewidth=2, marker='o', markersize=3,
                 label='YoY kasv %', zorder=4)

    # Axes formatting
    ax_bar.set_ylabel('Kogujate arv')
    ax_bar.set_ylim(bottom=0)
    ax_bar.yaxis.set_major_formatter(mticker.FuncFormatter(lambda v, _: f'{v:,.0f}'))

    ax_line.set_ylabel('YoY kasv (%)')
    ax_line.set_ylim(bottom=0)
    ax_line.yaxis.set_major_formatter(mticker.FuncFormatter(lambda v, _: f'{v:.0f}%'))
    ax_line.tick_params(axis='y', length=0, pad=8)

    ax_bar.set_title('Kogujate arv', fontweight='bold', color=TULEVA_NAVY)
    _month_xticks(ax_bar, x, months)
    ax_bar.grid(axis='y', alpha=0.3, zorder=0)

    # Combined legend
    from matplotlib.patches import Patch
    from matplotlib.lines import Line2D
    legend_elements = [
        Patch(facecolor=TULEVA_MID_BLUE, label='II ja III sammas'),
        Patch(facecolor=TULEVA_NAVY, label='Ainult II sammas'),
        Patch(facecolor=LIGHT_BLUE, label='Ainult III sammas'),
        Line2D([0], [0], color='#FF4800', linewidth=2, label='YoY kasv %'),
    ]
    ax_bar.legend(handles=legend_elements, loc='upper left', fontsize=8)

    plt.tight_layout()
    output_file = output_dir / 'savers.png'
    plt.savefig(output_file)
    plt.close()
    print(f"  Saved: {output_file}")


def _parse_month_label(date_str):
    """Convert '2025-01-01' to 'Jan-25'."""
    parts = date_str.split('-')
    yr, mo = int(parts[0]), int(parts[1])
    abbr = 'Jan Feb Mar Apr May Jun Jul Aug Sep Oct Nov Dec'.split()[mo - 1]
    return f'{abbr}-{yr % 100:02d}'


def generate_new_savers_by_pillar_chart(rows, report_year, report_month, output_dir: Path):
    """Uued kogujad samba järgi, virnastatud (dashboard_cards.new_by_type).

    Osade summa on uute kogujate arv nagu kaardil 2750: ainult II, II ja III, ainult III
    sammas ning ainult kogumisfond (olemasolevate kogujate lapsed ja OÜd ei ole uued).
    """
    print("Generating new savers by pillar chart...")
    osad = [('ainult II sammas', 'Ainult II sammas', TULEVA_NAVY),
            ('II ja III sammas', 'II ja III sammas', TULEVA_MID_BLUE),
            ('ainult III sammas', 'Ainult III sammas', LIGHT_BLUE),
            ('ainult kogumisfond', 'Ainult kogumisfond', '#d9dee5')]
    months = [_parse_month_label(r['kuu: Month']) for r in rows]

    fig, ax = plt.subplots(figsize=(14, 5.5))
    x = np.arange(len(months))
    bottom = np.zeros(len(rows))
    for key, label, color in osad:
        v = np.array([r[key] for r in rows])
        ax.bar(x, v, 0.7, bottom=bottom, label=label, color=color, zorder=2)
        bottom += v

    report_month_abbr = (
        f"{'Jan Feb Mar Apr May Jun Jul Aug Sep Oct Nov Dec'.split()[report_month - 1]}"
        f"-{report_year % 100:02d}"
    )
    if report_month_abbr in months:
        idx = months.index(report_month_abbr)
        ax.annotate(f'{int(bottom[idx]):,}', (idx, bottom[idx]), textcoords="offset points",
                    xytext=(0, 8), ha='center', fontweight='bold', fontsize=9, color=TULEVA_NAVY)

    ax.set_ylabel('Uute kogujate arv')
    ax.set_ylim(0, bottom.max() * 1.08)
    ax.yaxis.set_major_formatter(mticker.FuncFormatter(lambda v, _: f'{v:,.0f}'))
    ax.set_title('Uued kogujad samba järgi', fontweight='bold', color=TULEVA_NAVY)
    _month_xticks(ax, x, months)
    ax.grid(axis='y', alpha=0.3, zorder=0)
    ax.legend(loc='upper left', fontsize=8)

    plt.tight_layout()
    output_file = output_dir / 'new_savers_pillar.png'
    plt.savefig(output_file)
    plt.close()
    print(f"  Saved: {output_file}")


def generate_new_ii_savers_by_source_chart(ii_data, report_year, report_month, output_dir: Path):
    """Generate new II pillar savers stacked bar chart by source (card 1519).

    Stacked columns: '2' (new II-only), '2+3' (opened both), '3>2' (had III, added II).
    """
    print("Generating new II savers by source chart...")

    months = []
    new_ii_only = []
    new_both = []
    from_iii = []

    for row in ii_data:
        months.append(_parse_month_label(row['kuu: Month']))
        new_ii_only.append(row['2'])
        new_both.append(row['2+3'])
        from_iii.append(row['3>2'])

    fig, ax = plt.subplots(figsize=(14, 5.5))

    x = np.arange(len(months))
    width = 0.7

    ax.bar(x, new_ii_only, width, label='Uus II samba koguja',
           color=TULEVA_NAVY, zorder=2)
    ax.bar(x, new_both, width, bottom=new_ii_only,
           label='Avas II ja III samba', color=TULEVA_MID_BLUE, zorder=2)
    bottom_from_iii = [a + b for a, b in zip(new_ii_only, new_both)]
    ax.bar(x, from_iii, width, bottom=bottom_from_iii,
           label='III samba koguja tõi II samba üle', color=LIGHT_BLUE, zorder=2)

    # Annotate report month total
    report_month_abbr = (
        f"{'Jan Feb Mar Apr May Jun Jul Aug Sep Oct Nov Dec'.split()[report_month - 1]}"
        f"-{report_year % 100:02d}"
    )
    if report_month_abbr in months:
        idx = months.index(report_month_abbr)
        total = new_ii_only[idx] + new_both[idx] + from_iii[idx]
        ax.annotate(
            f'{total:,}',
            (idx, total),
            textcoords="offset points", xytext=(0, 8),
            ha='center', fontweight='bold', fontsize=9, color=TULEVA_NAVY,
        )

    ax.set_ylabel('II sambaga liitujate arv')
    ax.set_ylim(bottom=0)
    ax.yaxis.set_major_formatter(mticker.FuncFormatter(lambda v, _: f'{v:,.0f}'))
    ax.set_title('II sambaga liitujad allika järgi', fontweight='bold', color=TULEVA_NAVY)
    _month_xticks(ax, x, months)
    ax.grid(axis='y', alpha=0.3, zorder=0)
    ax.legend(loc='upper left', fontsize=8)

    plt.tight_layout()
    output_file = output_dir / 'new_ii_savers_source.png'
    plt.savefig(output_file)
    plt.close()
    print(f"  Saved: {output_file}")


def generate_contributions_chart(ii_data, iii_data, report_year, report_month, output_dir: Path):
    """Generate contributions stacked bar chart with Y-axis break (cards 1513 + 1512).

    Stacked columns: II pillar (dark) + III pillar (mid-blue) in M EUR.
    Uses a broken Y-axis when outlier bars exceed 2x the median.
    """
    print("Generating contributions chart...")

    # Build lookup for III pillar by month
    iii_by_month = {}
    for row in iii_data:
        iii_by_month[row['kuu: Month']] = row

    months = []
    ii_vals = []
    iii_vals = []

    for row in ii_data:
        date_str = row['kuu: Month']
        months.append(_parse_month_label(date_str))
        ii_eur = row['II samba sissemaksed, M EUR']
        iii_row = iii_by_month.get(date_str, {})
        iii_eur = iii_row.get('III samba sissemaksed, M EUR', 0)
        ii_vals.append(ii_eur / 1_000_000)
        iii_vals.append(iii_eur / 1_000_000)

    totals = [a + b for a, b in zip(ii_vals, iii_vals)]
    x = np.arange(len(months))
    width = 0.7

    # Determine if we need a broken axis
    sorted_totals = sorted(totals)
    median_val = sorted_totals[len(sorted_totals) // 2]
    max_val = max(totals)
    needs_break = max_val > 2 * median_val

    if needs_break:
        # Find the break range: gap between the "normal" cluster and outliers
        normal_max = sorted_totals[-2]  # second-highest value
        break_bottom = normal_max * 1.15
        break_top = max_val * 0.75

        fig, (ax_top, ax_bot) = plt.subplots(
            2, 1, sharex=True, figsize=(14, 5.5),
            gridspec_kw={'height_ratios': [1, 3], 'hspace': 0.06},
        )

        for ax in (ax_top, ax_bot):
            ax.bar(x, ii_vals, width, color=TULEVA_NAVY, zorder=2)
            ax.bar(x, iii_vals, width, bottom=ii_vals, color=TULEVA_MID_BLUE, zorder=2)
            ax.grid(axis='y', alpha=0.3, zorder=0)

        ax_top.set_ylim(break_top, max_val * 1.12)
        ax_bot.set_ylim(0, break_bottom)

        # Hide spines at the break
        ax_top.spines['bottom'].set_visible(False)
        ax_bot.spines['top'].set_visible(False)
        ax_top.tick_params(bottom=False)

        # Draw diagonal break marks
        d = 0.012
        kwargs = dict(transform=ax_top.transAxes, color='gray', clip_on=False, linewidth=1)
        ax_top.plot((-d, +d), (-d*3, +d*3), **kwargs)
        ax_top.plot((1 - d, 1 + d), (-d*3, +d*3), **kwargs)
        kwargs['transform'] = ax_bot.transAxes
        ax_bot.plot((-d, +d), (1 - d*3, 1 + d*3), **kwargs)
        ax_bot.plot((1 - d, 1 + d), (1 - d*3, 1 + d*3), **kwargs)

        # Formatting
        ax_top.set_title('Sissemaksed', fontweight='bold', color=TULEVA_NAVY)
        for ax in (ax_top, ax_bot):
            ax.yaxis.set_major_formatter(mticker.FuncFormatter(lambda v, _: f'{v:,.0f}'))

        # Shared Y label
        fig.text(0.01, 0.5, 'Sissemaksed (M EUR)', va='center', rotation='vertical',
                 fontsize=10)

        _month_xticks(ax_bot, x, months)

        # Annotate report month
        report_month_abbr = (
            f"{'Jan Feb Mar Apr May Jun Jul Aug Sep Oct Nov Dec'.split()[report_month - 1]}"
            f"-{report_year % 100:02d}"
        )
        if report_month_abbr in months:
            idx = months.index(report_month_abbr)
            total = totals[idx]
            target_ax = ax_top if total > break_top else ax_bot
            target_ax.annotate(
                f'{total:,.1f} M',
                (idx, total),
                textcoords="offset points", xytext=(0, 8),
                ha='center', fontweight='bold', fontsize=9, color=TULEVA_NAVY,
            )

        # Annotate outlier bars in top panel
        for i, t in enumerate(totals):
            if t > break_top and not (report_month_abbr in months and i == months.index(report_month_abbr)):
                ax_top.annotate(
                    f'{t:,.1f} M',
                    (i, t),
                    textcoords="offset points", xytext=(0, 8),
                    ha='center', fontsize=8, color=TULEVA_NAVY,
                )

        # Legend on bottom axes
        from matplotlib.patches import Patch
        legend_elements = [
            Patch(facecolor=TULEVA_NAVY, label='II sammas'),
            Patch(facecolor=TULEVA_MID_BLUE, label='III sammas'),
        ]
        ax_bot.legend(handles=legend_elements, loc='upper left', fontsize=8)

    else:
        fig, ax = plt.subplots(figsize=(14, 5.5))

        ax.bar(x, ii_vals, width, label='II sammas',
               color=TULEVA_NAVY, zorder=2)
        ax.bar(x, iii_vals, width, bottom=ii_vals,
               label='III sammas', color=TULEVA_MID_BLUE, zorder=2)

        # Annotate report month
        report_month_abbr = (
            f"{'Jan Feb Mar Apr May Jun Jul Aug Sep Oct Nov Dec'.split()[report_month - 1]}"
            f"-{report_year % 100:02d}"
        )
        if report_month_abbr in months:
            idx = months.index(report_month_abbr)
            total = totals[idx]
            ax.annotate(
                f'{total:,.1f} M',
                (idx, total),
                textcoords="offset points", xytext=(0, 8),
                ha='center', fontweight='bold', fontsize=9, color=TULEVA_NAVY,
            )

        ax.set_ylabel('Sissemaksed (M EUR)')
        ax.set_ylim(bottom=0)
        ax.yaxis.set_major_formatter(mticker.FuncFormatter(lambda v, _: f'{v:,.0f}'))
        ax.set_title('Sissemaksed', fontweight='bold', color=TULEVA_NAVY)
        ax.set_xticks(x)
        ax.set_xticklabels(months, rotation=45, ha='right', fontsize=8)
        ax.grid(axis='y', alpha=0.3, zorder=0)
        ax.legend(loc='upper left', fontsize=8)

    if not needs_break:
        plt.tight_layout()
    else:
        fig.subplots_adjust(left=0.1, right=0.97, bottom=0.18, top=0.92)
    output_file = output_dir / 'contributions.png'
    plt.savefig(output_file)
    plt.close()
    print(f"  Saved: {output_file}")


def generate_iii_contributors_chart(contributors_data, report_year, report_month, output_dir: Path):
    """Generate III pillar contributors bar chart with YoY line (card 1532).

    Left Y-axis: contributor count bars.
    Right Y-axis: YoY growth % line.
    """
    print("Generating III pillar contributors chart...")

    months = []
    counts = []
    yoy = []

    for row in contributors_data:
        months.append(_parse_month_label(row['kuu: Month']))
        counts.append(row['III samba sissemakse tegijate arv'])
        yoy.append(row['YoY, %'] * 100)

    fig, ax_bar = plt.subplots(figsize=(14, 5.5))
    ax_line = ax_bar.twinx()

    x = np.arange(len(months))
    width = 0.7

    ax_bar.bar(x, counts, width, color=TULEVA_NAVY, zorder=2)

    # YoY growth line
    ax_line.plot(x, yoy, color='#FF4800', linewidth=2, marker='o',
                 markersize=3, label='YoY kasv %', zorder=4)

    # Annotate report month
    report_month_abbr = (
        f"{'Jan Feb Mar Apr May Jun Jul Aug Sep Oct Nov Dec'.split()[report_month - 1]}"
        f"-{report_year % 100:02d}"
    )
    if report_month_abbr in months:
        idx = months.index(report_month_abbr)
        ax_bar.annotate(
            f'{counts[idx]:,}',
            (idx, counts[idx]),
            textcoords="offset points", xytext=(0, 8),
            ha='center', fontweight='bold', fontsize=9, color=TULEVA_NAVY,
        )

    # Axes formatting
    ax_bar.set_ylabel('Sissemakse tegijate arv')
    ax_bar.set_ylim(bottom=0)
    ax_bar.yaxis.set_major_formatter(mticker.FuncFormatter(lambda v, _: f'{v:,.0f}'))

    ax_line.set_ylabel('YoY kasv (%)')
    ax_line.set_ylim(bottom=0)
    ax_line.yaxis.set_major_formatter(mticker.FuncFormatter(lambda v, _: f'{v:.0f}%'))
    ax_line.tick_params(axis='y', length=0, pad=8)

    ax_bar.set_title('III samba sissemakse tegijad', fontweight='bold', color=TULEVA_NAVY)
    _month_xticks(ax_bar, x, months)
    ax_bar.grid(axis='y', alpha=0.3, zorder=0)

    # Combined legend
    from matplotlib.patches import Patch
    from matplotlib.lines import Line2D
    legend_elements = [
        Patch(facecolor=TULEVA_NAVY, label='Sissemakse tegijad'),
        Line2D([0], [0], color='#FF4800', linewidth=2, label='YoY kasv %'),
    ]
    ax_bar.legend(handles=legend_elements, loc='upper left', fontsize=8)

    plt.tight_layout()
    output_file = output_dir / 'iii_contributors.png'
    plt.savefig(output_file)
    plt.close()
    print(f"  Saved: {output_file}")


def generate_switching_volume_chart(switching_data, report_year, report_month, output_dir: Path):
    """Generate II pillar switching volume bar chart with YoY line (card 1508).

    Left Y-axis: switching volume bars (M EUR).
    Right Y-axis: YoY growth % line.
    """
    print("Generating switching volume chart...")

    months = []
    volumes = []
    yoy = []

    for row in switching_data:
        months.append(_parse_month_label(row['kuu: Month']))
        volumes.append(row['vahetajate ületoodud varade maht, M EUR'] / 1_000_000)
        yoy.append(row['YoY, %'] * 100)

    fig, ax_bar = plt.subplots(figsize=(14, 5.5))
    ax_line = ax_bar.twinx()

    x = np.arange(len(months))
    width = 0.7

    ax_bar.bar(x, volumes, width, color=TULEVA_NAVY, zorder=2)

    # YoY growth line
    ax_line.plot(x, yoy, color='#FF4800', linewidth=2, marker='o',
                 markersize=3, label='YoY kasv %', zorder=4)
    ax_line.axhline(y=0, color='gray', linewidth=0.5, zorder=1)

    # Annotate report month
    report_month_abbr = (
        f"{'Jan Feb Mar Apr May Jun Jul Aug Sep Oct Nov Dec'.split()[report_month - 1]}"
        f"-{report_year % 100:02d}"
    )
    if report_month_abbr in months:
        idx = months.index(report_month_abbr)
        ax_bar.annotate(
            f'{volumes[idx]:,.1f} M',
            (idx, volumes[idx]),
            textcoords="offset points", xytext=(0, 8),
            ha='center', fontweight='bold', fontsize=9, color=TULEVA_NAVY,
        )

    # Axes formatting
    ax_bar.set_ylabel('Ületoodud vara (M EUR)')
    ax_bar.set_ylim(bottom=0)
    ax_bar.yaxis.set_major_formatter(mticker.FuncFormatter(lambda v, _: f'{v:,.1f}'))

    ax_line.set_ylabel('YoY kasv (%)')
    ax_line.yaxis.set_major_formatter(mticker.FuncFormatter(lambda v, _: f'{v:.0f}%'))
    ax_line.tick_params(axis='y', length=0, pad=8)

    ax_bar.set_title('II samba vahetuste maht', fontweight='bold', color=TULEVA_NAVY)
    _month_xticks(ax_bar, x, months)
    ax_bar.grid(axis='y', alpha=0.3, zorder=0)

    # Combined legend
    from matplotlib.patches import Patch
    from matplotlib.lines import Line2D
    legend_elements = [
        Patch(facecolor=TULEVA_NAVY, label='Ületoodud vara'),
        Line2D([0], [0], color='#FF4800', linewidth=2, label='YoY kasv %'),
    ]
    ax_bar.legend(handles=legend_elements, loc='upper left', fontsize=8)

    plt.tight_layout()
    output_file = output_dir / 'switching_volume.png'
    plt.savefig(output_file)
    plt.close()
    print(f"  Saved: {output_file}")


def generate_switching_sources_chart(from_data, report_year, report_month, output_dir: Path):
    """Generate horizontal bar chart of switching sources (card 1456).

    Top 10 source funds by application count.
    """
    print("Generating switching sources chart...")

    # Take top 10
    top = from_data[:10]
    # Reverse so largest is at top
    names = [row['Fund - Security From → Name Estonian'] for row in reversed(top)]
    counts = [row['Distinct values of Code'] for row in reversed(top)]

    fig, ax = plt.subplots(figsize=(14, 5.5))

    y = np.arange(len(names))
    bars = ax.barh(y, counts, height=0.6, color=TULEVA_NAVY, zorder=2)

    # Value labels
    for bar, count in zip(bars, counts):
        ax.text(bar.get_width() + max(counts) * 0.01, bar.get_y() + bar.get_height() / 2,
                str(count), va='center', fontsize=9, color=TULEVA_NAVY, fontweight='bold')

    ax.set_yticks(y)
    ax.set_yticklabels(names, fontsize=8)
    ax.set_xlabel('Avalduste arv')
    ax.set_title('Millistest fondidest vahetatakse Tulevasse (top 10)',
                 fontweight='bold', color=TULEVA_NAVY)
    ax.grid(axis='x', alpha=0.3, zorder=0)

    # Add some padding on the right for labels
    ax.set_xlim(right=max(counts) * 1.12)

    plt.tight_layout()
    output_file = output_dir / 'switching_sources.png'
    plt.savefig(output_file)
    plt.close()
    print(f"  Saved: {output_file}")


def generate_leavers_chart(leavers_data, report_year, report_month, output_dir: Path):
    """Generate II pillar leavers bar chart with YoY line (card 1522).

    Left Y-axis: leavers asset volume bars (M EUR).
    Right Y-axis: YoY growth % line.
    """
    print("Generating II pillar leavers chart...")

    months = []
    volumes = []
    yoy = []

    for row in leavers_data:
        months.append(_parse_month_label(row['kuu: Month']))
        volumes.append(row['lahkujate varade maht, M EUR'] / 1_000_000)
        yoy.append(row['YoY, %'] * 100)

    fig, ax_bar = plt.subplots(figsize=(14, 5.5))
    ax_line = ax_bar.twinx()

    x = np.arange(len(months))
    width = 0.7

    ax_bar.bar(x, volumes, width, color=TULEVA_NAVY, zorder=2)

    # YoY growth line
    ax_line.plot(x, yoy, color='#FF4800', linewidth=2, marker='o',
                 markersize=3, label='YoY kasv %', zorder=4)
    ax_line.axhline(y=0, color='gray', linewidth=0.5, zorder=1)

    # Annotate report month
    report_month_abbr = (
        f"{'Jan Feb Mar Apr May Jun Jul Aug Sep Oct Nov Dec'.split()[report_month - 1]}"
        f"-{report_year % 100:02d}"
    )
    if report_month_abbr in months:
        idx = months.index(report_month_abbr)
        ax_bar.annotate(
            f'{volumes[idx]:,.2f} M',
            (idx, volumes[idx]),
            textcoords="offset points", xytext=(0, 8),
            ha='center', fontweight='bold', fontsize=9, color=TULEVA_NAVY,
        )

    # Axes formatting
    ax_bar.set_ylabel('Lahkujate vara (M EUR)')
    ax_bar.set_ylim(bottom=0)
    ax_bar.yaxis.set_major_formatter(mticker.FuncFormatter(lambda v, _: f'{v:,.1f}'))

    ax_line.set_ylabel('YoY kasv (%)')
    ax_line.yaxis.set_major_formatter(mticker.FuncFormatter(lambda v, _: f'{v:.0f}%'))
    ax_line.tick_params(axis='y', length=0, pad=8)

    ax_bar.set_title('II samba lahkujate vara', fontweight='bold', color=TULEVA_NAVY)
    _month_xticks(ax_bar, x, months)
    ax_bar.grid(axis='y', alpha=0.3, zorder=0)

    # Combined legend
    from matplotlib.patches import Patch
    from matplotlib.lines import Line2D
    legend_elements = [
        Patch(facecolor=TULEVA_NAVY, label='Lahkujate vara'),
        Line2D([0], [0], color='#FF4800', linewidth=2, label='YoY kasv %'),
    ]
    ax_bar.legend(handles=legend_elements, loc='upper left', fontsize=8)

    plt.tight_layout()
    output_file = output_dir / 'leavers.png'
    plt.savefig(output_file)
    plt.close()
    print(f"  Saved: {output_file}")


def generate_drawdowns_chart(ii_data, iii_data, report_year, report_month, output_dir: Path):
    """Generate stacked drawdowns bar chart (cards 1523 + 1524).

    Stacked columns: II pillar exiters + III pillar withdrawals in M EUR.
    """
    print("Generating drawdowns chart...")

    # Build lookup for III pillar by month
    iii_by_month = {}
    for row in iii_data:
        iii_by_month[row['kuu: Month']] = row

    months = []
    ii_vals = []
    iii_vals = []

    for row in ii_data:
        date_str = row['kuu: Month']
        months.append(_parse_month_label(date_str))
        ii_vals.append(row['väljujate varade maht, M EUR'] / 1_000_000)
        iii_row = iii_by_month.get(date_str, {})
        iii_vals.append(iii_row.get('III sambast väljavõetud varade maht, M EUR', 0) / 1_000_000)

    fig, ax = plt.subplots(figsize=(14, 5.5))

    x = np.arange(len(months))
    width = 0.7

    ax.bar(x, ii_vals, width, label='II sammas',
           color=TULEVA_NAVY, zorder=2)
    ax.bar(x, iii_vals, width, bottom=ii_vals,
           label='III sammas', color=TULEVA_MID_BLUE, zorder=2)

    # Annotate report month total
    report_month_abbr = (
        f"{'Jan Feb Mar Apr May Jun Jul Aug Sep Oct Nov Dec'.split()[report_month - 1]}"
        f"-{report_year % 100:02d}"
    )
    if report_month_abbr in months:
        idx = months.index(report_month_abbr)
        total = ii_vals[idx] + iii_vals[idx]
        ax.annotate(
            f'{total:,.2f} M',
            (idx, total),
            textcoords="offset points", xytext=(0, 8),
            ha='center', fontweight='bold', fontsize=9, color=TULEVA_NAVY,
        )

    ax.set_ylabel('Väljavõetud vara (M EUR)')
    ax.set_ylim(bottom=0)
    ax.yaxis.set_major_formatter(mticker.FuncFormatter(lambda v, _: f'{v:,.1f}'))
    ax.set_title('Pensionifondidest väljavõetud vara', fontweight='bold', color=TULEVA_NAVY)
    _month_xticks(ax, x, months)
    ax.grid(axis='y', alpha=0.3, zorder=0)
    ax.legend(loc='upper left', fontsize=8)

    plt.tight_layout()
    output_file = output_dir / 'drawdowns.png'
    plt.savefig(output_file)
    plt.close()
    print(f"  Saved: {output_file}")


def generate_unit_price_chart(price_data, output_dir: Path):
    """Generate rebased line chart comparing Tuleva, EPI, MSCI ACWI, and CPI (unit_prices.py).

    All series are rebased to 1.0 at the earliest common date.
    """
    from datetime import datetime

    print("Generating unit price comparison chart...")

    SERIES_CONFIG = {
        'EE3600109435': {'label': 'Tuleva', 'color': TULEVA_BLUE, 'linewidth': 2.5, 'zorder': 5},
        'EPI':          {'label': 'EPI', 'color': '#51c26c', 'linewidth': 1.5, 'zorder': 4},
        'MSCI_ACWI':    {'label': 'MSCI ACWI', 'color': '#FF4800', 'linewidth': 1.5, 'zorder': 3},
        'CPI':          {'label': 'Inflatsioon', 'color': '#303030', 'linewidth': 1.5, 'zorder': 2},
    }

    # Group data by key, sorted by date
    series = {}
    for row in price_data:
        key = row['Key']
        if key not in SERIES_CONFIG:
            continue
        if key not in series:
            series[key] = []
        series[key].append((row['Date'], row['Value']))

    for key in series:
        series[key].sort(key=lambda x: x[0])

    # Rebase each series: first value = 1.0
    fig, ax = plt.subplots(figsize=(14, 5.5))

    for key, cfg in SERIES_CONFIG.items():
        if key not in series or not series[key]:
            continue
        dates = [datetime.strptime(d, '%Y-%m-%d') for d, _ in series[key]]
        values = [v for _, v in series[key]]
        base = values[0]
        rebased = [v / base for v in values]
        ax.plot(dates, rebased, label=cfg['label'], color=cfg['color'],
                linewidth=cfg['linewidth'], zorder=cfg['zorder'])

    ax.set_ylabel('Väärtus (baas = 1.0)')
    ax.set_title('Osakuhinna muutus võrrelduna maailmaturu, EPI ja inflatsiooniga',
                 fontweight='bold', color=TULEVA_NAVY, fontsize=11)
    ax.axhline(y=1.0, color='gray', linewidth=0.5, linestyle='--', zorder=1)
    ax.grid(axis='both', alpha=0.3, zorder=0)
    ax.legend(loc='upper left', fontsize=9)

    import matplotlib.dates as mdates
    ax.xaxis.set_major_locator(mdates.YearLocator())
    ax.xaxis.set_minor_locator(mdates.MonthLocator(bymonth=[4, 7, 10]))
    ax.xaxis.set_major_formatter(mdates.DateFormatter('%Y'))

    ax.yaxis.set_major_formatter(mticker.FuncFormatter(lambda v, _: f'{v:.2f}'))

    plt.tight_layout()
    output_file = output_dir / 'unit_price.png'
    plt.savefig(output_file)
    plt.close()
    print(f"  Saved: {output_file}")


def generate_cumulative_returns_chart(price_data, output_dir: Path):
    """Generate grouped bar chart of cumulative returns over 1, 2, 3, 5 years (unit_prices.py)."""
    from datetime import datetime, timedelta
    from dateutil.relativedelta import relativedelta

    print("Generating cumulative returns chart...")

    SERIES_CONFIG = {
        'EE3600109435': {'label': 'Tuleva', 'color': TULEVA_BLUE},
        'MSCI_ACWI':    {'label': 'MSCI ACWI', 'color': '#FF4800'},
        'EPI':          {'label': 'EPI', 'color': '#51c26c'},
        'CPI':          {'label': 'Inflatsioon', 'color': '#303030'},
    }
    PERIODS = [1, 2, 3, 5]

    # Group by key, sorted by date
    series = {}
    for row in price_data:
        key = row['Key']
        if key not in SERIES_CONFIG:
            continue
        if key not in series:
            series[key] = []
        series[key].append((datetime.strptime(row['Date'], '%Y-%m-%d'), row['Value']))

    for key in series:
        series[key].sort(key=lambda x: x[0])

    def find_nearest_value(data, target_date):
        """Find value at the date closest to target_date."""
        best = None
        best_dist = None
        for d, v in data:
            dist = abs((d - target_date).days)
            if best_dist is None or dist < best_dist:
                best_dist = dist
                best = v
        return best

    # Calculate cumulative returns
    returns = {}  # key -> [1y_return, 2y_return, ...]
    for key, data in series.items():
        end_date = data[-1][0]
        end_val = data[-1][1]
        returns[key] = []
        for years in PERIODS:
            start_date = end_date - relativedelta(years=years)
            start_val = find_nearest_value(data, start_date)
            if start_val and start_val > 0:
                returns[key].append((end_val / start_val - 1) * 100)
            else:
                returns[key].append(None)

    # Plot grouped bars
    fig, ax = plt.subplots(figsize=(14, 5.5))

    period_labels = [f'{y}a' for y in PERIODS]
    x = np.arange(len(PERIODS))
    n_series = len(SERIES_CONFIG)
    bar_width = 0.7 / n_series

    for i, (key, cfg) in enumerate(SERIES_CONFIG.items()):
        if key not in returns:
            continue
        vals = returns[key]
        offsets = x + (i - n_series / 2 + 0.5) * bar_width
        bars = ax.bar(offsets, vals, bar_width, label=cfg['label'],
                      color=cfg['color'], zorder=2)
        # Value labels on bars
        for bar, val in zip(bars, vals):
            if val is not None:
                ax.text(bar.get_x() + bar.get_width() / 2, bar.get_height() + 0.5,
                        f'{val:.0f}%', ha='center', va='bottom', fontsize=8,
                        fontweight='bold', color=cfg['color'])

    ax.set_ylabel('Kumulatiivne tootlus (%)')
    ax.set_title('Kumulatiivne tootlus perioodide lõikes', fontweight='bold', color=TULEVA_NAVY)
    ax.set_xticks(x)
    ax.set_xticklabels(period_labels, fontsize=10)
    ax.yaxis.set_major_formatter(mticker.FuncFormatter(lambda v, _: f'{v:.0f}%'))
    ax.grid(axis='y', alpha=0.3, zorder=0)
    ax.legend(loc='upper left', fontsize=9)

    plt.tight_layout()
    output_file = output_dir / 'cumulative_returns.png'
    plt.savefig(output_file)
    plt.close()
    print(f"  Saved: {output_file}")


def generate_waterfall_chart(growth_data, title, output_file: Path):
    """Generate a waterfall bar chart for growth sources."""
    print(f"Generating waterfall: {title}...")

    fig, ax = plt.subplots(figsize=(8, 5))
    _draw_waterfall_on_ax(ax, growth_data, title)

    plt.tight_layout()
    plt.savefig(output_file)
    plt.close()
    print(f"  Saved: {output_file}")


def _draw_waterfall_on_ax(ax, growth_data, title):
    """Draw a waterfall chart on the given axes."""
    labels = [row['kasvuallikas'] for row in growth_data]
    values = [row['väärtus'] for row in growth_data]

    cumulative = 0
    bottoms = []
    bar_colors = []
    for v in values:
        if v >= 0:
            bottoms.append(cumulative)
            bar_colors.append(POSITIVE_COLOR)
        else:
            bottoms.append(cumulative + v)
            bar_colors.append(NEGATIVE_COLOR)
        cumulative += v

    # Kogukasv võib olla negatiivne (nt turu langus): tulp läheb nullist alla.
    labels.append('KOKKU')
    values.append(cumulative)
    bottoms.append(min(0, cumulative))
    bar_colors.append(TOTAL_COLOR)

    x = np.arange(len(labels))
    bars = ax.bar(x, [abs(v) for v in values], bottom=bottoms, color=bar_colors,
                  width=0.6, edgecolor='white', linewidth=0.5)

    for i, (bar, val) in enumerate(zip(bars, values)):
        y_pos = bottoms[i] + abs(val) / 2
        label = f'{val:+.1f}' if i < len(values) - 1 else f'{val:.1f}'
        ax.text(bar.get_x() + bar.get_width() / 2, y_pos,
                label, ha='center', va='center', fontsize=9,
                fontweight='bold', color='white')

    for i in range(len(values) - 2):
        ax.plot([x[i] + 0.3, x[i+1] - 0.3],
                [bottoms[i] + (values[i] if values[i] >= 0 else 0)] * 2,
                color='gray', linewidth=0.5, linestyle='-')

    ax.set_title(title, fontweight='bold', color=TULEVA_NAVY)
    ax.set_ylabel('M EUR')
    ax.set_xticks(x)
    ax.set_xticklabels([textwrap.fill(l, 12) for l in labels], fontsize=9)
    ax.axhline(y=0, color='gray', linewidth=0.5)
    ax.grid(axis='y', alpha=0.3)

    # Tulpade servad on matplotlibis „kleepuvad": negatiivne tulp jääks telje
    # serva vastu. Varu ainult nullist erineval küljel, positiivne graafik algab nullist.
    lo = min(0, min(bottoms))
    hi = max(0, max(b + abs(v) for b, v in zip(bottoms, values)))
    pad = (hi - lo) * 0.05
    ax.set_ylim(lo - pad if lo < 0 else 0, hi + pad if hi > 0 else 0)


def generate_combined_waterfall_chart(month_data, ytd_data, month_title, ytd_title, output_file: Path):
    """Generate side-by-side waterfall charts for month and YTD growth sources."""
    print(f"Generating combined waterfall chart...")

    fig, (ax_left, ax_right) = plt.subplots(1, 2, figsize=(14, 5.5))

    _draw_waterfall_on_ax(ax_left, month_data, month_title)
    _draw_waterfall_on_ax(ax_right, ytd_data, ytd_title)

    plt.tight_layout()
    plt.savefig(output_file)
    plt.close()
    print(f"  Saved: {output_file}")


# Finantsinspektsiooni trahv: 2023 kanti kuludesse 100 000 € eraldis, kohus määras 2024 trahviks 17 500 €
# ja eraldise vähendamine (82 500 €) tuli 2024 püsikulude vähendusena. Graafikul näidatakse 2023 kuluna
# tegelikku trahvi ja 2024 ilma erakorralise tuluta. Kalendriaasta -> püsikulude kohandus (EUR).
FIXED_COST_ADJUSTMENTS = {2023: -82_500, 2024: 82_500}


def generate_financials_trend_chart(trend_data, output_dir: Path):
    """Generate the yearly gross margin chart (card 2866).

    One bar per full calendar year plus the trailing 12 months to the report month.
    Left Y-axis: stacked fixed costs, EBITDA and licence fee; the bar's height is
    the gross margin before the licence fee. When EBITDA is negative, the fixed
    costs the margin did not cover are drawn as a hatched loss segment.
    Right Y-axis: gross margin as % of the 12-month average fund AUM.
    Periods still on an estimate (Seis != 'tegelik') are drawn lighter.
    """
    print("Generating financials trend chart...")

    labels = [str(r['Periood']).replace('12 kuud kuni ', '12 kuud\nkuni ') for r in trend_data]
    adjust = np.array([FIXED_COST_ADJUSTMENTS.get(int(r['Periood']), 0) / 1000
                       if str(r['Periood']).isdigit() else 0 for r in trend_data])
    licence = np.array([r['Litsentsitasu 12k'] / 1000 for r in trend_data])
    fixed = np.array([r['Püsikulud 12k'] / 1000 for r in trend_data]) + adjust
    ebitda = np.array([r['EBITDA 12k'] / 1000 for r in trend_data]) - adjust
    margin_pct = [r['Brutomarginaal % mahust'] * 100 for r in trend_data]
    estimate = [r.get('Seis') != 'tegelik' for r in trend_data]

    covered = fixed + np.minimum(ebitda, 0)   # püsikulud, mille brutomarginaal kattis
    profit = np.maximum(ebitda, 0)
    loss = -np.minimum(ebitda, 0)
    alpha = [0.5 if e else 1.0 for e in estimate]

    fig, ax = plt.subplots(figsize=(14, 7))
    ax_pct = ax.twinx()
    x = np.arange(len(labels))
    width = 0.6

    for i in x:
        ax.bar(i, covered[i], width, color=TULEVA_NAVY, alpha=alpha[i], zorder=2)
        ax.bar(i, profit[i], width, bottom=covered[i], color=POSITIVE_COLOR, alpha=alpha[i], zorder=2)
        ax.bar(i, licence[i], width, bottom=covered[i] + profit[i], color=LIGHT_BLUE,
               alpha=alpha[i], zorder=2)
        top = covered[i] + profit[i] + licence[i]
        if loss[i]:
            # Kahjumiaasta: tumesinine on brutomarginaaliga kaetud püsikulud, viirutatud katmata osa,
            # peal kõik püsikulud kokku.
            ax.bar(i, loss[i], width, bottom=top, color='white',
                   edgecolor=NEGATIVE_COLOR, hatch='//', linewidth=1, zorder=2)
            ax.text(i + width / 2 + 0.03, top + loss[i] / 2, f'EBITDA {ebitda[i]:,.0f}',
                    ha='left', va='center', fontsize=11, fontweight='bold', color=NEGATIVE_COLOR)
            ax.text(i, covered[i] / 2, f'{covered[i]:,.0f}', ha='center', va='center',
                    fontsize=11, color='white', zorder=3)
            ax.annotate(f'püsikulud {fixed[i]:,.0f}', (i, top + loss[i]), textcoords="offset points",
                        xytext=(0, 4), ha='center', fontsize=11, fontweight='bold', color=TULEVA_NAVY)
            continue
        if profit[i] >= 60:
            ax.text(i, covered[i] + profit[i] / 2, f'{ebitda[i]:,.0f}', ha='center', va='center',
                    fontsize=11, fontweight='bold', color='white', zorder=3)
        if licence[i] >= 60:
            ax.text(i, covered[i] + profit[i] + licence[i] / 2, f'{licence[i]:,.0f}', ha='center',
                    va='center', fontsize=11, color=TULEVA_NAVY, zorder=3)
        ax.text(i, covered[i] / 2, f'{fixed[i]:,.0f}', ha='center', va='center',
                fontsize=11, color='white', zorder=3)
        ax.annotate(f'{top:,.0f}', (i, top), textcoords="offset points",
                    xytext=(0, 4), ha='center', fontsize=12, fontweight='bold', color=TULEVA_NAVY)

    ax_pct.plot(x, margin_pct, color=NEGATIVE_COLOR, linewidth=2, marker='o', markersize=6, zorder=4)
    for i in x:
        ax_pct.annotate(f'{margin_pct[i]:.2f}%'.replace('.', ','), (i, margin_pct[i]),
                        textcoords="offset points", xytext=(0, 10), ha='center',
                        fontweight='bold', fontsize=12, color=NEGATIVE_COLOR)

    ax.set_ylabel('tuh EUR', fontsize=13)
    ax.tick_params(axis='y', labelsize=12)
    # Tulbad graafiku alumisse ~60%-sse, protsendijoon nende kohale, et sildid ei kattuks.
    ax.set_ylim(0, max(fixed.max(), (covered + profit + licence).max()) * 1.65)
    ax.yaxis.set_major_formatter(mticker.FuncFormatter(lambda v, _: f'{v:,.0f}'))

    ax_pct.set_ylabel('% fondide keskmisest mahust', fontsize=13)
    ax_pct.set_ylim(0, max(margin_pct) * 1.12)
    ax_pct.yaxis.set_major_formatter(
        mticker.FuncFormatter(lambda v, _: f'{v:.2f}%'.replace('.', ',')))
    ax_pct.tick_params(axis='y', length=0, pad=8, labelsize=12)

    ax.set_title('Brutomarginaal, püsikulud ja EBITDA', fontweight='bold', color=TULEVA_NAVY, fontsize=15)
    ax.set_xticks(x)
    ax.set_xticklabels(labels, fontsize=13)
    ax.grid(axis='y', alpha=0.3, zorder=0)

    from matplotlib.patches import Patch
    from matplotlib.lines import Line2D
    legend_elements = [
        Patch(facecolor=TULEVA_NAVY, label='Püsikulud'),
        Patch(facecolor=POSITIVE_COLOR, label='EBITDA'),
        Patch(facecolor=LIGHT_BLUE, label='Litsentsitasu ühistule'),
    ]
    if loss.any():
        legend_elements.append(Patch(facecolor='white', edgecolor=NEGATIVE_COLOR, hatch='//',
                                     label='Kahjum (katmata püsikulud)'))
    legend_elements.append(Line2D([0], [0], color=NEGATIVE_COLOR, linewidth=2, marker='o',
                                  label='Brutomarginaal % mahust (parem telg)'))
    if any(estimate):
        legend_elements.append(Patch(facecolor=TULEVA_NAVY, alpha=0.5, label='Hinnang'))
    ax.legend(handles=legend_elements, loc='upper center', bbox_to_anchor=(0.5, -0.16),
              ncol=3, fontsize=11, frameon=False)

    plt.tight_layout()
    output_file = output_dir / 'financials_trend.png'
    plt.savefig(output_file)
    plt.close()
    print(f"  Saved: {output_file}")


def generate_costs_trend_chart(trend_data, output_dir: Path):
    """Tuleva Fondid AS kulud kokku aastate kaupa ja % fondide mahust (kaart COSTS_TREND_CARD_ID).

    Kulud kokku nagu blogis „Mida räägivad meile fondivalitsejate 2025. aasta aruanded":
    kõik kulud ilma põhivara kulumita, kapitaliseeritud arendusväljaminekud juures.
    Ülemine paneel: kulud kokku % fondide 12 kuu keskmisest mahust, telg nullist.
    Alumine paneel: virnastatud püsikulud, arendus ja optsioonid, fondidega seotud kulud
    ja litsentsitasu. Püsikuludel on sama Finantsinspektsiooni trahvi kohandus nagu
    brutomarginaali graafikul.
    """
    print("Generating costs trend chart...")

    labels = [str(r['Periood']).replace('12 kuud kuni ', '12 kuud\nkuni ') for r in trend_data]
    adjust = np.array([FIXED_COST_ADJUSTMENTS.get(int(r['Periood']), 0)
                       if str(r['Periood']).isdigit() else 0 for r in trend_data])
    layers = [
        ('Püsikulud', TULEVA_NAVY, 'white',
         np.array([r['Püsikulud 12k'] for r in trend_data]) + adjust),
        ('Arendus ja optsioonid', TULEVA_BLUE, 'white',
         np.array([r['Arendus ja optsioonid 12k'] for r in trend_data])),
        ('Fondidega seotud kulud (depootasu jm)', '#B8C4D0', TULEVA_NAVY,
         np.array([r['Fondidega seotud kulud 12k'] for r in trend_data])),
        ('Litsentsitasu ühistule', LIGHT_BLUE, TULEVA_NAVY,
         np.array([r['Litsentsitasu 12k'] for r in trend_data])),
    ]
    total = sum(v for *_, v in layers)
    aum = np.array([r['Keskmine maht 12k'] for r in trend_data])
    cost_pct = total / aum * 100
    alpha = [0.5 if r.get('Seis') != 'tegelik' else 1.0 for r in trend_data]

    fig, (ax_pct, ax) = plt.subplots(2, 1, figsize=(14, 8.5), sharex=True,
                                     gridspec_kw={'height_ratios': [1, 2.2]})
    x = np.arange(len(labels))
    width = 0.6

    bottom = np.zeros(len(labels))
    for _, color, text_color, values in layers:
        k = values / 1000
        for i in x:
            ax.bar(i, k[i], width, bottom=bottom[i], color=color, alpha=alpha[i], zorder=2)
            if k[i] >= 150:
                ax.text(i, bottom[i] + k[i] / 2, f'{k[i]:,.0f}', ha='center', va='center',
                        fontsize=11, color=text_color, zorder=3)
        bottom += k
    for i in x:
        ax.annotate(f'{bottom[i]:,.0f}', (i, bottom[i]), textcoords="offset points",
                    xytext=(0, 4), ha='center', fontsize=12, fontweight='bold', color=TULEVA_NAVY)

    ax_pct.plot(x, cost_pct, color=NEGATIVE_COLOR, linewidth=2, marker='o', markersize=6, zorder=4)
    for i in x:
        ax_pct.annotate(f'{cost_pct[i]:.2f}%'.replace('.', ','), (i, cost_pct[i]),
                        textcoords="offset points", xytext=(0, 10), ha='center',
                        fontweight='bold', fontsize=12, color=NEGATIVE_COLOR)
    ax_pct.set_ylabel('% mahust', fontsize=13)
    ax_pct.set_ylim(0, cost_pct.max() * 1.35)
    ax_pct.yaxis.set_major_formatter(
        mticker.FuncFormatter(lambda v, _: f'{v:.2f}%'.replace('.', ',')))
    ax_pct.tick_params(axis='y', labelsize=12)
    ax_pct.grid(axis='y', alpha=0.3, zorder=0)
    ax_pct.set_title('Kulud kokku ja kulud % fondide keskmisest mahust', fontweight='bold',
                     color=TULEVA_NAVY, fontsize=15)

    ax.set_ylabel('tuh EUR', fontsize=13)
    ax.tick_params(axis='y', labelsize=12)
    ax.set_ylim(0, bottom.max() * 1.12)
    ax.yaxis.set_major_formatter(mticker.FuncFormatter(lambda v, _: f'{v:,.0f}'))
    ax.set_xticks(x)
    ax.set_xticklabels(labels, fontsize=13)
    ax.grid(axis='y', alpha=0.3, zorder=0)

    from matplotlib.patches import Patch
    legend_elements = [Patch(facecolor=color, label=name) for name, color, _, _ in layers]
    if any(a < 1 for a in alpha):
        legend_elements.append(Patch(facecolor=TULEVA_NAVY, alpha=0.5, label='Hinnang'))
    ax.legend(handles=legend_elements, loc='upper center', bbox_to_anchor=(0.5, -0.2),
              ncol=3, fontsize=11, frameon=False)

    plt.tight_layout()
    output_file = output_dir / 'costs_trend.png'
    plt.savefig(output_file)
    plt.close()
    print(f"  Saved: {output_file}")


def generate_tkf_contributions_chart(rows, output_dir: Path):
    """Kogumisfondi sissemaksed kuude kaupa, virnastatud: eraisikud, lapsed, ettevõtted (kaart 2975).

    Kuud enne kogumisfondi käivitumist (kõik nullid) jäetakse välja.
    """
    print("Generating TKF contributions chart...")
    liigid = [('eraisikud', TULEVA_NAVY), ('lapsed', TULEVA_BLUE), ('ettevõtted', '#9fd6f5')]
    while rows and not any(rows[0][l] for l, _ in liigid):
        rows = rows[1:]
    if not rows:
        return
    kuud = [r['kuu'] for r in rows]
    x = np.arange(len(kuud))
    fig, ax = plt.subplots(figsize=(14, 5.5))
    bottom = np.zeros(len(rows))
    for liik, color in liigid:
        v = np.array([(r[liik] or 0) / 1e6 for r in rows])
        ax.bar(x, v, 0.7, bottom=bottom, color=color, label=liik, zorder=2)
        bottom += v
    for i, total in enumerate(bottom):
        ax.annotate(f'{total:.1f}'.replace('.', ','), (i, total), textcoords='offset points',
                    xytext=(0, 4), ha='center', fontsize=9, color=TULEVA_NAVY)
    ax.set_ylabel('M EUR')
    ax.set_ylim(0, bottom.max() * 1.15)
    ax.set_xticks(x)
    lyhi = ['jaan', 'veebr', 'märts', 'apr', 'mai', 'juuni', 'juuli', 'aug', 'sept', 'okt', 'nov', 'dets']
    ax.set_xticklabels([f"{lyhi[int(k[5:7]) - 1]} {k[2:4]}" for k in kuud])
    ax.set_title('Täiendavasse Kogumisfondi tehtud sissemaksed', fontweight='bold', color=TULEVA_NAVY)
    ax.grid(axis='y', alpha=0.3, zorder=0)
    ax.legend(loc='upper right', fontsize=8)
    plt.tight_layout()
    output_file = output_dir / 'tkf_contributions.png'
    plt.savefig(output_file)
    plt.close()
    print(f"  Saved: {output_file}")


def generate_monthly_charts(year: int, month: int) -> Path:
    """Generate all section-1 charts from the monthly YAML data file.

    Returns the chart output directory path.
    """
    setup_plot_style()

    report_dir = Path(__file__).parent
    data_file = report_dir / 'data' / f'{year}-{month:02d}.yaml'
    output_dir = report_dir / 'output' / str(year) / 'charts'
    output_dir.mkdir(parents=True, exist_ok=True)

    print(f"Loading data from: {data_file}")
    with open(data_file, 'r') as f:
        data = yaml.safe_load(f)

    cards = data.get('cards', {})
    series = data.get('kpi_2578', {}).get('data', []) or []

    # AUM chart (card 334 actual rows: AUM incl. pending and TKF, growth %).
    # History extended to 36 months by prepending older AUM from card 2578.
    aum_card = cards.get('AUM (koos ootel vahetuste ja väljumistega)', {})
    aum_data = aum_card.get('data', [])
    if aum_data:
        aum_data = _extend_aum_history(series, aum_data, year, month, months_back=36)
        generate_aum_chart(aum_data, year, month, output_dir)

    # Savers stacked bar chart (card 2578). Only-II/only-III derived as
    # pillar total minus both-pillar; YoY on total active investors.
    savers_data = _kpi_window_rows(series, year, month, {
        'ainult II sammas': lambda r, y, m: (
            r['Active Investors Second Pillar'] - r['Total Active Investors Both Pillars']),
        'ainult III sammas': lambda r, y, m: (
            r['Active Investors Third Pillar'] - r['Total Active Investors Both Pillars']),
        'II ja III sammas': lambda r, y, m: r['Total Active Investors Both Pillars'],
        'YoY, %': lambda r, y, m: k2578.yoy(series, y, m, 'Total Active Investors') or 0,
    })
    if savers_data:
        generate_savers_chart(savers_data, year, month, output_dir)

    # New savers by pillar (cards 1519 + 1520 — kept: source split not in 2578).
    # Slice to the last CHART_WINDOW months so these align with the 2578 charts.
    ii_joiners = (cards.get('II sambaga liitujate arv kuus', {}).get('data', []))[-CHART_WINDOW:]
    iii_joiners = (cards.get('III sambaga liitujate arv kuus', {}).get('data', []))[-CHART_WINDOW:]
    new_by_type = (cards.get('uued kogujad kuus liigiti', {}).get('data', []))[-CHART_WINDOW:]
    if new_by_type:
        generate_new_savers_by_pillar_chart(new_by_type, year, month, output_dir)
    if ii_joiners:
        generate_new_ii_savers_by_source_chart(ii_joiners, year, month, output_dir)

    # Contributions stacked bar chart (card 2578)
    ii_contributions = _kpi_window_rows(series, year, month, {
        'II samba sissemaksed, M EUR': lambda r, y, m: r['Second Pillar Contributions Eur'],
    })
    iii_contributions = _kpi_window_rows(series, year, month, {
        'III samba sissemaksed, M EUR': lambda r, y, m: r['Third Pillar Contributions Eur'],
    })
    if ii_contributions and iii_contributions:
        generate_contributions_chart(ii_contributions, iii_contributions, year, month, output_dir)

    # III pillar contributors chart (card 2578)
    iii_contributors = _kpi_window_rows(series, year, month, {
        'III samba sissemakse tegijate arv': lambda r, y, m: r['Third Pillar Contributors'],
        'YoY, %': lambda r, y, m: k2578.yoy(series, y, m, 'Third Pillar Contributors') or 0,
    })
    if iii_contributors:
        generate_iii_contributors_chart(iii_contributors, year, month, output_dir)

    # Kogumisfondi sissemaksed liigiti (kaart 2975)
    tkf_by_type = cards.get('kogumisfondi sissemaksed kuus liigiti', {}).get('data', [])
    if tkf_by_type:
        generate_tkf_contributions_chart(tkf_by_type, output_dir)

    # Switching volume chart (card 2578)
    switching_vol = _kpi_window_rows(series, year, month, {
        'vahetajate ületoodud varade maht, M EUR': lambda r, y, m: r['New Monthly Mandates Eur'],
        'YoY, %': lambda r, y, m: k2578.yoy(series, y, m, 'New Monthly Mandates Eur') or 0,
    })
    if switching_vol:
        generate_switching_volume_chart(switching_vol, year, month, output_dir)

    # Switching sources chart (card 1912 — kept: fund-level list not in 2578)
    switching_from = cards.get('II samba vahetusavalduste arv lähtefondi järgi sel vahetusperioodil', {}).get('data', [])
    if switching_from:
        generate_switching_sources_chart(switching_from, year, month, output_dir)

    # II pillar leavers chart (card 2578)
    leavers = _kpi_window_rows(series, year, month, {
        'lahkujate varade maht, M EUR': lambda r, y, m: r['New Monthly Leavers Eur'],
        'YoY, %': lambda r, y, m: k2578.yoy(series, y, m, 'New Monthly Leavers Eur') or 0,
    })
    if leavers:
        generate_leavers_chart(leavers, year, month, output_dir)

    # Drawdowns stacked chart (card 2578)
    ii_exiters = _kpi_window_rows(series, year, month, {
        'väljujate varade maht, M EUR': lambda r, y, m: r['New Monthly Exiters Eur'],
    })
    iii_withdrawals = _kpi_window_rows(series, year, month, {
        'III sambast väljavõetud varade maht, M EUR': lambda r, y, m: r['New Monthly Withdrawals Third Pillar Eur'],
    })
    if ii_exiters and iii_withdrawals:
        generate_drawdowns_chart(ii_exiters, iii_withdrawals, year, month, output_dir)

    # Osakuhinna võrdlus: avalikest allikatest (unit_prices.py); kuni 2026-08 andmefailides kaart 2245.
    unit_price = data.get('unit_prices') or cards.get('Osakuhinna võrdlus', {}).get('data', [])
    if unit_price:
        generate_unit_price_chart(unit_price, output_dir)
        generate_cumulative_returns_chart(unit_price, output_dir)

    # Growth sources waterfall charts (cards 389 + 392)
    growth_month = cards.get('Kasvuallikad eelmisel kuul (tegelik), M EUR', {}).get('data', [])
    growth_ytd = cards.get('Kasvuallikad YTD (tegelik), M EUR', {}).get('data', [])
    month_name = ESTONIAN_MONTHS.get(month, str(month))
    if growth_month and growth_ytd:
        generate_combined_waterfall_chart(
            growth_month, growth_ytd,
            f'Kasvuallikad — {month_name}',
            'Kasvuallikad — aasta algusest (YTD)',
            output_dir / 'growth_waterfall.png',
        )
    elif growth_month:
        generate_waterfall_chart(
            growth_month,
            f'Kasvuallikad — {month_name}',
            output_dir / 'growth_waterfall.png',
        )

    # 7. peatüki graafik aastate kaupa (kaart 2866)
    trend = cards.get('Brutomarginaal ja püsikulud 12 kuud', {}).get('data', [])
    if trend:
        generate_financials_trend_chart(trend, output_dir)

    # 7. peatüki kulugraafik aastate kaupa
    costs = cards.get('Kulud kokku 12 kuud', {}).get('data', [])
    if costs:
        generate_costs_trend_chart(costs, output_dir)

    print(f"\nAll monthly charts saved to: {output_dir}")
    return output_dir


if __name__ == "__main__":
    if len(sys.argv) < 3:
        print("Usage: python generate_monthly_charts.py <year> <month>")
        print("Example: python generate_monthly_charts.py 2025 1")
        sys.exit(1)

    year = int(sys.argv[1])
    month = int(sys.argv[2])
    generate_monthly_charts(year, month)
