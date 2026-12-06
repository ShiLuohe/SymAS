"""Plot the local AS-path summary produced by summarize_as_paths.py."""
import argparse
from collections import Counter
from datetime import date
import json
from pathlib import Path

import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
from matplotlib.ticker import MaxNLocator


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--day', type=date.fromisoformat, default=date(2026, 9, 15))
    args = parser.parse_args()
    root = Path(__file__).resolve().parents[1]
    report = json.loads((root / 'data/summaries' / str(args.day)
                         / 'as_path_summary.json').read_text())
    fig, axes = plt.subplots(2, 2, figsize=(12, 8), sharex=True, sharey=True,
                             layout='constrained')
    cohorts = [('all_observations', 'All normalized observations'),
               ('eligible_passing_paths', 'Eligible sessions: passing paths')]
    directions = [('server_to_client', 'Forward: server to client (scamper)'),
                  ('client_to_server', 'Reverse: client to server (RevTr)')]
    max_length = max((r['sequence_length'] for r in report['length_distribution']), default=1)
    lengths = list(range(1, max_length + 1))
    peak_percent = 0
    for row, (cohort, cohort_label) in enumerate(cohorts):
        for col, (direction, direction_label) in enumerate(directions):
            ax = axes[row, col]
            totals, unknown = Counter(), Counter()
            for item in report['length_distribution']:
                if item['cohort'] == cohort and item['direction'] == direction:
                    totals[item['sequence_length']] += item['paths']
                    if item['unknown_segments'] > 0:
                        unknown[item['sequence_length']] += item['paths']
            n = sum(totals.values())
            denominator = n or 1
            peak_percent = max(peak_percent, 100 * max(totals.values(), default=0) / denominator)
            ax.plot(lengths, [100 * totals[x] / denominator for x in lengths],
                    'o-', color='#477da8', label='All available AS sequences', markersize=4)
            ax.plot(lengths, [100 * unknown[x] / denominator for x in lengths],
                    'x--', color='#c56036', label='Containing unknown AS (subset)', markersize=5)
            stats = next(s for s in report['summary']
                         if s['cohort'] == cohort and s['direction'] == direction)
            pct = stats['unknown_path_percent']
            unknown_label = f'{pct:.2f}%' if pct is not None else 'N/A'
            ax.set_title(f'{cohort_label}\n{direction_label}', fontsize=10)
            ax.text(0.97, 0.68, f'N = {n:,}\nUnknown AS: {unknown_label}\n'
                    f"Unavailable: {stats['unavailable_paths']:,}",
                    transform=ax.transAxes, ha='right', va='top', fontsize=9)
            ax.set(xlabel='AS-sequence length (includes unknown segments)',
                   ylabel='Path observations (%)')
            ax.xaxis.set_major_locator(MaxNLocator(integer=True))
            ax.grid(alpha=0.2)
            ax.legend(fontsize=8, loc='upper right')
    axes[0, 0].set_ylim(0, max(1, peak_percent * 1.12))
    fig.suptitle(f'{args.day}: AS-path length distributions', fontsize=14)
    fig.supxlabel('Each panel uses all available sequences as its denominator. '
                  'Unknown-AS curves are subsets; overlapping curves mean 100% contain unknowns.\n'
                  'Unavailable/nonlinear paths are excluded. Forward/reverse describe route direction, '
                  'not the NDT upload/download test.\n'
                  'Forward source ASNs may be inferred from paired RevTr site-proxy servers.', fontsize=9)
    output = root / 'results' / f'as_path_lengths_{args.day}.png'
    output.parent.mkdir(exist_ok=True)
    fig.savefig(output, dpi=180)
    plt.close(fig)
    print(output)


if __name__ == '__main__':
    main()
