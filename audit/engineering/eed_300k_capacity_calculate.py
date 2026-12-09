"""Reproduce the 2026-12-08 conditional capacity report.

Run from the repository with Python and SciPy in an offline analysis environment.
Writes only the adjacent JSON/CSV analysis artifacts. Does not access production
or alter runtime dependencies. Scenarios and sample outcomes are hypothetical.
"""
from __future__ import annotations

import csv
from decimal import Decimal, ROUND_CEILING, getcontext
import hashlib
import json
import math
from pathlib import Path

from scipy.stats import beta

getcontext().prec = 36
ROOT = Path(__file__).resolve().parents[2]
OUT = Path(__file__).resolve().parent
D = Decimal
TARGET = D(300000)
SECONDS = D(86400)


def decimal_string(value):
    return format(value, 'f') if isinstance(value, D) else value


def ceil(value):
    return int(value.to_integral_value(rounding=ROUND_CEILING))


def scenario(name, label, q, novelty, weight, keys_per_raw_row, payload_bytes_per_raw_row, uptime):
    q, novelty, weight, k, b, u = map(D, (q, novelty, weight, keys_per_raw_row,
                                      payload_bytes_per_raw_row, uptime))
    g = q * novelty * weight
    candidates = TARGET / g
    raw = candidates / k
    qualified = candidates * q
    new = qualified * novelty
    payload = raw * b
    active_seconds = SECONDS * u
    row = {
        'scenario': name, 'label': label, 'status': 'hypothetical_conditions_not_forecast',
        'qualification_given_unique_candidate': q,
        'novelty_given_qualified_against_B_union_A': novelty,
        'mean_weight_given_qualified_and_novel': weight,
        'unique_candidate_keys_per_raw_record': k,
        'payload_bytes_per_raw_record': b,
        'available_fraction_assuming_nonempty_upstream_queues': u,
        'target_net_eed_per_day': TARGET,
        'net_eed_per_unique_candidate': g,
        'net_eed_per_raw_record': k * g,
        'candidate_keys_per_day_continuous': candidates,
        'candidate_keys_per_day_ceiling': ceil(candidates),
        'qualified_keys_per_day_continuous': qualified,
        'new_qualified_keys_per_day_continuous': new,
        'raw_records_per_day_continuous': raw,
        'raw_records_per_day_ceiling': ceil(raw),
        'original_payload_bytes_per_day': payload,
        'original_payload_GB_per_day_decimal': payload / D(10**9),
        'original_payload_TB_per_day_decimal': payload / D(10**12),
        'candidate_keys_per_active_second': candidates / active_seconds,
        'raw_records_per_active_second': raw / active_seconds,
        'new_keys_per_active_second': new / active_seconds,
        'payload_MB_per_active_second_decimal': payload / active_seconds / D(10**6),
        'payload_Mbit_per_active_second_decimal': payload / active_seconds / D(10**6) * 8,
        'wire_bytes_with_hypothetical_20pct_overhead_and_retries': payload * D('1.20'),
        'inventory': {},
    }
    for days in (3, 7, 30):
        row['inventory'][str(days)] = {
            'net_eed': TARGET * days,
            'new_qualified_keys_continuous': new * days,
            'distinct_candidate_keys_continuous': candidates * days,
            'raw_records_continuous': raw * days,
            'original_payload_bytes': payload * days,
            'original_payload_GB_decimal': payload * days / D(10**9),
            'original_payload_TB_decimal': payload * days / D(10**12),
        }
    assert abs(candidates * q * novelty * weight - TARGET) < D('1e-25')
    return row


scenarios = [
    scenario('optimistic', '乐观条件假设，尚未实测', '.90', '.20', '.75', '.50', '800', '.90'),
    scenario('planning_middle', '中间条件假设，非已校准预测', '.60', '.03', '.65', '.20', '1200', '.85'),
    scenario('low_yield', '低产条件假设，仍可能高于实际来源', '.30', '.001', '.55', '.10', '2000', '.75'),
]

model_path = ROOT / 'docs/competition/equivalent_english_domain_calculator/q2_tld_top_langs.json'
model = json.loads(model_path.read_bytes())
weights = {tld: D(str(percentage)) / 100
           for tld, language, percentage in zip(model['tld'], model['lang'], model['perc_of_tld'], strict=True)
           if tld and language == 'eng'}
com_weight = weights['com']
baseline = json.loads((ROOT / 'audit/baseline_summary.json').read_bytes())
baseline_eed = D(baseline['core_total']['equivalent_english_domains'])

# One-sided exact binomial intervals for predeclared random-key sampling. These
# are invented validation outcomes, not observations from Creeperman or a source.
validation_examples = []
for hits in (3600, 360, 6, 0):
    n = 20000
    lower = 0.0 if hits == 0 else float(beta.ppf(.05, hits, n - hits + 1))
    upper = 1.0 if hits == n else float(beta.ppf(.95, hits + 1, n - hits))
    weighted_lower = D(str(lower)) * com_weight
    validation_examples.append({
        'status': 'hypothetical_sample_outcome_not_observed',
        'stratum': 'one_predeclared_.com_stratum',
        'sample_n': n, 'qualified_and_novel_hits': hits,
        'fixed_official_weight': com_weight,
        'p_point': D(hits) / n,
        'p_lower_one_sided_95': lower,
        'p_upper_one_sided_95': upper,
        'eed_per_candidate_lower_95': weighted_lower,
        'candidate_keys_day_needed_at_lower_95': None if not weighted_lower else TARGET / weighted_lower,
        'eed_day_upper_at_30m_candidate_capacity_using_weight_at_most_one': D(str(upper)) * 30000000,
        'caution': 'Single predeclared homogeneous stratum and independent random draws, e.g. with replacement from a finite unique-key frame. Not a simultaneous portfolio interval. A finite-population sampling design can instead use hypergeometric inversion. Do not apply row-iid intervals to clustered edition samples.',
    })

audits = []
for tolerance in (.01, .001, .0001):
    n = math.ceil(math.log(.05) / math.log1p(-tolerance))
    upper = -math.expm1(math.log(.05) / n)
    audits.append({
        'status': 'audit_design_not_observed',
        'one_sided_confidence': .95,
        'false_positive_fraction_target': tolerance,
        'required_zero_error_random_audits': n,
        'zero_error_upper_bound_at_n': upper,
        'scope': 'Count fraction under uniform key sampling. An EED-fraction bound instead requires EED-weighted draws or explicit TLD stratification.',
    })

sensitivity = []
for novelty in map(D, ('.20', '.10', '.03', '.01', '.001', '.0001', '0')):
    g = D('.60') * novelty * D('.65')
    sensitivity.append({'q': D('.60'), 'novelty': novelty, 'mean_new_weight': D('.65'),
                        'eed_per_candidate': g,
                        'candidate_keys_day_for_300k': TARGET / g if g else None,
                        'zero_novelty_interpretation': 'no finite throughput multiplier for this cohort' if not g else None})

observed_dmoz_keys, observed_dmoz_eed = D(1525310), D('63.2063')
history = [
    {'fact': 'latest_documented_local_cumulative', 'hostname_years': 490, 'eed': '317.1713',
     'source': 'docs/CURRENT_EVIDENCE_AND_DECISIONS.md', 'scope': 'Documented cumulative result, not a daily throughput or organizer acceptance'},
    {'fact': 'Luckman_v1_2_PUBFILES_standard_rule', 'qualified_keys': 5480, 'new_eed': '0',
     'source': 'docs/CURRENT_EVIDENCE_AND_DECISIONS.md', 'scope': 'User-reported exact completed scope; not every other member or recovered appendix'},
    {'fact': 'LAW_WebBase_2001_complete_nodes', 'url_nodes': 118142155, 'unique_hosts': 738469,
     'same_year_baseline_hits': 738468, 'new_eed': '0',
     'source': 'docs/CURRENT_EVIDENCE_AND_DECISIONS.md', 'scope': 'One remaining host had zero model weight and did not pass suffix review'},
    {'fact': 'DMOZ_second_completed_batch', 'input_hostname_years': observed_dmoz_keys,
     'new_eed': observed_dmoz_eed, 'eed_per_input_key': observed_dmoz_eed / observed_dmoz_keys,
     'arithmetical_equivalent_input_keys_for_300k_at_same_ratio': TARGET * observed_dmoz_keys / observed_dmoz_eed,
     'source': 'docs/SOURCE_THROUGHPUT_AND_TARGET_2026-12-03.md',
     'scope': 'Finite consumed cohort. Scaling this ratio is a sensitivity calculation, not evidence of available independent inventory'},
    {'fact': 'reported_supply_window_2026_12_03', 'catalog_requests': 1650,
     'catalog_observations': 47183, 'new_sources': 0, 'new_core_keys_in_two_profiled_sources': 0,
     'source': 'docs/SOURCE_THROUGHPUT_AND_TARGET_2026-12-03.md',
     'scope': 'Historical user-reported window; not current production telemetry'},
]

result = {
    'schema': 'creeperman-conditional-eed-capacity-v1',
    'created_for_client_date': '2026-12-08',
    'status': 'planning_arithmetic_and_validation_design_only',
    'production_accessed': False, 'production_tested': False,
    'target_net_eed_day': TARGET,
    'official_weight_model_sha256': hashlib.sha256(model_path.read_bytes()).hexdigest(),
    'official_model_weight_range': [min(weights.values()), max(weights.values())],
    'official_com_weight': com_weight,
    'documented_baseline': baseline['baseline'], 'documented_baseline_eed': baseline_eed,
    'daily_target_percent_of_documented_baseline': TARGET / baseline_eed * 100,
    'seven_day_target_percent_of_documented_baseline': TARGET * 7 / baseline_eed * 100,
    'thirty_day_target_percent_of_documented_baseline': TARGET * 30 / baseline_eed * 100,
    'definitions': {
        'R': 'Raw source records actually processed, including duplicate/keyless/out-of-core records; not HTTP requests or documents unless that is the explicitly chosen record unit.',
        'D': 'Distinct provisional exact-host/year candidate keys in the same completed cohort before evidence acceptance; an undated hostname alone is excluded. Cross-source repeated keys do not add D.',
        'kappa': 'D/R, a descriptive expansion/deduplication ratio; may exceed 1 for multi-link source records and is not a probability.',
        'Q': 'Distinct candidate keys supported by the configured, version-bound website/year evidence policy.',
        'N': 'Q minus the full bound baseline B and latest cumulative A, including earlier committed keys in this run.',
        'q': '|Q|/D in this exact cohort, not parser or HTTP success rate.',
        'n': '|N|/|Q|, novelty conditional on qualification against B union A.',
        'w': 'Exact sum of fixed TLD weights divided by |N|; only the qualified novel subset supplies this average.',
        'u': 'Hypothetical stage availability in wall time assuming queues can supply work; do not multiply uptime a second time into measured daily completions.',
        'bytes': 'Original payload bytes under an explicit source-record density assumption; not RAM, peak disk, retained evidence size, or measured network bytes.',
    },
    'identities': [
        'EED = sum_{(h,y) in Q\\(B union A)} w(TLD(h))',
        'EED = D * q * n * mean_w_N = R * kappa * q * n * mean_w_N (same cohort; no independence assumption)',
        'D_required = target/(q*n*mean_w_N); R_required=D_required/kappa; payload_bytes=R_required*b_R',
        'active_rate = daily_required/(86400*u)',
        'D_day_max = min(supply_D_day,86400*u_fetch*kappa*fetch_bytes_sec/b_R,86400*u_parse*kappa*parse_raw_sec,86400*u_review*review_D_sec,86400*u_membership*membership_Q_sec/q,86400*u_settle*settle_N_sec/(q*n))',
        'remaining_days = available_remaining_incremental_weighted_inventory/target; refresh novelty after each A/B change',
    ],
    'inventory_assumptions': [
        'All 3/7/30-day cohorts are distinct after global key deduplication and their assumed marginal q,n,w,kappa persist throughout the horizon.',
        'These are required inventories, not identified available sources. Re-reading consumed sources does not replenish them.',
        'Acquisition permission/access, source service limits, actual decompression ratios, verification cost and storage backpressure remain unmeasured.',
        'Do not infer six years per hostname without six supported annual records.',
    ],
    'scenarios': scenarios, 'novelty_sensitivity': sensitivity,
    'hypothetical_validation_examples': validation_examples, 'zero_error_audit_designs': audits,
    'confidence_design': {
        'primary_measurement': 'Per sampled unique candidate Z=1{qualified and globally novel}*fixed_weight in [0,1], so q/n/weight correlation is preserved.',
        'stratification': 'Source custodian/family, independently identified edition, target year, evidence profile, native format and TLD/weight; copies and alternative encodings of the same edition are one cluster.',
        'finite_frame_bound': 'If D_s is known and n_s keys are uniformly sampled from that defined stratum, L_s=max(0,mean(Z_s)-sqrt(log(S/0.05)/(2*n_s))); sum_s D_s*L_s is a conservative simultaneous >=95% inventory lower bound. Forecasting outside this frame is not covered.',
        'more_efficient_constant_weight_bound': 'Within a predeclared fixed TLD/weight stratum under independent random draws, success=qualified AND novel. Clopper-Pearson p_L=Beta.ppf(alpha_s,x,n-x+1), x>0, otherwise 0. Finite-population sampling without replacement can instead use hypergeometric inversion. Allocate sum(alpha_s)<=0.05 across strata and repeated looks.',
        'cluster_warning': 'Without a unique-key frame, sample independent editions/files with known inclusion probabilities and use design/cluster-aware estimates; row-wise binomial intervals cannot justify unseen-edition generalization.',
        'throughput': 'Measure actual complete source cohorts and end-to-end settlement wall windows separately from busy parse time. No synthetic rows/sec enters an EED forecast.',
        'false_positives': 'Audit accepted output against retained original evidence/semantics, not parser-produced labels. Zero detected errors supplies a bound, never official acceptance. Any known systemic wrong-date/host/source binding blocks that scope pending correction.',
        'stop': 'Pause a particular version/scope for scaling when its upper marginal EED yield times feasible capacity remains below its allocated target, or when sufficient remaining inventory/access is absent. Partial input, unknown labels and timeouts are not zero-yield samples.',
        'claim_gate': 'A 300k/day forecast needs jointly supported lower bounds on prospective marginal yield, sustained stage capacity and remaining independent inventory. Separate 95% bounds do not automatically compose into 95% joint confidence.',
    },
    'validation_plan': [
        {'stage': 'identity_and_inventory', 'deliverable': 'Bind complete B, current A, official model and policy revisions. List exact accessible source editions/files, identities, record/byte denominators and already-consumed ranges; mirrors/alternative encodings are not independent inventory.'},
        {'stage': 'semantic_screen', 'suggested_exploration': 'Cover at least four genuinely distinct source/evidence strata where available, and at least three independent editions per stratum. This is a 12-cluster exploration target, not a precision claim. Unknown editions or labels stay unknown.'},
        {'stage': 'marginal_yield', 'suggested_design': 'For promising strata, enumerate a deduplicated key frame if feasible and predeclare random samples/checkpoints. A 20,000-draw single-stratum example is supplied; it is not universally sufficient. If no frame exists, use known cluster inclusion probabilities and edition-aware inference.'},
        {'stage': 'independent_quality', 'deliverable': 'Audit date subjects, exact hosts, source authority, locator and byte/result lineage against evidence independently of parser labels. Hold out entire editions. Random accepted-key audits bound false positives only in their sampled scope; challenge cases diagnose mechanisms but are not prevalence samples.'},
        {'stage': 'end_to_end_capacity', 'deliverable': 'Use real representative completed source cohorts to measure payload input, raw rows, unique keys, policy-qualified keys, B/A novelty and committed EED over the same wall window. Report all stage service times, idle reasons, rework, bandwidth and peak/retained storage; no production run is performed by this planning artifact.'},
        {'stage': 'seven_day_acceptance', 'deliverable': 'The proposed acceptance gate requires at least 300k newly committed EED in EACH of seven complete 24-hour windows (at least 2.1m total), after B/A reconciliation, with retained evidence and historical backlog release reported separately. Neither this gate nor a 7-day average is by itself a 95% forecast for the next month. Sustaining 30 days requires 9m distinct incremental EED inventory or independently demonstrated replenishment.'},
    ],
    'history': history,
}

(OUT / 'eed_300k_capacity_model.json').write_text(json.dumps(result, ensure_ascii=False, indent=2,
    default=decimal_string) + '\n', encoding='utf-8')
flat_rows = []
for value in scenarios:
    row = {k: decimal_string(v) for k, v in value.items() if k != 'inventory'}
    for days, inventory in value['inventory'].items():
        row.update({f'inventory_{days}d_{key}': decimal_string(v) for key, v in inventory.items()})
    flat_rows.append(row)
with (OUT / 'eed_300k_capacity_scenarios.csv').open('w', newline='', encoding='utf-8') as stream:
    writer = csv.DictWriter(stream, fieldnames=list(flat_rows[0]), lineterminator='\n')
    writer.writeheader()
    writer.writerows(flat_rows)
with (OUT / 'eed_300k_validation_examples.csv').open('w', newline='', encoding='utf-8') as stream:
    writer = csv.DictWriter(stream, fieldnames=list(validation_examples[0]), lineterminator='\n')
    writer.writeheader()
    writer.writerows([{k: decimal_string(v) for k,v in row.items()} for row in validation_examples])

print(json.dumps({
    'status': result['status'],
    'client_date': result['created_for_client_date'],
    'scenarios': len(scenarios),
    'hypothetical_validation_examples': len(validation_examples),
    'audit_designs': len(audits),
    'outputs': ['eed_300k_capacity_model.json', 'eed_300k_capacity_scenarios.csv',
                'eed_300k_validation_examples.csv'],
}, ensure_ascii=False))
