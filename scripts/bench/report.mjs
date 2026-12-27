// Turns the records two commits' benchmark runs wrote into a comparison
// (docs/performance.md, "Comparing two commits"), or one commit's on two
// Postgres servers ("Comparing two Postgres servers"). Pure: compare.mjs
// runs the benchmarks and hands their records here; compare.test.mjs feeds
// it synthetic ones. Records from before the server statistics existed
// (no `server`, `sequence_statement` or newer settings) are read as they
// are, and those tables are left out or show n/a.
//
// A record is one JSON line of skilj_test_support::bench: `scenario`
// lines, then one `complete` line. A *run* is one benchmark binary's
// execution in one trial; a trial runs every benchmark once per side.

/** The record layout this report reads (skilj_test_support::bench::FORMAT). */
export const FORMAT = 1;

/** Trials a side needs before the report calls a difference anything but noise. */
export const MIN_TRIALS_FOR_VERDICT = 3;

/** The smallest change in median throughput the report calls slower or faster. */
export const MIN_EFFECT = 0.10;

/** How many times the noisier side's coefficient of variation a change must exceed. */
export const NOISE_MULTIPLE = 2;

/** Parses one run's JSON lines. Blank lines are ignored. */
export function parseRecords(text) {
  return text.split('\n').filter(line => line.trim() !== '').map((line, i) => {
    try {
      return JSON.parse(line);
    } catch (e) {
      throw new Error(`record line ${i + 1} is not JSON: ${e.message}`);
    }
  });
}

/**
 * Checks one run's records against what was asked for. Returns the
 * problems found, an empty list when the run is usable: a run that skipped,
 * crashed before finishing, lost a scenario or completed fewer operations
 * than it meant to is not one a comparison may use.
 */
export function validateRun(records, { benchmark, recordBenchmark = benchmark, scenarios, rounds }) {
  const problems = [];
  if (records.length === 0) return [`${benchmark}: no records (did the benchmark skip or crash?)`];
  for (const record of records) {
    if (record.format !== FORMAT) {
      problems.push(`${benchmark}: record format ${record.format}, this report reads ${FORMAT}`);
      return problems;
    }
    if (record.benchmark !== recordBenchmark) {
      problems.push(`${benchmark}: a record of ${record.benchmark}, expected ${recordBenchmark}`);
    }
  }
  const versions = new Set(records.map(r => r.benchmark_version));
  if (versions.size !== 1) problems.push(`${benchmark}: mixed benchmark versions ${[...versions]}`);
  const complete = records.filter(r => r.kind === 'complete');
  if (complete.length !== 1) {
    problems.push(`${benchmark}: ${complete.length} completion records, expected 1 (the run did not finish)`);
  }
  const measured = records.filter(r => r.kind === 'scenario');
  if (complete.length === 1 && complete[0].scenarios !== measured.length) {
    problems.push(`${benchmark}: completion counts ${complete[0].scenarios} scenarios, ${measured.length} recorded`);
  }
  for (const name of scenarios) {
    const count = measured.filter(r => r.scenario === name).length;
    if (count !== rounds) problems.push(`${benchmark}: scenario ${name} recorded ${count} times, expected ${rounds}`);
  }
  for (const record of measured) {
    const where = `${benchmark} ${record.scenario} round ${record.round}`;
    if (!scenarios.includes(record.scenario)) problems.push(`${where}: not a requested scenario`);
    if (record.operations !== record.expected_operations) {
      problems.push(`${where}: ${record.operations} of ${record.expected_operations} operations`);
    }
    if (!(record.elapsed_us > 0)) problems.push(`${where}: no elapsed time`);
    if (!Array.isArray(record.samples_us) || record.samples_us.length === 0) {
      problems.push(`${where}: no samples`);
    }
  }
  return problems;
}

export function median(values) {
  if (values.length === 0) return null;
  const sorted = [...values].sort((a, b) => a - b);
  const mid = Math.floor(sorted.length / 2);
  return sorted.length % 2 ? sorted[mid] : (sorted[mid - 1] + sorted[mid]) / 2;
}

/** The value below which `p` of the samples fall (nearest rank, as the benchmarks print). */
export function percentile(values, p) {
  if (values.length === 0) return null;
  const sorted = [...values].sort((a, b) => a - b);
  return sorted[Math.floor((sorted.length - 1) * p)];
}

/** Coefficient of variation: standard deviation over mean, 0 for a single value. */
export function coefficientOfVariation(values) {
  if (values.length < 2) return 0;
  const mean = values.reduce((a, b) => a + b, 0) / values.length;
  const variance = values.reduce((a, b) => a + (b - mean) ** 2, 0) / (values.length - 1);
  return mean === 0 ? 0 : Math.sqrt(variance) / mean;
}

/**
 * One side's numbers for one scenario across its trials. A trial's
 * throughput is the median of its rounds; its latencies pool the samples
 * of all its rounds.
 */
export function summarizeSide(runs, scenario) {
  const trials = runs.map(run => {
    const rounds = run.records.filter(r => r.kind === 'scenario' && r.scenario === scenario);
    const throughputs = rounds.map(r => r.operations / (r.elapsed_us / 1e6));
    const samples = rounds.flatMap(r => r.samples_us);
    return {
      trial: run.trial,
      throughput: median(throughputs),
      rounds: throughputs,
      p50_us: percentile(samples, 0.5),
      p99_us: percentile(samples, 0.99),
      samples: samples.length,
    };
  });
  const throughputs = trials.map(t => t.throughput);
  const unit = runs[0]?.records.find(r => r.kind === 'scenario' && r.scenario === scenario)?.unit;
  return {
    unit,
    trials,
    throughput: {
      median: median(throughputs),
      min: Math.min(...throughputs),
      max: Math.max(...throughputs),
      cv: coefficientOfVariation(throughputs),
    },
    p50_us: median(trials.map(t => t.p50_us)),
    p99_us: median(trials.map(t => t.p99_us)),
  };
}

/**
 * What a difference amounts to. Informational either way. A single trial
 * says nothing, and neither do ranges that overlap. Separate ranges alone
 * are not enough either: with 3 trials a side, chance puts every candidate
 * trial below every baseline trial 1 time in 20, so across a dozen
 * scenarios a commit compared with itself would usually get a verdict
 * somewhere. The report therefore also requires the medians to differ by
 * at least MIN_EFFECT and by NOISE_MULTIPLE times the noisier side's
 * coefficient of variation.
 */
export function verdict(baseline, candidate) {
  if (Math.min(baseline.trials.length, candidate.trials.length) < MIN_TRIALS_FOR_VERDICT) {
    return 'insufficient trials';
  }
  const delta = (candidate.throughput.median - baseline.throughput.median) / baseline.throughput.median;
  const noise = NOISE_MULTIPLE * Math.max(baseline.throughput.cv, candidate.throughput.cv);
  if (Math.abs(delta) < Math.max(MIN_EFFECT, noise)) return 'within noise';
  if (candidate.throughput.max < baseline.throughput.min) return 'slower';
  if (candidate.throughput.min > baseline.throughput.max) return 'faster';
  return 'within noise';
}

function versionOf(runs) {
  return runs[0]?.records.find(r => r.benchmark_version !== undefined)?.benchmark_version;
}

function peakMemory(runs) {
  const values = runs
    .map(run => run.records.find(r => r.kind === 'complete')?.peak_rss_kb)
    .filter(v => typeof v === 'number');
  return values.length ? median(values) : null;
}

/**
 * The comparison of every benchmark. `runs` is
 * `{ baseline: { <benchmark>: [{ trial, records }] }, candidate: {...} }`;
 * `benchmarks` maps each benchmark's name to its requested scenarios.
 */
export function compare(runs, benchmarks, metadata = {}) {
  const results = Object.entries(benchmarks).map(([benchmark, { scenarios }]) => {
    const baselineRuns = runs.baseline[benchmark] ?? [];
    const candidateRuns = runs.candidate[benchmark] ?? [];
    const versions = { baseline: versionOf(baselineRuns), candidate: versionOf(candidateRuns) };
    const comparable = versions.baseline !== undefined && versions.baseline === versions.candidate;
    const environment = {
      baseline: baselineRuns[0]?.records.find(r => r.kind === 'complete')?.environment ?? null,
      candidate: candidateRuns[0]?.records.find(r => r.kind === 'complete')?.environment ?? null,
    };
    return {
      benchmark,
      versions,
      comparable,
      environment,
      peak_rss_kb: { baseline: peakMemory(baselineRuns), candidate: peakMemory(candidateRuns) },
      scenarios: scenarios.map(scenario => {
        const baseline = summarizeSide(baselineRuns, scenario);
        const candidate = summarizeSide(candidateRuns, scenario);
        const delta = (candidate.throughput.median - baseline.throughput.median) / baseline.throughput.median;
        return {
          scenario,
          unit: baseline.unit ?? candidate.unit,
          baseline,
          candidate,
          delta,
          verdict: comparable ? verdict(baseline, candidate) : 'non-comparable',
        };
      }),
    };
  });
  return { format: FORMAT, ...metadata, benchmarks: results };
}

/** Median, range and count of the values that are numbers; null when there are none. */
export function spread(values) {
  const numbers = values.filter(v => typeof v === 'number' && Number.isFinite(v));
  if (numbers.length === 0) return null;
  return { median: median(numbers), min: Math.min(...numbers), max: Math.max(...numbers), n: numbers.length };
}

/** The value `pick` takes from each trial: the median of its rounds' values. */
function perTrial(runs, scenario, pick) {
  return runs.map(run => {
    const values = run.records.filter(r => r.kind === 'scenario' && r.scenario === scenario)
      .map(pick).filter(v => typeof v === 'number' && Number.isFinite(v));
    return values.length ? median(values) : null;
  });
}

const firstOf = (runs, scenario, pick) => runs.flatMap(run => run.records)
  .filter(r => r.kind === 'scenario' && r.scenario === scenario).map(pick).find(v => v !== null && v !== undefined);

/** The server statistics a side's runs recorded for one scenario, across trials; null without any. */
export function serverSide(runs, scenario) {
  const has = runs.some(run => run.records.some(r => r.kind === 'scenario' && r.scenario === scenario && r.server));
  if (!has) return null;
  const measure = pick => spread(perTrial(runs, scenario, r => r.server ? pick(r.server) : null));
  return {
    appended_events: measure(s => s.appended_events),
    wal_bytes_per_event: measure(s => s.per_event?.wal_bytes),
    fpi_bytes_per_event: measure(s => s.per_event?.fpi_bytes),
    fpi_share: measure(s => s.fpi_share),
    wal_bytes_per_operation: measure(s => s.per_operation?.wal_bytes),
    fpi_bytes_per_operation: measure(s => s.per_operation?.fpi_bytes),
    heap_fetches_per_operation: measure(s => s.per_operation?.heap_fetches),
    heap_fetches: measure(s => s.heap_fetches),
    index_scans: measure(s => s.index_scans),
    vacuums: measure(s => s.vacuums),
    settle_wal_bytes: measure(s => s.settle_wal_bytes),
    per_event_reason: firstOf(runs, scenario, r => r.server?.per_event_reason) ?? null,
    wal_error: firstOf(runs, scenario, r => r.server?.wal_error) ?? null,
  };
}

/** A verdict on a measure that is not a throughput: `longer`/`shorter` where verdict() says faster/slower. */
export function valueVerdict(baseline, candidate) {
  const side = values => ({ trials: values.map(v => ({ throughput: v })),
    throughput: { median: median(values), min: Math.min(...values), max: Math.max(...values),
      cv: coefficientOfVariation(values) } });
  const b = baseline.filter(v => typeof v === 'number');
  const c = candidate.filter(v => typeof v === 'number');
  if (b.length === 0 || c.length === 0) return 'not measured';
  const v = verdict(side(b), side(c));
  return v === 'faster' ? 'longer' : v === 'slower' ? 'shorter' : v;
}

/** The sequence statement's time for one command_throughput scenario on one side; null without it. */
export function sequenceSide(runs, scenario) {
  const has = runs.some(run => run.records.some(r => r.kind === 'scenario' && r.scenario === scenario && r.sequence_statement));
  if (!has) return null;
  const perCommand = perTrial(runs, scenario, r => r.sequence_statement?.sum_us_per_command);
  return {
    trials: perCommand,
    sum_us_per_command: spread(perCommand),
    batches: spread(perTrial(runs, scenario, r => r.sequence_statement?.batches)),
    p50_us: spread(perTrial(runs, scenario, r => r.sequence_statement?.p50_us)),
    p99_us: spread(perTrial(runs, scenario, r => r.sequence_statement?.p99_us)),
    leader_acquire_us_per_command: spread(perTrial(runs, scenario, r => r.leader_acquire && r.settings?.commands_in_batches
      ? r.leader_acquire.sum_us / r.settings.commands_in_batches : null)),
  };
}

/** The lock pass's pg_stat_lock deltas for one scenario on one side. */
export function lockSide(runs, scenario) {
  const pick = f => spread(perTrial(runs, scenario, r => r.server?.lock ? f(r.server.lock) : null));
  return {
    runs: runs.length,
    transactionid_waits: pick(l => l.transactionid.waits),
    transactionid_wait_time_ms: pick(l => l.transactionid.wait_time_ms),
    tuple_waits: pick(l => l.tuple.waits),
    tuple_wait_time_ms: pick(l => l.tuple.wait_time_ms),
    all_waits: pick(l => l.all.waits),
    reason: firstOf(runs, scenario, r => r.server && !r.server.lock ? r.server.lock_reason : null) ?? null,
  };
}

/**
 * What the records add beside throughput and latency: the server
 * statistics per scenario and side, the sequence statement's time per
 * command_throughput scenario (with a verdict under the usual rules), the
 * lock pass's pg_stat_lock figures (no verdict), and every scenario whose
 * server saw outside activity. Keys without content are left out, so an
 * old commit's records add nothing.
 */
export function compareServers(runs, lockRuns, benchmarks) {
  const out = {};
  const stats = [];
  const sequence = [];
  const outside = [];
  for (const [benchmark, { scenarios }] of Object.entries(benchmarks)) {
    const sides = { baseline: runs.baseline[benchmark] ?? [], candidate: runs.candidate[benchmark] ?? [] };
    for (const scenario of scenarios) {
      const b = serverSide(sides.baseline, scenario);
      const c = serverSide(sides.candidate, scenario);
      if (b || c) stats.push({ benchmark, scenario, baseline: b, candidate: c });
      const sb = sequenceSide(sides.baseline, scenario);
      const sc = sequenceSide(sides.candidate, scenario);
      if (sb || sc) {
        sequence.push({ benchmark, scenario, baseline: sb, candidate: sc,
          verdict: valueVerdict(sb?.trials ?? [], sc?.trials ?? []) });
      }
    }
    for (const side of ['baseline', 'candidate']) {
      for (const run of sides[side]) {
        for (const r of run.records) {
          if (r.kind === 'scenario' && r.server?.outside_activity) {
            outside.push({ side, benchmark, scenario: r.scenario, trial: run.trial, round: r.round });
          }
        }
      }
    }
  }
  if (stats.length) out.server_stats = stats;
  if (sequence.length) out.sequence_statement = sequence;
  if (lockRuns) {
    const scenarios = benchmarks.command_throughput?.scenarios ?? [];
    out.lock_pass = scenarios.map(scenario => ({
      scenario, baseline: lockSide(lockRuns.baseline, scenario), candidate: lockSide(lockRuns.candidate, scenario),
    }));
    for (const side of ['baseline', 'candidate']) {
      for (const run of lockRuns[side]) {
        for (const r of run.records) {
          if (r.kind === 'scenario' && r.server?.outside_activity) {
            outside.push({ side, benchmark: 'command_throughput (lock pass)', scenario: r.scenario, trial: run.trial, round: r.round });
          }
        }
      }
    }
  }
  if (stats.length || lockRuns) out.outside_activity = outside;
  return out;
}

const fmt = n => n === null || n === undefined || Number.isNaN(n) ? 'n/a'
  : n >= 100 ? n.toFixed(0) : n.toFixed(1);
const ms = us => us === null || us === undefined ? 'n/a' : (us / 1000).toFixed(2);
const pct = n => `${n >= 0 ? '+' : ''}${(n * 100).toFixed(1)}%`;
const mib = kb => kb === null || kb === undefined ? 'unavailable' : `${(kb / 1024).toFixed(0)} MiB`;

const range = x => x === null || x === undefined ? 'n/a'
  : x.min === x.max ? fmtValue(x.median) : `${fmtValue(x.median)} (${fmtValue(x.min)}–${fmtValue(x.max)})`;
const fmtValue = n => n === null || n === undefined || Number.isNaN(n) ? 'n/a'
  : Number.isInteger(n) ? String(n) : Math.abs(n) >= 100 ? n.toFixed(0) : Math.abs(n) >= 1 ? n.toFixed(1) : n.toFixed(3);
const servers = report => report.mode === 'images' || report.mode === 'urls';

/** The server statistics, sequence statement, lock pass and outside activity sections. */
function serverSections(report, lines) {
  const side = (s, key) => range(s?.[key]);
  if (report.server_stats?.length) {
    lines.push('', '### Server statistics', '');
    lines.push('Per scenario and side, the median across trials (range) of each trial\'s median round. WAL is the ' +
      'scenario\'s own WAL range (pg_walinspect; the settle wait\'s WAL is shown apart); heap fetches are ' +
      '`idx_tup_fetch` of `event_tag_refs_lookup` (index-only and plain index scans; a bitmap scan\'s heap reads are ' +
      'not counted), beside its scans, so 0 fetches with 0 scans means the index was not used.', '');
    lines.push('| benchmark | scenario | measure | baseline | candidate |', '|---|---|---|---|---|');
    for (const row of report.server_stats) {
      const appended = (row.baseline?.appended_events?.median ?? 0) > 0 || (row.candidate?.appended_events?.median ?? 0) > 0;
      const measures = appended
        ? [['WAL bytes per appended event', 'wal_bytes_per_event'], ['FPI bytes per appended event', 'fpi_bytes_per_event'],
          ['FPI share of WAL', 'fpi_share']]
        : [['WAL bytes per operation (no events appended)', 'wal_bytes_per_operation'],
          ['FPI bytes per operation (no events appended)', 'fpi_bytes_per_operation']];
      measures.push(['heap fetches per operation', 'heap_fetches_per_operation'], ['heap fetches', 'heap_fetches'],
        ['index scans', 'index_scans'], ['vacuums of event_tag_refs', 'vacuums'], ['WAL bytes during the settle', 'settle_wal_bytes']);
      for (const [label, key] of measures) {
        lines.push(`| ${row.benchmark} | ${row.scenario} | ${label} | ${side(row.baseline, key)} | ${side(row.candidate, key)} |`);
      }
      for (const which of ['baseline', 'candidate']) {
        if (row[which]?.wal_error) lines.push(`| ${row.benchmark} | ${row.scenario} | WAL figures (${which}) | not measured: ${row[which].wal_error} | |`);
      }
    }
  }
  if (report.sequence_statement?.length) {
    lines.push('', '### Sequence-row statement time', '');
    lines.push('The sequence row\'s `SELECT ... FOR UPDATE` statement time per batch leader, timed by the batcher: client ' +
      'side, one round trip plus the wait for the row lock (not a server-side lock wait). Sum per command, p50 and ' +
      'p99 per batch leader, medians across trials (range), with the whole leader acquisition (pool checkout, ' +
      '`BEGIN`, the bounded context\'s row lock and this statement) per command beside it. The verdict uses the ' +
      'throughput rules on the sum per command: **longer** or **shorter**, else noise.', '');
    lines.push('| scenario | µs per command | p50 µs per leader | p99 µs per leader | batches | leader acquisition µs per command | verdict |');
    lines.push('|---|---|---|---|---|---|---|');
    for (const row of report.sequence_statement) {
      const pair = key => `${side(row.baseline, key)} → ${side(row.candidate, key)}`;
      const v = row.verdict === 'longer' || row.verdict === 'shorter' ? `**${row.verdict}**` : row.verdict;
      const scenarioLabel = row.benchmark && row.benchmark !== 'command_throughput'
        ? `${row.benchmark} ${row.scenario}`
        : row.scenario;
      lines.push(`| ${scenarioLabel} | ${pair('sum_us_per_command')} | ${pair('p50_us')} | ${pair('p99_us')} | ` +
        `${pair('batches')} | ${pair('leader_acquire_us_per_command')} | ${v} |`);
    }
  }
  if (report.lock_pass) {
    lines.push('', '### Row-lock waits from pg_stat_lock (lock pass)', '');
    lines.push('Server-wide row-lock waits (`transactionid` and `tuple`), not attributed to a row, from one untimed ' +
      '`command_throughput` round per side and trial with `deadlock_timeout=1ms` (waits shorter than it are not ' +
      'counted). Median across the lock-pass runs (range); no verdict.', '');
    lines.push('| scenario | side | transactionid waits | transactionid wait ms | tuple waits | tuple wait ms | all waits |');
    lines.push('|---|---|---|---|---|---|---|');
    for (const row of report.lock_pass) {
      for (const which of ['baseline', 'candidate']) {
        const l = row[which];
        const label = report[which]?.label ?? which;
        if (!l.transactionid_waits) {
          lines.push(`| ${row.scenario} | ${label} | ${l.reason ?? 'not measured'} | | | | |`);
        } else {
          lines.push(`| ${row.scenario} | ${label} | ${range(l.transactionid_waits)} | ${range(l.transactionid_wait_time_ms)} | ` +
            `${range(l.tuple_waits)} | ${range(l.tuple_wait_time_ms)} | ${range(l.all_waits)} |`);
        }
      }
    }
  }
  if (report.outside_activity) {
    lines.push('', '### Outside activity', '');
    if (report.outside_activity.length === 0) {
      lines.push('No scenario saw a client of another database (sampled at each scenario\'s start, end and after the settle; a sample, not a guarantee).');
    } else {
      lines.push('Scenarios during which a client of another database was connected; their WAL and lock figures include its work:', '');
      for (const o of report.outside_activity) {
        lines.push(`- ${o.side}: ${o.benchmark} ${o.scenario}, trial ${o.trial}, round ${o.round}`);
      }
    }
  }
}

/** The comparison as Markdown, for the job summary and summary.md. */
export function toMarkdown(report) {
  const lines = [];
  lines.push('## Benchmark comparison', '');
  if (servers(report)) {
    const commit = report.checkout?.commit ? ` at \`${report.checkout.commit}\`${report.checkout.dirty ? ' (with uncommitted changes)' : ''}` : '';
    lines.push(`Baseline server **${report.baseline?.label ?? '?'}** → candidate server **${report.candidate?.label ?? '?'}**, ` +
      `the same build${commit}, ${report.trials} trial(s) × ${report.rounds} round(s), alternating order.`);
  } else {
    lines.push(`Baseline \`${report.baseline?.commit ?? '?'}\` → candidate \`${report.candidate?.commit ?? '?'}\`, ` +
      `${report.trials} trial(s) × ${report.rounds} round(s), alternating order.`);
  }
  lines.push('', '_Informational: a delta never fails this job. A verdict needs at least ' +
    `${MIN_TRIALS_FOR_VERDICT} trials, ranges that do not overlap, and a change in the median of at least ` +
    `${MIN_EFFECT * 100}% and ${NOISE_MULTIPLE}× the noisier side's CV; anything else is reported as noise._`, '');
  if (report.baseline?.env && Object.keys(report.baseline.env).length) {
    lines.push(`Baseline environment overrides: \`${JSON.stringify(report.baseline.env)}\``);
  }
  if (report.candidate?.env && Object.keys(report.candidate.env).length) {
    lines.push(`Candidate environment overrides: \`${JSON.stringify(report.candidate.env)}\``);
  }
  for (const result of report.benchmarks) {
    lines.push('', `### ${result.benchmark} (v${result.versions.baseline ?? '?'}` +
      (result.comparable ? ')' : ` vs v${result.versions.candidate ?? '?'}: non-comparable)`));
    lines.push('', '| scenario | baseline /s (min–max, CV) | candidate /s (min–max, CV) | Δ median | p50 ms | p99 ms | verdict |');
    lines.push('|---|---|---|---|---|---|---|');
    for (const s of result.scenarios) {
      const side = x => `${fmt(x.throughput.median)} (${fmt(x.throughput.min)}–${fmt(x.throughput.max)}, ${(x.throughput.cv * 100).toFixed(1)}%)`;
      lines.push(`| ${s.scenario} (${s.unit ?? '?'}) | ${side(s.baseline)} | ${side(s.candidate)} | ${pct(s.delta)} | ` +
        `${ms(s.baseline.p50_us)} → ${ms(s.candidate.p50_us)} | ${ms(s.baseline.p99_us)} → ${ms(s.candidate.p99_us)} | ` +
        `${s.verdict === 'slower' || s.verdict === 'faster' ? `**${s.verdict}**` : s.verdict} |`);
    }
    lines.push('', `Benchmark process peak memory: ${mib(result.peak_rss_kb.baseline)} → ${mib(result.peak_rss_kb.candidate)}. ` +
      'Database memory: not measured.');
  }
  serverSections(report, lines);
  if (report.environment) {
    const e = report.environment;
    lines.push('', '### Environment', '');
    lines.push(`- Runner: ${e.runner ?? 'local'}, ${e.cpus} × ${e.cpu_model}, ${mib(e.memory_kb)} RAM, ${e.os}`);
    if (report.baseline?.rustc) lines.push(`- rustc: baseline ${report.baseline.rustc}; candidate ${report.candidate.rustc}`);
    if (report.checkout?.rustc) lines.push(`- rustc: ${report.checkout.rustc}`);
    if (servers(report)) {
      for (const which of ['baseline', 'candidate']) {
        const s = report[which] ?? {};
        const where = s.image ? `image ${s.image} (${s.image_id ?? '?'}${s.repo_digests?.length ? `, ${s.repo_digests.join(', ')}` : ''})` : `URL ${s.url ?? '?'}`;
        const pg = report.benchmarks.find(b => b.environment[which]?.postgres)?.environment[which].postgres;
        lines.push(`- ${which} server ${s.label ?? ''}: ${where}`);
        if (pg) lines.push(`  - settings: ${Object.entries(pg).map(([k, v]) => `${k}=${v}`).join(', ')}`);
      }
      if (report.lock_pass_settings) lines.push('- Lock pass: one untimed command_throughput round per side and trial, `PGOPTIONS=-c deadlock_timeout=1ms`');
    } else {
      const pg = report.benchmarks.find(b => b.environment.candidate?.postgres)?.environment.candidate.postgres;
      if (pg) lines.push(`- Postgres: ${Object.entries(pg).map(([k, v]) => `${k}=${v}`).join(', ')}`);
    }
    if (report.checkout?.build_seconds !== undefined) lines.push(`- Build (not measured time): ${fmt(report.checkout.build_seconds)} s, once for both servers`);
    if (report.baseline?.build_seconds !== undefined) {
      lines.push(`- Build (not measured time): baseline ${fmt(report.baseline.build_seconds)} s, candidate ${fmt(report.candidate.build_seconds)} s`);
    }
  }
  return lines.join('\n') + '\n';
}
