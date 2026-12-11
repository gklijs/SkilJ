> **Read this first:** the `**faster**` throughput verdicts below follow the
> report's rules within this one run, but a server's own throughput moved by
> about 25% between this run and a 1-trial calibration run made an hour
> earlier (not kept; `README.md` summarises it), so they are not a result.
> See `README.md`, "The machine and its noise", and docs/performance.md,
> "PostgreSQL 18 and 19".

## Benchmark comparison

Baseline server **postgres:18.6-alpine** → candidate server **postgres:19-alpine**, the same build at `c09203ae1044c50620987e67d2e7eb3974d7a78a` (with uncommitted changes), 3 trial(s) × 2 round(s), alternating order.

_Informational: a delta never fails this job. A verdict needs at least 3 trials, ranges that do not overlap, and a change in the median of at least 10% and 2× the noisier side's CV; anything else is reported as noise._


### command_throughput (v1)

| scenario | baseline /s (min–max, CV) | candidate /s (min–max, CV) | Δ median | p50 ms | p99 ms | verdict |
|---|---|---|---|---|---|---|
| spread/8w (command) | 424 (412–518, 12.9%) | 539 (400–541, 16.4%) | +27.2% | 17.63 → 14.06 | 37.71 → 27.50 | within noise |
| ind-hot/8w (command) | 367 (329–435, 14.3%) | 445 (443–453, 1.2%) | +21.3% | 19.25 → 16.51 | 42.72 → 27.26 | within noise |
| hot/8w (command) | 135 (106–138, 14.2%) | 148 (139–155, 5.4%) | +9.8% | 55.57 → 49.06 | 131.73 → 124.12 | within noise |
| hot-snap/8w (command) | 358 (353–409, 8.2%) | 403 (375–413, 5.0%) | +12.6% | 21.51 → 18.09 | 35.54 → 34.98 | within noise |

Benchmark process peak memory: 109 MiB → 113 MiB. Database memory: not measured.

### inbound_throughput (v1)

| scenario | baseline /s (min–max, CV) | candidate /s (min–max, CV) | Δ median | p50 ms | p99 ms | verdict |
|---|---|---|---|---|---|---|
| external/1p (message) | 109 (102–119, 7.6%) | 141 (112–149, 14.7%) | +29.5% | 8.11 → 7.21 | 13.39 → 11.11 | within noise |
| external/8p (message) | 167 (151–175, 7.3%) | 234 (195–246, 11.7%) | +40.7% | 33.12 → 26.46 | 188.03 → 117.90 | **faster** |
| trigger/1p (message) | 82.7 (72.3–84.8, 8.4%) | 101 (72.3–104, 18.8%) | +22.2% | 11.59 → 9.67 | 18.46 → 14.07 | within noise |
| trigger/8p (message) | 345 (323–378, 7.9%) | 468 (267–482, 29.7%) | +35.5% | 20.37 → 16.63 | 52.62 → 32.53 | within noise |

Benchmark process peak memory: 37 MiB → 38 MiB. Database memory: not measured.

### projection_catch_up_throughput (v1)

| scenario | baseline /s (min–max, CV) | candidate /s (min–max, CV) | Δ median | p50 ms | p99 ms | verdict |
|---|---|---|---|---|---|---|
| total (event) | 13481 (13015–13721, 2.7%) | 17554 (12618–18097, 18.8%) | +30.2% | 357.17 → 280.72 | 357.17 → 280.72 | within noise |
| per-account (event) | 7645 (6331–7891, 11.5%) | 10374 (8051–10378, 14.0%) | +35.7% | 608.15 → 479.69 | 608.15 → 479.69 | **faster** |
| both (event) | 4133 (3675–4299, 8.0%) | 4959 (4586–5347, 7.7%) | +20.0% | 1125.03 → 992.46 | 1125.03 → 992.46 | **faster** |
| partitioned (event) | 10382 (9720–12974, 15.6%) | 16200 (14047–17104, 10.0%) | +56.0% | 380.81 → 303.33 | 380.81 → 303.33 | **faster** |

Benchmark process peak memory: 13 MiB → 13 MiB. Database memory: not measured.

### tag_read_bench (v1)

| scenario | baseline /s (min–max, CV) | candidate /s (min–max, CV) | Δ median | p50 ms | p99 ms | verdict |
|---|---|---|---|---|---|---|
| tags/short (read) | 562 (507–580, 7.0%) | 588 (533–599, 6.2%) | +4.5% | 1.50 → 1.44 | 2.79 → 2.77 | within noise |
| tags/short-2-customers (read) | 546 (493–550, 6.0%) | 548 (481–575, 9.0%) | +0.4% | 1.74 → 1.70 | 2.55 → 2.73 | within noise |
| tags/hot (read) | 30.0 (29.5–32.6, 5.5%) | 30.9 (25.9–33.8, 13.2%) | +3.0% | 31.50 → 28.34 | 36.64 → 35.72 | within noise |
| tags/hot-after (read) | 582 (560–593, 2.9%) | 630 (610–641, 2.5%) | +8.4% | 1.58 → 1.53 | 2.28 → 2.33 | within noise |
| tags/short-after (read) | 753 (732–802, 4.7%) | 813 (783–835, 3.3%) | +8.1% | 1.29 → 1.19 | 1.72 → 1.73 | within noise |
| items/short (read) | 474 (438–485, 5.3%) | 486 (456–500, 4.6%) | +2.6% | 2.01 → 1.94 | 3.18 → 2.87 | within noise |
| items/hot-latest (read) | 455 (451–473, 2.6%) | 461 (444–469, 2.7%) | +1.4% | 2.06 → 2.02 | 3.39 → 3.50 | within noise |
| items/hot-latest-all (read) | 438 (414–452, 4.5%) | 434 (372–434, 8.7%) | -1.0% | 2.17 → 2.22 | 3.15 → 3.37 | within noise |
| items/hot-after (read) | 464 (440–469, 3.3%) | 483 (440–487, 5.5%) | +3.9% | 2.06 → 2.13 | 3.14 → 2.73 | within noise |

Benchmark process peak memory: 50 MiB → 51 MiB. Database memory: not measured.

### Server statistics

Per scenario and side, the median across trials (range) of each trial's median round. WAL is the scenario's own WAL range (pg_walinspect; the settle wait's WAL is shown apart); heap fetches are `idx_tup_fetch` of `event_tag_refs_lookup` (index-only and plain index scans; a bitmap scan's heap reads are not counted), beside its scans, so 0 fetches with 0 scans means the index was not used.

| benchmark | scenario | measure | baseline | candidate |
|---|---|---|---|---|
| command_throughput | spread/8w | WAL bytes per appended event | 2790 (2773–2809) | 2804 (2799–2994) |
| command_throughput | spread/8w | FPI bytes per appended event | 0 | 10.2 (0–71.7) |
| command_throughput | spread/8w | FPI share of WAL | 0 | 0.004 (0–0.024) |
| command_throughput | spread/8w | heap fetches per operation | 0.512 (0.037–0.524) | 0.071 (0.038–0.450) |
| command_throughput | spread/8w | heap fetches | 410 (30–420) | 56.5 (30–360) |
| command_throughput | spread/8w | index scans | 620 (42–730) | 100 (41.5–826) |
| command_throughput | spread/8w | vacuums of event_tag_refs | 0 (0–0.500) | 0.500 (0–0.500) |
| command_throughput | spread/8w | WAL bytes during the settle | 139308 (87504–291952) | 128784 (111164–262064) |
| command_throughput | ind-hot/8w | WAL bytes per appended event | 1898 (1890–1931) | 1887 (1877–1901) |
| command_throughput | ind-hot/8w | FPI bytes per appended event | 5.1 (5.1–20.5) | 0 |
| command_throughput | ind-hot/8w | FPI share of WAL | 0.003 (0.003–0.010) | 0 |
| command_throughput | ind-hot/8w | heap fetches per operation | 49.7 (47.1–49.7) | 49.3 (48.8–49.7) |
| command_throughput | ind-hot/8w | heap fetches | 39751 (37697–39794) | 39451 (39051–39740) |
| command_throughput | ind-hot/8w | index scans | 1777 (1756–1818) | 1752 (1743–1769) |
| command_throughput | ind-hot/8w | vacuums of event_tag_refs | 0 (0–0.500) | 0 (0–0.500) |
| command_throughput | ind-hot/8w | WAL bytes during the settle | 3476 (2284–4400) | 2296 (1740–58984) |
| command_throughput | hot/8w | WAL bytes per appended event | 1968 (1932–1997) | 1950 (1909–1967) |
| command_throughput | hot/8w | FPI bytes per appended event | 0 (0–48.3) | 0 (0–5.1) |
| command_throughput | hot/8w | FPI share of WAL | 0 (0–0.024) | 0 (0–0.003) |
| command_throughput | hot/8w | heap fetches per operation | 396 (396–396) | 337 (322–355) |
| command_throughput | hot/8w | heap fetches | 316768 (316654–316775) | 269958 (257931–284081) |
| command_throughput | hot/8w | index scans | 1070 (1065–1080) | 1069 (1043–1083) |
| command_throughput | hot/8w | vacuums of event_tag_refs | 0 | 0 |
| command_throughput | hot/8w | WAL bytes during the settle | 484 (456–512) | 512 (456–544) |
| command_throughput | hot-snap/8w | WAL bytes per appended event | 1964 (1954–1983) | 1985 (1963–2041) |
| command_throughput | hot-snap/8w | FPI bytes per appended event | 0 | 0 |
| command_throughput | hot-snap/8w | FPI share of WAL | 0 | 0 |
| command_throughput | hot-snap/8w | heap fetches per operation | 10.3 (9.0–15.1) | 6.5 (5.3–18.4) |
| command_throughput | hot-snap/8w | heap fetches | 8218 (7200–12066) | 5164 (4259–14722) |
| command_throughput | hot-snap/8w | index scans | 328 (292–358) | 308 (300–385) |
| command_throughput | hot-snap/8w | vacuums of event_tag_refs | 0.500 (0–1) | 0 (0–1) |
| command_throughput | hot-snap/8w | WAL bytes during the settle | 181284 (928–257920) | 1404 (1156–125724) |
| inbound_throughput | external/1p | WAL bytes per appended event | 948 (947–952) | 972 (968–3243) |
| inbound_throughput | external/1p | FPI bytes per appended event | 0 | 20.5 (20.5–2203) |
| inbound_throughput | external/1p | FPI share of WAL | 0 | 0.022 (0.021–0.401) |
| inbound_throughput | external/1p | heap fetches per operation | 0 | 0 |
| inbound_throughput | external/1p | heap fetches | 0 | 0 |
| inbound_throughput | external/1p | index scans | 0 | 0 |
| inbound_throughput | external/1p | vacuums of event_tag_refs | 0 | 0 |
| inbound_throughput | external/1p | WAL bytes during the settle | 40 (40–91140) | 68 (68–117508) |
| inbound_throughput | external/8p | WAL bytes per appended event | 1063 (1062–1081) | 1041 (1020–1048) |
| inbound_throughput | external/8p | FPI bytes per appended event | 0 (0–10.2) | 0 |
| inbound_throughput | external/8p | FPI share of WAL | 0 (0–0.010) | 0 |
| inbound_throughput | external/8p | heap fetches per operation | 0 | 0 |
| inbound_throughput | external/8p | heap fetches | 0 | 0 |
| inbound_throughput | external/8p | index scans | 0 | 0 |
| inbound_throughput | external/8p | vacuums of event_tag_refs | 0 | 0 |
| inbound_throughput | external/8p | WAL bytes during the settle | 40 | 68 (68–18972) |
| inbound_throughput | trigger/1p | WAL bytes per appended event | 2355 (2353–2376) | 2371 (2351–2385) |
| inbound_throughput | trigger/1p | FPI bytes per appended event | 0 | 0 |
| inbound_throughput | trigger/1p | FPI share of WAL | 0 | 0 |
| inbound_throughput | trigger/1p | heap fetches per operation | 0 | 0 |
| inbound_throughput | trigger/1p | heap fetches | 0 | 0 |
| inbound_throughput | trigger/1p | index scans | 0 | 0 |
| inbound_throughput | trigger/1p | vacuums of event_tag_refs | 0 | 0 |
| inbound_throughput | trigger/1p | WAL bytes during the settle | 40 (40–90476) | 68 (40–100) |
| inbound_throughput | trigger/8p | WAL bytes per appended event | 1938 (1931–1957) | 1921 (1906–1996) |
| inbound_throughput | trigger/8p | FPI bytes per appended event | 0 | 0 (0–20.5) |
| inbound_throughput | trigger/8p | FPI share of WAL | 0 | 0 (0–0.010) |
| inbound_throughput | trigger/8p | heap fetches per operation | 0 | 0 |
| inbound_throughput | trigger/8p | heap fetches | 0 | 0 |
| inbound_throughput | trigger/8p | index scans | 0 | 0 |
| inbound_throughput | trigger/8p | vacuums of event_tag_refs | 0 | 0 |
| inbound_throughput | trigger/8p | WAL bytes during the settle | 71268 (172–95800) | 112848 (176–128312) |
| projection_catch_up_throughput | total | WAL bytes per operation (no events appended) | 3.9 (3.9–3.9) | 4.5 (4.5–5.9) |
| projection_catch_up_throughput | total | FPI bytes per operation (no events appended) | 0 | 0 (0–0.819) |
| projection_catch_up_throughput | total | heap fetches per operation | 0 | 0 |
| projection_catch_up_throughput | total | heap fetches | 0 | 0 |
| projection_catch_up_throughput | total | index scans | 0 | 0 |
| projection_catch_up_throughput | total | vacuums of event_tag_refs | 0 | 0 |
| projection_catch_up_throughput | total | WAL bytes during the settle | 213468 (178720–342972) | 192308 (183432–1050976) |
| projection_catch_up_throughput | per-account | WAL bytes per operation (no events appended) | 317 (314–320) | 305 (305–306) |
| projection_catch_up_throughput | per-account | FPI bytes per operation (no events appended) | 1.6 (1.6–3.9) | 1.6 |
| projection_catch_up_throughput | per-account | heap fetches per operation | 0 | 0 |
| projection_catch_up_throughput | per-account | heap fetches | 0 | 0 |
| projection_catch_up_throughput | per-account | index scans | 0 | 0 |
| projection_catch_up_throughput | per-account | vacuums of event_tag_refs | 0 | 0 |
| projection_catch_up_throughput | per-account | WAL bytes during the settle | 0 (0–28) | 28 |
| projection_catch_up_throughput | both | WAL bytes per operation (no events appended) | 773 (762–822) | 758 (756–769) |
| projection_catch_up_throughput | both | FPI bytes per operation (no events appended) | 1.6 (1.6–24.6) | 1.6 (1.6–2.5) |
| projection_catch_up_throughput | both | heap fetches per operation | 0 | 0 |
| projection_catch_up_throughput | both | heap fetches | 0 | 0 |
| projection_catch_up_throughput | both | index scans | 0 | 0 |
| projection_catch_up_throughput | both | vacuums of event_tag_refs | 0 | 0 |
| projection_catch_up_throughput | both | WAL bytes during the settle | 243260 (56–945932) | 28 (28–202320) |
| projection_catch_up_throughput | partitioned | WAL bytes per operation (no events appended) | 209 (209–217) | 214 (213–214) |
| projection_catch_up_throughput | partitioned | FPI bytes per operation (no events appended) | 1.6 (0–1.6) | 0 |
| projection_catch_up_throughput | partitioned | heap fetches per operation | 0 | 0 |
| projection_catch_up_throughput | partitioned | heap fetches | 0 | 0 |
| projection_catch_up_throughput | partitioned | index scans | 0 | 0 |
| projection_catch_up_throughput | partitioned | vacuums of event_tag_refs | 0 | 0 |
| projection_catch_up_throughput | partitioned | WAL bytes during the settle | 0 (0–56) | 28 (28–56) |
| tag_read_bench | tags/short | WAL bytes per operation (no events appended) | 1.3 | 19.6 (2.1–193) |
| tag_read_bench | tags/short | FPI bytes per operation (no events appended) | 0 | 0 (0–118) |
| tag_read_bench | tags/short | heap fetches per operation | 0 | 0 |
| tag_read_bench | tags/short | heap fetches | 0 | 0 |
| tag_read_bench | tags/short | index scans | 21 | 21 |
| tag_read_bench | tags/short | vacuums of event_tag_refs | 0 | 0 |
| tag_read_bench | tags/short | WAL bytes during the settle | 396 (396–20700) | 264 (0–956) |
| tag_read_bench | tags/short-2-customers | WAL bytes per operation (no events appended) | 4 (0–4) | 1.9 (0–1.9) |
| tag_read_bench | tags/short-2-customers | FPI bytes per operation (no events appended) | 0 | 0 |
| tag_read_bench | tags/short-2-customers | heap fetches per operation | 0 | 0 |
| tag_read_bench | tags/short-2-customers | heap fetches | 0 | 0 |
| tag_read_bench | tags/short-2-customers | index scans | 63 | 63 |
| tag_read_bench | tags/short-2-customers | vacuums of event_tag_refs | 0 | 0 |
| tag_read_bench | tags/short-2-customers | WAL bytes during the settle | 364 (0–3300) | 0 (0–40) |
| tag_read_bench | tags/hot | WAL bytes per operation (no events appended) | 0 (0–659) | 0 |
| tag_read_bench | tags/hot | FPI bytes per operation (no events appended) | 0 (0–7.2) | 0 |
| tag_read_bench | tags/hot | heap fetches per operation | 0 | 0 |
| tag_read_bench | tags/hot | heap fetches | 0 | 0 |
| tag_read_bench | tags/hot | index scans | 5 | 5 |
| tag_read_bench | tags/hot | vacuums of event_tag_refs | 0 | 0 |
| tag_read_bench | tags/hot | WAL bytes during the settle | 0 (0–280) | 0 |
| tag_read_bench | tags/hot-after | WAL bytes per operation (no events appended) | 0 | 0 |
| tag_read_bench | tags/hot-after | FPI bytes per operation (no events appended) | 0 | 0 |
| tag_read_bench | tags/hot-after | heap fetches per operation | 0 | 0 |
| tag_read_bench | tags/hot-after | heap fetches | 0 | 0 |
| tag_read_bench | tags/hot-after | index scans | 63 | 63 |
| tag_read_bench | tags/hot-after | vacuums of event_tag_refs | 0 | 0 |
| tag_read_bench | tags/hot-after | WAL bytes during the settle | 0 (0–36728) | 1988 (0–8724) |
| tag_read_bench | tags/short-after | WAL bytes per operation (no events appended) | 0 (0–30.7) | 0 |
| tag_read_bench | tags/short-after | FPI bytes per operation (no events appended) | 0 | 0 |
| tag_read_bench | tags/short-after | heap fetches per operation | 0 | 0 |
| tag_read_bench | tags/short-after | heap fetches | 0 | 0 |
| tag_read_bench | tags/short-after | index scans | 21 | 21 |
| tag_read_bench | tags/short-after | vacuums of event_tag_refs | 0 | 0 |
| tag_read_bench | tags/short-after | WAL bytes during the settle | 1964 (0–2608) | 0 |
| tag_read_bench | items/short | WAL bytes per operation (no events appended) | 0 | 0 |
| tag_read_bench | items/short | FPI bytes per operation (no events appended) | 0 | 0 |
| tag_read_bench | items/short | heap fetches per operation | 0 | 0 |
| tag_read_bench | items/short | heap fetches | 0 | 0 |
| tag_read_bench | items/short | index scans | 21 | 21 |
| tag_read_bench | items/short | vacuums of event_tag_refs | 0 | 0 |
| tag_read_bench | items/short | WAL bytes during the settle | 0 | 0 (0–2216) |
| tag_read_bench | items/hot-latest | WAL bytes per operation (no events appended) | 0 | 0 |
| tag_read_bench | items/hot-latest | FPI bytes per operation (no events appended) | 0 | 0 |
| tag_read_bench | items/hot-latest | heap fetches per operation | 0 | 0 |
| tag_read_bench | items/hot-latest | heap fetches | 0 | 0 |
| tag_read_bench | items/hot-latest | index scans | 63 | 63 |
| tag_read_bench | items/hot-latest | vacuums of event_tag_refs | 0 | 0 |
| tag_read_bench | items/hot-latest | WAL bytes during the settle | 28 | 28 |
| tag_read_bench | items/hot-latest-all | WAL bytes per operation (no events appended) | 0 | 0 |
| tag_read_bench | items/hot-latest-all | FPI bytes per operation (no events appended) | 0 | 0 |
| tag_read_bench | items/hot-latest-all | heap fetches per operation | 0 | 0 |
| tag_read_bench | items/hot-latest-all | heap fetches | 0 | 0 |
| tag_read_bench | items/hot-latest-all | index scans | 63 | 63 |
| tag_read_bench | items/hot-latest-all | vacuums of event_tag_refs | 0 | 0 |
| tag_read_bench | items/hot-latest-all | WAL bytes during the settle | 0 | 0 |
| tag_read_bench | items/hot-after | WAL bytes per operation (no events appended) | 0 | 0 |
| tag_read_bench | items/hot-after | FPI bytes per operation (no events appended) | 0 | 0 |
| tag_read_bench | items/hot-after | heap fetches per operation | 0 | 0 |
| tag_read_bench | items/hot-after | heap fetches | 0 | 0 |
| tag_read_bench | items/hot-after | index scans | 63 | 63 |
| tag_read_bench | items/hot-after | vacuums of event_tag_refs | 0 | 0 |
| tag_read_bench | items/hot-after | WAL bytes during the settle | 0 | 0 |

### Sequence-row statement time

The sequence row's `SELECT ... FOR UPDATE` statement time per batch leader, timed by the batcher: client side, one round trip plus the wait for the row lock (not a server-side lock wait). Sum per command, p50 and p99 per batch leader, medians across trials (range), with the whole leader acquisition (pool checkout, `BEGIN`, the bounded context's row lock and this statement) per command beside it. The verdict uses the throughput rules on the sum per command: **longer** or **shorter**, else noise.

| scenario | µs per command | p50 µs per leader | p99 µs per leader | batches | leader acquisition µs per command | verdict |
|---|---|---|---|---|---|---|
| spread/8w | 1039 (785–1204) → 758 (735–1423) | 3686 (2936–3972) → 2644 (2611–4282) | 11928 (8452–17287) → 8182 (7980–11142) | 200 (199–201) → 200 (200–201) | 1308 (1010–1456) → 976 (965–1643) | within noise |
| ind-hot/8w | 987 (652–1039) → 610 (595–649) | 2475 (1354–2816) → 1282 (1267–2221) | 13014 (6468–16381) → 7280 (7109–7428) | 220 (213–231) → 225 (208–230) | 1242 (913–1337) → 864 (856–868) | within noise |
| hot/8w | 2002 (1517–2664) → 1453 (1348–1832) | 3773 (727–4251) → 1993 (971–2537) | 27007 (21500–35523) → 21621 (19465–22632) | 278 (272–286) → 277 (250–289) | 2400 (1933–3141) → 1844 (1663–2226) | within noise |
| hot-snap/8w | 1097 (838–1187) → 963 (922–1025) | 3844 (2904–4681) → 3035 (3032–3885) | 8786 (8744–9646) → 7700 (7355–9074) | 205 (204–207) → 205 (203–206) | 1371 (1080–1438) → 1198 (1154–1267) | within noise |

### Row-lock waits from pg_stat_lock (lock pass)

Server-wide row-lock waits (`transactionid` and `tuple`), not attributed to a row, from one untimed `command_throughput` round per side and trial with `deadlock_timeout=1ms` (waits shorter than it are not counted). Median across the lock-pass runs (range); no verdict.

| scenario | side | transactionid waits | transactionid wait ms | tuple waits | tuple wait ms | all waits |
|---|---|---|---|---|---|---|
| spread/8w | postgres:18.6-alpine | not measured: no pg_stat_lock on 18.6 | | | | |
| spread/8w | postgres:19-alpine | 197 (179–198) | 527 (441–922) | 0 | 0 | 197 (179–198) |
| ind-hot/8w | postgres:18.6-alpine | not measured: no pg_stat_lock on 18.6 | | | | |
| ind-hot/8w | postgres:19-alpine | 103 (93–135) | 315 (279–364) | 0 | 0 | 103 (93–135) |
| hot/8w | postgres:18.6-alpine | not measured: no pg_stat_lock on 18.6 | | | | |
| hot/8w | postgres:19-alpine | 134 (113–134) | 672 (505–888) | 0 | 0 | 134 (113–134) |
| hot-snap/8w | postgres:18.6-alpine | not measured: no pg_stat_lock on 18.6 | | | | |
| hot-snap/8w | postgres:19-alpine | 176 (154–196) | 477 (397–706) | 0 | 0 | 176 (154–196) |

### Outside activity

No scenario saw a client of another database (sampled at each scenario's start, end and after the settle; a sample, not a guarantee).

### Environment

- Runner: local, 22 × Intel(R) Core(TM) Ultra 9 185H, 15732 MiB RAM, linux 6.18.33.2-microsoft-standard-WSL2
- rustc: rustc 1.100.0 (0ef1bc386 2026-11-09)
- baseline server postgres:18.6-alpine: image postgres:18.6-alpine (sha256:9ba53c7d41ea093baf5c1ba635ba5434c4f979880527d49bb7d9237d3193085b, postgres@sha256:9ba53c7d41ea093baf5c1ba635ba5434c4f979880527d49bb7d9237d3193085b)
  - settings: application_name=skilj-bench, autovacuum=on, deadlock_timeout=1000, default_toast_compression=lz4, fsync=on, full_page_writes=on, io_method=worker, io_workers=3, jit=off, max_connections=200, server_version=18.6, server_version_num=180006, shared_buffers=65536, synchronous_commit=on, wal_compression=off, wal_keep_size=4096, wal_level=replica
- candidate server postgres:19-alpine: image postgres:19-alpine (sha256:5ff02674c0b20dbb699e58729e56619dec69c9f3f691f303b629c0326f552c89, postgres@sha256:5ff02674c0b20dbb699e58729e56619dec69c9f3f691f303b629c0326f552c89)
  - settings: application_name=skilj-bench, autovacuum=on, deadlock_timeout=1000, default_toast_compression=lz4, fsync=on, full_page_writes=on, io_max_workers=3, io_method=worker, io_min_workers=3, jit=off, max_connections=200, server_version=19.0, server_version_num=190000, shared_buffers=65536, synchronous_commit=on, wal_compression=off, wal_keep_size=4096, wal_level=replica
- Lock pass: one untimed command_throughput round per side and trial, `PGOPTIONS=-c deadlock_timeout=1ms`
- Build (not measured time): 13.0 s, once for both servers
