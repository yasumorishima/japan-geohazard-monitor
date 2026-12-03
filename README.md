# Japan Geohazard Monitor

**Can the world's *first* large earthquakes be told apart before they happen?**
This repository tests that question in the open: how well the first M6+ mainshocks -- shocks with nothing as large
before them nearby (isolated mainshocks, not aftershocks) -- can be ranked above quiet days in advance.
It is research, not a warning service.

**世界の「一発目」の大地震（それより大きな地震が前に近くで起きていない M6 以上の本震）を、起きる前にどれだけ見分けられるかを検証している研究記録です。予報・警報ではありません。**

> ⚠️ **Disclaimer: this is a research log, not a forecast. / 免責事項: 本リポジトリは研究記録であり、予報ではありません。**
> Nothing here is an earthquake prediction, warning or advisory. For official information in Japan use the
> [Japan Meteorological Agency](https://www.jma.go.jp/en/) and your local government.

<details><summary>Full disclaimer / 免責事項（全文）</summary>

> ⚠️ **Disclaimer: this is a research log, not a forecast.**
>
> This repository is a personal research and engineering log. Nothing in it is an earthquake prediction, forecast, warning, advisory, or operational product of any kind, and it issues no alerts. The figures recorded here are retrospective research metrics computed on public catalogues; they are exploratory, may contain errors, and have not been validated for operational use. Do not rely on anything in this repository for safety, evacuation, business, or any other disaster-response decision. For official earthquake and volcano information in Japan, use the Japan Meteorological Agency (https://www.jma.go.jp/en/) and your local government. Everything here is provided as-is, without warranty of any kind, and the author accepts no liability for any loss or damage arising from its use. Data remains the property of the providers listed under Data Attribution.
>
> ⚠️ **免責事項: 本リポジトリは研究記録であり、予報ではありません**
>
> 本リポジトリは個人の研究および開発の記録です。地震の予知・予測・予報・警報その他の運用情報ではなく、いかなる警報も発信しません。記載の数値は公開カタログを用いた事後的な研究指標であり、探索段階のもので、誤りを含む可能性があり、実運用に向けた検証は行っていません。安全確保・避難・事業判断その他の防災上の判断に、本リポジトリの内容を用いないでください。日本の地震・火山の公式情報は気象庁（https://www.jma.go.jp/）および各自治体の発表をご確認ください。本リポジトリの内容は現状のまま無保証で提供され、利用により生じたいかなる損害についても作者は責任を負いません。データの権利は Data Attribution 節に記載の各提供元に帰属します。

![Live Map](docs/screenshot.png)

</details>

## 1. Where it stands / いまの到達点

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/img/skill_gauge_dark.png">
  <img alt="Gauge from 0.5 (coin toss) to 1.0: now 0.778, goal 0.90" src="docs/img/skill_gauge_light.png">
</picture>

- **0.778** on the honest axis (every quiet-looking day counted, including days close to other large shocks);
  0.787474 on the main axis, on which each research step is judged.
- **Goal 0.90**: a line nobody has reached yet for first mainshocks. Distance from now: 0.022 to 0.80, 0.122 to 0.90.
- 0.5 means no better than a coin toss; the starting point "quakes happen where they happened before" gives 0.753.

いまは 0.778（正直軸）、目標は 0.90 です。

## 2. What the map looks like / 地図で見る

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/img/activity_map_dark.gif">
  <img alt="Animated world map 2019-2024: blue cells by past M5+ activity, orange dots where first M6+ mainshocks struck" src="docs/img/activity_map_light.gif">
</picture>

Each frame is one month, 2019-2024. Blue cells are the 1-degree cells the research watches (cells with at least two
M5+ shocks in 1970-1984), shaded by **a simple activity-based score drawn here for illustration only** -- the number of
M5+ shocks in the cell in the previous 10 years, from the USGS ComCat catalogue (public domain). It is *not* the
research model. Orange dots are first (isolated) M6+ mainshocks of that month; faded dots are from the two months
before. Many land in busy cells, but many also land in pale cells or outside them -- that is what makes the problem
hard.

1 コマ = 1 か月。青は過去 10 年の M5 以上の回数による単純な活動度（説明用、研究モデルではありません）、橙は一発目の M6 以上の本震です。

## 3. How it is checked fairly / 公正さの確かめ方

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/img/fair_test_dark.png">
  <img alt="Four steps: learn from the past, seal the predictions, wait, score" src="docs/img/fair_test_light.png">
</picture>

Rules and predictions are written down and fingerprinted (hashed) **before** the answer exists, and the final
scores come from periods the models never saw. Every result is recorded, including the ones that did not help.

答えが出る前にルールと予測を封印し、まだ見ていない期間で採点します。

## 4. What was tried and did not help / 効かなかったもの

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/img/tested_sources_dark.png">
  <img alt="Effect size against coverage for 70 non-earthquake data sources; none reaches the zone worth a full test" src="docs/img/tested_sources_light.png">
</picture>

Satellites, the ionosphere, ocean height and temperature, gravity, gas, the atmosphere and more were each tested for
a signal before first mainshocks. None showed one big enough to be worth a full test at the sizes measured.
A "no" is a result too: it tells the next researcher where the hint is *not* at this size, and the search continues
with new data and new methods.

衛星・電離圏・海洋・重力・ガスなど 70 種類を試し、いまの規模ではどれも十分な信号を示していません（「効かない」も結果です）。

## 5. Read this before quoting a number / 数字を引用する前に

- **Scope.** The 2,280 watched cells contain 0.781 of the world's first M6+ mainshocks of 1990-2024
  (2,899 of 3,710); the other 811 fall outside them. Cells are 1 degree wide and days are scored in 3-day steps.
- **Real-time catalogue.** Built only from events as they were published within a day, the model reads about
  0.777 (honest) / 0.7867 (main) instead of 0.778 / 0.787474.
- **Old 0.90+ numbers.** **Note on the 0.90-0.92 figures in older entries (added 2026-11-19).** The AUCs of about 0.90-0.92 in earlier updates (mostly 55-116, e.g. 0.907265, 0.9207) are *pooled* figures. Most of their skill comes from aftershock positives, so they do not measure skill at forecasting sudden (isolated) mainshocks. Since update 189 the main yardstick is the SUDDEN-ALL axis, where the current working series reads **0.778** on the honest axis (dropped rows counted as negatives) and 0.787474 on the main axis, on which verdicts are read. The goal of 0.90 has not been reached. The older entries are kept unedited.

## More / 詳しく

- [docs/RESEARCH.md](docs/RESEARCH.md) -- the full previous README: research figures, definitions, the live
  dashboard, data sources, pipelines, scripts and database details
- [RESEARCH-LOG.md](RESEARCH-LOG.md) -- the research narrative and every numbered update
- [docs/update-digest.md](docs/update-digest.md) -- one short paragraph per update
- [docs/DATA-COMPLETENESS-LOG.md](docs/DATA-COMPLETENESS-LOG.md), [docs/history-phases.md](docs/history-phases.md),
  [docs/history-infra.md](docs/history-infra.md) -- older records
- Research figures: [where the sudden axis stands](research/sudden_axis/fig1_where_we_stand.png),
  [observation systems tested](research/sudden_axis/fig2_observation_systems.png)
  (tables [stand.csv](research/sudden_axis/stand.csv), [pilots.csv](research/sudden_axis/pilots.csv))
- Data: Hugging Face Dataset [yasumorishima/japan-geohazard](https://huggingface.co/datasets/yasumorishima/japan-geohazard)
- The pictures on this page are drawn by [scripts/make_readme_visuals.py](scripts/make_readme_visuals.py)

### Also in this repository: a live dashboard / リアルタイム監視ダッシュボード

![Live Map](docs/screenshot.png)

A Raspberry Pi 5 collects earthquakes, volcanoes, weather, geomagnetism, sea temperature, the ionosphere and crustal
deformation from public APIs and shows them on one map. Details: [docs/RESEARCH.md](docs/RESEARCH.md).

## Data Attribution

<details><summary>Data providers, licences and usage notes / データの帰属</summary>


- Earthquake data: USGS, P2P地震情報, 気象庁
- Focal mechanisms: Global CMT Project (Ekström et al., 2012)
- AMeDAS / Volcano: 気象庁
- Geomagnetic: NOAA SWPC, GFZ Potsdam, WDC Kyoto (Kakioka Observatory)
- SST: NASA JPL MUR SST v4.1 via NOAA ERDDAP
- Ionosphere TEC: CODE (University of Bern), Nagoya University ISEE GNSS-TEC
- Land Surface Temperature: NASA MODIS MOD11A1 via LAADS DAAC
- GEONET: 国土地理院 (Geospatial Information Authority of Japan)
- Cosmic rays: NMDB (Neutron Monitor Database, nmdb.eu), operated by 9 NMDB stations (IRKT/OULU/PSNM/APTY/JUNG/ATHN/ROME/BKSN/AATB)
- Animal tracking: Movebank (movebank.org), Max Planck Institute of Animal Behavior
- Lightning: Blitzortung.org community lightning network, University of Bonn sferics archive, NASA WWLLN (Univ. of Washington) via GHRC DAAC, NASA ISS LIS via GHRC DAAC
- Satellite EM: CSES-Limadou (ASI/SSDC), INTERMAGNET (BGS Edinburgh GIN)
- Outgoing longwave radiation: NOAA Climate Data Record (CDR) OLR Daily
- Earth orientation: IERS (International Earth Rotation and Reference Systems Service)
- Solar wind: NASA OMNIWeb (SPDF/GSFC), ACE/DSCOVR/Wind spacecraft
- Gravity: NASA/DLR GRACE/GRACE-FO, JPL Mascon RL06.3v04 (PO.DAAC)
- Atmospheric SO2: NASA OMI OMSO2e Level 3 (GES DISC)
- Soil moisture: NASA SMAP L3 (NSIDC) via AppEEARS
- Tide gauge: University of Hawaii Sea Level Center (UHSLC) Research Quality
- Ocean color: NASA MODIS Aqua Level 3 chlorophyll-a (OB.DAAC)
- Cloud fraction: NASA MODIS Terra MOD08_D3 (LAADS DAAC)
- Nighttime light: VIIRS Day/Night Band (EOG, Colorado School of Mines / LAADS DAAC)
- InSAR: ESA Sentinel-1 via COMET LiCSAR (NERC/JASMIN)
- Ocean bottom pressure (DART): NOAA National Data Buoy Center (NDBC), public domain
- Sea level monitoring: Flanders Marine Institute (VLIZ); Intergovernmental Oceanographic Commission (IOC). Sea level station monitoring facility. DOI: [10.14284/482](https://doi.org/10.14284/482). **Commercial use prohibited.**
- Seafloor pressure (S-net): National Research Institute for Earth Science and Disaster Resilience (NIED). NIED Hi-net, DOI: [10.17598/NIED.0003](https://doi.org/10.17598/NIED.0003). **Citation, acknowledgment, and reprint submission required. Redistribution prohibited.** See [Hi-net terms](https://www.hinet.bosai.go.jp/about_data/?LANG=en)

## Data Usage Notes

Some data sources have specific usage requirements beyond standard academic citation:

| Source | License | Requirement |
|---|---|---|
| **NIED Hi-net/S-net** | Custom (strict) | Acknowledge NIED + all data-providing institutions. Send reprints to NIED (Tsukuba). Cite DOI: [10.17598/NIED.0003](https://doi.org/10.17598/NIED.0003). Cite Okada et al. (2004) doi:10.1186/BF03353076. **Redistribution prohibited. Non-compliance may result in service termination.** |
| **INTERMAGNET** | CC BY-NC 4.0 | Acknowledge: *"The results presented in this paper rely on data collected at magnetic observatories. We thank the national institutes that support them and INTERMAGNET for promoting high standards of magnetic observatory practice."* Send citations to INTERMAGNET Secretary. **Non-commercial only.** |
| **NMDB** | Non-commercial | Acknowledge: *"We acknowledge the NMDB database (www.nmdb.eu), founded under the European Union's FP7 programme (contract no. 213007) for providing data."* + per-station acknowledgments (see nmdb.eu/station). **Non-commercial only.** |
| **Global CMT** | Citation required | Cite: Ekström, G., M. Nettles, and A.M. Dziewoński (2012) Phys. Earth Planet. Inter. 200-201:1-9, doi:[10.1016/j.pepi.2012.04.002](https://doi.org/10.1016/j.pepi.2012.04.002) |
| **GFZ Kp index** | CC BY 4.0 | Cite GFZ as data source. DOI: [10.5880/Kp.0001](https://doi.org/10.5880/Kp.0001). Ref: Matzka et al. (2021) doi:[10.1029/2020SW002641](https://doi.org/10.1029/2020SW002641) |
| **Kakioka Observatory** | JMA terms | DOI assigned per dataset (see kakioka-jma.go.jp). Source: JMA. |
| **IOC Sea Level** | Non-commercial | Cite VLIZ/IOC with DOI: [10.14284/482](https://doi.org/10.14284/482). **Commercial use prohibited.** |
| **COMET LiCSAR** | Copernicus terms | Acknowledge: *"LiCSAR contains modified Copernicus Sentinel data [year] analysed by COMET. LiCSAR uses JASMIN."* Cite Lazecký et al. (2020) Remote Sensing. |
| **JMA (earthquake/AMeDAS/volcano)** | PDL1.0 (≈CC BY 4.0) | Source: Japan Meteorological Agency website. Meteorological Service Act restrictions apply to forecast services. |
| **GSI GEONET** | PDL1.0 | Source: GSI website (url). |
| **P2P地震情報** | CC BY 4.0 | Attribute 気象庁 for earthquake data (pre-2021/4/4). Commercial use OK. |
| **NOAA (DART/SWPC/NDBC/ERDDAP)** | Public domain | Do not imply NOAA endorsement. |
| **NASA (Earthdata sources)** | Open data | Cite specific datasets per NASA data policy. |
| **Nagoya Univ. ISEE GNSS-TEC** | ©Nagoya Univ. | Cite Shinbori et al. (2022) doi:[10.1029/2021JA029687](https://doi.org/10.1029/2021JA029687). Acknowledge IUGONET + NICT Science Cloud. List GNSS data providers. |
| **CODE (Univ. Bern) TEC** | Citation required | Cite Dach et al. (2024) DOI: [10.48350/197025](https://doi.org/10.48350/197025) |
| **Movebank** | Per-study license | Follow per-study license. Contact data owner for non-CC0 data. |
| **UHSLC** | ©UHSLC | Standard academic citation. SA stations require SANHO permission. |

</details>

## Related

Part of the [Realtime Open Data](https://github.com/yasumorishima/realtime-open-data) project collection.

## License

MIT

## Related (private)

- Forecasting research probe & analysis tooling: <https://github.com/yasumorishima/geohazard-research-private> (private)
