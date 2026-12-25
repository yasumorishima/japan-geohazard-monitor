# Japan Geohazard Monitor

**Can Japan's *first* earthquakes be told apart before they happen?**
This repository tests that question in the open: how well the first M5+ mainshocks in and around Japan -- shocks with
nothing as large before them nearby (isolated mainshocks, not aftershocks) -- can be ranked above quiet days in advance.
It is research, not a warning service.

**日本の「一発目」の地震（それより大きな地震が前に近くで起きていない M5 以上の本震）を、日本のデータで、起きる前にどれだけ見分けられるかを検証している研究記録です。予報・警報ではありません。**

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

</details>

## 1. Where it stands / いまの到達点

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/img/skill_gauge_dark.png">
  <img alt="Gauge from 0.5 (coin toss) to 1.0: now 0.781, goal 0.90" src="docs/img/skill_gauge_light.png">
</picture>

The score is the chance that a day shortly before a first mainshock is ranked above a quiet day
(0.5 = coin toss, 1.0 = always right).

- **0.781** on 2003-2024: every quiet day counted, tested year by year with a model that uses only the Japan
  Meteorological Agency (JMA) catalogue and only the years before each test.
- **0.790** (95% interval 0.746 to 0.829) on 2025-2026, two years that played no part in building the model. It rests on
  133 first mainshocks and JMA's provisional daily lists, so it says "the score holds", not "the score rose".
- A map of where quakes happened before gives 0.759 on its own (1998-2024).
- **What changed since the first Japan figure (0.776 on 1998-2024):** small earthquakes were added -- where they gather,
  and how active they were lately. On the same years, 2003-2024, that is 0.777 before and 0.781 after.
- **What works and what does not yet:** most of the score comes from knowing *where*. *When* is only slightly better than
  chance: within one cell, before its first mainshock, the model scores 0.55 (0.50 = coin toss).
- **A shorter question, the next 24 hours:** bursts of very small earthquakes help there, but only where foreshocks
  come first. 56% of first M5+ mainshocks (2006-2024) had no M3+ within 50 km in the ten days before, and there it
  caught none. Below M3, small earthquakes very close by are about twice as frequent as usual in the last day before
  shallow ones among them, but too rarely to forecast with. This is research, not a warning service; warnings come from JMA.
- **Goal 0.90**: not reached yet. Distance from 0.781: 0.019 to 0.80, 0.119 to 0.90.

いまは 0.781（正直軸、2003〜2024 年）、モデル作りに一切使っていない 2025〜2026 年でも 0.790 で、目標は 0.90 です。「どこで」は見え始めていますが、「いつ」は偶然よりわずかに良い程度（0.55）です。「次の 24 時間」という短い問いでは、ごく小さな地震の群れが手がかりになりますが、効くのは前震がある場合だけです。M5 以上の一発目の 56%（2006〜2024 年）は、直前 10 日・50 km 以内に M3 以上がなく、そこでは一つも捉えられていません。ただし、そのうち浅い地震では、直前 1 日にすぐ近くで M3 未満の小さな地震が普段の 2 倍ほど多いことが分かりました（起きる回数が少なく、予測にはまだ使えません）。研究であり、警報ではありません（警報は気象庁の発表をご覧ください）。

*Since 2026-12-21 the research looks at Japan with Japanese data. Before that it used a world stage (first M6+
mainshocks, 0.778). The two stages differ in area, magnitude and catalogue, so their scores cannot be compared.*
/ 2026-12-21 から日本に絞りました。以前の世界の数字（0.778）とは比べられません。

## Japan's earthquakes in 3D / 日本の地震を立体で見る

[![Rotating 3D view of 43,880 M4+ earthquakes under Japan, 1983-2024; orange dots are first M5+ mainshocks](docs/img/quakes_3d.gif)](https://yasumorishima.github.io/japan-geohazard-monitor/3d/)

**▶ [Turn it yourself / 自分で回して見る](https://yasumorishima.github.io/japan-geohazard-monitor/3d/)** (works in the browser: cross-sections, year-by-year playback, first mainshocks only / 断面・年ごとの再生・「一発目」だけの表示ができます)

**Or move the map right here / ここでそのまま動かせる地図** (drag, zoom, press a mark / ドラッグで移動、＋−で拡大、印を押すと日付・大きさ・深さ)

<!-- MAP_START -->

```geojson
{"type":"FeatureCollection","features":[
{"type":"Feature","properties":{"date":"1983-02-27","M":6.0,"depth km":72,"marker-color":"#1d7f87","marker-size":"small"},"geometry":{"type":"Point","coordinates":[140.16,35.94]}},
{"type":"Feature","properties":{"date":"1983-04-30","M":6.4,"depth km":76,"marker-color":"#1d7f87","marker-size":"small"},"geometry":{"type":"Point","coordinates":[144.03,41.49]}},
{"type":"Feature","properties":{"date":"1983-05-26","M":7.7,"depth km":14,"marker-color":"#ff7350","marker-size":"large"},"geometry":{"type":"Point","coordinates":[139.08,40.36]}},
{"type":"Feature","properties":{"date":"1983-06-21","M":6.2,"depth km":60,"marker-color":"#f2b134","marker-size":"small"},"geometry":{"type":"Point","coordinates":[148.75,44.64]}},
{"type":"Feature","properties":{"date":"1983-06-21","M":7.1,"depth km":6,"marker-color":"#ff7350","marker-size":"large"},"geometry":{"type":"Point","coordinates":[139.0,41.26]}},
{"type":"Feature","properties":{"date":"1983-06-24","M":6.3,"depth km":55,"marker-color":"#f2b134","marker-size":"small"},"geometry":{"type":"Point","coordinates":[122.67,23.95]}},
{"type":"Feature","properties":{"date":"1983-08-08","M":6.0,"depth km":22,"marker-color":"#ff7350","marker-size":"small"},"geometry":{"type":"Point","coordinates":[139.02,35.52]}},
{"type":"Feature","properties":{"date":"1983-08-26","M":6.6,"depth km":116,"marker-color":"#1d7f87","marker-size":"medium"},"geometry":{"type":"Point","coordinates":[131.61,33.55]}},
{"type":"Feature","properties":{"date":"1983-09-22","M":6.4,"depth km":48,"marker-color":"#f2b134","marker-size":"small"},"geometry":{"type":"Point","coordinates":[122.34,23.68]}},
{"type":"Feature","properties":{"date":"1983-10-31","M":6.2,"depth km":15,"marker-color":"#ff7350","marker-size":"small"},"geometry":{"type":"Point","coordinates":[133.93,35.42]}},
{"type":"Feature","properties":{"date":"1984-01-01","M":7.0,"depth km":388,"marker-color":"#1d7f87","marker-size":"large"},"geometry":{"type":"Point","coordinates":[136.84,33.62]}},
{"type":"Feature","properties":{"date":"1984-03-06","M":7.6,"depth km":452,"marker-color":"#1d7f87","marker-size":"large"},"geometry":{"type":"Point","coordinates":[139.2,29.35]}},
{"type":"Feature","properties":{"date":"1984-03-24","M":6.8,"depth km":40,"marker-color":"#f2b134","marker-size":"medium"},"geometry":{"type":"Point","coordinates":[148.9,44.38]}},
{"type":"Feature","properties":{"date":"1984-04-24","M":6.2,"depth km":407,"marker-color":"#1d7f87","marker-size":"small"},"geometry":{"type":"Point","coordinates":[138.84,30.87]}},
{"type":"Feature","properties":{"date":"1984-05-27","M":6.1,"depth km":1,"marker-color":"#ff7350","marker-size":"small"},"geometry":{"type":"Point","coordinates":[128.59,28.73]}},
{"type":"Feature","properties":{"date":"1984-08-07","M":7.1,"depth km":33,"marker-color":"#f2b134","marker-size":"large"},"geometry":{"type":"Point","coordinates":[132.16,32.39]}},
{"type":"Feature","properties":{"date":"1984-09-14","M":6.8,"depth km":2,"marker-color":"#ff7350","marker-size":"medium"},"geometry":{"type":"Point","coordinates":[137.55,35.83]}},
{"type":"Feature","properties":{"date":"1984-09-19","M":6.6,"depth km":13,"marker-color":"#ff7350","marker-size":"medium"},"geometry":{"type":"Point","coordinates":[141.55,34.05]}},
{"type":"Feature","properties":{"date":"1984-12-03","M":6.3,"depth km":50,"marker-color":"#f2b134","marker-size":"small"},"geometry":{"type":"Point","coordinates":[148.19,43.92]}},
{"type":"Feature","properties":{"date":"1985-03-27","M":6.2,"depth km":16,"marker-color":"#ff7350","marker-size":"small"},"geometry":{"type":"Point","coordinates":[146.7,43.98]}},
{"type":"Feature","properties":{"date":"1985-03-29","M":6.4,"depth km":16,"marker-color":"#ff7350","marker-size":"small"},"geometry":{"type":"Point","coordinates":[140.58,40.29]}},
{"type":"Feature","properties":{"date":"1985-04-04","M":6.4,"depth km":46,"marker-color":"#f2b134","marker-size":"small"},"geometry":{"type":"Point","coordinates":[139.89,28.26]}},
{"type":"Feature","properties":{"date":"1985-05-13","M":6.0,"depth km":4,"marker-color":"#ff7350","marker-size":"small"},"geometry":{"type":"Point","coordinates":[132.58,33.0]}},
{"type":"Feature","properties":{"date":"1985-08-12","M":6.4,"depth km":5,"marker-color":"#ff7350","marker-size":"small"},"geometry":{"type":"Point","coordinates":[141.89,37.7]}},
{"type":"Feature","properties":{"date":"1985-09-10","M":6.2,"depth km":51,"marker-color":"#f2b134","marker-size":"small"},"geometry":{"type":"Point","coordinates":[140.22,27.17]}},
{"type":"Feature","properties":{"date":"1985-10-04","M":6.0,"depth km":8,"marker-color":"#ff7350","marker-size":"small"},"geometry":{"type":"Point","coordinates":[140.15,35.87]}},
{"type":"Feature","properties":{"date":"1986-02-04","M":6.6,"depth km":541,"marker-color":"#1d7f87","marker-size":"medium"},"geometry":{"type":"Point","coordinates":[139.95,27.91]}},
{"type":"Feature","properties":{"date":"1986-02-12","M":6.1,"depth km":4,"marker-color":"#ff7350","marker-size":"small"},"geometry":{"type":"Point","coordinates":[141.08,36.42]}},
{"type":"Feature","properties":{"date":"1986-03-02","M":6.0,"depth km":3,"marker-color":"#ff7350","marker-size":"small"},"geometry":{"type":"Point","coordinates":[142.31,38.47]}},
{"type":"Feature","properties":{"date":"1986-03-24","M":6.1,"depth km":2,"marker-color":"#ff7350","marker-size":"small"},"geometry":{"type":"Point","coordinates":[130.26,28.51]}},
{"type":"Feature","properties":{"date":"1986-04-16","M":6.2,"depth km":0,"marker-color":"#ff7350","marker-size":"small"},"geometry":{"type":"Point","coordinates":[147.51,43.6]}},
{"type":"Feature","properties":{"date":"1986-05-11","M":6.6,"depth km":206,"marker-color":"#1d7f87","marker-size":"medium"},"geometry":{"type":"Point","coordinates":[125.36,26.66]}},
{"type":"Feature","properties":{"date":"1986-06-24","M":6.4,"depth km":7,"marker-color":"#ff7350","marker-size":"small"},"geometry":{"type":"Point","coordinates":[140.71,34.83]}},
{"type":"Feature","properties":{"date":"1986-07-26","M":6.5,"depth km":37,"marker-color":"#f2b134","marker-size":"medium"},"geometry":{"type":"Point","coordinates":[126.01,26.32]}},
{"type":"Feature","properties":{"date":"1986-11-22","M":6.0,"depth km":2,"marker-color":"#ff7350","marker-size":"small"},"geometry":{"type":"Point","coordinates":[139.52,34.55]}},
{"type":"Feature","properties":{"date":"1987-01-09","M":6.6,"depth km":7,"marker-color":"#ff7350","marker-size":"medium"},"geometry":{"type":"Point","coordinates":[141.77,39.84]}},
{"type":"Feature","properties":{"date":"1987-01-14","M":6.6,"depth km":12,"marker-color":"#ff7350","marker-size":"medium"},"geometry":{"type":"Point","coordinates":[142.92,42.54]}},
{"type":"Feature","properties":{"date":"1987-02-06","M":6.4,"depth km":3,"marker-color":"#ff7350","marker-size":"small"},"geometry":{"type":"Point","coordinates":[141.93,36.94]}},
{"type":"Feature","properties":{"date":"1987-02-06","M":6.7,"depth km":35,"marker-color":"#f2b134","marker-size":"medium"},"geometry":{"type":"Point","coordinates":[141.89,36.96]}},
{"type":"Feature","properties":{"date":"1987-03-18","M":6.6,"depth km":5,"marker-color":"#ff7350","marker-size":"medium"},"geometry":{"type":"Point","coordinates":[132.06,31.98]}},
{"type":"Feature","properties":{"date":"1987-05-07","M":7.0,"depth km":46,"marker-color":"#f2b134","marker-size":"large"},"geometry":{"type":"Point","coordinates":[139.93,46.58]}},
{"type":"Feature","properties":{"date":"1987-12-12","M":6.4,"depth km":20,"marker-color":"#ff7350","marker-size":"small"},"geometry":{"type":"Point","coordinates":[140.66,29.68]}},
{"type":"Feature","properties":{"date":"1987-12-15","M":6.3,"depth km":143,"marker-color":"#1d7f87","marker-size":"small"},"geometry":{"type":"Point","coordinates":[143.89,24.0]}},
{"type":"Feature","properties":{"date":"1987-12-17","M":6.7,"depth km":6,"marker-color":"#ff7350","marker-size":"medium"},"geometry":{"type":"Point","coordinates":[140.49,35.38]}},
{"type":"Feature","properties":{"date":"1988-01-02","M":6.1,"depth km":17,"marker-color":"#ff7350","marker-size":"small"},"geometry":{"type":"Point","coordinates":[142.49,43.23]}},
{"type":"Feature","properties":{"date":"1988-05-07","M":6.1,"depth km":9,"marker-color":"#ff7350","marker-size":"small"},"geometry":{"type":"Point","coordinates":[143.86,42.49]}},
{"type":"Feature","properties":{"date":"1988-07-07","M":6.2,"depth km":6,"marker-color":"#ff7350","marker-size":"small"},"geometry":{"type":"Point","coordinates":[144.46,41.74]}},
{"type":"Feature","properties":{"date":"1988-09-07","M":6.4,"depth km":51,"marker-color":"#f2b134","marker-size":"small"},"geometry":{"type":"Point","coordinates":[137.78,30.28]}},
{"type":"Feature","properties":{"date":"1989-04-27","M":6.5,"depth km":86,"marker-color":"#1d7f87","marker-size":"medium"},"geometry":{"type":"Point","coordinates":[141.17,30.63]}},
{"type":"Feature","properties":{"date":"1989-06-17","M":6.6,"depth km":39,"marker-color":"#f2b134","marker-size":"medium"},"geometry":{"type":"Point","coordinates":[138.34,31.89]}},
{"type":"Feature","properties":{"date":"1989-08-22","M":6.0,"depth km":5,"marker-color":"#ff7350","marker-size":"small"},"geometry":{"type":"Point","coordinates":[122.2,24.35]}},
{"type":"Feature","properties":{"date":"1989-10-27","M":6.2,"depth km":9,"marker-color":"#ff7350","marker-size":"small"},"geometry":{"type":"Point","coordinates":[143.83,39.77]}},
{"type":"Feature","properties":{"date":"1989-10-29","M":6.5,"depth km":0,"marker-color":"#ff7350","marker-size":"medium"},"geometry":{"type":"Point","coordinates":[143.75,39.52]}},
{"type":"Feature","properties":{"date":"1989-11-02","M":7.1,"depth km":0,"marker-color":"#ff7350","marker-size":"large"},"geometry":{"type":"Point","coordinates":[143.05,39.86]}},
{"type":"Feature","properties":{"date":"1990-02-20","M":6.5,"depth km":1,"marker-color":"#ff7350","marker-size":"medium"},"geometry":{"type":"Point","coordinates":[139.23,34.76]}},
{"type":"Feature","properties":{"date":"1990-04-01","M":6.0,"depth km":19,"marker-color":"#ff7350","marker-size":"small"},"geometry":{"type":"Point","coordinates":[147.11,42.76]}},
{"type":"Feature","properties":{"date":"1990-04-12","M":6.1,"depth km":37,"marker-color":"#f2b134","marker-size":"small"},"geometry":{"type":"Point","coordinates":[135.64,35.52]}},
{"type":"Feature","properties":{"date":"1990-05-11","M":6.2,"depth km":596,"marker-color":"#1d7f87","marker-size":"small"},"geometry":{"type":"Point","coordinates":[131.03,41.99]}},
{"type":"Feature","properties":{"date":"1990-06-16","M":6.1,"depth km":14,"marker-color":"#ff7350","marker-size":"small"},"geometry":{"type":"Point","coordinates":[127.89,28.0]}},
{"type":"Feature","properties":{"date":"1990-07-17","M":6.1,"depth km":47,"marker-color":"#f2b134","marker-size":"small"},"geometry":{"type":"Point","coordinates":[122.18,24.17]}},
{"type":"Feature","properties":{"date":"1990-08-05","M":6.2,"depth km":53,"marker-color":"#f2b134","marker-size":"small"},"geometry":{"type":"Point","coordinates":[138.0,29.46]}},
{"type":"Feature","properties":{"date":"1990-09-24","M":6.6,"depth km":60,"marker-color":"#f2b134","marker-size":"medium"},"geometry":{"type":"Point","coordinates":[138.63,33.11]}},
{"type":"Feature","properties":{"date":"1990-10-01","M":6.1,"depth km":45,"marker-color":"#f2b134","marker-size":"small"},"geometry":{"type":"Point","coordinates":[125.32,24.19]}},
{"type":"Feature","properties":{"date":"1990-11-13","M":6.1,"depth km":3,"marker-color":"#ff7350","marker-size":"small"},"geometry":{"type":"Point","coordinates":[138.95,46.09]}},
{"type":"Feature","properties":{"date":"1991-05-03","M":6.6,"depth km":46,"marker-color":"#f2b134","marker-size":"medium"},"geometry":{"type":"Point","coordinates":[140.0,27.99]}},
{"type":"Feature","properties":{"date":"1991-05-07","M":6.0,"depth km":2,"marker-color":"#ff7350","marker-size":"small"},"geometry":{"type":"Point","coordinates":[144.97,39.38]}},
{"type":"Feature","properties":{"date":"1991-09-03","M":6.3,"depth km":3,"marker-color":"#ff7350","marker-size":"small"},"geometry":{"type":"Point","coordinates":[138.83,33.68]}},
{"type":"Feature","properties":{"date":"1991-10-28","M":6.0,"depth km":2,"marker-color":"#ff7350","marker-size":"small"},"geometry":{"type":"Point","coordinates":[131.17,33.92]}},
{"type":"Feature","properties":{"date":"1991-11-12","M":6.3,"depth km":8,"marker-color":"#ff7350","marker-size":"small"},"geometry":{"type":"Point","coordinates":[143.09,25.28]}},
{"type":"Feature","properties":{"date":"1991-11-27","M":6.3,"depth km":6,"marker-color":"#ff7350","marker-size":"small"},"geometry":{"type":"Point","coordinates":[142.66,42.0]}},
{"type":"Feature","properties":{"date":"1992-04-20","M":6.0,"depth km":56,"marker-color":"#f2b134","marker-size":"small"},"geometry":{"type":"Point","coordinates":[121.33,23.69]}},
{"type":"Feature","properties":{"date":"1992-06-16","M":6.1,"depth km":35,"marker-color":"#f2b134","marker-size":"small"},"geometry":{"type":"Point","coordinates":[142.41,45.45]}},
{"type":"Feature","properties":{"date":"1992-07-12","M":6.3,"depth km":64,"marker-color":"#f2b134","marker-size":"small"},"geometry":{"type":"Point","coordinates":[142.03,41.47]}},
{"type":"Feature","properties":{"date":"1992-07-16","M":6.1,"depth km":0,"marker-color":"#ff7350","marker-size":"small"},"geometry":{"type":"Point","coordinates":[143.56,39.36]}},
{"type":"Feature","properties":{"date":"1992-07-18","M":6.9,"depth km":0,"marker-color":"#ff7350","marker-size":"medium"},"geometry":{"type":"Point","coordinates":[143.67,39.38]}},
{"type":"Feature","properties":{"date":"1992-07-25","M":6.0,"depth km":0,"marker-color":"#ff7350","marker-size":"small"},"geometry":{"type":"Point","coordinates":[143.38,38.66]}},
{"type":"Feature","properties":{"date":"1992-08-12","M":6.1,"depth km":50,"marker-color":"#f2b134","marker-size":"small"},"geometry":{"type":"Point","coordinates":[142.13,32.59]}},
{"type":"Feature","properties":{"date":"1992-08-24","M":6.1,"depth km":12,"marker-color":"#ff7350","marker-size":"small"},"geometry":{"type":"Point","coordinates":[140.78,41.94]}},
{"type":"Feature","properties":{"date":"1992-09-28","M":6.0,"depth km":6,"marker-color":"#ff7350","marker-size":"small"},"geometry":{"type":"Point","coordinates":[122.46,24.06]}},
{"type":"Feature","properties":{"date":"1992-10-30","M":6.7,"depth km":41,"marker-color":"#f2b134","marker-size":"medium"},"geometry":{"type":"Point","coordinates":[139.46,29.98]}},
{"type":"Feature","properties":{"date":"1992-12-07","M":6.1,"depth km":34,"marker-color":"#f2b134","marker-size":"small"},"geometry":{"type":"Point","coordinates":[147.14,43.62]}},
{"type":"Feature","properties":{"date":"1993-01-15","M":7.5,"depth km":10,"marker-color":"#ff7350","marker-size":"large"},"geometry":{"type":"Point","coordinates":[144.35,42.92]}},
{"type":"Feature","properties":{"date":"1993-01-19","M":6.6,"depth km":49,"marker-color":"#f2b134","marker-size":"medium"},"geometry":{"type":"Point","coordinates":[133.86,38.63]}},
{"type":"Feature","properties":{"date":"1993-02-07","M":6.6,"depth km":2,"marker-color":"#ff7350","marker-size":"medium"},"geometry":{"type":"Point","coordinates":[137.29,37.66]}},
{"type":"Feature","properties":{"date":"1993-07-12","M":7.8,"depth km":4,"marker-color":"#ff7350","marker-size":"large"},"geometry":{"type":"Point","coordinates":[139.18,42.79]}},
{"type":"Feature","properties":{"date":"1993-08-07","M":6.3,"depth km":160,"marker-color":"#1d7f87","marker-size":"small"},"geometry":{"type":"Point","coordinates":[125.77,26.48]}},
{"type":"Feature","properties":{"date":"1993-08-08","M":6.3,"depth km":2,"marker-color":"#ff7350","marker-size":"small"},"geometry":{"type":"Point","coordinates":[139.88,41.96]}},
{"type":"Feature","properties":{"date":"1993-10-12","M":6.9,"depth km":39,"marker-color":"#f2b134","marker-size":"medium"},"geometry":{"type":"Point","coordinates":[138.24,32.03]}},
{"type":"Feature","properties":{"date":"1994-04-08","M":6.5,"depth km":0,"marker-color":"#ff7350","marker-size":"medium"},"geometry":{"type":"Point","coordinates":[143.96,40.57]}},
{"type":"Feature","properties":{"date":"1994-04-11","M":6.2,"depth km":60,"marker-color":"#f2b134","marker-size":"small"},"geometry":{"type":"Point","coordinates":[126.95,23.62]}},
{"type":"Feature","properties":{"date":"1994-04-30","M":6.0,"depth km":48,"marker-color":"#f2b134","marker-size":"small"},"geometry":{"type":"Point","coordinates":[131.57,31.29]}},
{"type":"Feature","properties":{"date":"1994-05-23","M":6.1,"depth km":5,"marker-color":"#ff7350","marker-size":"small"},"geometry":{"type":"Point","coordinates":[122.51,24.12]}},
{"type":"Feature","properties":{"date":"1994-05-24","M":6.6,"depth km":38,"marker-color":"#f2b134","marker-size":"medium"},"geometry":{"type":"Point","coordinates":[122.4,23.98]}},
{"type":"Feature","properties":{"date":"1994-06-05","M":6.7,"depth km":27,"marker-color":"#ff7350","marker-size":"medium"},"geometry":{"type":"Point","coordinates":[121.74,24.28]}},
{"type":"Feature","properties":{"date":"1994-07-22","M":7.3,"depth km":55,"marker-color":"#f2b134","marker-size":"large"},"geometry":{"type":"Point","coordinates":[133.55,42.28]}},
{"type":"Feature","properties":{"date":"1994-07-22","M":6.3,"depth km":56,"marker-color":"#f2b134","marker-size":"small"},"geometry":{"type":"Point","coordinates":[132.82,41.29]}},
{"type":"Feature","properties":{"date":"1994-08-14","M":6.0,"depth km":4,"marker-color":"#ff7350","marker-size":"small"},"geometry":{"type":"Point","coordinates":[142.39,38.68]}},
{"type":"Feature","properties":{"date":"1994-08-16","M":6.0,"depth km":22,"marker-color":"#ff7350","marker-size":"small"},"geometry":{"type":"Point","coordinates":[142.6,37.84]}},
{"type":"Feature","properties":{"date":"1994-08-31","M":6.3,"depth km":8,"marker-color":"#ff7350","marker-size":"small"},"geometry":{"type":"Point","coordinates":[146.06,43.5]}},
{"type":"Feature","properties":{"date":"1994-10-04","M":8.2,"depth km":28,"marker-color":"#ff7350","marker-size":"large"},"geometry":{"type":"Point","coordinates":[147.67,43.37]}},
{"type":"Feature","properties":{"date":"1994-12-28","M":7.6,"depth km":0,"marker-color":"#ff7350","marker-size":"large"},"geometry":{"type":"Point","coordinates":[143.74,40.43]}},
{"type":"Feature","properties":{"date":"1995-01-07","M":7.2,"depth km":48,"marker-color":"#f2b134","marker-size":"large"},"geometry":{"type":"Point","coordinates":[142.3,40.23]}},
{"type":"Feature","properties":{"date":"1995-01-10","M":6.2,"depth km":43,"marker-color":"#f2b134","marker-size":"small"},"geometry":{"type":"Point","coordinates":[141.42,35.94]}},
{"type":"Feature","properties":{"date":"1995-01-17","M":7.3,"depth km":16,"marker-color":"#ff7350","marker-size":"large"},"geometry":{"type":"Point","coordinates":[135.04,34.6]}},
{"type":"Feature","properties":{"date":"1995-03-31","M":6.2,"depth km":390,"marker-color":"#1d7f87","marker-size":"small"},"geometry":{"type":"Point","coordinates":[135.39,38.11]}},
{"type":"Feature","properties":{"date":"1995-08-17","M":6.0,"depth km":1,"marker-color":"#ff7350","marker-size":"small"},"geometry":{"type":"Point","coordinates":[128.03,28.46]}},
{"type":"Feature","properties":{"date":"1995-10-18","M":6.9,"depth km":39,"marker-color":"#f2b134","marker-size":"medium"},"geometry":{"type":"Point","coordinates":[130.38,28.03]}},
{"type":"Feature","properties":{"date":"1995-12-01","M":6.0,"depth km":147,"marker-color":"#1d7f87","marker-size":"small"},"geometry":{"type":"Point","coordinates":[145.78,44.15]}},
{"type":"Feature","properties":{"date":"1995-12-30","M":6.1,"depth km":8,"marker-color":"#ff7350","marker-size":"small"},"geometry":{"type":"Point","coordinates":[124.78,25.63]}},
{"type":"Feature","properties":{"date":"1996-02-01","M":6.2,"depth km":198,"marker-color":"#1d7f87","marker-size":"small"},"geometry":{"type":"Point","coordinates":[146.42,44.34]}},
{"type":"Feature","properties":{"date":"1996-02-15","M":6.0,"depth km":177,"marker-color":"#1d7f87","marker-size":"small"},"geometry":{"type":"Point","coordinates":[141.18,29.25]}},
{"type":"Feature","properties":{"date":"1996-02-17","M":6.8,"depth km":58,"marker-color":"#f2b134","marker-size":"medium"},"geometry":{"type":"Point","coordinates":[142.55,37.31]}},
{"type":"Feature","properties":{"date":"1996-03-17","M":6.6,"depth km":471,"marker-color":"#1d7f87","marker-size":"medium"},"geometry":{"type":"Point","coordinates":[139.49,28.89]}},
{"type":"Feature","properties":{"date":"1996-06-26","M":6.1,"depth km":491,"marker-color":"#1d7f87","marker-size":"small"},"geometry":{"type":"Point","coordinates":[140.17,27.67]}},
{"type":"Feature","properties":{"date":"1996-08-11","M":6.1,"depth km":9,"marker-color":"#ff7350","marker-size":"small"},"geometry":{"type":"Point","coordinates":[140.63,38.91]}},
{"type":"Feature","properties":{"date":"1996-09-05","M":6.2,"depth km":13,"marker-color":"#ff7350","marker-size":"small"},"geometry":{"type":"Point","coordinates":[139.94,31.42]}},
{"type":"Feature","properties":{"date":"1996-09-11","M":6.4,"depth km":52,"marker-color":"#f2b134","marker-size":"small"},"geometry":{"type":"Point","coordinates":[141.21,35.64]}},
{"type":"Feature","properties":{"date":"1996-10-18","M":6.4,"depth km":38,"marker-color":"#f2b134","marker-size":"small"},"geometry":{"type":"Point","coordinates":[131.2,30.58]}},
{"type":"Feature","properties":{"date":"1996-10-19","M":6.9,"depth km":34,"marker-color":"#f2b134","marker-size":"medium"},"geometry":{"type":"Point","coordinates":[132.01,31.8]}},
{"type":"Feature","properties":{"date":"1996-11-07","M":6.6,"depth km":38,"marker-color":"#f2b134","marker-size":"medium"},"geometry":{"type":"Point","coordinates":[143.55,28.18]}},
{"type":"Feature","properties":{"date":"1996-11-09","M":6.0,"depth km":0,"marker-color":"#ff7350","marker-size":"small"},"geometry":{"type":"Point","coordinates":[123.42,31.74]}},
{"type":"Feature","properties":{"date":"1996-11-20","M":6.2,"depth km":57,"marker-color":"#f2b134","marker-size":"small"},"geometry":{"type":"Point","coordinates":[141.31,34.36]}},
{"type":"Feature","properties":{"date":"1996-12-22","M":6.4,"depth km":254,"marker-color":"#1d7f87","marker-size":"small"},"geometry":{"type":"Point","coordinates":[139.11,43.11]}},
{"type":"Feature","properties":{"date":"1997-01-18","M":6.2,"depth km":37,"marker-color":"#f2b134","marker-size":"small"},"geometry":{"type":"Point","coordinates":[129.93,28.81]}},
{"type":"Feature","properties":{"date":"1997-03-26","M":6.6,"depth km":12,"marker-color":"#ff7350","marker-size":"medium"},"geometry":{"type":"Point","coordinates":[130.36,31.97]}},
{"type":"Feature","properties":{"date":"1997-05-24","M":6.0,"depth km":23,"marker-color":"#ff7350","marker-size":"small"},"geometry":{"type":"Point","coordinates":[137.49,34.5]}},
{"type":"Feature","properties":{"date":"1997-06-25","M":6.6,"depth km":8,"marker-color":"#ff7350","marker-size":"medium"},"geometry":{"type":"Point","coordinates":[131.67,34.44]}},
{"type":"Feature","properties":{"date":"1997-07-15","M":6.0,"depth km":37,"marker-color":"#f2b134","marker-size":"small"},"geometry":{"type":"Point","coordinates":[146.28,43.12]}},
{"type":"Feature","properties":{"date":"1997-08-13","M":6.2,"depth km":94,"marker-color":"#1d7f87","marker-size":"small"},"geometry":{"type":"Point","coordinates":[125.82,25.19]}},
{"type":"Feature","properties":{"date":"1997-09-30","M":6.3,"depth km":52,"marker-color":"#f2b134","marker-size":"small"},"geometry":{"type":"Point","coordinates":[142.45,31.98]}},
{"type":"Feature","properties":{"date":"1997-11-06","M":6.1,"depth km":37,"marker-color":"#f2b134","marker-size":"small"},"geometry":{"type":"Point","coordinates":[142.63,28.0]}},
{"type":"Feature","properties":{"date":"1997-11-11","M":6.0,"depth km":50,"marker-color":"#f2b134","marker-size":"small"},"geometry":{"type":"Point","coordinates":[141.07,31.3]}},
{"type":"Feature","properties":{"date":"1997-11-15","M":6.1,"depth km":155,"marker-color":"#1d7f87","marker-size":"small"},"geometry":{"type":"Point","coordinates":[145.11,43.67]}},
{"type":"Feature","properties":{"date":"1998-01-01","M":6.5,"depth km":169,"marker-color":"#1d7f87","marker-size":"medium"},"geometry":{"type":"Point","coordinates":[142.8,24.22]}},
{"type":"Feature","properties":{"date":"1998-02-07","M":6.4,"depth km":552,"marker-color":"#1d7f87","marker-size":"small"},"geometry":{"type":"Point","coordinates":[142.09,24.9]}},
{"type":"Feature","properties":{"date":"1998-04-30","M":6.1,"depth km":33,"marker-color":"#f2b134","marker-size":"small"},"geometry":{"type":"Point","coordinates":[142.23,30.83]}},
{"type":"Feature","properties":{"date":"1998-05-31","M":6.4,"depth km":11,"marker-color":"#ff7350","marker-size":"small"},"geometry":{"type":"Point","coordinates":[143.84,39.03]}},
{"type":"Feature","properties":{"date":"1998-08-20","M":7.1,"depth km":467,"marker-color":"#1d7f87","marker-size":"large"},"geometry":{"type":"Point","coordinates":[139.91,28.89]}},
{"type":"Feature","properties":{"date":"1998-09-03","M":6.2,"depth km":8,"marker-color":"#ff7350","marker-size":"small"},"geometry":{"type":"Point","coordinates":[140.9,39.81]}},
{"type":"Feature","properties":{"date":"1998-10-03","M":6.1,"depth km":183,"marker-color":"#1d7f87","marker-size":"small"},"geometry":{"type":"Point","coordinates":[127.54,28.6]}},
{"type":"Feature","properties":{"date":"1998-10-27","M":6.1,"depth km":79,"marker-color":"#1d7f87","marker-size":"small"},"geometry":{"type":"Point","coordinates":[142.01,33.46]}},
{"type":"Feature","properties":{"date":"1999-01-12","M":6.0,"depth km":469,"marker-color":"#1d7f87","marker-size":"small"},"geometry":{"type":"Point","coordinates":[140.7,26.86]}},
{"type":"Feature","properties":{"date":"1999-01-24","M":6.6,"depth km":40,"marker-color":"#f2b134","marker-size":"medium"},"geometry":{"type":"Point","coordinates":[131.3,30.56]}},
{"type":"Feature","properties":{"date":"1999-03-02","M":6.3,"depth km":53,"marker-color":"#f2b134","marker-size":"small"},"geometry":{"type":"Point","coordinates":[142.13,35.68]}},
{"type":"Feature","properties":{"date":"1999-03-24","M":6.1,"depth km":0,"marker-color":"#ff7350","marker-size":"small"},"geometry":{"type":"Point","coordinates":[128.32,29.56]}},
{"type":"Feature","properties":{"date":"1999-04-08","M":7.1,"depth km":633,"marker-color":"#1d7f87","marker-size":"large"},"geometry":{"type":"Point","coordinates":[130.99,43.55]}},
{"type":"Feature","properties":{"date":"1999-05-13","M":6.3,"depth km":106,"marker-color":"#1d7f87","marker-size":"small"},"geometry":{"type":"Point","coordinates":[143.87,42.97]}},
{"type":"Feature","properties":{"date":"1999-07-03","M":6.1,"depth km":449,"marker-color":"#1d7f87","marker-size":"small"},"geometry":{"type":"Point","coordinates":[141.16,26.57]}},
{"type":"Feature","properties":{"date":"1999-11-02","M":6.6,"depth km":91,"marker-color":"#1d7f87","marker-size":"medium"},"geometry":{"type":"Point","coordinates":[121.74,23.45]}},
{"type":"Feature","properties":{"date":"2000-01-28","M":7.0,"depth km":59,"marker-color":"#f2b134","marker-size":"large"},"geometry":{"type":"Point","coordinates":[146.75,43.01]}},
{"type":"Feature","properties":{"date":"2000-06-03","M":6.1,"depth km":48,"marker-color":"#f2b134","marker-size":"small"},"geometry":{"type":"Point","coordinates":[140.74,35.69]}},
{"type":"Feature","properties":{"date":"2000-06-06","M":6.2,"depth km":28,"marker-color":"#ff7350","marker-size":"small"},"geometry":{"type":"Point","coordinates":[131.62,29.35]}},
{"type":"Feature","properties":{"date":"2000-06-07","M":6.2,"depth km":21,"marker-color":"#ff7350","marker-size":"small"},"geometry":{"type":"Point","coordinates":[135.56,36.83]}},
{"type":"Feature","properties":{"date":"2000-06-10","M":6.2,"depth km":527,"marker-color":"#1d7f87","marker-size":"small"},"geometry":{"type":"Point","coordinates":[138.21,30.42]}},
{"type":"Feature","properties":{"date":"2000-07-01","M":6.5,"depth km":16,"marker-color":"#ff7350","marker-size":"medium"},"geometry":{"type":"Point","coordinates":[139.2,34.19]}},
{"type":"Feature","properties":{"date":"2000-07-21","M":6.4,"depth km":49,"marker-color":"#f2b134","marker-size":"small"},"geometry":{"type":"Point","coordinates":[141.12,36.53]}},
{"type":"Feature","properties":{"date":"2000-08-06","M":7.2,"depth km":445,"marker-color":"#1d7f87","marker-size":"large"},"geometry":{"type":"Point","coordinates":[140.09,28.82]}},
{"type":"Feature","properties":{"date":"2000-10-03","M":6.0,"depth km":10,"marker-color":"#ff7350","marker-size":"small"},"geometry":{"type":"Point","coordinates":[143.37,40.17]}},
{"type":"Feature","properties":{"date":"2000-10-06","M":7.3,"depth km":9,"marker-color":"#ff7350","marker-size":"large"},"geometry":{"type":"Point","coordinates":[133.34,35.28]}},
{"type":"Feature","properties":{"date":"2000-10-27","M":6.3,"depth km":413,"marker-color":"#1d7f87","marker-size":"small"},"geometry":{"type":"Point","coordinates":[141.44,26.61]}},
{"type":"Feature","properties":{"date":"2000-11-09","M":6.3,"depth km":24,"marker-color":"#ff7350","marker-size":"small"},"geometry":{"type":"Point","coordinates":[124.21,23.21]}},
{"type":"Feature","properties":{"date":"2000-11-14","M":6.1,"depth km":41,"marker-color":"#f2b134","marker-size":"small"},"geometry":{"type":"Point","coordinates":[144.94,42.43]}},
{"type":"Feature","properties":{"date":"2000-12-22","M":6.1,"depth km":141,"marker-color":"#1d7f87","marker-size":"small"},"geometry":{"type":"Point","coordinates":[147.41,44.46]}},
{"type":"Feature","properties":{"date":"2001-02-08","M":6.0,"depth km":16,"marker-color":"#ff7350","marker-size":"small"},"geometry":{"type":"Point","coordinates":[125.26,24.17]}},
{"type":"Feature","properties":{"date":"2001-02-26","M":6.0,"depth km":416,"marker-color":"#1d7f87","marker-size":"small"},"geometry":{"type":"Point","coordinates":[144.75,46.52]}},
{"type":"Feature","properties":{"date":"2001-03-23","M":6.0,"depth km":0,"marker-color":"#ff7350","marker-size":"small"},"geometry":{"type":"Point","coordinates":[147.94,43.82]}},
{"type":"Feature","properties":{"date":"2001-03-24","M":6.7,"depth km":46,"marker-color":"#f2b134","marker-size":"medium"},"geometry":{"type":"Point","coordinates":[132.7,34.13]}},
{"type":"Feature","properties":{"date":"2001-04-15","M":6.6,"depth km":0,"marker-color":"#ff7350","marker-size":"medium"},"geometry":{"type":"Point","coordinates":[142.5,30.25]}},
{"type":"Feature","properties":{"date":"2001-05-25","M":6.9,"depth km":30,"marker-color":"#f2b134","marker-size":"medium"},"geometry":{"type":"Point","coordinates":[148.81,44.31]}},
{"type":"Feature","properties":{"date":"2001-06-14","M":6.4,"depth km":33,"marker-color":"#f2b134","marker-size":"small"},"geometry":{"type":"Point","coordinates":[121.88,24.73]}},
{"type":"Feature","properties":{"date":"2001-08-14","M":6.4,"depth km":38,"marker-color":"#f2b134","marker-size":"small"},"geometry":{"type":"Point","coordinates":[142.43,41.0]}},
{"type":"Feature","properties":{"date":"2001-08-18","M":6.4,"depth km":18,"marker-color":"#ff7350","marker-size":"small"},"geometry":{"type":"Point","coordinates":[126.3,25.76]}},
{"type":"Feature","properties":{"date":"2001-12-02","M":6.4,"depth km":122,"marker-color":"#1d7f87","marker-size":"small"},"geometry":{"type":"Point","coordinates":[141.26,39.39]}},
{"type":"Feature","properties":{"date":"2001-12-09","M":6.0,"depth km":36,"marker-color":"#f2b134","marker-size":"small"},"geometry":{"type":"Point","coordinates":[129.49,28.25]}},
{"type":"Feature","properties":{"date":"2001-12-18","M":7.3,"depth km":8,"marker-color":"#ff7350","marker-size":"large"},"geometry":{"type":"Point","coordinates":[122.82,23.89]}},
{"type":"Feature","properties":{"date":"2001-12-23","M":6.1,"depth km":46,"marker-color":"#f2b134","marker-size":"small"},"geometry":{"type":"Point","coordinates":[142.09,27.78]}},
{"type":"Feature","properties":{"date":"2002-03-26","M":7.0,"depth km":0,"marker-color":"#ff7350","marker-size":"large"},"geometry":{"type":"Point","coordinates":[124.27,23.2]}},
{"type":"Feature","properties":{"date":"2002-03-31","M":7.0,"depth km":55,"marker-color":"#f2b134","marker-size":"large"},"geometry":{"type":"Point","coordinates":[121.97,24.23]}},
{"type":"Feature","properties":{"date":"2002-06-03","M":6.1,"depth km":521,"marker-color":"#1d7f87","marker-size":"small"},"geometry":{"type":"Point","coordinates":[140.45,27.69]}},
{"type":"Feature","properties":{"date":"2002-06-29","M":7.0,"depth km":589,"marker-color":"#1d7f87","marker-size":"large"},"geometry":{"type":"Point","coordinates":[131.39,43.51]}},
{"type":"Feature","properties":{"date":"2002-08-03","M":6.2,"depth km":449,"marker-color":"#1d7f87","marker-size":"small"},"geometry":{"type":"Point","coordinates":[139.58,29.34]}},
{"type":"Feature","properties":{"date":"2002-08-20","M":6.4,"depth km":28,"marker-color":"#ff7350","marker-size":"small"},"geometry":{"type":"Point","coordinates":[142.1,31.0]}},
{"type":"Feature","properties":{"date":"2002-08-25","M":6.0,"depth km":44,"marker-color":"#f2b134","marker-size":"small"},"geometry":{"type":"Point","coordinates":[146.12,43.09]}},
{"type":"Feature","properties":{"date":"2002-09-12","M":6.1,"depth km":1,"marker-color":"#ff7350","marker-size":"small"},"geometry":{"type":"Point","coordinates":[145.35,23.03]}},
{"type":"Feature","properties":{"date":"2002-09-15","M":6.3,"depth km":644,"marker-color":"#1d7f87","marker-size":"small"},"geometry":{"type":"Point","coordinates":[130.59,44.81]}},
{"type":"Feature","properties":{"date":"2002-11-03","M":6.3,"depth km":46,"marker-color":"#f2b134","marker-size":"small"},"geometry":{"type":"Point","coordinates":[142.14,38.89]}},
{"type":"Feature","properties":{"date":"2002-12-11","M":6.1,"depth km":35,"marker-color":"#f2b134","marker-size":"small"},"geometry":{"type":"Point","coordinates":[141.95,34.22]}},
{"type":"Feature","properties":{"date":"2003-04-08","M":6.0,"depth km":24,"marker-color":"#ff7350","marker-size":"small"},"geometry":{"type":"Point","coordinates":[141.96,36.37]}},
{"type":"Feature","properties":{"date":"2003-04-29","M":6.0,"depth km":18,"marker-color":"#ff7350","marker-size":"small"},"geometry":{"type":"Point","coordinates":[147.68,43.53]}},
{"type":"Feature","properties":{"date":"2003-05-26","M":7.1,"depth km":72,"marker-color":"#1d7f87","marker-size":"large"},"geometry":{"type":"Point","coordinates":[141.65,38.82]}},
{"type":"Feature","properties":{"date":"2003-06-10","M":6.3,"depth km":92,"marker-color":"#1d7f87","marker-size":"small"},"geometry":{"type":"Point","coordinates":[121.69,23.58]}},
{"type":"Feature","properties":{"date":"2003-07-27","M":7.1,"depth km":487,"marker-color":"#1d7f87","marker-size":"large"},"geometry":{"type":"Point","coordinates":[139.15,46.82]}},
{"type":"Feature","properties":{"date":"2003-09-01","M":6.2,"depth km":539,"marker-color":"#1d7f87","marker-size":"small"},"geometry":{"type":"Point","coordinates":[132.96,43.3]}},
{"type":"Feature","properties":{"date":"2003-09-26","M":8.0,"depth km":45,"marker-color":"#f2b134","marker-size":"large"},"geometry":{"type":"Point","coordinates":[144.08,41.78]}},
{"type":"Feature","properties":{"date":"2003-09-28","M":6.0,"depth km":0,"marker-color":"#ff7350","marker-size":"small"},"geometry":{"type":"Point","coordinates":[128.18,28.93]}},
{"type":"Feature","properties":{"date":"2003-10-31","M":6.8,"depth km":33,"marker-color":"#f2b134","marker-size":"medium"},"geometry":{"type":"Point","coordinates":[142.7,37.83]}},
{"type":"Feature","properties":{"date":"2003-11-12","M":6.5,"depth km":395,"marker-color":"#1d7f87","marker-size":"medium"},"geometry":{"type":"Point","coordinates":[137.03,33.16]}},
{"type":"Feature","properties":{"date":"2003-12-24","M":6.0,"depth km":0,"marker-color":"#ff7350","marker-size":"small"},"geometry":{"type":"Point","coordinates":[125.85,26.5]}},
{"type":"Feature","properties":{"date":"2004-05-30","M":6.7,"depth km":23,"marker-color":"#ff7350","marker-size":"medium"},"geometry":{"type":"Point","coordinates":[141.86,34.11]}},
{"type":"Feature","properties":{"date":"2004-07-22","M":6.1,"depth km":32,"marker-color":"#f2b134","marker-size":"small"},"geometry":{"type":"Point","coordinates":[129.04,26.44]}},
{"type":"Feature","properties":{"date":"2004-09-05","M":7.1,"depth km":38,"marker-color":"#f2b134","marker-size":"large"},"geometry":{"type":"Point","coordinates":[136.79,33.03]}},
{"type":"Feature","properties":{"date":"2004-09-05","M":7.4,"depth km":44,"marker-color":"#f2b134","marker-size":"large"},"geometry":{"type":"Point","coordinates":[137.14,33.13]}},
{"type":"Feature","properties":{"date":"2004-10-15","M":6.6,"depth km":83,"marker-color":"#1d7f87","marker-size":"medium"},"geometry":{"type":"Point","coordinates":[122.83,24.6]}},
{"type":"Feature","properties":{"date":"2004-10-23","M":6.8,"depth km":13,"marker-color":"#ff7350","marker-size":"medium"},"geometry":{"type":"Point","coordinates":[138.87,37.29]}},
{"type":"Feature","properties":{"date":"2004-11-09","M":6.4,"depth km":34,"marker-color":"#f2b134","marker-size":"small"},"geometry":{"type":"Point","coordinates":[122.42,23.98]}},
{"type":"Feature","properties":{"date":"2004-11-29","M":7.1,"depth km":48,"marker-color":"#f2b134","marker-size":"large"},"geometry":{"type":"Point","coordinates":[145.27,42.94]}},
{"type":"Feature","properties":{"date":"2004-12-14","M":6.1,"depth km":9,"marker-color":"#ff7350","marker-size":"small"},"geometry":{"type":"Point","coordinates":[141.69,44.07]}},
{"type":"Feature","properties":{"date":"2005-01-19","M":6.8,"depth km":31,"marker-color":"#f2b134","marker-size":"medium"},"geometry":{"type":"Point","coordinates":[142.02,33.93]}},
{"type":"Feature","properties":{"date":"2005-02-10","M":6.5,"depth km":0,"marker-color":"#ff7350","marker-size":"medium"},"geometry":{"type":"Point","coordinates":[144.22,26.55]}},
{"type":"Feature","properties":{"date":"2005-03-20","M":7.0,"depth km":9,"marker-color":"#ff7350","marker-size":"large"},"geometry":{"type":"Point","coordinates":[130.18,33.74]}},
{"type":"Feature","properties":{"date":"2005-04-11","M":6.1,"depth km":52,"marker-color":"#f2b134","marker-size":"small"},"geometry":{"type":"Point","coordinates":[140.62,35.72]}},
{"type":"Feature","properties":{"date":"2005-04-19","M":6.0,"depth km":441,"marker-color":"#1d7f87","marker-size":"small"},"geometry":{"type":"Point","coordinates":[139.66,29.73]}},
{"type":"Feature","properties":{"date":"2005-08-16","M":7.2,"depth km":42,"marker-color":"#f2b134","marker-size":"large"},"geometry":{"type":"Point","coordinates":[142.28,38.15]}},
{"type":"Feature","properties":{"date":"2005-08-24","M":6.3,"depth km":14,"marker-color":"#ff7350","marker-size":"small"},"geometry":{"type":"Point","coordinates":[143.09,38.45]}},
{"type":"Feature","properties":{"date":"2005-09-21","M":6.0,"depth km":103,"marker-color":"#1d7f87","marker-size":"small"},"geometry":{"type":"Point","coordinates":[146.39,43.71]}},
{"type":"Feature","properties":{"date":"2005-10-16","M":6.5,"depth km":175,"marker-color":"#1d7f87","marker-size":"medium"},"geometry":{"type":"Point","coordinates":[123.41,25.35]}},
{"type":"Feature","properties":{"date":"2005-10-19","M":6.3,"depth km":48,"marker-color":"#f2b134","marker-size":"small"},"geometry":{"type":"Point","coordinates":[141.04,36.38]}},
{"type":"Feature","properties":{"date":"2005-10-23","M":6.1,"depth km":411,"marker-color":"#1d7f87","marker-size":"small"},"geometry":{"type":"Point","coordinates":[134.76,37.35]}},
{"type":"Feature","properties":{"date":"2005-11-15","M":7.2,"depth km":45,"marker-color":"#f2b134","marker-size":"large"},"geometry":{"type":"Point","coordinates":[144.94,38.03]}},
{"type":"Feature","properties":{"date":"2005-11-22","M":6.0,"depth km":146,"marker-color":"#1d7f87","marker-size":"small"},"geometry":{"type":"Point","coordinates":[130.34,30.95]}},
{"type":"Feature","properties":{"date":"2005-12-04","M":6.1,"depth km":69,"marker-color":"#f2b134","marker-size":"small"},"geometry":{"type":"Point","coordinates":[130.44,29.21]}},
{"type":"Feature","properties":{"date":"2006-02-17","M":6.0,"depth km":196,"marker-color":"#1d7f87","marker-size":"small"},"geometry":{"type":"Point","coordinates":[141.87,24.28]}},
{"type":"Feature","properties":{"date":"2006-03-28","M":6.0,"depth km":439,"marker-color":"#1d7f87","marker-size":"small"},"geometry":{"type":"Point","coordinates":[138.15,31.83]}},
{"type":"Feature","properties":{"date":"2006-06-12","M":6.2,"depth km":145,"marker-color":"#1d7f87","marker-size":"small"},"geometry":{"type":"Point","coordinates":[131.44,33.13]}},
{"type":"Feature","properties":{"date":"2006-10-11","M":6.0,"depth km":50,"marker-color":"#f2b134","marker-size":"small"},"geometry":{"type":"Point","coordinates":[143.03,37.2]}},
{"type":"Feature","properties":{"date":"2006-10-24","M":6.8,"depth km":3,"marker-color":"#ff7350","marker-size":"medium"},"geometry":{"type":"Point","coordinates":[140.35,29.17]}},
{"type":"Feature","properties":{"date":"2006-11-18","M":6.0,"depth km":30,"marker-color":"#f2b134","marker-size":"small"},"geometry":{"type":"Point","coordinates":[130.15,28.52]}},
{"type":"Feature","properties":{"date":"2007-02-17","M":6.2,"depth km":40,"marker-color":"#f2b134","marker-size":"small"},"geometry":{"type":"Point","coordinates":[143.72,41.73]}},
{"type":"Feature","properties":{"date":"2007-03-08","M":6.0,"depth km":152,"marker-color":"#1d7f87","marker-size":"small"},"geometry":{"type":"Point","coordinates":[140.9,29.87]}},
{"type":"Feature","properties":{"date":"2007-03-09","M":6.2,"depth km":501,"marker-color":"#1d7f87","marker-size":"small"},"geometry":{"type":"Point","coordinates":[134.29,43.01]}},
{"type":"Feature","properties":{"date":"2007-03-25","M":6.9,"depth km":11,"marker-color":"#ff7350","marker-size":"medium"},"geometry":{"type":"Point","coordinates":[136.69,37.22]}},
{"type":"Feature","properties":{"date":"2007-04-20","M":6.3,"depth km":22,"marker-color":"#ff7350","marker-size":"small"},"geometry":{"type":"Point","coordinates":[125.07,25.74]}},
{"type":"Feature","properties":{"date":"2007-04-20","M":6.7,"depth km":21,"marker-color":"#ff7350","marker-size":"medium"},"geometry":{"type":"Point","coordinates":[125.14,25.75]}},
{"type":"Feature","properties":{"date":"2007-07-16","M":6.8,"depth km":17,"marker-color":"#ff7350","marker-size":"medium"},"geometry":{"type":"Point","coordinates":[138.61,37.55]}},
{"type":"Feature","properties":{"date":"2007-07-16","M":6.7,"depth km":374,"marker-color":"#1d7f87","marker-size":"medium"},"geometry":{"type":"Point","coordinates":[135.1,36.87]}},
{"type":"Feature","properties":{"date":"2007-08-01","M":6.1,"depth km":6,"marker-color":"#ff7350","marker-size":"small"},"geometry":{"type":"Point","coordinates":[126.72,27.39]}},
{"type":"Feature","properties":{"date":"2007-08-07","M":6.3,"depth km":5,"marker-color":"#ff7350","marker-size":"small"},"geometry":{"type":"Point","coordinates":[126.67,27.35]}},
{"type":"Feature","properties":{"date":"2007-09-07","M":6.6,"depth km":66,"marker-color":"#f2b134","marker-size":"medium"},"geometry":{"type":"Point","coordinates":[122.27,24.41]}},
{"type":"Feature","properties":{"date":"2007-11-26","M":6.0,"depth km":44,"marker-color":"#f2b134","marker-size":"small"},"geometry":{"type":"Point","coordinates":[141.76,37.3]}},
{"type":"Feature","properties":{"date":"2007-12-07","M":6.0,"depth km":75,"marker-color":"#1d7f87","marker-size":"small"},"geometry":{"type":"Point","coordinates":[141.62,30.06]}},
{"type":"Feature","properties":{"date":"2008-02-27","M":6.6,"depth km":38,"marker-color":"#f2b134","marker-size":"medium"},"geometry":{"type":"Point","coordinates":[142.74,26.88]}},
{"type":"Feature","properties":{"date":"2008-05-08","M":6.4,"depth km":60,"marker-color":"#f2b134","marker-size":"small"},"geometry":{"type":"Point","coordinates":[141.95,36.23]}},
{"type":"Feature","properties":{"date":"2008-05-08","M":7.0,"depth km":51,"marker-color":"#f2b134","marker-size":"large"},"geometry":{"type":"Point","coordinates":[141.61,36.23]}},
{"type":"Feature","properties":{"date":"2008-06-14","M":7.2,"depth km":8,"marker-color":"#ff7350","marker-size":"large"},"geometry":{"type":"Point","coordinates":[140.89,39.03]}},
{"type":"Feature","properties":{"date":"2008-07-08","M":6.1,"depth km":45,"marker-color":"#f2b134","marker-size":"small"},"geometry":{"type":"Point","coordinates":[128.55,27.46]}},
{"type":"Feature","properties":{"date":"2008-07-19","M":6.9,"depth km":32,"marker-color":"#f2b134","marker-size":"medium"},"geometry":{"type":"Point","coordinates":[142.26,37.52]}},
{"type":"Feature","properties":{"date":"2008-07-21","M":6.0,"depth km":492,"marker-color":"#1d7f87","marker-size":"small"},"geometry":{"type":"Point","coordinates":[139.99,27.83]}},
{"type":"Feature","properties":{"date":"2008-07-24","M":6.8,"depth km":108,"marker-color":"#1d7f87","marker-size":"medium"},"geometry":{"type":"Point","coordinates":[141.64,39.73]}},
{"type":"Feature","properties":{"date":"2008-09-11","M":7.1,"depth km":31,"marker-color":"#f2b134","marker-size":"large"},"geometry":{"type":"Point","coordinates":[144.15,41.78]}},
{"type":"Feature","properties":{"date":"2008-12-04","M":6.1,"depth km":24,"marker-color":"#ff7350","marker-size":"small"},"geometry":{"type":"Point","coordinates":[143.21,38.53]}},
{"type":"Feature","properties":{"date":"2008-12-20","M":6.6,"depth km":0,"marker-color":"#ff7350","marker-size":"medium"},"geometry":{"type":"Point","coordinates":[142.7,36.53]}},
{"type":"Feature","properties":{"date":"2009-08-05","M":6.5,"depth km":22,"marker-color":"#ff7350","marker-size":"medium"},"geometry":{"type":"Point","coordinates":[125.27,24.18]}},
{"type":"Feature","properties":{"date":"2009-08-09","M":6.8,"depth km":333,"marker-color":"#1d7f87","marker-size":"medium"},"geometry":{"type":"Point","coordinates":[138.4,33.12]}},
{"type":"Feature","properties":{"date":"2009-08-11","M":6.5,"depth km":23,"marker-color":"#ff7350","marker-size":"medium"},"geometry":{"type":"Point","coordinates":[138.5,34.79]}},
{"type":"Feature","properties":{"date":"2009-08-13","M":6.6,"depth km":57,"marker-color":"#f2b134","marker-size":"medium"},"geometry":{"type":"Point","coordinates":[140.83,32.87]}},
{"type":"Feature","properties":{"date":"2009-08-17","M":6.7,"depth km":48,"marker-color":"#f2b134","marker-size":"medium"},"geometry":{"type":"Point","coordinates":[123.64,23.44]}},
{"type":"Feature","properties":{"date":"2009-09-03","M":6.0,"depth km":167,"marker-color":"#1d7f87","marker-size":"small"},"geometry":{"type":"Point","coordinates":[130.3,31.12]}},
{"type":"Feature","properties":{"date":"2009-09-29","M":6.1,"depth km":13,"marker-color":"#ff7350","marker-size":"small"},"geometry":{"type":"Point","coordinates":[127.86,27.87]}},
{"type":"Feature","properties":{"date":"2009-10-04","M":6.3,"depth km":74,"marker-color":"#1d7f87","marker-size":"small"},"geometry":{"type":"Point","coordinates":[121.6,23.61]}},
{"type":"Feature","properties":{"date":"2009-10-30","M":6.8,"depth km":60,"marker-color":"#f2b134","marker-size":"medium"},"geometry":{"type":"Point","coordinates":[129.93,29.17]}},
{"type":"Feature","properties":{"date":"2009-12-19","M":6.7,"depth km":32,"marker-color":"#f2b134","marker-size":"medium"},"geometry":{"type":"Point","coordinates":[121.64,23.78]}},
{"type":"Feature","properties":{"date":"2009-12-24","M":6.1,"depth km":387,"marker-color":"#1d7f87","marker-size":"small"},"geometry":{"type":"Point","coordinates":[135.04,42.12]}},
{"type":"Feature","properties":{"date":"2010-02-18","M":6.8,"depth km":619,"marker-color":"#1d7f87","marker-size":"medium"},"geometry":{"type":"Point","coordinates":[131.06,42.62]}},
{"type":"Feature","properties":{"date":"2010-02-27","M":7.2,"depth km":37,"marker-color":"#f2b134","marker-size":"large"},"geometry":{"type":"Point","coordinates":[128.68,25.92]}},
{"type":"Feature","properties":{"date":"2010-05-03","M":6.1,"depth km":65,"marker-color":"#f2b134","marker-size":"small"},"geometry":{"type":"Point","coordinates":[141.49,29.73]}},
{"type":"Feature","properties":{"date":"2010-05-26","M":6.4,"depth km":48,"marker-color":"#f2b134","marker-size":"small"},"geometry":{"type":"Point","coordinates":[129.99,25.75]}},
{"type":"Feature","properties":{"date":"2010-07-05","M":6.4,"depth km":34,"marker-color":"#f2b134","marker-size":"small"},"geometry":{"type":"Point","coordinates":[142.65,39.66]}},
{"type":"Feature","properties":{"date":"2010-08-10","M":6.3,"depth km":30,"marker-color":"#f2b134","marker-size":"small"},"geometry":{"type":"Point","coordinates":[143.49,39.35]}},
{"type":"Feature","properties":{"date":"2010-11-30","M":7.1,"depth km":494,"marker-color":"#1d7f87","marker-size":"large"},"geometry":{"type":"Point","coordinates":[139.59,28.36]}},
{"type":"Feature","properties":{"date":"2010-12-22","M":7.8,"depth km":8,"marker-color":"#ff7350","marker-size":"large"},"geometry":{"type":"Point","coordinates":[143.93,27.05]}},
{"type":"Feature","properties":{"date":"2011-01-10","M":6.0,"depth km":147,"marker-color":"#1d7f87","marker-size":"small"},"geometry":{"type":"Point","coordinates":[143.82,23.72]}},
{"type":"Feature","properties":{"date":"2011-01-13","M":6.3,"depth km":516,"marker-color":"#1d7f87","marker-size":"small"},"geometry":{"type":"Point","coordinates":[140.18,27.08]}},
{"type":"Feature","properties":{"date":"2011-03-09","M":7.3,"depth km":8,"marker-color":"#ff7350","marker-size":"large"},"geometry":{"type":"Point","coordinates":[143.28,38.33]}},
{"type":"Feature","properties":{"date":"2011-03-11","M":9.0,"depth km":24,"marker-color":"#ff7350","marker-size":"large"},"geometry":{"type":"Point","coordinates":[142.86,38.1]}},
{"type":"Feature","properties":{"date":"2011-03-11","M":6.0,"depth km":55,"marker-color":"#f2b134","marker-size":"small"},"geometry":{"type":"Point","coordinates":[141.78,36.49]}},
{"type":"Feature","properties":{"date":"2011-03-11","M":7.4,"depth km":32,"marker-color":"#f2b134","marker-size":"large"},"geometry":{"type":"Point","coordinates":[142.77,39.82]}},
{"type":"Feature","properties":{"date":"2011-03-11","M":7.6,"depth km":43,"marker-color":"#f2b134","marker-size":"large"},"geometry":{"type":"Point","coordinates":[141.26,36.12]}},
{"type":"Feature","properties":{"date":"2011-03-11","M":7.5,"depth km":11,"marker-color":"#ff7350","marker-size":"large"},"geometry":{"type":"Point","coordinates":[144.75,37.92]}},
{"type":"Feature","properties":{"date":"2011-03-11","M":6.8,"depth km":25,"marker-color":"#ff7350","marker-size":"medium"},"geometry":{"type":"Point","coordinates":[142.04,36.56]}},
{"type":"Feature","properties":{"date":"2011-03-12","M":6.1,"depth km":22,"marker-color":"#ff7350","marker-size":"small"},"geometry":{"type":"Point","coordinates":[142.03,35.4]}},
{"type":"Feature","properties":{"date":"2011-03-12","M":6.7,"depth km":8,"marker-color":"#ff7350","marker-size":"medium"},"geometry":{"type":"Point","coordinates":[138.6,36.99]}},
{"type":"Feature","properties":{"date":"2011-03-12","M":6.4,"depth km":4,"marker-color":"#ff7350","marker-size":"small"},"geometry":{"type":"Point","coordinates":[139.09,40.39]}},
{"type":"Feature","properties":{"date":"2011-03-15","M":6.4,"depth km":14,"marker-color":"#ff7350","marker-size":"small"},"geometry":{"type":"Point","coordinates":[138.71,35.31]}},
{"type":"Feature","properties":{"date":"2011-03-16","M":6.3,"depth km":18,"marker-color":"#ff7350","marker-size":"small"},"geometry":{"type":"Point","coordinates":[143.47,40.37]}},
{"type":"Feature","properties":{"date":"2011-03-19","M":6.1,"depth km":5,"marker-color":"#ff7350","marker-size":"small"},"geometry":{"type":"Point","coordinates":[140.57,36.79]}},
{"type":"Feature","properties":{"date":"2011-04-11","M":7.0,"depth km":6,"marker-color":"#ff7350","marker-size":"large"},"geometry":{"type":"Point","coordinates":[140.67,36.94]}},
{"type":"Feature","properties":{"date":"2011-10-21","M":6.3,"depth km":196,"marker-color":"#1d7f87","marker-size":"small"},"geometry":{"type":"Point","coordinates":[142.65,43.79]}},
{"type":"Feature","properties":{"date":"2011-11-08","M":7.0,"depth km":217,"marker-color":"#1d7f87","marker-size":"large"},"geometry":{"type":"Point","coordinates":[125.74,27.3]}},
{"type":"Feature","properties":{"date":"2011-11-24","M":6.2,"depth km":43,"marker-color":"#f2b134","marker-size":"small"},"geometry":{"type":"Point","coordinates":[142.89,41.75]}},
{"type":"Feature","properties":{"date":"2012-01-01","M":7.0,"depth km":397,"marker-color":"#1d7f87","marker-size":"large"},"geometry":{"type":"Point","coordinates":[138.57,31.43]}},
{"type":"Feature","properties":{"date":"2012-03-14","M":6.9,"depth km":64,"marker-color":"#f2b134","marker-size":"medium"},"geometry":{"type":"Point","coordinates":[145.23,40.77]}},
{"type":"Feature","properties":{"date":"2012-05-24","M":6.1,"depth km":60,"marker-color":"#f2b134","marker-size":"small"},"geometry":{"type":"Point","coordinates":[142.13,41.34]}},
{"type":"Feature","properties":{"date":"2012-06-06","M":6.3,"depth km":37,"marker-color":"#f2b134","marker-size":"small"},"geometry":{"type":"Point","coordinates":[141.37,34.99]}},
{"type":"Feature","properties":{"date":"2012-06-10","M":6.0,"depth km":70,"marker-color":"#1d7f87","marker-size":"small"},"geometry":{"type":"Point","coordinates":[122.26,24.42]}},
{"type":"Feature","properties":{"date":"2012-08-25","M":6.1,"depth km":49,"marker-color":"#f2b134","marker-size":"small"},"geometry":{"type":"Point","coordinates":[143.11,42.33]}},
{"type":"Feature","properties":{"date":"2012-10-01","M":6.1,"depth km":0,"marker-color":"#ff7350","marker-size":"small"},"geometry":{"type":"Point","coordinates":[146.45,24.14]}},
{"type":"Feature","properties":{"date":"2013-02-02","M":6.5,"depth km":102,"marker-color":"#1d7f87","marker-size":"medium"},"geometry":{"type":"Point","coordinates":[143.22,42.7]}},
{"type":"Feature","properties":{"date":"2013-02-25","M":6.3,"depth km":3,"marker-color":"#ff7350","marker-size":"small"},"geometry":{"type":"Point","coordinates":[139.42,36.87]}},
{"type":"Feature","properties":{"date":"2013-03-27","M":6.1,"depth km":9,"marker-color":"#ff7350","marker-size":"small"},"geometry":{"type":"Point","coordinates":[121.14,23.89]}},
{"type":"Feature","properties":{"date":"2013-04-05","M":6.3,"depth km":593,"marker-color":"#1d7f87","marker-size":"small"},"geometry":{"type":"Point","coordinates":[131.72,42.56]}},
{"type":"Feature","properties":{"date":"2013-04-13","M":6.3,"depth km":15,"marker-color":"#ff7350","marker-size":"small"},"geometry":{"type":"Point","coordinates":[134.83,34.42]}},
{"type":"Feature","properties":{"date":"2013-04-17","M":6.2,"depth km":9,"marker-color":"#ff7350","marker-size":"small"},"geometry":{"type":"Point","coordinates":[139.35,34.05]}},
{"type":"Feature","properties":{"date":"2013-04-18","M":6.1,"depth km":0,"marker-color":"#ff7350","marker-size":"small"},"geometry":{"type":"Point","coordinates":[123.46,25.0]}},
{"type":"Feature","properties":{"date":"2013-04-21","M":6.4,"depth km":447,"marker-color":"#1d7f87","marker-size":"small"},"geometry":{"type":"Point","coordinates":[139.41,29.9]}},
{"type":"Feature","properties":{"date":"2013-09-04","M":6.8,"depth km":445,"marker-color":"#1d7f87","marker-size":"medium"},"geometry":{"type":"Point","coordinates":[139.42,29.93]}},
{"type":"Feature","properties":{"date":"2013-10-26","M":7.1,"depth km":56,"marker-color":"#f2b134","marker-size":"large"},"geometry":{"type":"Point","coordinates":[144.57,37.2]}},
{"type":"Feature","properties":{"date":"2013-10-31","M":6.5,"depth km":15,"marker-color":"#ff7350","marker-size":"medium"},"geometry":{"type":"Point","coordinates":[121.51,23.52]}},
{"type":"Feature","properties":{"date":"2014-03-03","M":6.4,"depth km":116,"marker-color":"#1d7f87","marker-size":"small"},"geometry":{"type":"Point","coordinates":[127.39,27.38]}},
{"type":"Feature","properties":{"date":"2014-03-14","M":6.2,"depth km":78,"marker-color":"#1d7f87","marker-size":"small"},"geometry":{"type":"Point","coordinates":[131.89,33.69]}},
{"type":"Feature","properties":{"date":"2014-03-19","M":6.0,"depth km":21,"marker-color":"#ff7350","marker-size":"small"},"geometry":{"type":"Point","coordinates":[122.28,23.94]}},
{"type":"Feature","properties":{"date":"2014-05-05","M":6.0,"depth km":156,"marker-color":"#1d7f87","marker-size":"small"},"geometry":{"type":"Point","coordinates":[139.48,34.95]}},
{"type":"Feature","properties":{"date":"2014-06-29","M":6.4,"depth km":139,"marker-color":"#1d7f87","marker-size":"small"},"geometry":{"type":"Point","coordinates":[142.44,24.52]}},
{"type":"Feature","properties":{"date":"2014-07-01","M":6.2,"depth km":539,"marker-color":"#1d7f87","marker-size":"small"},"geometry":{"type":"Point","coordinates":[139.18,28.31]}},
{"type":"Feature","properties":{"date":"2014-07-12","M":7.0,"depth km":33,"marker-color":"#f2b134","marker-size":"large"},"geometry":{"type":"Point","coordinates":[142.33,37.05]}},
{"type":"Feature","properties":{"date":"2014-08-10","M":6.1,"depth km":51,"marker-color":"#f2b134","marker-size":"small"},"geometry":{"type":"Point","coordinates":[142.28,41.14]}},
{"type":"Feature","properties":{"date":"2014-08-29","M":6.0,"depth km":18,"marker-color":"#ff7350","marker-size":"small"},"geometry":{"type":"Point","coordinates":[132.15,32.14]}},
{"type":"Feature","properties":{"date":"2014-10-11","M":6.1,"depth km":36,"marker-color":"#f2b134","marker-size":"small"},"geometry":{"type":"Point","coordinates":[143.25,40.95]}},
{"type":"Feature","properties":{"date":"2014-11-22","M":6.7,"depth km":5,"marker-color":"#ff7350","marker-size":"medium"},"geometry":{"type":"Point","coordinates":[137.9,36.7]}},
{"type":"Feature","properties":{"date":"2014-12-11","M":6.1,"depth km":250,"marker-color":"#1d7f87","marker-size":"small"},"geometry":{"type":"Point","coordinates":[122.45,25.44]}},
{"type":"Feature","properties":{"date":"2014-12-20","M":6.0,"depth km":44,"marker-color":"#f2b134","marker-size":"small"},"geometry":{"type":"Point","coordinates":[141.61,37.43]}},
{"type":"Feature","properties":{"date":"2015-02-17","M":6.9,"depth km":13,"marker-color":"#ff7350","marker-size":"medium"},"geometry":{"type":"Point","coordinates":[143.2,39.87]}},
{"type":"Feature","properties":{"date":"2015-02-25","M":6.1,"depth km":44,"marker-color":"#f2b134","marker-size":"small"},"geometry":{"type":"Point","coordinates":[142.14,31.09]}},
{"type":"Feature","properties":{"date":"2015-04-20","M":6.8,"depth km":22,"marker-color":"#ff7350","marker-size":"medium"},"geometry":{"type":"Point","coordinates":[122.43,23.95]}},
{"type":"Feature","properties":{"date":"2015-05-11","M":6.3,"depth km":10,"marker-color":"#ff7350","marker-size":"small"},"geometry":{"type":"Point","coordinates":[142.15,31.24]}},
{"type":"Feature","properties":{"date":"2015-05-13","M":6.8,"depth km":46,"marker-color":"#f2b134","marker-size":"medium"},"geometry":{"type":"Point","coordinates":[142.15,38.87]}},
{"type":"Feature","properties":{"date":"2015-05-30","M":8.1,"depth km":682,"marker-color":"#1d7f87","marker-size":"large"},"geometry":{"type":"Point","coordinates":[140.69,27.86]}},
{"type":"Feature","properties":{"date":"2015-05-31","M":6.6,"depth km":45,"marker-color":"#f2b134","marker-size":"medium"},"geometry":{"type":"Point","coordinates":[143.12,30.78]}},
{"type":"Feature","properties":{"date":"2015-07-07","M":6.3,"depth km":1,"marker-color":"#ff7350","marker-size":"small"},"geometry":{"type":"Point","coordinates":[147.84,43.67]}},
{"type":"Feature","properties":{"date":"2015-11-14","M":7.1,"depth km":17,"marker-color":"#ff7350","marker-size":"large"},"geometry":{"type":"Point","coordinates":[128.59,30.95]}},
{"type":"Feature","properties":{"date":"2015-11-20","M":6.3,"depth km":0,"marker-color":"#ff7350","marker-size":"small"},"geometry":{"type":"Point","coordinates":[143.11,26.39]}},
{"type":"Feature","properties":{"date":"2016-01-12","M":6.2,"depth km":265,"marker-color":"#1d7f87","marker-size":"small"},"geometry":{"type":"Point","coordinates":[141.21,44.43]}},
{"type":"Feature","properties":{"date":"2016-01-14","M":6.7,"depth km":52,"marker-color":"#f2b134","marker-size":"medium"},"geometry":{"type":"Point","coordinates":[142.8,41.97]}},
{"type":"Feature","properties":{"date":"2016-04-01","M":6.5,"depth km":29,"marker-color":"#ff7350","marker-size":"medium"},"geometry":{"type":"Point","coordinates":[136.39,33.32]}},
{"type":"Feature","properties":{"date":"2016-04-14","M":6.5,"depth km":11,"marker-color":"#ff7350","marker-size":"medium"},"geometry":{"type":"Point","coordinates":[130.8,32.74]}},
{"type":"Feature","properties":{"date":"2016-04-16","M":7.3,"depth km":12,"marker-color":"#ff7350","marker-size":"large"},"geometry":{"type":"Point","coordinates":[130.76,32.75]}},
{"type":"Feature","properties":{"date":"2016-05-12","M":6.5,"depth km":37,"marker-color":"#f2b134","marker-size":"medium"},"geometry":{"type":"Point","coordinates":[121.92,24.66]}},
{"type":"Feature","properties":{"date":"2016-05-31","M":6.2,"depth km":236,"marker-color":"#1d7f87","marker-size":"small"},"geometry":{"type":"Point","coordinates":[122.51,25.45]}},
{"type":"Feature","properties":{"date":"2016-06-24","M":6.2,"depth km":54,"marker-color":"#f2b134","marker-size":"small"},"geometry":{"type":"Point","coordinates":[123.34,23.5]}},
{"type":"Feature","properties":{"date":"2016-08-05","M":6.4,"depth km":534,"marker-color":"#1d7f87","marker-size":"small"},"geometry":{"type":"Point","coordinates":[141.91,25.12]}},
{"type":"Feature","properties":{"date":"2016-08-26","M":6.1,"depth km":498,"marker-color":"#1d7f87","marker-size":"small"},"geometry":{"type":"Point","coordinates":[138.22,30.58]}},
{"type":"Feature","properties":{"date":"2016-09-21","M":6.5,"depth km":50,"marker-color":"#f2b134","marker-size":"medium"},"geometry":{"type":"Point","coordinates":[142.32,30.55]}},
{"type":"Feature","properties":{"date":"2016-09-23","M":6.7,"depth km":32,"marker-color":"#f2b134","marker-size":"medium"},"geometry":{"type":"Point","coordinates":[141.84,34.4]}},
{"type":"Feature","properties":{"date":"2016-10-21","M":6.6,"depth km":11,"marker-color":"#ff7350","marker-size":"medium"},"geometry":{"type":"Point","coordinates":[133.86,35.38]}},
{"type":"Feature","properties":{"date":"2016-11-22","M":7.4,"depth km":24,"marker-color":"#ff7350","marker-size":"large"},"geometry":{"type":"Point","coordinates":[141.6,37.35]}},
{"type":"Feature","properties":{"date":"2016-12-28","M":6.3,"depth km":11,"marker-color":"#ff7350","marker-size":"small"},"geometry":{"type":"Point","coordinates":[140.58,36.72]}},
{"type":"Feature","properties":{"date":"2017-05-09","M":6.4,"depth km":79,"marker-color":"#1d7f87","marker-size":"small"},"geometry":{"type":"Point","coordinates":[126.33,24.38]}},
{"type":"Feature","properties":{"date":"2017-07-13","M":6.3,"depth km":603,"marker-color":"#1d7f87","marker-size":"small"},"geometry":{"type":"Point","coordinates":[131.92,40.86]}},
{"type":"Feature","properties":{"date":"2017-09-21","M":6.3,"depth km":53,"marker-color":"#f2b134","marker-size":"small"},"geometry":{"type":"Point","coordinates":[144.49,38.03]}},
{"type":"Feature","properties":{"date":"2017-09-27","M":6.1,"depth km":35,"marker-color":"#f2b134","marker-size":"small"},"geometry":{"type":"Point","coordinates":[142.46,40.26]}},
{"type":"Feature","properties":{"date":"2017-10-06","M":6.3,"depth km":57,"marker-color":"#f2b134","marker-size":"small"},"geometry":{"type":"Point","coordinates":[143.95,37.44]}},
{"type":"Feature","properties":{"date":"2017-11-16","M":6.0,"depth km":46,"marker-color":"#f2b134","marker-size":"small"},"geometry":{"type":"Point","coordinates":[140.75,32.35]}},
{"type":"Feature","properties":{"date":"2017-12-21","M":6.0,"depth km":53,"marker-color":"#f2b134","marker-size":"small"},"geometry":{"type":"Point","coordinates":[142.71,29.31]}},
{"type":"Feature","properties":{"date":"2018-01-24","M":6.3,"depth km":34,"marker-color":"#f2b134","marker-size":"small"},"geometry":{"type":"Point","coordinates":[142.44,41.01]}},
{"type":"Feature","properties":{"date":"2018-02-04","M":6.5,"depth km":10,"marker-color":"#ff7350","marker-size":"medium"},"geometry":{"type":"Point","coordinates":[121.71,24.12]}},
{"type":"Feature","properties":{"date":"2018-02-07","M":6.7,"depth km":10,"marker-color":"#ff7350","marker-size":"medium"},"geometry":{"type":"Point","coordinates":[121.67,24.09]}},
{"type":"Feature","properties":{"date":"2018-04-09","M":6.1,"depth km":12,"marker-color":"#ff7350","marker-size":"small"},"geometry":{"type":"Point","coordinates":[132.59,35.19]}},
{"type":"Feature","properties":{"date":"2018-06-18","M":6.1,"depth km":13,"marker-color":"#ff7350","marker-size":"small"},"geometry":{"type":"Point","coordinates":[135.62,34.85]}},
{"type":"Feature","properties":{"date":"2018-07-07","M":6.0,"depth km":57,"marker-color":"#f2b134","marker-size":"small"},"geometry":{"type":"Point","coordinates":[140.59,35.17]}},
{"type":"Feature","properties":{"date":"2018-08-17","M":6.3,"depth km":44,"marker-color":"#f2b134","marker-size":"small"},"geometry":{"type":"Point","coordinates":[143.85,23.46]}},
{"type":"Feature","properties":{"date":"2018-08-17","M":6.6,"depth km":93,"marker-color":"#1d7f87","marker-size":"medium"},"geometry":{"type":"Point","coordinates":[143.22,23.7]}},
{"type":"Feature","properties":{"date":"2018-09-06","M":6.7,"depth km":37,"marker-color":"#f2b134","marker-size":"medium"},"geometry":{"type":"Point","coordinates":[142.01,42.69]}},
{"type":"Feature","properties":{"date":"2018-09-15","M":6.2,"depth km":34,"marker-color":"#f2b134","marker-size":"small"},"geometry":{"type":"Point","coordinates":[129.67,26.67]}},
{"type":"Feature","properties":{"date":"2018-10-23","M":6.1,"depth km":26,"marker-color":"#ff7350","marker-size":"small"},"geometry":{"type":"Point","coordinates":[122.6,23.95]}},
{"type":"Feature","properties":{"date":"2018-10-24","M":6.3,"depth km":28,"marker-color":"#ff7350","marker-size":"small"},"geometry":{"type":"Point","coordinates":[122.6,23.97]}},
{"type":"Feature","properties":{"date":"2018-11-05","M":6.3,"depth km":20,"marker-color":"#ff7350","marker-size":"small"},"geometry":{"type":"Point","coordinates":[145.81,44.61]}},
{"type":"Feature","properties":{"date":"2019-01-08","M":6.0,"depth km":30,"marker-color":"#f2b134","marker-size":"small"},"geometry":{"type":"Point","coordinates":[131.17,30.57]}},
{"type":"Feature","properties":{"date":"2019-03-02","M":6.2,"depth km":51,"marker-color":"#f2b134","marker-size":"small"},"geometry":{"type":"Point","coordinates":[146.86,42.01]}},
{"type":"Feature","properties":{"date":"2019-03-11","M":6.0,"depth km":18,"marker-color":"#ff7350","marker-size":"small"},"geometry":{"type":"Point","coordinates":[142.4,36.77]}},
{"type":"Feature","properties":{"date":"2019-03-11","M":6.1,"depth km":12,"marker-color":"#ff7350","marker-size":"small"},"geometry":{"type":"Point","coordinates":[141.03,25.67]}},
{"type":"Feature","properties":{"date":"2019-04-11","M":6.2,"depth km":5,"marker-color":"#ff7350","marker-size":"small"},"geometry":{"type":"Point","coordinates":[143.4,40.36]}},
{"type":"Feature","properties":{"date":"2019-05-10","M":6.3,"depth km":25,"marker-color":"#ff7350","marker-size":"small"},"geometry":{"type":"Point","coordinates":[131.97,31.8]}},
{"type":"Feature","properties":{"date":"2019-06-04","M":6.2,"depth km":445,"marker-color":"#1d7f87","marker-size":"small"},"geometry":{"type":"Point","coordinates":[139.66,29.05]}},
{"type":"Feature","properties":{"date":"2019-06-18","M":6.7,"depth km":14,"marker-color":"#ff7350","marker-size":"medium"},"geometry":{"type":"Point","coordinates":[139.48,38.61]}},
{"type":"Feature","properties":{"date":"2019-07-13","M":6.0,"depth km":256,"marker-color":"#1d7f87","marker-size":"small"},"geometry":{"type":"Point","coordinates":[128.18,29.24]}},
{"type":"Feature","properties":{"date":"2019-07-28","M":6.6,"depth km":393,"marker-color":"#1d7f87","marker-size":"medium"},"geometry":{"type":"Point","coordinates":[137.4,33.16]}},
{"type":"Feature","properties":{"date":"2019-08-04","M":6.4,"depth km":45,"marker-color":"#f2b134","marker-size":"small"},"geometry":{"type":"Point","coordinates":[141.63,37.7]}},
{"type":"Feature","properties":{"date":"2019-12-11","M":6.1,"depth km":42,"marker-color":"#f2b134","marker-size":"small"},"geometry":{"type":"Point","coordinates":[141.97,30.78]}},
{"type":"Feature","properties":{"date":"2020-04-18","M":6.8,"depth km":477,"marker-color":"#1d7f87","marker-size":"medium"},"geometry":{"type":"Point","coordinates":[140.51,27.17]}},
{"type":"Feature","properties":{"date":"2020-04-20","M":6.2,"depth km":46,"marker-color":"#f2b134","marker-size":"small"},"geometry":{"type":"Point","coordinates":[142.1,38.89]}},
{"type":"Feature","properties":{"date":"2020-05-03","M":6.2,"depth km":9,"marker-color":"#ff7350","marker-size":"small"},"geometry":{"type":"Point","coordinates":[128.72,31.31]}},
{"type":"Feature","properties":{"date":"2020-06-14","M":6.3,"depth km":165,"marker-color":"#1d7f87","marker-size":"small"},"geometry":{"type":"Point","coordinates":[128.36,28.76]}},
{"type":"Feature","properties":{"date":"2020-06-25","M":6.1,"depth km":36,"marker-color":"#f2b134","marker-size":"small"},"geometry":{"type":"Point","coordinates":[141.11,35.55]}},
{"type":"Feature","properties":{"date":"2020-11-11","M":6.2,"depth km":0,"marker-color":"#ff7350","marker-size":"small"},"geometry":{"type":"Point","coordinates":[142.55,25.17]}},
{"type":"Feature","properties":{"date":"2020-12-21","M":6.5,"depth km":43,"marker-color":"#f2b134","marker-size":"medium"},"geometry":{"type":"Point","coordinates":[142.7,40.78]}},
{"type":"Feature","properties":{"date":"2021-01-12","M":6.0,"depth km":235,"marker-color":"#1d7f87","marker-size":"small"},"geometry":{"type":"Point","coordinates":[139.99,43.64]}},
{"type":"Feature","properties":{"date":"2021-02-13","M":7.3,"depth km":55,"marker-color":"#f2b134","marker-size":"large"},"geometry":{"type":"Point","coordinates":[141.7,37.73]}},
{"type":"Feature","properties":{"date":"2021-03-20","M":6.9,"depth km":59,"marker-color":"#f2b134","marker-size":"medium"},"geometry":{"type":"Point","coordinates":[141.63,38.47]}},
{"type":"Feature","properties":{"date":"2021-03-27","M":6.2,"depth km":152,"marker-color":"#1d7f87","marker-size":"small"},"geometry":{"type":"Point","coordinates":[125.04,26.08]}},
{"type":"Feature","properties":{"date":"2021-05-16","M":6.1,"depth km":5,"marker-color":"#ff7350","marker-size":"small"},"geometry":{"type":"Point","coordinates":[144.47,42.09]}},
{"type":"Feature","properties":{"date":"2021-08-04","M":6.0,"depth km":18,"marker-color":"#ff7350","marker-size":"small"},"geometry":{"type":"Point","coordinates":[141.81,36.2]}},
{"type":"Feature","properties":{"date":"2021-09-14","M":6.0,"depth km":385,"marker-color":"#1d7f87","marker-size":"small"},"geometry":{"type":"Point","coordinates":[137.99,32.46]}},
{"type":"Feature","properties":{"date":"2021-09-29","M":6.1,"depth km":394,"marker-color":"#1d7f87","marker-size":"small"},"geometry":{"type":"Point","coordinates":[135.65,38.8]}},
{"type":"Feature","properties":{"date":"2021-11-11","M":6.5,"depth km":115,"marker-color":"#1d7f87","marker-size":"medium"},"geometry":{"type":"Point","coordinates":[126.37,23.73]}},
{"type":"Feature","properties":{"date":"2021-11-29","M":6.4,"depth km":90,"marker-color":"#1d7f87","marker-size":"small"},"geometry":{"type":"Point","coordinates":[142.37,31.3]}},
{"type":"Feature","properties":{"date":"2021-12-09","M":6.1,"depth km":14,"marker-color":"#ff7350","marker-size":"small"},"geometry":{"type":"Point","coordinates":[129.45,29.34]}},
{"type":"Feature","properties":{"date":"2021-12-26","M":6.1,"depth km":39,"marker-color":"#f2b134","marker-size":"small"},"geometry":{"type":"Point","coordinates":[125.64,25.14]}},
{"type":"Feature","properties":{"date":"2022-01-03","M":6.3,"depth km":27,"marker-color":"#ff7350","marker-size":"small"},"geometry":{"type":"Point","coordinates":[122.21,23.95]}},
{"type":"Feature","properties":{"date":"2022-01-04","M":6.1,"depth km":77,"marker-color":"#1d7f87","marker-size":"small"},"geometry":{"type":"Point","coordinates":[142.11,27.06]}},
{"type":"Feature","properties":{"date":"2022-01-22","M":6.6,"depth km":45,"marker-color":"#f2b134","marker-size":"medium"},"geometry":{"type":"Point","coordinates":[132.07,32.72]}},
{"type":"Feature","properties":{"date":"2022-03-16","M":7.4,"depth km":57,"marker-color":"#f2b134","marker-size":"large"},"geometry":{"type":"Point","coordinates":[141.63,37.7]}},
{"type":"Feature","properties":{"date":"2022-03-23","M":6.6,"depth km":44,"marker-color":"#f2b134","marker-size":"medium"},"geometry":{"type":"Point","coordinates":[121.5,23.4]}},
{"type":"Feature","properties":{"date":"2022-05-09","M":6.6,"depth km":19,"marker-color":"#ff7350","marker-size":"medium"},"geometry":{"type":"Point","coordinates":[122.5,23.94]}},
{"type":"Feature","properties":{"date":"2022-05-22","M":6.0,"depth km":5,"marker-color":"#ff7350","marker-size":"small"},"geometry":{"type":"Point","coordinates":[141.4,36.78]}},
{"type":"Feature","properties":{"date":"2022-05-23","M":6.1,"depth km":37,"marker-color":"#f2b134","marker-size":"small"},"geometry":{"type":"Point","coordinates":[141.43,33.19]}},
{"type":"Feature","properties":{"date":"2022-06-21","M":6.1,"depth km":48,"marker-color":"#f2b134","marker-size":"small"},"geometry":{"type":"Point","coordinates":[142.74,27.95]}},
{"type":"Feature","properties":{"date":"2022-08-07","M":6.0,"depth km":0,"marker-color":"#ff7350","marker-size":"small"},"geometry":{"type":"Point","coordinates":[147.73,43.73]}},
{"type":"Feature","properties":{"date":"2022-09-18","M":7.3,"depth km":3,"marker-color":"#ff7350","marker-size":"large"},"geometry":{"type":"Point","coordinates":[121.32,23.12]}},
{"type":"Feature","properties":{"date":"2022-09-18","M":6.0,"depth km":8,"marker-color":"#ff7350","marker-size":"small"},"geometry":{"type":"Point","coordinates":[125.92,26.35]}},
{"type":"Feature","properties":{"date":"2022-11-14","M":6.4,"depth km":362,"marker-color":"#1d7f87","marker-size":"small"},"geometry":{"type":"Point","coordinates":[137.43,33.84]}},
{"type":"Feature","properties":{"date":"2022-12-13","M":6.0,"depth km":37,"marker-color":"#f2b134","marker-size":"small"},"geometry":{"type":"Point","coordinates":[129.41,27.6]}},
{"type":"Feature","properties":{"date":"2023-02-25","M":6.0,"depth km":63,"marker-color":"#f2b134","marker-size":"small"},"geometry":{"type":"Point","coordinates":[145.07,42.76]}},
{"type":"Feature","properties":{"date":"2023-05-01","M":6.4,"depth km":18,"marker-color":"#ff7350","marker-size":"small"},"geometry":{"type":"Point","coordinates":[128.73,26.04]}},
{"type":"Feature","properties":{"date":"2023-05-05","M":6.5,"depth km":12,"marker-color":"#ff7350","marker-size":"medium"},"geometry":{"type":"Point","coordinates":[137.3,37.54]}},
{"type":"Feature","properties":{"date":"2023-05-26","M":6.2,"depth km":50,"marker-color":"#f2b134","marker-size":"small"},"geometry":{"type":"Point","coordinates":[140.67,35.64]}},
{"type":"Feature","properties":{"date":"2023-05-30","M":6.5,"depth km":97,"marker-color":"#1d7f87","marker-size":"medium"},"geometry":{"type":"Point","coordinates":[143.26,24.05]}},
{"type":"Feature","properties":{"date":"2023-06-11","M":6.2,"depth km":136,"marker-color":"#1d7f87","marker-size":"small"},"geometry":{"type":"Point","coordinates":[141.91,42.56]}},
{"type":"Feature","properties":{"date":"2023-06-28","M":6.3,"depth km":518,"marker-color":"#1d7f87","marker-size":"small"},"geometry":{"type":"Point","coordinates":[134.46,42.16]}},
{"type":"Feature","properties":{"date":"2023-08-25","M":6.0,"depth km":15,"marker-color":"#ff7350","marker-size":"small"},"geometry":{"type":"Point","coordinates":[143.33,39.49]}},
{"type":"Feature","properties":{"date":"2023-09-18","M":6.5,"depth km":182,"marker-color":"#1d7f87","marker-size":"medium"},"geometry":{"type":"Point","coordinates":[125.22,26.48]}},
{"type":"Feature","properties":{"date":"2023-09-29","M":6.2,"depth km":30,"marker-color":"#f2b134","marker-size":"small"},"geometry":{"type":"Point","coordinates":[148.9,44.38]}},
{"type":"Feature","properties":{"date":"2023-10-03","M":6.4,"depth km":22,"marker-color":"#ff7350","marker-size":"small"},"geometry":{"type":"Point","coordinates":[139.82,29.75]}},
{"type":"Feature","properties":{"date":"2023-10-05","M":6.5,"depth km":17,"marker-color":"#ff7350","marker-size":"medium"},"geometry":{"type":"Point","coordinates":[139.77,29.72]}},
{"type":"Feature","properties":{"date":"2023-10-16","M":6.0,"depth km":33,"marker-color":"#f2b134","marker-size":"small"},"geometry":{"type":"Point","coordinates":[125.58,25.17]}},
{"type":"Feature","properties":{"date":"2024-01-01","M":7.6,"depth km":16,"marker-color":"#ff7350","marker-size":"large"},"geometry":{"type":"Point","coordinates":[137.27,37.5]}},
{"type":"Feature","properties":{"date":"2024-04-02","M":6.0,"depth km":71,"marker-color":"#1d7f87","marker-size":"small"},"geometry":{"type":"Point","coordinates":[141.72,40.13]}},
{"type":"Feature","properties":{"date":"2024-04-03","M":7.7,"depth km":23,"marker-color":"#ff7350","marker-size":"large"},"geometry":{"type":"Point","coordinates":[121.6,23.84]}},
{"type":"Feature","properties":{"date":"2024-04-27","M":6.7,"depth km":515,"marker-color":"#1d7f87","marker-size":"medium"},"geometry":{"type":"Point","coordinates":[139.8,27.91]}},
{"type":"Feature","properties":{"date":"2024-07-08","M":6.4,"depth km":598,"marker-color":"#1d7f87","marker-size":"small"},"geometry":{"type":"Point","coordinates":[139.28,27.04]}},
{"type":"Feature","properties":{"date":"2024-08-08","M":7.1,"depth km":31,"marker-color":"#f2b134","marker-size":"large"},"geometry":{"type":"Point","coordinates":[131.72,31.74]}},
{"type":"Feature","properties":{"date":"2024-08-10","M":6.7,"depth km":447,"marker-color":"#1d7f87","marker-size":"medium"},"geometry":{"type":"Point","coordinates":[145.0,46.8]}},
{"type":"Feature","properties":{"date":"2024-11-07","M":6.3,"depth km":0,"marker-color":"#ff7350","marker-size":"small"},"geometry":{"type":"Point","coordinates":[143.5,25.53]}},
{"type":"Feature","properties":{"date":"2024-11-26","M":6.6,"depth km":7,"marker-color":"#ff7350","marker-size":"medium"},"geometry":{"type":"Point","coordinates":[136.39,37.01]}},
{"type":"Feature","properties":{"date":"2024-12-27","M":6.2,"depth km":67,"marker-color":"#f2b134","marker-size":"small"},"geometry":{"type":"Point","coordinates":[142.35,30.59]}}
]}
```

<!-- MAP_END -->

Every dot is one of the 43,880 M4+ earthquakes of 1983-2024, at its true depth (no vertical exaggeration): pale = shallow,
teal = deep, orange = the first M5+ mainshocks this research is about. The sinking Pacific plate shows up as a slanted
sheet of dots. In 2011 there were 6,183 M4+ shocks but only 74 first mainshocks, close to other years (42-70).
These are past earthquakes, not predictions. Page source and data: [docs/3d](docs/3d).

点の 1 つ 1 つが地震です（1983〜2024 年、M4 以上、43,880 回）。白っぽい点は浅く、青緑は深く、橙は「一発目」の M5 以上です。沈み込むプレートの形が見えます。過去の記録で、予測ではありません。

*Source / 出典: 気象庁「地震月報（カタログ編）」を加工して作成 (processed from the JMA catalogue). Relief: NOAA NCEI ETOPO 2022 (heights drawn 6x; earthquake depths to scale). Coastline: Natural Earth.*

## 2. What the problem looks like (earlier world stage) / 地図で見る（以前の世界の舞台）

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/img/activity_map_dark.gif">
  <img alt="Animated world map 2019-2024: blue cells by past M5+ activity, orange dots where first M6+ mainshocks struck" src="docs/img/activity_map_light.gif">
</picture>

Each frame is one month, 2019-2024. Blue cells are the 1-degree cells the world stage watched (cells with at least two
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

## 4. What was tried and did not help so far / まだ効いていないもの

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/img/tested_sources_dark.png">
  <img alt="Effect size against coverage for 70 non-earthquake data sources; none reaches the zone worth a full test" src="docs/img/tested_sources_light.png">
</picture>

Satellites, the ionosphere, ocean height and temperature, gravity, gas, the atmosphere and more were each tested for
a signal before first mainshocks. None showed one big enough to be worth a full test at the sizes measured.
A "no" is a result too: it tells the next researcher where the hint is *not* at this size, and the search continues
with new data and new methods. The picture and its 70 readings belong to the earlier world stage.

On the Japan stage, about 50 readings of Japanese data other than the earthquake list have been made so far: ground
movement (GNSS), tides, sea temperature, currents and height, rain, snow, air pressure and soil wetness, the ionosphere,
geomagnetism, slow earthquakes, ground vibration, volcanoes, active faults, geology, gravity, heat flow, strainmeters, plant and animal dates, water quality and more. None
improved the score in the forms tried: on average they did no better than the same data with the years or places shifted
on purpose. The one thing that helped was the small earthquakes in JMA's own list.

衛星・電離圏・海洋・重力・ガスなど 70 種類を試し、いまの規模ではどれも十分な信号を示していません（「効かない」も結果です）。図の 70 種類は以前の世界の舞台での結果です。日本の舞台では、地面の動き・潮位・海・雨や雪・気圧・電離圏・地磁気・スロー地震・地面の揺れ・火山・活断層・地質・ひずみ計・動植物の季節・水質など約 50 回分を読みましたが、試した形ではどれも、わざと年や場所をずらしたデータと差がありませんでした。効いたのは、気象庁の記録にある小さな地震だけです。

## 5. Read this before quoting a number / 数字を引用する前に

- **Scope.** The 1,032 watched cells contain 0.935 of the first M5+ mainshocks around Japan. Cells are 0.5 degrees wide
  and days are scored in 3-day steps; a day counts as "before" when a first mainshock follows within 34 days.
- **Which years.** 2003-2024 was also used to decide which earthquake columns to keep, so 0.781 may flatter the model a
  little; 1988-1997 reads 0.731 and 1998-2002 reads 0.755. Only 2025-2026 was untouched.
- **Better-looking variants exist and are not quoted.** Some combined models read up to 0.796 on 2003-2024, but on
  2025-2026 they did no better than the plain one.
- **Uneven by region.** Kanto-Izu reads 0.730 and Chubu-Kinki 0.671 (2003-2024), below the average.
- **Final catalogue.** Up to 2024 the score uses the JMA catalogue as finally revised, not as it stood on each day.
- **World-stage numbers** (0.778 / 0.787 and everything up to update 200) are past records.
- **Old 0.90+ numbers.** The 0.90-0.92 AUCs in older updates (mostly 55-116) are pooled figures carried by aftershocks,
  not skill at first mainshocks; the goal of 0.90 has not been reached (full note in [docs/RESEARCH.md](docs/RESEARCH.md)).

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
- Japan-stage readings (update 201 on; aggregate results only, no source data redistributed): 気象庁 (JMA: earthquake bulletin and daily lists, intensity, tide, AMeDAS, radiosonde, ocean analyses, typhoon tracks, volcanic bulletins, borehole strain, phenology, Kakioka geomagnetism; JRA-3Q reanalysis, CC BY-NC-SA 4.0), Nevada Geodetic Laboratory (GNSS), NIED (Hi-net [10.17598/NIED.0003](https://doi.org/10.17598/NIED.0003), F-net [10.17598/NIED.0005](https://doi.org/10.17598/NIED.0005), S-net [10.17598/NIED.0007](https://doi.org/10.17598/NIED.0007), J-SHIS), 日本海洋データセンター (JODC: tide, J-EGG500), Slow Earthquake Database (Kano et al. 2018, [10.1785/0220180021](https://doi.org/10.1785/0220180021)), Japan University Network Earthquake Catalog Hypocenters File, 地質調査総合センター (GSJ/AIST, processed), 国立環境研究所 環境展望台, 国立環境研究所「環境数値データベース」公共用水域水質検体値データファイル (processed), 地震調査研究推進本部 (monthly evaluations), NICT (ionosonde), Nagoya University ISEE, IISEE / Utsu catalogue of damaging earthquakes, 国土地理院 (elevation tiles; [地磁気測量](https://vldb.gsi.go.jp/sokuchi/geomag/); [一等水準点検測成果集録](https://vldb.gsi.go.jp/sokuchi/level/KENSOKUSYUROKU/), town positions from 歴史的行政区域データセット, CC BY 4.0), intermediate-depth earthquake catalogue of Zhai et al. 2023 ([10.17632/4fk4ybnfhg.1](https://doi.org/10.17632/4fk4ybnfhg.1), CC BY 4.0)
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
- 🔒 Raw-data analysis rules shared with the Kaggle, SIGNATE and DrivenData competitions / 生データ解析の手法・決まり事（Kaggle・SIGNATE・DrivenData の各コンペと地震解析で共通）: <https://github.com/yasumorishima/kaggle-notes/blob/main/raw-data-analysis.md> (private)
