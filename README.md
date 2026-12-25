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

**Or turn it right here / ここでそのまま回せます** (drag to turn, buttons to zoom / ドラッグで回転、右下のボタンで拡大)

<!-- STL_START -->

```stl
solid japan
facet normal -0.2 0.1 1
outer loop
vertex 79.5 95.5 0.2
vertex 80.4 99.1 0
vertex 75.6 91 0
endloop
endfacet
facet normal 0.1 0.6 0.8
outer loop
vertex 80.4 99.1 0
vertex 81 98 0.8
vertex 83.9 98.8 0
endloop
endfacet
facet normal 0.3 -0.4 0.8
outer loop
vertex 81 98 0.8
vertex 79.5 95.5 0.2
vertex 83.9 98.8 0
endloop
endfacet
facet normal -0.6 0.2 0.8
outer loop
vertex 79.5 95.5 0.2
vertex 81 98 0.8
vertex 80.4 99.1 0
endloop
endfacet
facet normal 0 -0.1 1
outer loop
vertex 77 91.3 0
vertex 79.5 95.5 0.2
vertex 75.6 91 0
endloop
endfacet
facet normal 0 0 1
outer loop
vertex 76 89.8 0
vertex 77 91.3 0
vertex 75.6 91 0
endloop
endfacet
facet normal 0 0 1
outer loop
vertex 77 89.1 0
vertex 77 91.3 0
vertex 76 89.8 0
endloop
endfacet
facet normal -0.9 0.5 0
outer loop
vertex 80.4 99.1 -1.2
vertex 75.6 91 -1.2
vertex 75.6 91 0
endloop
endfacet
facet normal -0.9 0.5 0
outer loop
vertex 80.4 99.1 -1.2
vertex 75.6 91 0
vertex 80.4 99.1 0
endloop
endfacet
facet normal -0.9 -0.3 0
outer loop
vertex 75.6 91 -1.2
vertex 76 89.8 -1.2
vertex 76 89.8 0
endloop
endfacet
facet normal -0.9 -0.3 0
outer loop
vertex 75.6 91 -1.2
vertex 76 89.8 0
vertex 75.6 91 0
endloop
endfacet
facet normal -0.6 -0.8 0
outer loop
vertex 76 89.8 -1.2
vertex 77 89.1 -1.2
vertex 77 89.1 0
endloop
endfacet
facet normal -0.6 -0.8 0
outer loop
vertex 76 89.8 -1.2
vertex 77 89.1 0
vertex 76 89.8 0
endloop
endfacet
facet normal 1 0 0
outer loop
vertex 77 89.1 -1.2
vertex 77 91.3 -1.2
vertex 77 91.3 0
endloop
endfacet
facet normal 1 0 0
outer loop
vertex 77 89.1 -1.2
vertex 77 91.3 0
vertex 77 89.1 0
endloop
endfacet
facet normal 0.7 -0.7 0
outer loop
vertex 77 91.3 -1.2
vertex 83.9 98.8 -1.2
vertex 83.9 98.8 0
endloop
endfacet
facet normal 0.7 -0.7 0
outer loop
vertex 77 91.3 -1.2
vertex 83.9 98.8 0
vertex 77 91.3 0
endloop
endfacet
facet normal 0.1 1 0
outer loop
vertex 83.9 98.8 -1.2
vertex 80.4 99.1 -1.2
vertex 80.4 99.1 0
endloop
endfacet
facet normal 0.1 1 0
outer loop
vertex 83.9 98.8 -1.2
vertex 80.4 99.1 0
vertex 83.9 98.8 0
endloop
endfacet
facet normal 0.3 0.1 1
outer loop
vertex -41 -26.5 0.4
vertex -39.5 -27.1 0
vertex -40.1 -25.1 0
endloop
endfacet
facet normal 0.2 -0.2 1
outer loop
vertex -50.5 -41.5 0.8
vertex -48 -40.5 0.4
vertex -49.5 -39.5 1
endloop
endfacet
facet normal 0.6 0 0.8
outer loop
vertex -44 -43.5 0.1
vertex -45 -46.5 0.8
vertex -44.3 -50.4 0
endloop
endfacet
facet normal 0 0 1
outer loop
vertex -55 -51.3 0
vertex -54.8 -49.8 0
vertex -55.9 -49.4 0
endloop
endfacet
facet normal -0.2 -0.2 1
outer loop
vertex -58.8 -30.5 0
vertex -58 -29 0.4
vertex -59.9 -29.1 0
endloop
endfacet
facet normal -0.2 0 1
outer loop
vertex -58 -29 0.4
vertex -59.6 -27.3 0
vertex -59.9 -29.1 0
endloop
endfacet
facet normal 0.2 0.4 0.9
outer loop
vertex -58 -29 0.4
vertex -57.1 -28.5 0
vertex -59.6 -27.3 0
endloop
endfacet
facet normal 0 0 1
outer loop
vertex -55.5 -26.7 0
vertex -57 -25.5 0
vertex -57.1 -28.5 0
endloop
endfacet
facet normal -0.4 0.3 0.9
outer loop
vertex -55 -27.5 0.5
vertex -55.5 -26.7 0
vertex -57.1 -28.5 0
endloop
endfacet
facet normal -0.3 0 0.9
outer loop
vertex -53.5 -43 0.5
vertex -54.8 -41.8 0
vertex -55.1 -45.2 0
endloop
endfacet
facet normal -0.1 0.3 0.9
outer loop
vertex -42.9 -26 0
vertex -41 -26.5 0.4
vertex -40.1 -25.1 0
endloop
endfacet
facet normal -0.1 0.4 0.9
outer loop
vertex -45.5 -29 0.8
vertex -47 -28.5 0.4
vertex -48 -30 1
endloop
endfacet
facet normal -0.1 0.2 1
outer loop
vertex -44 -43.5 0.1
vertex -46.5 -45 0.3
vertex -45 -46.5 0.8
endloop
endfacet
facet normal 0.3 -0.5 0.8
outer loop
vertex -46.3 -51.4 0
vertex -48 -51.5 0.5
vertex -51 -54.2 0
endloop
endfacet
facet normal 0.3 0.3 0.9
outer loop
vertex -48 -51.5 0.5
vertex -46.3 -51.4 0
vertex -47.4 -50.4 0
endloop
endfacet
facet normal -0.2 0.1 1
outer loop
vertex -46.5 -45 0.3
vertex -47 -47.5 0.3
vertex -45 -46.5 0.8
endloop
endfacet
facet normal 0 0.3 1
outer loop
vertex -49 -48.5 0.6
vertex -47 -47.5 0.3
vertex -49.4 -46.4 0
endloop
endfacet
facet normal -0.2 -0.1 1
outer loop
vertex -52.5 -46 0.4
vertex -53.5 -43 0.5
vertex -55.1 -45.2 0
endloop
endfacet
facet normal -0.2 -0.1 1
outer loop
vertex -53.7 -47.8 0
vertex -52.5 -46 0.4
vertex -55.1 -45.2 0
endloop
endfacet
facet normal 0 -0.2 1
outer loop
vertex -51.3 -47.7 0
vertex -52.5 -46 0.4
vertex -53.7 -47.8 0
endloop
endfacet
facet normal -0.6 0.1 0.8
outer loop
vertex -49.7 -48 0
vertex -49 -48.5 0.6
vertex -49.4 -46.4 0
endloop
endfacet
facet normal -0.2 0 1
outer loop
vertex -48 -51.5 0.5
vertex -50.8 -51.2 0
vertex -51 -54.2 0
endloop
endfacet
facet normal -0.1 -0.2 1
outer loop
vertex -56.4 -31.5 0
vertex -58 -29 0.4
vertex -58.8 -30.5 0
endloop
endfacet
facet normal -0.4 -0.1 0.9
outer loop
vertex -57.1 -28.5 0
vertex -56.4 -31.5 0
vertex -55.5 -31 0.4
endloop
endfacet
facet normal 0.4 0.1 0.9
outer loop
vertex -58 -29 0.4
vertex -56.4 -31.5 0
vertex -57.1 -28.5 0
endloop
endfacet
facet normal 0 0 1
outer loop
vertex -57.5 -33.4 0
vertex -59.4 -32.3 0
vertex -57.4 -34.7 0
endloop
endfacet
facet normal 0.1 -0.3 0.9
outer loop
vertex -50 -33.5 0.2
vertex -48.5 -33 0.2
vertex -48 -30 1
endloop
endfacet
facet normal -0.2 0.2 0.9
outer loop
vertex -50.5 -41.5 0.8
vertex -51.6 -39.3 0
vertex -53.5 -43 0.5
endloop
endfacet
facet normal -0.2 0.2 1
outer loop
vertex -51.6 -39.3 0
vertex -54.8 -41.8 0
vertex -53.5 -43 0.5
endloop
endfacet
facet normal -0.4 0.1 0.9
outer loop
vertex -51.6 -39.3 0
vertex -50.5 -41.5 0.8
vertex -49.5 -39.5 1
endloop
endfacet
facet normal -0.4 0.2 0.9
outer loop
vertex -49.9 -35.9 0
vertex -51.6 -39.3 0
vertex -49.5 -39.5 1
endloop
endfacet
facet normal 0.1 -0.3 0.9
outer loop
vertex -45.5 -39.5 1.5
vertex -44 -43.5 0.1
vertex -43 -40.5 0.8
endloop
endfacet
facet normal 0.1 -0.4 0.9
outer loop
vertex -48 -40.5 0.4
vertex -47.5 -37.5 1.6
vertex -49.5 -39.5 1
endloop
endfacet
facet normal -0.5 0.2 0.9
outer loop
vertex -47.5 -37.5 1.6
vertex -49.9 -35.9 0
vertex -49.5 -39.5 1
endloop
endfacet
facet normal -0.3 -0.3 0.9
outer loop
vertex -45.5 -39.5 1.5
vertex -47.5 -37.5 1.6
vertex -48 -40.5 0.4
endloop
endfacet
facet normal -0.2 -0.2 1
outer loop
vertex -47.5 -37.5 1.6
vertex -45.5 -39.5 1.5
vertex -46.5 -37.5 1.8
endloop
endfacet
facet normal 0.3 -0.2 0.9
outer loop
vertex -42.5 -35 1.5
vertex -40.8 -38.5 0
vertex -39 -34.5 0.4
endloop
endfacet
facet normal 0.3 -0.2 0.9
outer loop
vertex -39 -34.5 0.4
vertex -40.8 -38.5 0
vertex -36.6 -33.3 0
endloop
endfacet
facet normal 0.6 -0.4 0.7
outer loop
vertex -44 -43.5 0.1
vertex -40.8 -38.5 0
vertex -43 -40.5 0.8
endloop
endfacet
facet normal 0.1 0 1
outer loop
vertex -40.8 -38.5 0
vertex -44 -43.5 0.1
vertex -44.3 -50.4 0
endloop
endfacet
facet normal 0.3 0 0.9
outer loop
vertex -45.5 -39.5 1.5
vertex -44 -35.5 0.9
vertex -46.5 -37.5 1.8
endloop
endfacet
facet normal -0.2 -0.4 0.9
outer loop
vertex -44 -35.5 0.9
vertex -40.8 -38.5 0
vertex -42.5 -35 1.5
endloop
endfacet
facet normal 0.3 0 1
outer loop
vertex -44 -35.5 0.9
vertex -45.5 -39.5 1.5
vertex -43 -40.5 0.8
endloop
endfacet
facet normal 0.3 0 0.9
outer loop
vertex -40.8 -38.5 0
vertex -44 -35.5 0.9
vertex -43 -40.5 0.8
endloop
endfacet
facet normal 0.1 0.2 1
outer loop
vertex -38.2 -32.8 0
vertex -39 -34.5 0.4
vertex -36.6 -33.3 0
endloop
endfacet
facet normal 0.1 0.4 0.9
outer loop
vertex -46.5 -27 0.9
vertex -42.9 -26 0
vertex -45.3 -25.3 0
endloop
endfacet
facet normal 0.2 0 1
outer loop
vertex -46.5 -27 0.9
vertex -45.5 -29 0.8
vertex -42.9 -26 0
endloop
endfacet
facet normal -0.3 -0.2 0.9
outer loop
vertex -45.5 -29 0.8
vertex -46.5 -27 0.9
vertex -47 -28.5 0.4
endloop
endfacet
facet normal 0.2 0 1
outer loop
vertex -44 -35.5 0.9
vertex -43.5 -33 0.7
vertex -45.5 -34 1.2
endloop
endfacet
facet normal -0.4 0.1 0.9
outer loop
vertex -43.5 -33 0.7
vertex -44 -35.5 0.9
vertex -42.5 -35 1.5
endloop
endfacet
facet normal 0.2 0.4 0.9
outer loop
vertex -43.5 -33 0.7
vertex -42.5 -35 1.5
vertex -39 -34.5 0.4
endloop
endfacet
facet normal 0.2 -0.2 1
outer loop
vertex -47.5 -42 1
vertex -46.5 -45 0.3
vertex -44 -43.5 0.1
endloop
endfacet
facet normal -0.4 0.2 0.9
outer loop
vertex -47.5 -42 1
vertex -45.5 -39.5 1.5
vertex -48 -40.5 0.4
endloop
endfacet
facet normal 0.1 -0.3 1
outer loop
vertex -45.5 -39.5 1.5
vertex -47.5 -42 1
vertex -44 -43.5 0.1
endloop
endfacet
facet normal 0 0.3 0.9
outer loop
vertex -50.5 -41.5 0.8
vertex -47.5 -42 1
vertex -48 -40.5 0.4
endloop
endfacet
facet normal 0.2 -0.1 1
outer loop
vertex -46.8 -49.5 0
vertex -49 -48.5 0.6
vertex -47.4 -50.4 0
endloop
endfacet
facet normal 0.2 -0.1 1
outer loop
vertex -46.8 -49.5 0
vertex -47 -47.5 0.3
vertex -49 -48.5 0.6
endloop
endfacet
facet normal -0.1 -0.2 1
outer loop
vertex -45 -46.5 0.8
vertex -46.8 -49.5 0
vertex -44.3 -50.4 0
endloop
endfacet
facet normal -0.1 -0.2 1
outer loop
vertex -47 -47.5 0.3
vertex -46.8 -49.5 0
vertex -45 -46.5 0.8
endloop
endfacet
facet normal -0.2 -0.3 0.9
outer loop
vertex -47 -47.5 0.3
vertex -48 -45 0.8
vertex -49.4 -46.4 0
endloop
endfacet
facet normal 0.3 0 1
outer loop
vertex -48 -45 0.8
vertex -47 -47.5 0.3
vertex -46.5 -45 0.3
endloop
endfacet
facet normal 0.2 -0.1 1
outer loop
vertex -50.7 -46.3 0
vertex -52.5 -46 0.4
vertex -51.3 -47.7 0
endloop
endfacet
facet normal 0.1 0.5 0.9
outer loop
vertex -49.5 -49 0.5
vertex -49.7 -48 0
vertex -51.3 -47.7 0
endloop
endfacet
facet normal -0.4 0.3 0.8
outer loop
vertex -49.7 -48 0
vertex -49.5 -49 0.5
vertex -49 -48.5 0.6
endloop
endfacet
facet normal 0.1 -0.2 1
outer loop
vertex -49 -48.5 0.6
vertex -49.5 -49 0.5
vertex -47.4 -50.4 0
endloop
endfacet
facet normal -0.2 0.1 1
outer loop
vertex -54.8 -49.8 0
vertex -53 -49 0.3
vertex -53.7 -47.8 0
endloop
endfacet
facet normal 0.1 -0.1 1
outer loop
vertex -50.8 -51.2 0
vertex -53 -49 0.3
vertex -51.6 -52.5 0
endloop
endfacet
facet normal 0 -0.1 1
outer loop
vertex -53 -49 0.3
vertex -55 -51.3 0
vertex -51.6 -52.5 0
endloop
endfacet
facet normal -0.2 0 1
outer loop
vertex -53 -49 0.3
vertex -54.8 -49.8 0
vertex -55 -51.3 0
endloop
endfacet
facet normal 0 0 1
outer loop
vertex -56 -33.4 0
vertex -57.5 -33.4 0
vertex -57.4 -34.7 0
endloop
endfacet
facet normal 0 0 1
outer loop
vertex -55.2 -34 0
vertex -56 -33.4 0
vertex -57.4 -34.7 0
endloop
endfacet
facet normal -0.1 0.6 0.8
outer loop
vertex -47.5 -37.5 1.6
vertex -48.5 -36 0.3
vertex -49.9 -35.9 0
endloop
endfacet
facet normal 0.4 -0.2 0.9
outer loop
vertex -43.5 -33 0.7
vertex -44.5 -31 1.6
vertex -45.5 -34 1.2
endloop
endfacet
facet normal -0.1 0.4 0.9
outer loop
vertex -44.5 -31 1.6
vertex -45.5 -29 0.8
vertex -48 -30 1
endloop
endfacet
facet normal -0.2 -0.2 0.9
outer loop
vertex -48.5 -33 0.2
vertex -44.5 -31 1.6
vertex -48 -30 1
endloop
endfacet
facet normal -0.3 0 0.9
outer loop
vertex -44.5 -31 1.6
vertex -48.5 -33 0.2
vertex -45.5 -34 1.2
endloop
endfacet
facet normal 0.4 -0.1 0.9
outer loop
vertex -47.5 -42 1
vertex -48.5 -44 1.2
vertex -46.5 -45 0.3
endloop
endfacet
facet normal 0.3 -0.3 0.9
outer loop
vertex -48.5 -44 1.2
vertex -48 -45 0.8
vertex -46.5 -45 0.3
endloop
endfacet
facet normal 0 0.1 1
outer loop
vertex -48.5 -44 1.2
vertex -47.5 -42 1
vertex -50.5 -41.5 0.8
endloop
endfacet
facet normal 0.2 0.1 1
outer loop
vertex -51.9 -48.5 0
vertex -53 -49 0.3
vertex -50.8 -51.2 0
endloop
endfacet
facet normal 0 0 1
outer loop
vertex -51.9 -48.5 0
vertex -51.3 -47.7 0
vertex -53.7 -47.8 0
endloop
endfacet
facet normal 0.1 0.3 0.9
outer loop
vertex -53 -49 0.3
vertex -51.9 -48.5 0
vertex -53.7 -47.8 0
endloop
endfacet
facet normal -0.1 0.4 0.9
outer loop
vertex -49.4 -50.7 0
vertex -48 -51.5 0.5
vertex -47.4 -50.4 0
endloop
endfacet
facet normal 0 -0.3 1
outer loop
vertex -49.5 -49 0.5
vertex -49.4 -50.7 0
vertex -47.4 -50.4 0
endloop
endfacet
facet normal -0.1 0.4 0.9
outer loop
vertex -49.4 -50.7 0
vertex -50.8 -51.2 0
vertex -48 -51.5 0.5
endloop
endfacet
facet normal -0.5 0.2 0.8
outer loop
vertex -56.4 -31.5 0
vertex -55.5 -32 0.6
vertex -55.5 -31 0.4
endloop
endfacet
facet normal -0.6 -0.1 0.8
outer loop
vertex -56 -33.4 0
vertex -55.5 -32 0.6
vertex -56.4 -31.5 0
endloop
endfacet
facet normal 0.4 0.2 0.9
outer loop
vertex -55.5 -32 0.6
vertex -53.9 -32.1 0
vertex -55.5 -31 0.4
endloop
endfacet
facet normal 0.4 0.2 0.9
outer loop
vertex -53.9 -32.1 0
vertex -54.7 -30.4 0
vertex -55.5 -31 0.4
endloop
endfacet
facet normal 0.2 0.3 0.9
outer loop
vertex -54.7 -30.4 0
vertex -57.1 -28.5 0
vertex -55.5 -31 0.4
endloop
endfacet
facet normal -0.2 -0.2 1
outer loop
vertex -54.7 -30.4 0
vertex -55 -27.5 0.5
vertex -57.1 -28.5 0
endloop
endfacet
facet normal -0.2 -0.1 1
outer loop
vertex -53.6 -29.7 0
vertex -50 -33.5 0.2
vertex -48 -30 1
endloop
endfacet
facet normal 0.1 -0.2 1
outer loop
vertex -54.7 -30.4 0
vertex -53.6 -29.7 0
vertex -55 -27.5 0.5
endloop
endfacet
facet normal 0 0 1
outer loop
vertex -52.8 -35.3 0
vertex -54.2 -34.5 0
vertex -54.7 -36.3 0
endloop
endfacet
facet normal -0.2 -0.1 1
outer loop
vertex -48.5 -36 0.3
vertex -50.3 -34.4 0
vertex -49.9 -35.9 0
endloop
endfacet
facet normal 0.1 -0.2 1
outer loop
vertex -50.3 -34.4 0
vertex -48.5 -33 0.2
vertex -50 -33.5 0.2
endloop
endfacet
facet normal -0.1 0.1 1
outer loop
vertex -50.3 -34.4 0
vertex -48.5 -36 0.3
vertex -48.5 -33 0.2
endloop
endfacet
facet normal 0 0 1
outer loop
vertex -50.3 -34.4 0
vertex -52 -36.1 0
vertex -49.9 -35.9 0
endloop
endfacet
facet normal -0.3 0 0.9
outer loop
vertex -48.5 -33 0.2
vertex -46 -35.5 1
vertex -45.5 -34 1.2
endloop
endfacet
facet normal -0.3 0.1 1
outer loop
vertex -48.5 -36 0.3
vertex -46 -35.5 1
vertex -48.5 -33 0.2
endloop
endfacet
facet normal 0.1 -0.2 1
outer loop
vertex -46 -35.5 1
vertex -44 -35.5 0.9
vertex -45.5 -34 1.2
endloop
endfacet
facet normal 0.1 0.3 0.9
outer loop
vertex -44 -35.5 0.9
vertex -46 -35.5 1
vertex -46.5 -37.5 1.8
endloop
endfacet
facet normal -0.1 0.4 0.9
outer loop
vertex -46 -35.5 1
vertex -47.5 -37.5 1.6
vertex -46.5 -37.5 1.8
endloop
endfacet
facet normal -0.3 0.5 0.8
outer loop
vertex -46 -35.5 1
vertex -48.5 -36 0.3
vertex -47.5 -37.5 1.6
endloop
endfacet
facet normal 0.2 0.4 0.9
outer loop
vertex -47 -25 0.2
vertex -46.5 -27 0.9
vertex -45.3 -25.3 0
endloop
endfacet
facet normal 0.1 0 1
outer loop
vertex -38.5 -32 0.2
vertex -43.5 -33 0.7
vertex -39 -34.5 0.4
endloop
endfacet
facet normal 0 0.3 1
outer loop
vertex -38.5 -32 0.2
vertex -39 -31.1 0
vertex -43.5 -33 0.7
endloop
endfacet
facet normal 0.5 0 0.9
outer loop
vertex -38.2 -32.8 0
vertex -38.5 -32 0.2
vertex -39 -34.5 0.4
endloop
endfacet
facet normal 0.2 -0.2 1
outer loop
vertex -38.5 -32 0.2
vertex -38.2 -32.8 0
vertex -37.3 -31.6 0
endloop
endfacet
facet normal 0.1 0.3 1
outer loop
vertex -39 -31.1 0
vertex -38.5 -32 0.2
vertex -37.3 -31.6 0
endloop
endfacet
facet normal 0.5 -0.1 0.8
outer loop
vertex -41.7 -29.4 0
vertex -44.5 -31 1.6
vertex -43.5 -33 0.7
endloop
endfacet
facet normal 0.1 0.1 1
outer loop
vertex -39 -31.1 0
vertex -41.7 -29.4 0
vertex -43.5 -33 0.7
endloop
endfacet
facet normal 0.2 -0.2 1
outer loop
vertex -41.7 -29.4 0
vertex -39.5 -27.1 0
vertex -41 -26.5 0.4
endloop
endfacet
facet normal 0 0 1
outer loop
vertex -41.7 -29.4 0
vertex -39 -31.1 0
vertex -38.1 -29.6 0
endloop
endfacet
facet normal 0 -0.3 1
outer loop
vertex -49.5 -45 0.4
vertex -50.7 -46.3 0
vertex -49.4 -46.4 0
endloop
endfacet
facet normal -0.2 -0.3 0.9
outer loop
vertex -48 -45 0.8
vertex -49.5 -45 0.4
vertex -49.4 -46.4 0
endloop
endfacet
facet normal -0.2 -0.5 0.8
outer loop
vertex -48.5 -44 1.2
vertex -49.5 -45 0.4
vertex -48 -45 0.8
endloop
endfacet
facet normal -0.5 -0.2 0.9
outer loop
vertex -49.5 -45 0.4
vertex -48.5 -44 1.2
vertex -50.5 -41.5 0.8
endloop
endfacet
facet normal 0 -0.1 1
outer loop
vertex -49.5 -45 0.4
vertex -50.5 -41.5 0.8
vertex -53.5 -43 0.5
endloop
endfacet
facet normal 0 0 1
outer loop
vertex -52.5 -46 0.4
vertex -49.5 -45 0.4
vertex -53.5 -43 0.5
endloop
endfacet
facet normal 0.1 -0.4 0.9
outer loop
vertex -50.7 -46.3 0
vertex -49.5 -45 0.4
vertex -52.5 -46 0.4
endloop
endfacet
facet normal 0 0 1
outer loop
vertex -55 -33.1 0
vertex -56 -33.4 0
vertex -55.2 -34 0
endloop
endfacet
facet normal 0.1 -0.5 0.9
outer loop
vertex -55 -33.1 0
vertex -55.5 -32 0.6
vertex -56 -33.4 0
endloop
endfacet
facet normal 0.3 -0.4 0.9
outer loop
vertex -55.5 -32 0.6
vertex -55 -33.1 0
vertex -53.9 -32.1 0
endloop
endfacet
facet normal 0 0 1
outer loop
vertex -54.2 -34.5 0
vertex -55 -33.1 0
vertex -55.2 -34 0
endloop
endfacet
facet normal -0.2 0.3 0.9
outer loop
vertex -49 -28 0.2
vertex -53.6 -29.7 0
vertex -48 -30 1
endloop
endfacet
facet normal 0.1 -0.3 1
outer loop
vertex -53.6 -29.7 0
vertex -49 -28 0.2
vertex -52.5 -27 0.7
endloop
endfacet
facet normal 0 0.4 0.9
outer loop
vertex -47 -28.5 0.4
vertex -49 -28 0.2
vertex -48 -30 1
endloop
endfacet
facet normal -0.2 -0.2 1
outer loop
vertex -46.5 -27 0.9
vertex -49 -28 0.2
vertex -47 -28.5 0.4
endloop
endfacet
facet normal -0.3 0.2 0.9
outer loop
vertex -47 -25 0.2
vertex -49 -28 0.2
vertex -46.5 -27 0.9
endloop
endfacet
facet normal 0 0 1
outer loop
vertex -49 -28 0.2
vertex -47 -25 0.2
vertex -50.5 -24.5 0.3
endloop
endfacet
facet normal -0.1 -0.3 1
outer loop
vertex -53.6 -29.7 0
vertex -54 -27 0.8
vertex -55 -27.5 0.5
endloop
endfacet
facet normal 0 -0.3 1
outer loop
vertex -54 -27 0.8
vertex -53.6 -29.7 0
vertex -52.5 -27 0.7
endloop
endfacet
facet normal -0.4 0.3 0.9
outer loop
vertex -55 -27.5 0.5
vertex -54 -27 0.8
vertex -55.5 -26.7 0
endloop
endfacet
facet normal 0 0 1
outer loop
vertex -52.9 -33.5 0
vertex -54.2 -34.5 0
vertex -52.8 -35.3 0
endloop
endfacet
facet normal 0 0 1
outer loop
vertex -52.9 -33.5 0
vertex -55 -33.1 0
vertex -54.2 -34.5 0
endloop
endfacet
facet normal 0.1 0.1 1
outer loop
vertex -46.6 -23.1 0
vertex -47 -25 0.2
vertex -45.3 -25.3 0
endloop
endfacet
facet normal 0 0.4 0.9
outer loop
vertex -44.5 -31 1.6
vertex -42.5 -29 0.8
vertex -45.5 -29 0.8
endloop
endfacet
facet normal 0.6 -0.3 0.8
outer loop
vertex -41.7 -29.4 0
vertex -42.5 -29 0.8
vertex -44.5 -31 1.6
endloop
endfacet
facet normal 0 0.3 1
outer loop
vertex -45.5 -29 0.8
vertex -42.5 -29 0.8
vertex -42.9 -26 0
endloop
endfacet
facet normal -0.1 0.2 1
outer loop
vertex -42.9 -26 0
vertex -42.5 -29 0.8
vertex -41 -26.5 0.4
endloop
endfacet
facet normal 0.6 -0.2 0.8
outer loop
vertex -42.5 -29 0.8
vertex -41.7 -29.4 0
vertex -41 -26.5 0.4
endloop
endfacet
facet normal 0 0.3 1
outer loop
vertex -53.6 -24.4 0
vertex -54 -27 0.8
vertex -52.5 -27 0.7
endloop
endfacet
facet normal -0.4 0.3 0.9
outer loop
vertex -54 -27 0.8
vertex -53.6 -24.4 0
vertex -55.5 -26.7 0
endloop
endfacet
facet normal 0 -0.1 1
outer loop
vertex -47 -25 0.2
vertex -47.5 -23.5 0.4
vertex -50.5 -24.5 0.3
endloop
endfacet
facet normal 0.4 0 0.9
outer loop
vertex -46.6 -23.1 0
vertex -47.5 -23.5 0.4
vertex -47 -25 0.2
endloop
endfacet
facet normal -0.1 0.1 1
outer loop
vertex -47.5 -23.5 0.4
vertex -50.9 -22.4 0
vertex -50.5 -24.5 0.3
endloop
endfacet
facet normal 0 0.2 1
outer loop
vertex -50.9 -22.4 0
vertex -47.5 -23.5 0.4
vertex -46 -21.5 0
endloop
endfacet
facet normal 0.4 -0.2 0.9
outer loop
vertex -47.5 -23.5 0.4
vertex -46.6 -23.1 0
vertex -46 -21.5 0
endloop
endfacet
facet normal -0.3 0.1 1
outer loop
vertex -50.9 -22.4 0
vertex -51.4 -23.9 0
vertex -50.5 -24.5 0.3
endloop
endfacet
facet normal 0.2 0.3 0.9
outer loop
vertex -51.9 -25.2 0
vertex -53.6 -24.4 0
vertex -52.5 -27 0.7
endloop
endfacet
facet normal 0.2 0.3 0.9
outer loop
vertex -49 -28 0.2
vertex -51.9 -25.2 0
vertex -52.5 -27 0.7
endloop
endfacet
facet normal -0.2 -0.1 1
outer loop
vertex -51.9 -25.2 0
vertex -49 -28 0.2
vertex -50.5 -24.5 0.3
endloop
endfacet
facet normal -0.3 0.1 1
outer loop
vertex -51.4 -23.9 0
vertex -51.9 -25.2 0
vertex -50.5 -24.5 0.3
endloop
endfacet
facet normal 0 0 1
outer loop
vertex -52.8 -24.3 0
vertex -51.9 -25.2 0
vertex -51.4 -23.9 0
endloop
endfacet
facet normal 0.3 1 0
outer loop
vertex -36.6 -33.3 -1.2
vertex -38.2 -32.8 -1.2
vertex -38.2 -32.8 0
endloop
endfacet
facet normal 0.3 1 0
outer loop
vertex -36.6 -33.3 -1.2
vertex -38.2 -32.8 0
vertex -36.6 -33.3 0
endloop
endfacet
facet normal 0.8 -0.6 0
outer loop
vertex -38.2 -32.8 -1.2
vertex -37.3 -31.6 -1.2
vertex -37.3 -31.6 0
endloop
endfacet
facet normal 0.8 -0.6 0
outer loop
vertex -38.2 -32.8 -1.2
vertex -37.3 -31.6 0
vertex -38.2 -32.8 0
endloop
endfacet
facet normal 0.3 1 0
outer loop
vertex -37.3 -31.6 -1.2
vertex -39 -31.1 -1.2
vertex -39 -31.1 0
endloop
endfacet
facet normal 0.3 1 0
outer loop
vertex -37.3 -31.6 -1.2
vertex -39 -31.1 0
vertex -37.3 -31.6 0
endloop
endfacet
facet normal 0.9 -0.5 0
outer loop
vertex -39 -31.1 -1.2
vertex -38.1 -29.6 -1.2
vertex -38.1 -29.6 0
endloop
endfacet
facet normal 0.9 -0.5 0
outer loop
vertex -39 -31.1 -1.2
vertex -38.1 -29.6 0
vertex -39 -31.1 0
endloop
endfacet
facet normal 0.1 1 0
outer loop
vertex -38.1 -29.6 -1.2
vertex -41.7 -29.4 -1.2
vertex -41.7 -29.4 0
endloop
endfacet
facet normal 0.1 1 0
outer loop
vertex -38.1 -29.6 -1.2
vertex -41.7 -29.4 0
vertex -38.1 -29.6 0
endloop
endfacet
facet normal 0.7 -0.7 0
outer loop
vertex -41.7 -29.4 -1.2
vertex -39.5 -27.1 -1.2
vertex -39.5 -27.1 0
endloop
endfacet
facet normal 0.7 -0.7 0
outer loop
vertex -41.7 -29.4 -1.2
vertex -39.5 -27.1 0
vertex -41.7 -29.4 0
endloop
endfacet
facet normal 1 0.3 0
outer loop
vertex -39.5 -27.1 -1.2
vertex -40.1 -25.1 -1.2
vertex -40.1 -25.1 0
endloop
endfacet
facet normal 1 0.3 0
outer loop
vertex -39.5 -27.1 -1.2
vertex -40.1 -25.1 0
vertex -39.5 -27.1 0
endloop
endfacet
facet normal -0.3 1 0
outer loop
vertex -40.1 -25.1 -1.2
vertex -42.9 -26 -1.2
vertex -42.9 -26 0
endloop
endfacet
facet normal -0.3 1 0
outer loop
vertex -40.1 -25.1 -1.2
vertex -42.9 -26 0
vertex -40.1 -25.1 0
endloop
endfacet
facet normal 0.3 1 0
outer loop
vertex -42.9 -26 -1.2
vertex -45.3 -25.3 -1.2
vertex -45.3 -25.3 0
endloop
endfacet
facet normal 0.3 1 0
outer loop
vertex -42.9 -26 -1.2
vertex -45.3 -25.3 0
vertex -42.9 -26 0
endloop
endfacet
facet normal 0.9 0.5 0
outer loop
vertex -45.3 -25.3 -1.2
vertex -46.6 -23.1 -1.2
vertex -46.6 -23.1 0
endloop
endfacet
facet normal 0.9 0.5 0
outer loop
vertex -45.3 -25.3 -1.2
vertex -46.6 -23.1 0
vertex -45.3 -25.3 0
endloop
endfacet
facet normal 0.9 -0.4 0
outer loop
vertex -46.6 -23.1 -1.2
vertex -46 -21.5 -1.2
vertex -46 -21.5 0
endloop
endfacet
facet normal 0.9 -0.4 0
outer loop
vertex -46.6 -23.1 -1.2
vertex -46 -21.5 0
vertex -46.6 -23.1 0
endloop
endfacet
facet normal -0.2 1 0
outer loop
vertex -46 -21.5 -1.2
vertex -50.9 -22.4 -1.2
vertex -50.9 -22.4 0
endloop
endfacet
facet normal -0.2 1 0
outer loop
vertex -46 -21.5 -1.2
vertex -50.9 -22.4 0
vertex -46 -21.5 0
endloop
endfacet
facet normal -0.9 0.3 0
outer loop
vertex -50.9 -22.4 -1.2
vertex -51.4 -23.9 -1.2
vertex -51.4 -23.9 0
endloop
endfacet
facet normal -0.9 0.3 0
outer loop
vertex -50.9 -22.4 -1.2
vertex -51.4 -23.9 0
vertex -50.9 -22.4 0
endloop
endfacet
facet normal -0.3 1 0
outer loop
vertex -51.4 -23.9 -1.2
vertex -52.8 -24.3 -1.2
vertex -52.8 -24.3 0
endloop
endfacet
facet normal -0.3 1 0
outer loop
vertex -51.4 -23.9 -1.2
vertex -52.8 -24.3 0
vertex -51.4 -23.9 0
endloop
endfacet
facet normal -0.7 -0.7 0
outer loop
vertex -52.8 -24.3 -1.2
vertex -51.9 -25.2 -1.2
vertex -51.9 -25.2 0
endloop
endfacet
facet normal -0.7 -0.7 0
outer loop
vertex -52.8 -24.3 -1.2
vertex -51.9 -25.2 0
vertex -52.8 -24.3 0
endloop
endfacet
facet normal 0.4 0.9 0
outer loop
vertex -51.9 -25.2 -1.2
vertex -53.6 -24.4 -1.2
vertex -53.6 -24.4 0
endloop
endfacet
facet normal 0.4 0.9 0
outer loop
vertex -51.9 -25.2 -1.2
vertex -53.6 -24.4 0
vertex -51.9 -25.2 0
endloop
endfacet
facet normal -0.8 0.6 0
outer loop
vertex -53.6 -24.4 -1.2
vertex -55.5 -26.7 -1.2
vertex -55.5 -26.7 0
endloop
endfacet
facet normal -0.8 0.6 0
outer loop
vertex -53.6 -24.4 -1.2
vertex -55.5 -26.7 0
vertex -53.6 -24.4 0
endloop
endfacet
facet normal 0.6 0.8 0
outer loop
vertex -55.5 -26.7 -1.2
vertex -57 -25.5 -1.2
vertex -57 -25.5 0
endloop
endfacet
facet normal 0.6 0.8 0
outer loop
vertex -55.5 -26.7 -1.2
vertex -57 -25.5 0
vertex -55.5 -26.7 0
endloop
endfacet
facet normal -1 0 0
outer loop
vertex -57 -25.5 -1.2
vertex -57.1 -28.5 -1.2
vertex -57.1 -28.5 0
endloop
endfacet
facet normal -1 0 0
outer loop
vertex -57 -25.5 -1.2
vertex -57.1 -28.5 0
vertex -57 -25.5 0
endloop
endfacet
facet normal 0.4 0.9 0
outer loop
vertex -57.1 -28.5 -1.2
vertex -59.6 -27.3 -1.2
vertex -59.6 -27.3 0
endloop
endfacet
facet normal 0.4 0.9 0
outer loop
vertex -57.1 -28.5 -1.2
vertex -59.6 -27.3 0
vertex -57.1 -28.5 0
endloop
endfacet
facet normal -1 0.2 0
outer loop
vertex -59.6 -27.3 -1.2
vertex -59.9 -29.1 -1.2
vertex -59.9 -29.1 0
endloop
endfacet
facet normal -1 0.2 0
outer loop
vertex -59.6 -27.3 -1.2
vertex -59.9 -29.1 0
vertex -59.6 -27.3 0
endloop
endfacet
facet normal -0.6 -0.8 0
outer loop
vertex -59.9 -29.1 -1.2
vertex -56.4 -31.5 -1.2
vertex -56.4 -31.5 0
endloop
endfacet
facet normal -0.6 -0.8 0
outer loop
vertex -59.9 -29.1 -1.2
vertex -56.4 -31.5 0
vertex -59.9 -29.1 0
endloop
endfacet
facet normal -1 -0.2 0
outer loop
vertex -56.4 -31.5 -1.2
vertex -56 -33.4 -1.2
vertex -56 -33.4 0
endloop
endfacet
facet normal -1 -0.2 0
outer loop
vertex -56.4 -31.5 -1.2
vertex -56 -33.4 0
vertex -56.4 -31.5 0
endloop
endfacet
facet normal 0 1 0
outer loop
vertex -56 -33.4 -1.2
vertex -57.5 -33.4 -1.2
vertex -57.5 -33.4 0
endloop
endfacet
facet normal 0 1 0
outer loop
vertex -56 -33.4 -1.2
vertex -57.5 -33.4 0
vertex -56 -33.4 0
endloop
endfacet
facet normal 0.9 0.4 0
outer loop
vertex -57.5 -33.4 -1.2
vertex -58.8 -30.5 -1.2
vertex -58.8 -30.5 0
endloop
endfacet
facet normal 0.9 0.4 0
outer loop
vertex -57.5 -33.4 -1.2
vertex -58.8 -30.5 0
vertex -57.5 -33.4 0
endloop
endfacet
facet normal -0.9 0.3 0
outer loop
vertex -58.8 -30.5 -1.2
vertex -59.4 -32.3 -1.2
vertex -59.4 -32.3 0
endloop
endfacet
facet normal -0.9 0.3 0
outer loop
vertex -58.8 -30.5 -1.2
vertex -59.4 -32.3 0
vertex -58.8 -30.5 0
endloop
endfacet
facet normal -0.8 -0.6 0
outer loop
vertex -59.4 -32.3 -1.2
vertex -57.4 -34.7 -1.2
vertex -57.4 -34.7 0
endloop
endfacet
facet normal -0.8 -0.6 0
outer loop
vertex -59.4 -32.3 -1.2
vertex -57.4 -34.7 0
vertex -59.4 -32.3 0
endloop
endfacet
facet normal -0.8 0.6 0
outer loop
vertex -57.4 -34.7 -1.2
vertex -58.7 -36.3 -1.2
vertex -58.7 -36.3 0
endloop
endfacet
facet normal -0.8 0.6 0
outer loop
vertex -57.4 -34.7 -1.2
vertex -58.7 -36.3 0
vertex -57.4 -34.7 0
endloop
endfacet
facet normal 0.5 -0.8 0
outer loop
vertex -58.7 -36.3 -1.2
vertex -55.2 -34 -1.2
vertex -55.2 -34 0
endloop
endfacet
facet normal 0.5 -0.8 0
outer loop
vertex -58.7 -36.3 -1.2
vertex -55.2 -34 0
vertex -58.7 -36.3 0
endloop
endfacet
facet normal -0.4 -0.9 0
outer loop
vertex -55.2 -34 -1.2
vertex -54.2 -34.5 -1.2
vertex -54.2 -34.5 0
endloop
endfacet
facet normal -0.4 -0.9 0
outer loop
vertex -55.2 -34 -1.2
vertex -54.2 -34.5 0
vertex -55.2 -34 0
endloop
endfacet
facet normal -1 0.3 0
outer loop
vertex -54.2 -34.5 -1.2
vertex -54.7 -36.3 -1.2
vertex -54.7 -36.3 0
endloop
endfacet
facet normal -1 0.3 0
outer loop
vertex -54.2 -34.5 -1.2
vertex -54.7 -36.3 0
vertex -54.2 -34.5 0
endloop
endfacet
facet normal 0.5 -0.9 0
outer loop
vertex -54.7 -36.3 -1.2
vertex -52.8 -35.3 -1.2
vertex -52.8 -35.3 0
endloop
endfacet
facet normal 0.5 -0.9 0
outer loop
vertex -54.7 -36.3 -1.2
vertex -52.8 -35.3 0
vertex -54.7 -36.3 0
endloop
endfacet
facet normal 1 0.1 0
outer loop
vertex -52.8 -35.3 -1.2
vertex -52.9 -33.5 -1.2
vertex -52.9 -33.5 0
endloop
endfacet
facet normal 1 0.1 0
outer loop
vertex -52.8 -35.3 -1.2
vertex -52.9 -33.5 0
vertex -52.8 -35.3 0
endloop
endfacet
facet normal 0.2 1 0
outer loop
vertex -52.9 -33.5 -1.2
vertex -55 -33.1 -1.2
vertex -55 -33.1 0
endloop
endfacet
facet normal 0.2 1 0
outer loop
vertex -52.9 -33.5 -1.2
vertex -55 -33.1 0
vertex -52.9 -33.5 0
endloop
endfacet
facet normal 0.7 -0.7 0
outer loop
vertex -55 -33.1 -1.2
vertex -53.9 -32.1 -1.2
vertex -53.9 -32.1 0
endloop
endfacet
facet normal 0.7 -0.7 0
outer loop
vertex -55 -33.1 -1.2
vertex -53.9 -32.1 0
vertex -55 -33.1 0
endloop
endfacet
facet normal 0.9 0.4 0
outer loop
vertex -53.9 -32.1 -1.2
vertex -54.7 -30.4 -1.2
vertex -54.7 -30.4 0
endloop
endfacet
facet normal 0.9 0.4 0
outer loop
vertex -53.9 -32.1 -1.2
vertex -54.7 -30.4 0
vertex -53.9 -32.1 0
endloop
endfacet
facet normal 0.5 -0.8 0
outer loop
vertex -54.7 -30.4 -1.2
vertex -53.6 -29.7 -1.2
vertex -53.6 -29.7 0
endloop
endfacet
facet normal 0.5 -0.8 0
outer loop
vertex -54.7 -30.4 -1.2
vertex -53.6 -29.7 0
vertex -54.7 -30.4 0
endloop
endfacet
facet normal -0.8 -0.6 0
outer loop
vertex -53.6 -29.7 -1.2
vertex -50.3 -34.4 -1.2
vertex -50.3 -34.4 0
endloop
endfacet
facet normal -0.8 -0.6 0
outer loop
vertex -53.6 -29.7 -1.2
vertex -50.3 -34.4 0
vertex -53.6 -29.7 0
endloop
endfacet
facet normal -0.7 0.7 0
outer loop
vertex -50.3 -34.4 -1.2
vertex -52 -36.1 -1.2
vertex -52 -36.1 0
endloop
endfacet
facet normal -0.7 0.7 0
outer loop
vertex -50.3 -34.4 -1.2
vertex -52 -36.1 0
vertex -50.3 -34.4 0
endloop
endfacet
facet normal 0.1 -1 0
outer loop
vertex -52 -36.1 -1.2
vertex -49.9 -35.9 -1.2
vertex -49.9 -35.9 0
endloop
endfacet
facet normal 0.1 -1 0
outer loop
vertex -52 -36.1 -1.2
vertex -49.9 -35.9 0
vertex -52 -36.1 0
endloop
endfacet
facet normal -0.9 0.4 0
outer loop
vertex -49.9 -35.9 -1.2
vertex -51.6 -39.3 -1.2
vertex -51.6 -39.3 0
endloop
endfacet
facet normal -0.9 0.4 0
outer loop
vertex -49.9 -35.9 -1.2
vertex -51.6 -39.3 0
vertex -49.9 -35.9 0
endloop
endfacet
facet normal -0.6 0.8 0
outer loop
vertex -51.6 -39.3 -1.2
vertex -54.8 -41.8 -1.2
vertex -54.8 -41.8 0
endloop
endfacet
facet normal -0.6 0.8 0
outer loop
vertex -51.6 -39.3 -1.2
vertex -54.8 -41.8 0
vertex -51.6 -39.3 0
endloop
endfacet
facet normal -1 0.1 0
outer loop
vertex -54.8 -41.8 -1.2
vertex -55.1 -45.2 -1.2
vertex -55.1 -45.2 0
endloop
endfacet
facet normal -1 0.1 0
outer loop
vertex -54.8 -41.8 -1.2
vertex -55.1 -45.2 0
vertex -54.8 -41.8 0
endloop
endfacet
facet normal -0.9 -0.5 0
outer loop
vertex -55.1 -45.2 -1.2
vertex -53.7 -47.8 -1.2
vertex -53.7 -47.8 0
endloop
endfacet
facet normal -0.9 -0.5 0
outer loop
vertex -55.1 -45.2 -1.2
vertex -53.7 -47.8 0
vertex -55.1 -45.2 0
endloop
endfacet
facet normal -0.9 0.5 0
outer loop
vertex -53.7 -47.8 -1.2
vertex -54.8 -49.8 -1.2
vertex -54.8 -49.8 0
endloop
endfacet
facet normal -0.9 0.5 0
outer loop
vertex -53.7 -47.8 -1.2
vertex -54.8 -49.8 0
vertex -53.7 -47.8 0
endloop
endfacet
facet normal 0.3 0.9 0
outer loop
vertex -54.8 -49.8 -1.2
vertex -55.9 -49.4 -1.2
vertex -55.9 -49.4 0
endloop
endfacet
facet normal 0.3 0.9 0
outer loop
vertex -54.8 -49.8 -1.2
vertex -55.9 -49.4 0
vertex -54.8 -49.8 0
endloop
endfacet
facet normal -0.9 -0.4 0
outer loop
vertex -55.9 -49.4 -1.2
vertex -55 -51.3 -1.2
vertex -55 -51.3 0
endloop
endfacet
facet normal -0.9 -0.4 0
outer loop
vertex -55.9 -49.4 -1.2
vertex -55 -51.3 0
vertex -55.9 -49.4 0
endloop
endfacet
facet normal -0.3 -0.9 0
outer loop
vertex -55 -51.3 -1.2
vertex -51.6 -52.5 -1.2
vertex -51.6 -52.5 0
endloop
endfacet
facet normal -0.3 -0.9 0
outer loop
vertex -55 -51.3 -1.2
vertex -51.6 -52.5 0
vertex -55 -51.3 0
endloop
endfacet
facet normal 0.9 -0.5 0
outer loop
vertex -51.6 -52.5 -1.2
vertex -50.8 -51.2 -1.2
vertex -50.8 -51.2 0
endloop
endfacet
facet normal 0.9 -0.5 0
outer loop
vertex -51.6 -52.5 -1.2
vertex -50.8 -51.2 0
vertex -51.6 -52.5 0
endloop
endfacet
facet normal 0.9 0.4 0
outer loop
vertex -50.8 -51.2 -1.2
vertex -51.9 -48.5 -1.2
vertex -51.9 -48.5 0
endloop
endfacet
facet normal 0.9 0.4 0
outer loop
vertex -50.8 -51.2 -1.2
vertex -51.9 -48.5 0
vertex -50.8 -51.2 0
endloop
endfacet
facet normal 0.9 -0.5 0
outer loop
vertex -51.9 -48.5 -1.2
vertex -50.7 -46.3 -1.2
vertex -50.7 -46.3 0
endloop
endfacet
facet normal 0.9 -0.5 0
outer loop
vertex -51.9 -48.5 -1.2
vertex -50.7 -46.3 0
vertex -51.9 -48.5 0
endloop
endfacet
facet normal -0.1 -1 0
outer loop
vertex -50.7 -46.3 -1.2
vertex -49.4 -46.4 -1.2
vertex -49.4 -46.4 0
endloop
endfacet
facet normal -0.1 -1 0
outer loop
vertex -50.7 -46.3 -1.2
vertex -49.4 -46.4 0
vertex -50.7 -46.3 0
endloop
endfacet
facet normal -1 0.2 0
outer loop
vertex -49.4 -46.4 -1.2
vertex -49.7 -48 -1.2
vertex -49.7 -48 0
endloop
endfacet
facet normal -1 0.2 0
outer loop
vertex -49.4 -46.4 -1.2
vertex -49.7 -48 0
vertex -49.4 -46.4 0
endloop
endfacet
facet normal 0.2 1 0
outer loop
vertex -49.7 -48 -1.2
vertex -51.3 -47.7 -1.2
vertex -51.3 -47.7 0
endloop
endfacet
facet normal 0.2 1 0
outer loop
vertex -49.7 -48 -1.2
vertex -51.3 -47.7 0
vertex -49.7 -48 0
endloop
endfacet
facet normal -0.8 -0.5 0
outer loop
vertex -51.3 -47.7 -1.2
vertex -49.4 -50.7 -1.2
vertex -49.4 -50.7 0
endloop
endfacet
facet normal -0.8 -0.5 0
outer loop
vertex -51.3 -47.7 -1.2
vertex -49.4 -50.7 0
vertex -51.3 -47.7 0
endloop
endfacet
facet normal -0.9 0.4 0
outer loop
vertex -49.4 -50.7 -1.2
vertex -51 -54.2 -1.2
vertex -51 -54.2 0
endloop
endfacet
facet normal -0.9 0.4 0
outer loop
vertex -49.4 -50.7 -1.2
vertex -51 -54.2 0
vertex -49.4 -50.7 0
endloop
endfacet
facet normal 0.5 -0.9 0
outer loop
vertex -51 -54.2 -1.2
vertex -46.3 -51.4 -1.2
vertex -46.3 -51.4 0
endloop
endfacet
facet normal 0.5 -0.9 0
outer loop
vertex -51 -54.2 -1.2
vertex -46.3 -51.4 0
vertex -51 -54.2 0
endloop
endfacet
facet normal 0.7 0.7 0
outer loop
vertex -46.3 -51.4 -1.2
vertex -47.4 -50.4 -1.2
vertex -47.4 -50.4 0
endloop
endfacet
facet normal 0.7 0.7 0
outer loop
vertex -46.3 -51.4 -1.2
vertex -47.4 -50.4 0
vertex -46.3 -51.4 0
endloop
endfacet
facet normal 0.8 -0.6 0
outer loop
vertex -47.4 -50.4 -1.2
vertex -46.8 -49.5 -1.2
vertex -46.8 -49.5 0
endloop
endfacet
facet normal 0.8 -0.6 0
outer loop
vertex -47.4 -50.4 -1.2
vertex -46.8 -49.5 0
vertex -47.4 -50.4 0
endloop
endfacet
facet normal -0.3 -0.9 0
outer loop
vertex -46.8 -49.5 -1.2
vertex -44.3 -50.4 -1.2
vertex -44.3 -50.4 0
endloop
endfacet
facet normal -0.3 -0.9 0
outer loop
vertex -46.8 -49.5 -1.2
vertex -44.3 -50.4 0
vertex -46.8 -49.5 0
endloop
endfacet
facet normal 1 -0.3 0
outer loop
vertex -44.3 -50.4 -1.2
vertex -40.8 -38.5 -1.2
vertex -40.8 -38.5 0
endloop
endfacet
facet normal 1 -0.3 0
outer loop
vertex -44.3 -50.4 -1.2
vertex -40.8 -38.5 0
vertex -44.3 -50.4 0
endloop
endfacet
facet normal 0.8 -0.6 0
outer loop
vertex -40.8 -38.5 -1.2
vertex -36.6 -33.3 -1.2
vertex -36.6 -33.3 0
endloop
endfacet
facet normal 0.8 -0.6 0
outer loop
vertex -40.8 -38.5 -1.2
vertex -36.6 -33.3 0
vertex -40.8 -38.5 0
endloop
endfacet
facet normal 0 -0.3 1
outer loop
vertex -29.5 -34.5 0.4
vertex -31.6 -35.6 0
vertex -28.1 -36.1 0
endloop
endfacet
facet normal 0.2 -0.3 0.9
outer loop
vertex -15 -23.5 1
vertex -15.6 -26.9 0
vertex -11.8 -24 0
endloop
endfacet
facet normal 0.2 -0.3 0.9
outer loop
vertex -15.6 -26.9 0
vertex -15 -23.5 1
vertex -18.5 -23.5 1.9
endloop
endfacet
facet normal 0.1 0.1 1
outer loop
vertex -18.5 -19.5 0.2
vertex -14.3 -19.8 0
vertex -17 -17.7 0
endloop
endfacet
facet normal 0.4 -0.2 0.9
outer loop
vertex -15.6 -26.9 0
vertex -17.5 -27.5 0.8
vertex -17 -30.6 0
endloop
endfacet
facet normal 0.4 -0.1 0.9
outer loop
vertex -17.5 -27.5 0.8
vertex -15.6 -26.9 0
vertex -18.5 -23.5 1.9
endloop
endfacet
facet normal 0 -0.2 1
outer loop
vertex -28 -33.1 0
vertex -27 -30 0.6
vertex -30 -29.5 0.6
endloop
endfacet
facet normal 0.2 -0.1 1
outer loop
vertex -31 -31 0.7
vertex -28 -33.1 0
vertex -30 -29.5 0.6
endloop
endfacet
facet normal 0.2 -0.1 1
outer loop
vertex -28 -33.1 0
vertex -31 -31 0.7
vertex -29.5 -33.5 0.3
endloop
endfacet
facet normal 0.3 0 1
outer loop
vertex -28 -33.1 0
vertex -29.5 -34.5 0.4
vertex -28.1 -36.1 0
endloop
endfacet
facet normal 0.1 0.1 1
outer loop
vertex -29.5 -34.5 0.4
vertex -28 -33.1 0
vertex -29.5 -33.5 0.3
endloop
endfacet
facet normal 0.5 -0.3 0.8
outer loop
vertex -27 -30 0.6
vertex -28 -33.1 0
vertex -25.1 -29 0
endloop
endfacet
facet normal -0.3 0.4 0.9
outer loop
vertex -32 -26.5 0.4
vertex -30.7 -24.9 0
vertex -37.1 -28.7 0
endloop
endfacet
facet normal -0.3 0.1 1
outer loop
vertex -30.7 -33.9 0
vertex -29.5 -34.5 0.4
vertex -29.5 -33.5 0.3
endloop
endfacet
facet normal -0.3 0.1 1
outer loop
vertex -29.5 -34.5 0.4
vertex -30.7 -33.9 0
vertex -31.6 -35.6 0
endloop
endfacet
facet normal 0.3 0.2 0.9
outer loop
vertex -13 -21.7 0
vertex -15 -23.5 1
vertex -11.8 -24 0
endloop
endfacet
facet normal 0.3 0.2 0.9
outer loop
vertex -15 -23.5 1
vertex -13 -21.7 0
vertex -14.3 -19.8 0
endloop
endfacet
facet normal 0 0 1
outer loop
vertex -14.3 -19.8 0
vertex -13 -21.7 0
vertex -12.4 -19.5 0
endloop
endfacet
facet normal -0.1 0 1
outer loop
vertex -21.7 -21.1 0
vertex -18.5 -19.5 0.2
vertex -21.1 -19.4 0
endloop
endfacet
facet normal 0 0 1
outer loop
vertex -22.4 -19.1 0
vertex -21.7 -21.1 0
vertex -21.1 -19.4 0
endloop
endfacet
facet normal -0.3 -0.3 0.9
outer loop
vertex -21 -23.5 1.1
vertex -21 -27.1 0
vertex -18.5 -23.5 1.9
endloop
endfacet
facet normal -0.3 0.3 0.9
outer loop
vertex -21 -23.5 1.1
vertex -21.7 -21.1 0
vertex -22.9 -22.3 0
endloop
endfacet
facet normal -0.1 0.8 0.6
outer loop
vertex -22.9 -22.3 0
vertex -26.5 -22.6 0
vertex -24.5 -23.5 1.5
endloop
endfacet
facet normal 0 0.1 1
outer loop
vertex -18.9 -17.9 0
vertex -18.5 -19.5 0.2
vertex -17 -17.7 0
endloop
endfacet
facet normal -0.1 0.1 1
outer loop
vertex -18.5 -19.5 0.2
vertex -18.9 -17.9 0
vertex -21.1 -19.4 0
endloop
endfacet
facet normal -0.6 0.3 0.8
outer loop
vertex -30.7 -24.9 0
vertex -28.5 -23 0.9
vertex -28.6 -20.4 0
endloop
endfacet
facet normal 0.3 0.3 0.9
outer loop
vertex -28.5 -23 0.9
vertex -26.5 -22.6 0
vertex -28.6 -20.4 0
endloop
endfacet
facet normal 0.3 0.3 0.9
outer loop
vertex -26.5 -22.6 0
vertex -28.5 -23 0.9
vertex -27.5 -23.5 0.7
endloop
endfacet
facet normal -0.2 0.4 0.9
outer loop
vertex -32 -26.5 0.4
vertex -28.5 -27 1.5
vertex -30.7 -24.9 0
endloop
endfacet
facet normal -0.1 -0.4 0.9
outer loop
vertex -21 -27.1 0
vertex -19.2 -27.7 0
vertex -18.5 -23.5 1.9
endloop
endfacet
facet normal -0.4 -0.3 0.9
outer loop
vertex -19.2 -27.7 0
vertex -17.5 -27.5 0.8
vertex -18.5 -23.5 1.9
endloop
endfacet
facet normal -0.4 -0.3 0.9
outer loop
vertex -17.5 -27.5 0.8
vertex -19.2 -27.7 0
vertex -17 -30.6 0
endloop
endfacet
facet normal -0.2 -0.2 1
outer loop
vertex -28.5 -27 1.5
vertex -31.5 -28.5 0.6
vertex -30 -29.5 0.6
endloop
endfacet
facet normal -0.3 0 1
outer loop
vertex -31.5 -28.5 0.6
vertex -28.5 -27 1.5
vertex -32 -26.5 0.4
endloop
endfacet
facet normal 0 0 1
outer loop
vertex -32.9 -32.3 0
vertex -32.7 -31.3 0
vertex -33.7 -32.5 0
endloop
endfacet
facet normal -0.2 0.2 1
outer loop
vertex -21.7 -21.1 0
vertex -18 -22 0.7
vertex -18.5 -19.5 0.2
endloop
endfacet
facet normal 0.2 0.5 0.8
outer loop
vertex -15 -23.5 1
vertex -18 -22 0.7
vertex -18.5 -23.5 1.9
endloop
endfacet
facet normal -0.2 0.6 0.7
outer loop
vertex -18 -22 0.7
vertex -21 -23.5 1.1
vertex -18.5 -23.5 1.9
endloop
endfacet
facet normal -0.1 0.4 0.9
outer loop
vertex -21 -23.5 1.1
vertex -18 -22 0.7
vertex -21.7 -21.1 0
endloop
endfacet
facet normal 0 0.3 1
outer loop
vertex -18 -22 0.7
vertex -15 -23.5 1
vertex -14.3 -19.8 0
endloop
endfacet
facet normal 0.1 0.2 1
outer loop
vertex -18.5 -19.5 0.2
vertex -18 -22 0.7
vertex -14.3 -19.8 0
endloop
endfacet
facet normal 0.1 -0.3 1
outer loop
vertex -21 -23.5 1.1
vertex -22.5 -23.5 1.3
vertex -21 -27.1 0
endloop
endfacet
facet normal 0.1 0.7 0.7
outer loop
vertex -22.5 -23.5 1.3
vertex -22.9 -22.3 0
vertex -24.5 -23.5 1.5
endloop
endfacet
facet normal 0.1 0.7 0.7
outer loop
vertex -22.5 -23.5 1.3
vertex -21 -23.5 1.1
vertex -22.9 -22.3 0
endloop
endfacet
facet normal -0.2 0.4 0.9
outer loop
vertex -28.5 -27 1.5
vertex -27.5 -26 1.2
vertex -30.7 -24.9 0
endloop
endfacet
facet normal -0.4 0 0.9
outer loop
vertex -27.5 -26 1.2
vertex -28.5 -23 0.9
vertex -30.7 -24.9 0
endloop
endfacet
facet normal 0.3 0.2 0.9
outer loop
vertex -28.5 -23 0.9
vertex -27.5 -26 1.2
vertex -27.5 -23.5 0.7
endloop
endfacet
facet normal -0.1 -0.3 1
outer loop
vertex -27 -30 0.6
vertex -27.5 -28 1.2
vertex -30 -29.5 0.6
endloop
endfacet
facet normal 0 -0.3 0.9
outer loop
vertex -27.5 -28 1.2
vertex -28.5 -27 1.5
vertex -30 -29.5 0.6
endloop
endfacet
facet normal 0.4 -0.2 0.9
outer loop
vertex -27.5 -28 1.2
vertex -27 -30 0.6
vertex -25.1 -29 0
endloop
endfacet
facet normal 0.3 0 1
outer loop
vertex -27.5 -28 1.2
vertex -27.5 -26 1.2
vertex -28.5 -27 1.5
endloop
endfacet
facet normal 0.1 -0.4 0.9
outer loop
vertex -33.2 -27.8 0
vertex -32 -26.5 0.4
vertex -37.1 -28.7 0
endloop
endfacet
facet normal -0.4 0.3 0.9
outer loop
vertex -32.1 -30.3 0
vertex -32.7 -31.3 0
vertex -31 -31 0.7
endloop
endfacet
facet normal -0.4 0.3 0.9
outer loop
vertex -32.1 -30.3 0
vertex -31 -31 0.7
vertex -30 -29.5 0.6
endloop
endfacet
facet normal -0.2 -0.2 1
outer loop
vertex -31.5 -28.5 0.6
vertex -32.1 -30.3 0
vertex -30 -29.5 0.6
endloop
endfacet
facet normal 0 0 1
outer loop
vertex -32.1 -30.3 0
vertex -33.6 -30.5 0
vertex -32.7 -31.3 0
endloop
endfacet
facet normal 0 -0.2 1
outer loop
vertex -31 -31 0.7
vertex -32 -32.5 0.5
vertex -29.5 -33.5 0.3
endloop
endfacet
facet normal -0.1 -0.4 0.9
outer loop
vertex -32 -32.5 0.5
vertex -30.7 -33.9 0
vertex -29.5 -33.5 0.3
endloop
endfacet
facet normal -0.4 0.1 0.9
outer loop
vertex -32.7 -31.3 0
vertex -32 -32.5 0.5
vertex -31 -31 0.7
endloop
endfacet
facet normal -0.4 0.1 0.9
outer loop
vertex -32.9 -32.3 0
vertex -32 -32.5 0.5
vertex -32.7 -31.3 0
endloop
endfacet
facet normal 0 -0.3 1
outer loop
vertex -30.7 -33.9 0
vertex -32 -32.5 0.5
vertex -32.6 -34 0
endloop
endfacet
facet normal -0.5 -0.1 0.9
outer loop
vertex -32 -32.5 0.5
vertex -32.9 -32.3 0
vertex -32.6 -34 0
endloop
endfacet
facet normal -0.5 0.2 0.9
outer loop
vertex -27.5 -26 1.2
vertex -26 -24.5 1.7
vertex -27.5 -23.5 0.7
endloop
endfacet
facet normal -0.3 0.6 0.7
outer loop
vertex -26.5 -22.6 0
vertex -26 -24.5 1.7
vertex -24.5 -23.5 1.5
endloop
endfacet
facet normal -0.1 0.7 0.7
outer loop
vertex -26 -24.5 1.7
vertex -26.5 -22.6 0
vertex -27.5 -23.5 0.7
endloop
endfacet
facet normal -0.1 0.1 1
outer loop
vertex -32.5 -28.5 0.5
vertex -31.5 -28.5 0.6
vertex -32 -26.5 0.4
endloop
endfacet
facet normal -0.5 0.1 0.9
outer loop
vertex -33.2 -27.8 0
vertex -32.5 -28.5 0.5
vertex -32 -26.5 0.4
endloop
endfacet
facet normal -0.4 0.2 0.9
outer loop
vertex -32.5 -28.5 0.5
vertex -33.2 -27.8 0
vertex -33.7 -29.2 0
endloop
endfacet
facet normal 0.1 -0.4 0.9
outer loop
vertex -25.5 -26.5 0.6
vertex -26 -24.5 1.7
vertex -27.5 -26 1.2
endloop
endfacet
facet normal 0.4 -0.2 0.9
outer loop
vertex -25.5 -26.5 0.6
vertex -27.5 -28 1.2
vertex -25.1 -29 0
endloop
endfacet
facet normal 0.3 0 1
outer loop
vertex -27.5 -28 1.2
vertex -25.5 -26.5 0.6
vertex -27.5 -26 1.2
endloop
endfacet
facet normal 0.1 -0.2 1
outer loop
vertex -21 -27.1 0
vertex -25.5 -26.5 0.6
vertex -25.1 -29 0
endloop
endfacet
facet normal 0.4 -0.4 0.8
outer loop
vertex -26 -24.5 1.7
vertex -25.5 -26.5 0.6
vertex -24.5 -23.5 1.5
endloop
endfacet
facet normal 0.1 -0.3 1
outer loop
vertex -25.5 -26.5 0.6
vertex -22.5 -23.5 1.3
vertex -24.5 -23.5 1.5
endloop
endfacet
facet normal 0.1 -0.3 1
outer loop
vertex -22.5 -23.5 1.3
vertex -25.5 -26.5 0.6
vertex -21 -27.1 0
endloop
endfacet
facet normal -0.5 -0.1 0.9
outer loop
vertex -32.3 -29.3 0
vertex -32.1 -30.3 0
vertex -31.5 -28.5 0.6
endloop
endfacet
facet normal -0.1 -0.5 0.8
outer loop
vertex -32.5 -28.5 0.5
vertex -32.3 -29.3 0
vertex -31.5 -28.5 0.6
endloop
endfacet
facet normal 0 -0.5 0.9
outer loop
vertex -32.3 -29.3 0
vertex -32.5 -28.5 0.5
vertex -33.7 -29.2 0
endloop
endfacet
facet normal 1 -0.3 0
outer loop
vertex -13 -21.7 -1.2
vertex -12.4 -19.5 -1.2
vertex -12.4 -19.5 0
endloop
endfacet
facet normal 1 -0.3 0
outer loop
vertex -13 -21.7 -1.2
vertex -12.4 -19.5 0
vertex -13 -21.7 0
endloop
endfacet
facet normal -0.2 1 0
outer loop
vertex -12.4 -19.5 -1.2
vertex -14.3 -19.8 -1.2
vertex -14.3 -19.8 0
endloop
endfacet
facet normal -0.2 1 0
outer loop
vertex -12.4 -19.5 -1.2
vertex -14.3 -19.8 0
vertex -12.4 -19.5 0
endloop
endfacet
facet normal 0.6 0.8 0
outer loop
vertex -14.3 -19.8 -1.2
vertex -17 -17.7 -1.2
vertex -17 -17.7 0
endloop
endfacet
facet normal 0.6 0.8 0
outer loop
vertex -14.3 -19.8 -1.2
vertex -17 -17.7 0
vertex -14.3 -19.8 0
endloop
endfacet
facet normal -0.1 1 0
outer loop
vertex -17 -17.7 -1.2
vertex -18.9 -17.9 -1.2
vertex -18.9 -17.9 0
endloop
endfacet
facet normal -0.1 1 0
outer loop
vertex -17 -17.7 -1.2
vertex -18.9 -17.9 0
vertex -17 -17.7 0
endloop
endfacet
facet normal -0.6 0.8 0
outer loop
vertex -18.9 -17.9 -1.2
vertex -21.1 -19.4 -1.2
vertex -21.1 -19.4 0
endloop
endfacet
facet normal -0.6 0.8 0
outer loop
vertex -18.9 -17.9 -1.2
vertex -21.1 -19.4 0
vertex -18.9 -17.9 0
endloop
endfacet
facet normal 0.2 1 0
outer loop
vertex -21.1 -19.4 -1.2
vertex -22.4 -19.1 -1.2
vertex -22.4 -19.1 0
endloop
endfacet
facet normal 0.2 1 0
outer loop
vertex -21.1 -19.4 -1.2
vertex -22.4 -19.1 0
vertex -21.1 -19.4 0
endloop
endfacet
facet normal -0.9 -0.3 0
outer loop
vertex -22.4 -19.1 -1.2
vertex -21.7 -21.1 -1.2
vertex -21.7 -21.1 0
endloop
endfacet
facet normal -0.9 -0.3 0
outer loop
vertex -22.4 -19.1 -1.2
vertex -21.7 -21.1 0
vertex -22.4 -19.1 0
endloop
endfacet
facet normal -0.7 0.7 0
outer loop
vertex -21.7 -21.1 -1.2
vertex -22.9 -22.3 -1.2
vertex -22.9 -22.3 0
endloop
endfacet
facet normal -0.7 0.7 0
outer loop
vertex -21.7 -21.1 -1.2
vertex -22.9 -22.3 0
vertex -21.7 -21.1 0
endloop
endfacet
facet normal -0.1 1 0
outer loop
vertex -22.9 -22.3 -1.2
vertex -26.5 -22.6 -1.2
vertex -26.5 -22.6 0
endloop
endfacet
facet normal -0.1 1 0
outer loop
vertex -22.9 -22.3 -1.2
vertex -26.5 -22.6 0
vertex -22.9 -22.3 0
endloop
endfacet
facet normal 0.7 0.7 0
outer loop
vertex -26.5 -22.6 -1.2
vertex -28.6 -20.4 -1.2
vertex -28.6 -20.4 0
endloop
endfacet
facet normal 0.7 0.7 0
outer loop
vertex -26.5 -22.6 -1.2
vertex -28.6 -20.4 0
vertex -26.5 -22.6 0
endloop
endfacet
facet normal -0.9 0.4 0
outer loop
vertex -28.6 -20.4 -1.2
vertex -30.7 -24.9 -1.2
vertex -30.7 -24.9 0
endloop
endfacet
facet normal -0.9 0.4 0
outer loop
vertex -28.6 -20.4 -1.2
vertex -30.7 -24.9 0
vertex -28.6 -20.4 0
endloop
endfacet
facet normal -0.5 0.9 0
outer loop
vertex -30.7 -24.9 -1.2
vertex -37.1 -28.7 -1.2
vertex -37.1 -28.7 0
endloop
endfacet
facet normal -0.5 0.9 0
outer loop
vertex -30.7 -24.9 -1.2
vertex -37.1 -28.7 0
vertex -30.7 -24.9 0
endloop
endfacet
facet normal 0.2 -1 0
outer loop
vertex -37.1 -28.7 -1.2
vertex -33.2 -27.8 -1.2
vertex -33.2 -27.8 0
endloop
endfacet
facet normal 0.2 -1 0
outer loop
vertex -37.1 -28.7 -1.2
vertex -33.2 -27.8 0
vertex -37.1 -28.7 0
endloop
endfacet
facet normal -0.9 0.3 0
outer loop
vertex -33.2 -27.8 -1.2
vertex -33.7 -29.2 -1.2
vertex -33.7 -29.2 0
endloop
endfacet
facet normal -0.9 0.3 0
outer loop
vertex -33.2 -27.8 -1.2
vertex -33.7 -29.2 0
vertex -33.2 -27.8 0
endloop
endfacet
facet normal -0.1 -1 0
outer loop
vertex -33.7 -29.2 -1.2
vertex -32.3 -29.3 -1.2
vertex -32.3 -29.3 0
endloop
endfacet
facet normal -0.1 -1 0
outer loop
vertex -33.7 -29.2 -1.2
vertex -32.3 -29.3 0
vertex -33.7 -29.2 0
endloop
endfacet
facet normal -1 -0.2 0
outer loop
vertex -32.3 -29.3 -1.2
vertex -32.1 -30.3 -1.2
vertex -32.1 -30.3 0
endloop
endfacet
facet normal -1 -0.2 0
outer loop
vertex -32.3 -29.3 -1.2
vertex -32.1 -30.3 0
vertex -32.3 -29.3 0
endloop
endfacet
facet normal -0.1 1 0
outer loop
vertex -32.1 -30.3 -1.2
vertex -33.6 -30.5 -1.2
vertex -33.6 -30.5 0
endloop
endfacet
facet normal -0.1 1 0
outer loop
vertex -32.1 -30.3 -1.2
vertex -33.6 -30.5 0
vertex -32.1 -30.3 0
endloop
endfacet
facet normal -0.7 -0.7 0
outer loop
vertex -33.6 -30.5 -1.2
vertex -32.7 -31.3 -1.2
vertex -32.7 -31.3 0
endloop
endfacet
facet normal -0.7 -0.7 0
outer loop
vertex -33.6 -30.5 -1.2
vertex -32.7 -31.3 0
vertex -33.6 -30.5 0
endloop
endfacet
facet normal -0.8 0.6 0
outer loop
vertex -32.7 -31.3 -1.2
vertex -33.7 -32.5 -1.2
vertex -33.7 -32.5 0
endloop
endfacet
facet normal -0.8 0.6 0
outer loop
vertex -32.7 -31.3 -1.2
vertex -33.7 -32.5 0
vertex -32.7 -31.3 0
endloop
endfacet
facet normal 0.2 -1 0
outer loop
vertex -33.7 -32.5 -1.2
vertex -32.9 -32.3 -1.2
vertex -32.9 -32.3 0
endloop
endfacet
facet normal 0.2 -1 0
outer loop
vertex -33.7 -32.5 -1.2
vertex -32.9 -32.3 0
vertex -33.7 -32.5 0
endloop
endfacet
facet normal -1 -0.2 0
outer loop
vertex -32.9 -32.3 -1.2
vertex -32.6 -34 -1.2
vertex -32.6 -34 0
endloop
endfacet
facet normal -1 -0.2 0
outer loop
vertex -32.9 -32.3 -1.2
vertex -32.6 -34 0
vertex -32.9 -32.3 0
endloop
endfacet
facet normal 0.1 -1 0
outer loop
vertex -32.6 -34 -1.2
vertex -30.7 -33.9 -1.2
vertex -30.7 -33.9 0
endloop
endfacet
facet normal 0.1 -1 0
outer loop
vertex -32.6 -34 -1.2
vertex -30.7 -33.9 0
vertex -32.6 -34 0
endloop
endfacet
facet normal -0.9 0.5 0
outer loop
vertex -30.7 -33.9 -1.2
vertex -31.6 -35.6 -1.2
vertex -31.6 -35.6 0
endloop
endfacet
facet normal -0.9 0.5 0
outer loop
vertex -30.7 -33.9 -1.2
vertex -31.6 -35.6 0
vertex -30.7 -33.9 0
endloop
endfacet
facet normal -0.1 -1 0
outer loop
vertex -31.6 -35.6 -1.2
vertex -28.1 -36.1 -1.2
vertex -28.1 -36.1 0
endloop
endfacet
facet normal -0.1 -1 0
outer loop
vertex -31.6 -35.6 -1.2
vertex -28.1 -36.1 0
vertex -31.6 -35.6 0
endloop
endfacet
facet normal 1 0 0
outer loop
vertex -28.1 -36.1 -1.2
vertex -28 -33.1 -1.2
vertex -28 -33.1 0
endloop
endfacet
facet normal 1 0 0
outer loop
vertex -28.1 -36.1 -1.2
vertex -28 -33.1 0
vertex -28.1 -36.1 0
endloop
endfacet
facet normal 0.8 -0.6 0
outer loop
vertex -28 -33.1 -1.2
vertex -25.1 -29 -1.2
vertex -25.1 -29 0
endloop
endfacet
facet normal 0.8 -0.6 0
outer loop
vertex -28 -33.1 -1.2
vertex -25.1 -29 0
vertex -28 -33.1 0
endloop
endfacet
facet normal 0.4 -0.9 0
outer loop
vertex -25.1 -29 -1.2
vertex -21 -27.1 -1.2
vertex -21 -27.1 0
endloop
endfacet
facet normal 0.4 -0.9 0
outer loop
vertex -25.1 -29 -1.2
vertex -21 -27.1 0
vertex -25.1 -29 0
endloop
endfacet
facet normal -0.3 -0.9 0
outer loop
vertex -21 -27.1 -1.2
vertex -19.2 -27.7 -1.2
vertex -19.2 -27.7 0
endloop
endfacet
facet normal -0.3 -0.9 0
outer loop
vertex -21 -27.1 -1.2
vertex -19.2 -27.7 0
vertex -21 -27.1 0
endloop
endfacet
facet normal -0.8 -0.6 0
outer loop
vertex -19.2 -27.7 -1.2
vertex -17 -30.6 -1.2
vertex -17 -30.6 0
endloop
endfacet
facet normal -0.8 -0.6 0
outer loop
vertex -19.2 -27.7 -1.2
vertex -17 -30.6 0
vertex -19.2 -27.7 0
endloop
endfacet
facet normal 0.9 -0.4 0
outer loop
vertex -17 -30.6 -1.2
vertex -15.6 -26.9 -1.2
vertex -15.6 -26.9 0
endloop
endfacet
facet normal 0.9 -0.4 0
outer loop
vertex -17 -30.6 -1.2
vertex -15.6 -26.9 0
vertex -17 -30.6 0
endloop
endfacet
facet normal 0.6 -0.8 0
outer loop
vertex -15.6 -26.9 -1.2
vertex -11.8 -24 -1.2
vertex -11.8 -24 0
endloop
endfacet
facet normal 0.6 -0.8 0
outer loop
vertex -15.6 -26.9 -1.2
vertex -11.8 -24 0
vertex -15.6 -26.9 0
endloop
endfacet
facet normal 0.9 0.5 0
outer loop
vertex -11.8 -24 -1.2
vertex -13 -21.7 -1.2
vertex -13 -21.7 0
endloop
endfacet
facet normal 0.9 0.5 0
outer loop
vertex -11.8 -24 -1.2
vertex -13 -21.7 0
vertex -11.8 -24 0
endloop
endfacet
facet normal 0 0 1
outer loop
vertex -26.3 -4 0
vertex -24.8 -5.3 0
vertex -24.2 -4.5 0
endloop
endfacet
facet normal -0.2 0.1 1
outer loop
vertex 43.5 45 0.5
vertex 47.5 46 1.2
vertex 44.5 48.5 0.4
endloop
endfacet
facet normal 0 0 1
outer loop
vertex -30.5 -7.3 0
vertex -26.3 -4 0
vertex -30.5 -5.7 0
endloop
endfacet
facet normal 0 0 1
outer loop
vertex -30.5 -7.3 0
vertex -24.8 -5.3 0
vertex -26.3 -4 0
endloop
endfacet
facet normal 0 0 1
outer loop
vertex 44.1 60.8 0
vertex 44.2 58.6 0
vertex 45.6 61.7 0
endloop
endfacet
facet normal 0 0 1
outer loop
vertex 44.1 60.8 0
vertex 43.6 59.7 0
vertex 44.2 58.6 0
endloop
endfacet
facet normal 0.1 0.1 1
outer loop
vertex 34 -3.2 0
vertex 29.5 2 0.1
vertex 29.5 -2 0.4
endloop
endfacet
facet normal -0.1 -0.2 1
outer loop
vertex 40 50.5 0.8
vertex 42 50 0.9
vertex 41 52.5 1.4
endloop
endfacet
facet normal 0.4 0 0.9
outer loop
vertex 42 50 0.9
vertex 43.5 53 0.1
vertex 41 52.5 1.4
endloop
endfacet
facet normal 0.2 0.1 1
outer loop
vertex 43.5 53 0.1
vertex 42 50 0.9
vertex 44.5 48.5 0.4
endloop
endfacet
facet normal -0.4 0 0.9
outer loop
vertex 47 43 1.5
vertex 44.5 41.5 0.3
vertex 47 41 1.5
endloop
endfacet
facet normal -0.2 0.1 1
outer loop
vertex 47 43 1.5
vertex 47.5 46 1.2
vertex 43.5 45 0.5
endloop
endfacet
facet normal -0.3 -0.1 0.9
outer loop
vertex 44.5 41.5 0.3
vertex 47 43 1.5
vertex 43.5 45 0.5
endloop
endfacet
facet normal 0 -0.2 1
outer loop
vertex -42.5 -20.8 0
vertex -39.2 -20.8 0
vertex -41.5 -18 0.6
endloop
endfacet
facet normal -0.2 -0.3 0.9
outer loop
vertex -39.2 -20.8 0
vertex -37.5 -20 0.6
vertex -41.5 -18 0.6
endloop
endfacet
facet normal -0.3 0.2 0.9
outer loop
vertex -42.1 -16.5 0
vertex -41.5 -18 0.6
vertex -40.3 -14 0
endloop
endfacet
facet normal 0.4 0.1 0.9
outer loop
vertex 43.5 53 0.1
vertex 43.1 55.4 0
vertex 41 52.5 1.4
endloop
endfacet
facet normal 0 0 1
outer loop
vertex 32.1 43.5 0
vertex 32.6 44.7 0
vertex 31.5 45 0
endloop
endfacet
facet normal 0 0 1
outer loop
vertex 25.1 20.7 0
vertex 28.5 21 0.1
vertex 29.9 24.4 0
endloop
endfacet
facet normal 0 0 1
outer loop
vertex 40.5 -3.9 0
vertex 44 -2 0
vertex 40.9 4.1 0
endloop
endfacet
facet normal 0.1 0.3 1
outer loop
vertex -24.8 -5.3 0
vertex -23.5 -8 0.6
vertex -23.5 -5.8 0
endloop
endfacet
facet normal -0.2 0.8 0.6
outer loop
vertex -16.5 -5.5 0.1
vertex -20 -6.5 0.3
vertex -18 -6.5 0.9
endloop
endfacet
facet normal 0 0.2 1
outer loop
vertex -20 -6.5 0.3
vertex -16.5 -5.5 0.1
vertex -24.2 -4.5 0
endloop
endfacet
facet normal 0.1 -0.2 1
outer loop
vertex -14 -8 1.3
vertex -13.8 -13.4 0
vertex -8.5 -9.5 0.3
endloop
endfacet
facet normal 0 -0.1 1
outer loop
vertex -13.8 -13.4 0
vertex -8.7 -15.2 0
vertex -8.5 -9.5 0.3
endloop
endfacet
facet normal 0 0 1
outer loop
vertex 33.5 44 0
vertex 32.6 44.7 0
vertex 32.1 43.5 0
endloop
endfacet
facet normal 0 0 1
outer loop
vertex 32.6 44.7 0
vertex 33.5 44 0
vertex 33.8 46.6 0
endloop
endfacet
facet normal -0.2 0.2 1
outer loop
vertex 33.5 44 0
vertex 37 43.5 0.9
vertex 37 46.5 0.2
endloop
endfacet
facet normal -0.1 0 1
outer loop
vertex 33.8 46.6 0
vertex 33.5 44 0
vertex 37 46.5 0.2
endloop
endfacet
facet normal 0 0 1
outer loop
vertex 43 42.5 0.4
vertex 44.5 41.5 0.3
vertex 43.5 45 0.5
endloop
endfacet
facet normal 0.5 -0.1 0.8
outer loop
vertex 41.5 44.5 1.8
vertex 43 42.5 0.4
vertex 43.5 45 0.5
endloop
endfacet
facet normal 0.2 0.2 1
outer loop
vertex 44.5 41.5 0.3
vertex 43 42.5 0.4
vertex 41 41 1.1
endloop
endfacet
facet normal 0 -0.2 1
outer loop
vertex 40 42 0.5
vertex 39.5 44 0.9
vertex 37 43.5 0.9
endloop
endfacet
facet normal -0.3 -0.3 0.9
outer loop
vertex 39 45 1.1
vertex 39.5 44 0.9
vertex 41.5 44.5 1.8
endloop
endfacet
facet normal -0.3 0.2 0.9
outer loop
vertex 37 43.5 0.9
vertex 39 45 1.1
vertex 37 46.5 0.2
endloop
endfacet
facet normal 0 -0.2 1
outer loop
vertex 39.5 44 0.9
vertex 39 45 1.1
vertex 37 43.5 0.9
endloop
endfacet
facet normal -0.4 0 0.9
outer loop
vertex 38.5 52 0.2
vertex 40 50.5 0.8
vertex 41 52.5 1.4
endloop
endfacet
facet normal 0 0.4 0.9
outer loop
vertex 38.5 52 0.2
vertex 37 50.5 1
vertex 40 50.5 0.8
endloop
endfacet
facet normal 0.4 0.1 0.9
outer loop
vertex 51.7 42.1 0
vertex 49.6 48.5 0
vertex 47.5 46 1.2
endloop
endfacet
facet normal 0.2 -0.3 0.9
outer loop
vertex 51.7 42.1 0
vertex 47 43 1.5
vertex 51.1 41.6 0
endloop
endfacet
facet normal 0.3 0 1
outer loop
vertex 47 43 1.5
vertex 51.7 42.1 0
vertex 47.5 46 1.2
endloop
endfacet
facet normal 0 0 1
outer loop
vertex 51.7 42.1 0
vertex 51.1 41.6 0
vertex 52 41.1 0
endloop
endfacet
facet normal 0 0 1
outer loop
vertex 43.1 55.4 0
vertex 45.9 53.3 0
vertex 44.2 58.6 0
endloop
endfacet
facet normal 0 0.1 1
outer loop
vertex 45.9 53.3 0
vertex 43.1 55.4 0
vertex 43.5 53 0.1
endloop
endfacet
facet normal 0 0 1
outer loop
vertex 44.2 58.6 0
vertex 45.9 53.3 0
vertex 45.6 61.7 0
endloop
endfacet
facet normal 0 0.1 1
outer loop
vertex 45.9 53.3 0
vertex 43.5 53 0.1
vertex 44.5 48.5 0.4
endloop
endfacet
facet normal 0.1 0.1 1
outer loop
vertex -30.5 -7.3 0
vertex -31.5 -13 0.8
vertex -28.5 -12.5 0.4
endloop
endfacet
facet normal 0.1 0.1 1
outer loop
vertex -35 -13.5 1.1
vertex -31.5 -13 0.8
vertex -30.5 -7.3 0
endloop
endfacet
facet normal 0.1 0.1 1
outer loop
vertex -31.5 -13 0.8
vertex -27.5 -16 0.6
vertex -28.5 -12.5 0.4
endloop
endfacet
facet normal -0.1 -0.2 1
outer loop
vertex -44 -18 0.4
vertex -42.5 -20.8 0
vertex -41.5 -18 0.6
endloop
endfacet
facet normal -0.1 0.3 0.9
outer loop
vertex -42.1 -16.5 0
vertex -44 -18 0.4
vertex -41.5 -18 0.6
endloop
endfacet
facet normal 0.2 0.3 1
outer loop
vertex 41.5 60.5 0.5
vertex 44.1 60.8 0
vertex 40.9 62.7 0
endloop
endfacet
facet normal 0.2 -0.1 1
outer loop
vertex 41.5 60.5 0.5
vertex 43.6 59.7 0
vertex 44.1 60.8 0
endloop
endfacet
facet normal -0.5 0.2 0.9
outer loop
vertex 39.6 55 0
vertex 38.5 52 0.2
vertex 41 52.5 1.4
endloop
endfacet
facet normal 0 0 1
outer loop
vertex 37.6 -9 0
vertex 35.2 -10.4 0
vertex 35.8 -11.4 0
endloop
endfacet
facet normal 0 0 1
outer loop
vertex 35.2 -10.4 0
vertex 37.6 -9 0
vertex 34.3 -6.9 0
endloop
endfacet
facet normal 0 0 1
outer loop
vertex -0.3 0 0
vertex 2 1 0.1
vertex 6.1 8.1 0
endloop
endfacet
facet normal 0 0 1
outer loop
vertex 6.1 8.1 0
vertex 7.6 12 0
vertex 6.6 15.1 0
endloop
endfacet
facet normal 0 0 1
outer loop
vertex 7.6 12 0
vertex 8.2 13.6 0
vertex 6.6 15.1 0
endloop
endfacet
facet normal 0 0 1
outer loop
vertex 11.1 14.7 0
vertex 11.8 17 0
vertex 6.6 15.1 0
endloop
endfacet
facet normal 0 0 1
outer loop
vertex 8.2 13.6 0
vertex 11.1 14.7 0
vertex 6.6 15.1 0
endloop
endfacet
facet normal 0.2 0 1
outer loop
vertex 49.5 40 0.9
vertex 47 43 1.5
vertex 47 41 1.5
endloop
endfacet
facet normal 0.4 0.1 0.9
outer loop
vertex 47 43 1.5
vertex 49.5 40 0.9
vertex 51.1 41.6 0
endloop
endfacet
facet normal -0.1 0 1
outer loop
vertex 22.5 15.6 0
vertex 27 18.5 0.2
vertex 25.1 20.7 0
endloop
endfacet
facet normal 0 0 1
outer loop
vertex 27 18.5 0.2
vertex 28.5 21 0.1
vertex 25.1 20.7 0
endloop
endfacet
facet normal -0.3 0.2 0.9
outer loop
vertex 28.5 21 0.1
vertex 27 18.5 0.2
vertex 28.5 17.5 1
endloop
endfacet
facet normal 0 0 1
outer loop
vertex 34 -3.2 0
vertex 37.1 -4 0
vertex 40.9 4.1 0
endloop
endfacet
facet normal 0 0 1
outer loop
vertex 37.1 -4 0
vertex 40.5 -3.9 0
vertex 40.9 4.1 0
endloop
endfacet
facet normal 0 0 1
outer loop
vertex 37.6 -9 0
vertex 37.1 -4 0
vertex 34.3 -6.9 0
endloop
endfacet
facet normal 0 0 1
outer loop
vertex 37.1 -4 0
vertex 37.6 -9 0
vertex 39.8 -8.3 0
endloop
endfacet
facet normal 0 0 1
outer loop
vertex 40.5 -3.9 0
vertex 37.1 -4 0
vertex 39.8 -8.3 0
endloop
endfacet
facet normal 0.5 0.1 0.9
outer loop
vertex 29.5 2 0.1
vertex 28 -0.5 1.1
vertex 29.5 -2 0.4
endloop
endfacet
facet normal 0.1 0.3 0.9
outer loop
vertex 26.5 0.5 0.9
vertex 28 -0.5 1.1
vertex 29.5 2 0.1
endloop
endfacet
facet normal 0.3 0.2 0.9
outer loop
vertex 27 4.5 0.2
vertex 26 2 1.1
vertex 29.5 2 0.1
endloop
endfacet
facet normal 0.3 0 1
outer loop
vertex 26 2 1.1
vertex 26.5 0.5 0.9
vertex 29.5 2 0.1
endloop
endfacet
facet normal 0 0 1
outer loop
vertex -34.7 -18.9 0
vertex -35.9 -23.1 0
vertex -35.4 -23.3 0
endloop
endfacet
facet normal 0.2 -0.1 1
outer loop
vertex -35.9 -23.1 0
vertex -34.7 -18.9 0
vertex -37.5 -20 0.6
endloop
endfacet
facet normal 0 0 1
outer loop
vertex -35.4 -23.3 0
vertex -35.9 -23.1 0
vertex -36.5 -24 0
endloop
endfacet
facet normal -0.2 -0.3 0.9
outer loop
vertex -35.9 -23.1 0
vertex -37.5 -20 0.6
vertex -39.2 -20.8 0
endloop
endfacet
facet normal 0.3 -0.3 0.9
outer loop
vertex -34.7 -18.9 0
vertex -35.5 -15.5 1.3
vertex -37.5 -20 0.6
endloop
endfacet
facet normal 0.3 -0.3 0.9
outer loop
vertex -35.5 -15.5 1.3
vertex -34.7 -18.9 0
vertex -33.5 -17.7 0
endloop
endfacet
facet normal -0.2 0.2 1
outer loop
vertex -41.5 -18 0.6
vertex -35.5 -15.5 1.3
vertex -40.3 -14 0
endloop
endfacet
facet normal -0.1 -0.1 1
outer loop
vertex -37.5 -20 0.6
vertex -35.5 -15.5 1.3
vertex -41.5 -18 0.6
endloop
endfacet
facet normal 0.3 -0.3 0.9
outer loop
vertex -31.5 -13 0.8
vertex -35.5 -15.5 1.3
vertex -33.5 -17.7 0
endloop
endfacet
facet normal 0.1 0.1 1
outer loop
vertex -35.5 -15.5 1.3
vertex -31.5 -13 0.8
vertex -35 -13.5 1.1
endloop
endfacet
facet normal 0.2 0.6 0.7
outer loop
vertex -22 -6.5 1
vertex -20 -6.5 0.3
vertex -24.2 -4.5 0
endloop
endfacet
facet normal -0.4 0.3 0.9
outer loop
vertex -23.5 -8 0.6
vertex -22 -6.5 1
vertex -23.5 -5.8 0
endloop
endfacet
facet normal -0.3 0 1
outer loop
vertex -22 -6.5 1
vertex -23.5 -8 0.6
vertex -22 -8.5 1.1
endloop
endfacet
facet normal -0.1 -0.3 0.9
outer loop
vertex -18.5 -10 0.3
vertex -17 -8.5 1
vertex -18 -7.5 1.2
endloop
endfacet
facet normal -0.1 -0.2 1
outer loop
vertex -17 -8.5 1
vertex -13.8 -13.4 0
vertex -14 -8 1.3
endloop
endfacet
facet normal -0.2 -0.2 1
outer loop
vertex -17 -8.5 1
vertex -18.5 -10 0.3
vertex -16.4 -14 0
endloop
endfacet
facet normal 0 -0.2 1
outer loop
vertex -13.8 -13.4 0
vertex -17 -8.5 1
vertex -16.4 -14 0
endloop
endfacet
facet normal 0.2 -0.1 1
outer loop
vertex -20.8 -16.1 0
vertex -18.5 -10 0.3
vertex -22 -8.5 1.1
endloop
endfacet
facet normal 0.1 -0.3 0.9
outer loop
vertex -18.5 -10 0.3
vertex -19.5 -8 1.1
vertex -22 -8.5 1.1
endloop
endfacet
facet normal 0 -0.3 0.9
outer loop
vertex -19.5 -8 1.1
vertex -18.5 -10 0.3
vertex -18 -7.5 1.2
endloop
endfacet
facet normal 0.1 -0.3 0.9
outer loop
vertex -27.5 -16 0.6
vertex -31 -18 0.5
vertex -26.7 -17.5 0
endloop
endfacet
facet normal 0 -0.1 1
outer loop
vertex -31.5 -13 0.8
vertex -31 -18 0.5
vertex -27.5 -16 0.6
endloop
endfacet
facet normal 0 0 1
outer loop
vertex -4.8 -4.4 0
vertex -6.2 -6.1 0
vertex -4.3 -5.6 0
endloop
endfacet
facet normal 0.2 0 1
outer loop
vertex -6.2 -6.1 0
vertex -8.5 -6 0.5
vertex -8.5 -9.5 0.3
endloop
endfacet
facet normal -0.1 0.1 1
outer loop
vertex -6 -10.5 0.6
vertex -6.2 -6.1 0
vertex -8.5 -9.5 0.3
endloop
endfacet
facet normal -0.1 0.2 1
outer loop
vertex -11 -6.5 0.3
vertex -8.5 -6 0.5
vertex -9.7 -3.9 0
endloop
endfacet
facet normal 0 0.1 1
outer loop
vertex -11 -6.5 0.3
vertex -9.7 -3.9 0
vertex -13.2 -3.6 0
endloop
endfacet
facet normal 0.2 0.2 1
outer loop
vertex -11 -6.5 0.3
vertex -14 -8 1.3
vertex -8.5 -9.5 0.3
endloop
endfacet
facet normal -0.1 0 1
outer loop
vertex -8.5 -6 0.5
vertex -11 -6.5 0.3
vertex -8.5 -9.5 0.3
endloop
endfacet
facet normal 0.1 -0.1 1
outer loop
vertex -0.5 -10.5 0.2
vertex -6 -10.5 0.6
vertex -5.4 -14.5 0
endloop
endfacet
facet normal 0.3 -0.1 1
outer loop
vertex -6 -10.5 0.6
vertex -7 -13.5 0.6
vertex -5.4 -14.5 0
endloop
endfacet
facet normal 0.1 -0.4 0.9
outer loop
vertex -7 -13.5 0.6
vertex -8.7 -15.2 0
vertex -5.4 -14.5 0
endloop
endfacet
facet normal -0.1 0 1
outer loop
vertex -7 -13.5 0.6
vertex -6 -10.5 0.6
vertex -8.5 -9.5 0.3
endloop
endfacet
facet normal -0.3 0 1
outer loop
vertex -8.7 -15.2 0
vertex -7 -13.5 0.6
vertex -8.5 -9.5 0.3
endloop
endfacet
facet normal -0.2 0.5 0.9
outer loop
vertex -16.5 -5.5 0.1
vertex -14 -6 1
vertex -13.2 -3.6 0
endloop
endfacet
facet normal 0.3 0.3 0.9
outer loop
vertex -14 -6 1
vertex -11 -6.5 0.3
vertex -13.2 -3.6 0
endloop
endfacet
facet normal 0.3 0.1 1
outer loop
vertex -11 -6.5 0.3
vertex -14 -6 1
vertex -14 -8 1.3
endloop
endfacet
facet normal 0.2 -0.1 1
outer loop
vertex 43.5 38 0.2
vertex 44.5 41.5 0.3
vertex 41 41 1.1
endloop
endfacet
facet normal 0.1 0.4 0.9
outer loop
vertex 35 35 1.3
vertex 38.5 36.5 0.2
vertex 34.5 37.5 0.1
endloop
endfacet
facet normal -0.1 -0.4 0.9
outer loop
vertex 34.7 42.2 0
vertex 40 42 0.5
vertex 37 43.5 0.9
endloop
endfacet
facet normal -0.3 -0.2 0.9
outer loop
vertex 33.5 44 0
vertex 34.7 42.2 0
vertex 37 43.5 0.9
endloop
endfacet
facet normal 0.4 -0.3 0.9
outer loop
vertex 41.5 42.5 1.1
vertex 43 42.5 0.4
vertex 41.5 44.5 1.8
endloop
endfacet
facet normal -0.3 -0.3 0.9
outer loop
vertex 39.5 44 0.9
vertex 41.5 42.5 1.1
vertex 41.5 44.5 1.8
endloop
endfacet
facet normal -0.3 -0.3 0.9
outer loop
vertex 41.5 42.5 1.1
vertex 39.5 44 0.9
vertex 40 42 0.5
endloop
endfacet
facet normal -0.4 0.1 0.9
outer loop
vertex 41.5 42.5 1.1
vertex 40 42 0.5
vertex 41 41 1.1
endloop
endfacet
facet normal 0.4 -0.1 0.9
outer loop
vertex 43 42.5 0.4
vertex 41.5 42.5 1.1
vertex 41 41 1.1
endloop
endfacet
facet normal -0.2 0.3 0.9
outer loop
vertex 40.5 48.5 0.3
vertex 39 45 1.1
vertex 41.5 44.5 1.8
endloop
endfacet
facet normal -0.1 -0.3 1
outer loop
vertex 40.5 48.5 0.3
vertex 42 50 0.9
vertex 40 50.5 0.8
endloop
endfacet
facet normal -0.2 0.3 0.9
outer loop
vertex 39 45 1.1
vertex 40.5 48.5 0.3
vertex 37 46.5 0.2
endloop
endfacet
facet normal 0.1 -0.2 1
outer loop
vertex 40.5 48.5 0.3
vertex 37 50.5 1
vertex 37 46.5 0.2
endloop
endfacet
facet normal 0 -0.2 1
outer loop
vertex 37 50.5 1
vertex 40.5 48.5 0.3
vertex 40 50.5 0.8
endloop
endfacet
facet normal -0.2 -0.2 1
outer loop
vertex 37 50.5 1
vertex 35.5 47.5 0.1
vertex 37 46.5 0.2
endloop
endfacet
facet normal -0.1 -0.2 1
outer loop
vertex 35 49 0.5
vertex 35.5 47.5 0.1
vertex 37 50.5 1
endloop
endfacet
facet normal -0.1 0 1
outer loop
vertex 35.5 47.5 0.1
vertex 33.8 46.6 0
vertex 37 46.5 0.2
endloop
endfacet
facet normal 0 -0.3 0.9
outer loop
vertex 34.5 50.5 1
vertex 35 49 0.5
vertex 37 50.5 1
endloop
endfacet
facet normal -0.1 0.1 1
outer loop
vertex 47 48.5 0.6
vertex 45.9 53.3 0
vertex 44.5 48.5 0.4
endloop
endfacet
facet normal 0.2 0.2 1
outer loop
vertex 45.9 53.3 0
vertex 47 48.5 0.6
vertex 49.6 48.5 0
endloop
endfacet
facet normal -0.1 0.2 1
outer loop
vertex 47.5 46 1.2
vertex 47 48.5 0.6
vertex 44.5 48.5 0.4
endloop
endfacet
facet normal 0.2 0.3 0.9
outer loop
vertex 49.6 48.5 0
vertex 47 48.5 0.6
vertex 47.5 46 1.2
endloop
endfacet
facet normal 0.2 0.4 0.9
outer loop
vertex -44 -18 0.4
vertex -44.3 -17.1 0
vertex -46.1 -16.2 0
endloop
endfacet
facet normal -0.1 0.4 0.9
outer loop
vertex -44.3 -17.1 0
vertex -44 -18 0.4
vertex -42.1 -16.5 0
endloop
endfacet
facet normal 0 0 1
outer loop
vertex -45.7 -20.6 0
vertex -43.7 -22 0
vertex -42.5 -20.8 0
endloop
endfacet
facet normal 0 -0.1 1
outer loop
vertex -44 -18 0.4
vertex -45.7 -20.6 0
vertex -42.5 -20.8 0
endloop
endfacet
facet normal 0 0 1
outer loop
vertex -45.7 -20.6 0
vertex -46.1 -16.2 0
vertex -47.2 -21.7 0
endloop
endfacet
facet normal -0.2 0 1
outer loop
vertex -45.7 -20.6 0
vertex -44 -18 0.4
vertex -46.1 -16.2 0
endloop
endfacet
facet normal 0 0.1 1
outer loop
vertex 39.6 55 0
vertex 35.9 54.1 0
vertex 38.5 52 0.2
endloop
endfacet
facet normal 0.2 0.3 0.9
outer loop
vertex 38.5 52 0.2
vertex 35.9 54.1 0
vertex 37 50.5 1
endloop
endfacet
facet normal 0 0.3 1
outer loop
vertex 34.5 50.5 1
vertex 35.9 54.1 0
vertex 34.1 53.8 0
endloop
endfacet
facet normal 0 0.3 1
outer loop
vertex 35.9 54.1 0
vertex 34.5 50.5 1
vertex 37 50.5 1
endloop
endfacet
facet normal 0.1 0.2 1
outer loop
vertex 26.5 -4 1.1
vertex 29 -5.5 1
vertex 29.5 -2 0.4
endloop
endfacet
facet normal 0.5 -0.4 0.8
outer loop
vertex 30.5 -5.5 0.1
vertex 29 -5.5 1
vertex 28.9 -7.7 0
endloop
endfacet
facet normal 0.1 -0.1 1
outer loop
vertex 30.5 -5.5 0.1
vertex 34 -3.2 0
vertex 29.5 -2 0.4
endloop
endfacet
facet normal 0.5 0.1 0.9
outer loop
vertex 29 -5.5 1
vertex 30.5 -5.5 0.1
vertex 29.5 -2 0.4
endloop
endfacet
facet normal 0.1 0.3 1
outer loop
vertex 26.5 -5.5 1.5
vertex 26.5 -4 1.1
vertex 25.5 -5 1.5
endloop
endfacet
facet normal 0.2 0.3 0.9
outer loop
vertex 26.5 -4 1.1
vertex 26.5 -5.5 1.5
vertex 29 -5.5 1
endloop
endfacet
facet normal 0.3 -0.5 0.8
outer loop
vertex 23.2 -9.8 0
vertex 21 -8 1.7
vertex 19.5 -10 1
endloop
endfacet
facet normal -0.1 0.2 1
outer loop
vertex 23.5 11.5 0.8
vertex 22.5 15.6 0
vertex 19.9 13.4 0
endloop
endfacet
facet normal -0.6 -0.2 0.8
outer loop
vertex 21 6 2.1
vertex 19 6.5 0.9
vertex 20 4.5 1
endloop
endfacet
facet normal -0.2 0.5 0.8
outer loop
vertex 14 10 0.6
vertex 16 11 0.6
vertex 12.9 10.5 0
endloop
endfacet
facet normal 0.5 0 0.9
outer loop
vertex 49.5 40 0.9
vertex 51.1 40.1 0
vertex 51.1 41.6 0
endloop
endfacet
facet normal 0 0 1
outer loop
vertex 51.1 41.6 0
vertex 51.1 40.1 0
vertex 52 41.1 0
endloop
endfacet
facet normal -0.2 -0.2 1
outer loop
vertex 40.5 11 1
vertex 36.5 11.5 0.5
vertex 40.9 4.1 0
endloop
endfacet
facet normal -0.5 0.3 0.8
outer loop
vertex 32 29 0.6
vertex 32.7 32 0
vertex 30.4 27.8 0
endloop
endfacet
facet normal 0 0.2 1
outer loop
vertex 32.7 32 0
vertex 32 29 0.6
vertex 34 30.5 0.3
endloop
endfacet
facet normal -0.1 0.1 1
outer loop
vertex 26 13 0.5
vertex 27 18.5 0.2
vertex 22.5 15.6 0
endloop
endfacet
facet normal 0 0.2 1
outer loop
vertex 23.5 11.5 0.8
vertex 26 13 0.5
vertex 22.5 15.6 0
endloop
endfacet
facet normal 0.1 0.2 1
outer loop
vertex 32 18.5 0.5
vertex 28.5 21 0.1
vertex 28.5 17.5 1
endloop
endfacet
facet normal -0.5 -0.3 0.8
outer loop
vertex 22 5 2.3
vertex 21 6 2.1
vertex 20 4.5 1
endloop
endfacet
facet normal -0.4 -0.4 0.8
outer loop
vertex 22 3 1.3
vertex 22 5 2.3
vertex 20 4.5 1
endloop
endfacet
facet normal 0.5 0.1 0.8
outer loop
vertex 26 2 1.1
vertex 24 0 2.5
vertex 26.5 0.5 0.9
endloop
endfacet
facet normal 0.3 0.6 0.8
outer loop
vertex 26.5 -1 2
vertex 28 -0.5 1.1
vertex 26.5 0.5 0.9
endloop
endfacet
facet normal 0.4 0.5 0.8
outer loop
vertex 24 0 2.5
vertex 26.5 -1 2
vertex 26.5 0.5 0.9
endloop
endfacet
facet normal 0.3 0.3 0.9
outer loop
vertex 26.5 -1 2
vertex 24 0 2.5
vertex 24 -1 2.9
endloop
endfacet
facet normal -0.1 0.5 0.9
outer loop
vertex -35.5 -15.5 1.3
vertex -37.9 -13.5 0
vertex -40.3 -14 0
endloop
endfacet
facet normal -0.4 0.2 0.9
outer loop
vertex -37.9 -13.5 0
vertex -35.5 -15.5 1.3
vertex -35 -13.5 1.1
endloop
endfacet
facet normal -0.3 0.4 0.9
outer loop
vertex -37.9 -13.5 0
vertex -35 -13.5 1.1
vertex -30.5 -7.3 0
endloop
endfacet
facet normal -0.2 0.5 0.9
outer loop
vertex -16 -7.5 0.6
vertex -17 -8.5 1
vertex -14 -8 1.3
endloop
endfacet
facet normal 0.3 0 1
outer loop
vertex -17 -8.5 1
vertex -16 -7.5 0.6
vertex -18 -7.5 1.2
endloop
endfacet
facet normal 0 -0.1 1
outer loop
vertex -20.8 -16.1 0
vertex -18.9 -15.5 0
vertex -18.5 -10 0.3
endloop
endfacet
facet normal 0.1 -0.1 1
outer loop
vertex -25.5 -10 1.2
vertex -20.8 -16.1 0
vertex -22 -8.5 1.1
endloop
endfacet
facet normal -0.1 0.4 0.9
outer loop
vertex -23.5 -8 0.6
vertex -25.5 -10 1.2
vertex -22 -8.5 1.1
endloop
endfacet
facet normal -0.2 0 1
outer loop
vertex -27.5 -16 0.6
vertex -25.5 -10 1.2
vertex -28.5 -12.5 0.4
endloop
endfacet
facet normal -0.2 0 1
outer loop
vertex -25.5 -10 1.2
vertex -30.5 -7.3 0
vertex -28.5 -12.5 0.4
endloop
endfacet
facet normal -0.1 0.3 1
outer loop
vertex -30.5 -7.3 0
vertex -25.5 -10 1.2
vertex -24.8 -5.3 0
endloop
endfacet
facet normal 0 0.2 1
outer loop
vertex -25.5 -10 1.2
vertex -23.5 -8 0.6
vertex -24.8 -5.3 0
endloop
endfacet
facet normal -0.2 0.4 0.9
outer loop
vertex -20 -6.5 0.3
vertex -20 -7 0.5
vertex -18 -6.5 0.9
endloop
endfacet
facet normal -0.2 0.3 0.9
outer loop
vertex -18 -6.5 0.9
vertex -20 -7 0.5
vertex -18 -7.5 1.2
endloop
endfacet
facet normal -0.2 0.4 0.9
outer loop
vertex -20 -7 0.5
vertex -19.5 -8 1.1
vertex -18 -7.5 1.2
endloop
endfacet
facet normal -0.1 0.4 0.9
outer loop
vertex -19.5 -8 1.1
vertex -20 -7 0.5
vertex -22 -8.5 1.1
endloop
endfacet
facet normal 0.2 0 1
outer loop
vertex -20 -7 0.5
vertex -22 -6.5 1
vertex -22 -8.5 1.1
endloop
endfacet
facet normal 0.3 0.4 0.9
outer loop
vertex -22 -6.5 1
vertex -20 -7 0.5
vertex -20 -6.5 0.3
endloop
endfacet
facet normal 0 -0.2 1
outer loop
vertex -32 -17.8 0
vertex -31.5 -13 0.8
vertex -33.5 -17.7 0
endloop
endfacet
facet normal -0.4 -0.1 0.9
outer loop
vertex -32 -17.8 0
vertex -31 -18 0.5
vertex -31.5 -13 0.8
endloop
endfacet
facet normal -0.4 -0.1 0.9
outer loop
vertex -31 -18 0.5
vertex -32 -17.8 0
vertex -31.6 -19.5 0
endloop
endfacet
facet normal -0.1 0.4 0.9
outer loop
vertex -6.2 -6.1 0
vertex -4.5 -7 0.7
vertex -4.3 -5.6 0
endloop
endfacet
facet normal -0.3 0.1 0.9
outer loop
vertex -4.5 -7 0.7
vertex -6.2 -6.1 0
vertex -6 -10.5 0.6
endloop
endfacet
facet normal 0.2 0.2 1
outer loop
vertex -6.2 -6.1 0
vertex -7.4 -5 0
vertex -8.5 -6 0.5
endloop
endfacet
facet normal 0.1 0.3 0.9
outer loop
vertex -8.5 -6 0.5
vertex -7.4 -5 0
vertex -9.7 -3.9 0
endloop
endfacet
facet normal 0 0 1
outer loop
vertex -9.7 -3.9 0
vertex -7.4 -5 0
vertex -7 -2.5 0
endloop
endfacet
facet normal 0 0 1
outer loop
vertex -6.8 -4.5 0
vertex -7.4 -5 0
vertex -6.2 -6.1 0
endloop
endfacet
facet normal 0 0 1
outer loop
vertex -6.8 -4.5 0
vertex -6.3 -3.6 0
vertex -7 -2.5 0
endloop
endfacet
facet normal 0 0 1
outer loop
vertex -7.4 -5 0
vertex -6.8 -4.5 0
vertex -7 -2.5 0
endloop
endfacet
facet normal -0.1 0 1
outer loop
vertex -0.5 -10.5 0.2
vertex 1.5 -14.5 0.4
vertex 3 -12 0.6
endloop
endfacet
facet normal -0.1 0 1
outer loop
vertex 1.5 -14.5 0.4
vertex -0.5 -10.5 0.2
vertex -5.4 -14.5 0
endloop
endfacet
facet normal 0.5 -0.5 0.7
outer loop
vertex 1 -20.5 1.4
vertex 2 -21.4 0
vertex 3.1 -20.2 0
endloop
endfacet
facet normal 0.1 -0.3 1
outer loop
vertex 1 -22.5 0.7
vertex 1 -20.5 1.4
vertex -1 -20 1.7
endloop
endfacet
facet normal 0.1 -0.3 1
outer loop
vertex -4 -22 1.4
vertex 1 -22.5 0.7
vertex -1 -20 1.7
endloop
endfacet
facet normal 0.4 0.2 0.9
outer loop
vertex 2 -21.4 0
vertex 1 -22.5 0.7
vertex 2.5 -22.6 0
endloop
endfacet
facet normal 0.7 -0.2 0.7
outer loop
vertex 1 -22.5 0.7
vertex 2 -21.4 0
vertex 1 -20.5 1.4
endloop
endfacet
facet normal 0.4 -0.3 0.9
outer loop
vertex 2.5 -22.6 0
vertex 1 -22.5 0.7
vertex -2.2 -28.5 0
endloop
endfacet
facet normal -0.3 0.2 0.9
outer loop
vertex 40 42 0.5
vertex 40.5 40.5 1
vertex 41 41 1.1
endloop
endfacet
facet normal -0.1 0.3 1
outer loop
vertex 34.7 42.2 0
vertex 40.5 40.5 1
vertex 40 42 0.5
endloop
endfacet
facet normal -0.1 -0.2 1
outer loop
vertex 38.5 36.5 0.2
vertex 40.5 40.5 1
vertex 34.5 37.5 0.1
endloop
endfacet
facet normal -0.2 0 1
outer loop
vertex 40.5 40.5 1
vertex 34.7 42.2 0
vertex 34.5 37.5 0.1
endloop
endfacet
facet normal -0.4 -0.1 0.9
outer loop
vertex 44.5 41.5 0.3
vertex 45.5 39.5 0.5
vertex 47 41 1.5
endloop
endfacet
facet normal -0.2 0 1
outer loop
vertex 43.5 38 0.2
vertex 45.5 39.5 0.5
vertex 44.5 41.5 0.3
endloop
endfacet
facet normal -0.9 0.2 0.4
outer loop
vertex 34.5 35.5 1.1
vertex 34.5 37.5 0.1
vertex 34 34.5 0.4
endloop
endfacet
facet normal -0.6 -0.3 0.8
outer loop
vertex 35 35 1.3
vertex 34.5 35.5 1.1
vertex 34 34.5 0.4
endloop
endfacet
facet normal 0.1 0.4 0.9
outer loop
vertex 34.5 35.5 1.1
vertex 35 35 1.3
vertex 34.5 37.5 0.1
endloop
endfacet
facet normal 0.4 -0.1 0.9
outer loop
vertex 41.5 36.5 1.3
vertex 41 34 1.3
vertex 43 33 0.3
endloop
endfacet
facet normal -0.3 0.1 0.9
outer loop
vertex 41 34 1.3
vertex 41.5 36.5 1.3
vertex 38.5 36.5 0.2
endloop
endfacet
facet normal 0.5 0.1 0.9
outer loop
vertex 42 48 0.9
vertex 41.5 44.5 1.8
vertex 43.5 45 0.5
endloop
endfacet
facet normal -0.3 0.3 0.9
outer loop
vertex 42 48 0.9
vertex 40.5 48.5 0.3
vertex 41.5 44.5 1.8
endloop
endfacet
facet normal 0.2 0 1
outer loop
vertex 42 48 0.9
vertex 43.5 45 0.5
vertex 44.5 48.5 0.4
endloop
endfacet
facet normal 0.2 0 1
outer loop
vertex 42 50 0.9
vertex 42 48 0.9
vertex 44.5 48.5 0.4
endloop
endfacet
facet normal -0.3 0 0.9
outer loop
vertex 40.5 48.5 0.3
vertex 42 48 0.9
vertex 42 50 0.9
endloop
endfacet
facet normal -0.3 0.2 0.9
outer loop
vertex 32.6 51.9 0
vertex 34.5 50.5 1
vertex 34.1 53.8 0
endloop
endfacet
facet normal -0.5 -0.4 0.8
outer loop
vertex 34.5 50.5 1
vertex 34.1 49.1 0
vertex 35 49 0.5
endloop
endfacet
facet normal -0.1 0 1
outer loop
vertex 35.5 47.5 0.1
vertex 34.1 49.1 0
vertex 33.8 46.6 0
endloop
endfacet
facet normal -0.5 -0.3 0.8
outer loop
vertex 34.1 49.1 0
vertex 35.5 47.5 0.1
vertex 35 49 0.5
endloop
endfacet
facet normal -0.6 -0.3 0.7
outer loop
vertex 32.6 51.9 0
vertex 34.1 49.1 0
vertex 34.5 50.5 1
endloop
endfacet
facet normal 0 0 1
outer loop
vertex 41.1 56.8 0
vertex 40.4 54.8 0
vertex 43.1 55.4 0
endloop
endfacet
facet normal -0.1 0.5 0.9
outer loop
vertex 43.1 55.4 0
vertex 40.4 54.8 0
vertex 41 52.5 1.4
endloop
endfacet
facet normal 0.1 0.5 0.8
outer loop
vertex 40.4 54.8 0
vertex 39.6 55 0
vertex 41 52.5 1.4
endloop
endfacet
facet normal 0 0 1
outer loop
vertex 37 56.8 0
vertex 35.9 54.1 0
vertex 39.6 55 0
endloop
endfacet
facet normal 0 0 1
outer loop
vertex 37 56.8 0
vertex 40 58.2 0
vertex 38.8 58.7 0
endloop
endfacet
facet normal 0 0 1
outer loop
vertex 40 58.2 0
vertex 37 56.8 0
vertex 39.6 55 0
endloop
endfacet
facet normal 0 0 1
outer loop
vertex 36.3 59.4 0
vertex 37 56.8 0
vertex 38.8 58.7 0
endloop
endfacet
facet normal 0.1 -0.5 0.9
outer loop
vertex 28 -10.1 0
vertex 27.5 -8.5 1
vertex 26.5 -10.4 0
endloop
endfacet
facet normal 0.6 -0.2 0.7
outer loop
vertex 27.5 -8.5 1
vertex 28 -10.1 0
vertex 28.9 -7.7 0
endloop
endfacet
facet normal 0 0 1
outer loop
vertex 35.2 -10.4 0
vertex 34.2 -11 0
vertex 35.8 -11.4 0
endloop
endfacet
facet normal 0.2 -0.4 0.9
outer loop
vertex 27.4 -14.6 0
vertex 27 -12.5 0.9
vertex 25.9 -15.2 0
endloop
endfacet
facet normal 0.5 -0.3 0.8
outer loop
vertex 28.6 -12.1 0
vertex 27 -12.5 0.9
vertex 27.4 -14.6 0
endloop
endfacet
facet normal -0.1 0.4 0.9
outer loop
vertex 27 -12.5 0.9
vertex 28 -10.1 0
vertex 26.5 -10.4 0
endloop
endfacet
facet normal 0.5 0.1 0.9
outer loop
vertex 27 -12.5 0.9
vertex 28.6 -12.1 0
vertex 28 -10.1 0
endloop
endfacet
facet normal -0.5 -0.1 0.9
outer loop
vertex 27 -12.5 0.9
vertex 25.2 -11 0
vertex 25.9 -15.2 0
endloop
endfacet
facet normal -0.2 0.4 0.9
outer loop
vertex 25.2 -11 0
vertex 27 -12.5 0.9
vertex 26.5 -10.4 0
endloop
endfacet
facet normal 0 0 1
outer loop
vertex 33 -5.5 0
vertex 34.3 -4.8 0
vertex 34 -3.2 0
endloop
endfacet
facet normal 0 0 1
outer loop
vertex 30.5 -5.5 0.1
vertex 33 -5.5 0
vertex 34 -3.2 0
endloop
endfacet
facet normal 0.2 0.5 0.8
outer loop
vertex 25 -6.5 2.6
vertex 26.5 -5.5 1.5
vertex 25.5 -5 1.5
endloop
endfacet
facet normal -0.5 0.1 0.9
outer loop
vertex 20.5 9 0.9
vertex 22.5 10 1.8
vertex 19.9 13.4 0
endloop
endfacet
facet normal 0.1 0.5 0.8
outer loop
vertex 22.5 10 1.8
vertex 23.5 11.5 0.8
vertex 19.9 13.4 0
endloop
endfacet
facet normal 0 0 1
outer loop
vertex 19 6.5 0.9
vertex 20.5 7.5 0.8
vertex 20.5 9 0.9
endloop
endfacet
facet normal -0.3 0.5 0.8
outer loop
vertex 20.5 7.5 0.8
vertex 19 6.5 0.9
vertex 21 6 2.1
endloop
endfacet
facet normal -0.7 0.3 0.7
outer loop
vertex 22.5 8 2.6
vertex 20.5 7.5 0.8
vertex 21 6 2.1
endloop
endfacet
facet normal 0 0 1
outer loop
vertex 8.9 9.3 0
vertex 7.6 12 0
vertex 6.1 8.1 0
endloop
endfacet
facet normal 0 0.1 1
outer loop
vertex 8 6.5 0.2
vertex 8.9 9.3 0
vertex 6.1 8.1 0
endloop
endfacet
facet normal 0 0 1
outer loop
vertex 7.6 12 0
vertex 8.9 9.3 0
vertex 9.3 12.3 0
endloop
endfacet
facet normal 0.2 0.4 0.9
outer loop
vertex 19 2.5 2.2
vertex 22 3 1.3
vertex 20 4.5 1
endloop
endfacet
facet normal -0.5 0.6 0.6
outer loop
vertex 15.5 10 1.7
vertex 14 10 0.6
vertex 15.5 9.5 2.2
endloop
endfacet
facet normal -0.4 0.8 0.5
outer loop
vertex 14 10 0.6
vertex 15.5 10 1.7
vertex 16 11 0.6
endloop
endfacet
facet normal -0.4 0.2 0.9
outer loop
vertex 12.5 8.5 0.2
vertex 14 10 0.6
vertex 12.9 10.5 0
endloop
endfacet
facet normal 0.6 0 0.8
outer loop
vertex 50.8 38.6 0
vertex 49.5 40 0.9
vertex 49.5 37.5 0.9
endloop
endfacet
facet normal 0.5 -0.1 0.9
outer loop
vertex 50.8 38.6 0
vertex 51.1 40.1 0
vertex 49.5 40 0.9
endloop
endfacet
facet normal 0.5 0 0.8
outer loop
vertex 51 36 0
vertex 50.8 38.6 0
vertex 49.5 37.5 0.9
endloop
endfacet
facet normal 0 0 1
outer loop
vertex 51.1 40.1 0
vertex 50.8 38.6 0
vertex 52 40.2 0
endloop
endfacet
facet normal 0.3 -0.1 0.9
outer loop
vertex 44.4 13.8 0
vertex 40.5 11 1
vertex 40.9 4.1 0
endloop
endfacet
facet normal 0 -0.1 1
outer loop
vertex 47.4 30.9 0
vertex 47 34.5 0.5
vertex 43 33 0.3
endloop
endfacet
facet normal 0.2 -0.3 0.9
outer loop
vertex 32.7 32 0
vertex 34 33.5 0.1
vertex 34 34.5 0.4
endloop
endfacet
facet normal -0.2 0.1 1
outer loop
vertex 34 33.5 0.1
vertex 32.7 32 0
vertex 34 30.5 0.3
endloop
endfacet
facet normal 0 0.1 1
outer loop
vertex 37 31 0.2
vertex 34 33.5 0.1
vertex 34 30.5 0.3
endloop
endfacet
facet normal -0.6 -0.2 0.8
outer loop
vertex 34 33.5 0.1
vertex 35 35 1.3
vertex 34 34.5 0.4
endloop
endfacet
facet normal 0.4 -0.1 0.9
outer loop
vertex 37 29 0.8
vertex 37.5 26.5 0.2
vertex 38 28.5 0.3
endloop
endfacet
facet normal 0.1 -0.2 1
outer loop
vertex 37 29 0.8
vertex 35.5 27.5 0.7
vertex 37.5 26.5 0.2
endloop
endfacet
facet normal -0.4 0.1 0.9
outer loop
vertex 37.5 26.5 0.2
vertex 40 28 1.3
vertex 38 28.5 0.3
endloop
endfacet
facet normal 0.3 0.3 0.9
outer loop
vertex 40 28 1.3
vertex 41.5 30 0.2
vertex 39.5 30.5 0.7
endloop
endfacet
facet normal 0.4 -0.2 0.9
outer loop
vertex 41 34 1.3
vertex 41.5 30 0.2
vertex 43 33 0.3
endloop
endfacet
facet normal 0.2 -0.2 1
outer loop
vertex 41.5 30 0.2
vertex 41 34 1.3
vertex 39.5 30.5 0.7
endloop
endfacet
facet normal -0.5 0.4 0.8
outer loop
vertex 28.5 14.5 1.3
vertex 26 13 0.5
vertex 28 12.5 1.9
endloop
endfacet
facet normal -0.4 0.1 0.9
outer loop
vertex 27 18.5 0.2
vertex 28.5 14.5 1.3
vertex 28.5 17.5 1
endloop
endfacet
facet normal -0.4 0.1 0.9
outer loop
vertex 26 13 0.5
vertex 28.5 14.5 1.3
vertex 27 18.5 0.2
endloop
endfacet
facet normal -0.1 -0.1 1
outer loop
vertex 32.5 10 1.3
vertex 33.5 11 1.5
vertex 32.5 12 1.5
endloop
endfacet
facet normal -0.4 0.2 0.9
outer loop
vertex 28.5 21 0.1
vertex 32.5 21 1.8
vertex 29.9 24.4 0
endloop
endfacet
facet normal -0.4 -0.4 0.9
outer loop
vertex 32 18.5 0.5
vertex 32.5 21 1.8
vertex 28.5 21 0.1
endloop
endfacet
facet normal -0.2 -0.2 1
outer loop
vertex 40.5 11 1
vertex 36.5 15.5 1.1
vertex 36.5 11.5 0.5
endloop
endfacet
facet normal -0.2 0.3 0.9
outer loop
vertex 24 0 2.5
vertex 22.5 0 2.2
vertex 24 -1 2.9
endloop
endfacet
facet normal -0.2 0.3 0.9
outer loop
vertex 22.5 0 2.2
vertex 24 0 2.5
vertex 22 3 1.3
endloop
endfacet
facet normal -0.4 0 0.9
outer loop
vertex -16 -6.5 0.3
vertex -14 -6 1
vertex -16.5 -5.5 0.1
endloop
endfacet
facet normal 0.3 0.3 0.9
outer loop
vertex -16 -6.5 0.3
vertex -16.5 -5.5 0.1
vertex -18 -6.5 0.9
endloop
endfacet
facet normal 0 -0.1 1
outer loop
vertex -18.5 -10 0.3
vertex -18.1 -15.3 0
vertex -16.4 -14 0
endloop
endfacet
facet normal 0 -0.1 1
outer loop
vertex -18.9 -15.5 0
vertex -18.1 -15.3 0
vertex -18.5 -10 0.3
endloop
endfacet
facet normal 0.1 -0.1 1
outer loop
vertex -25.5 -10 1.2
vertex -23.7 -17.2 0
vertex -20.8 -16.1 0
endloop
endfacet
facet normal 0.1 -0.3 0.9
outer loop
vertex -0.5 -10.5 0.2
vertex -1.5 -8.5 1
vertex -6 -10.5 0.6
endloop
endfacet
facet normal -0.1 0 1
outer loop
vertex -1.5 -8.5 1
vertex -4.5 -7 0.7
vertex -6 -10.5 0.6
endloop
endfacet
facet normal 0.5 -0.2 0.8
outer loop
vertex 2.5 -19 0.8
vertex 1 -20.5 1.4
vertex 3.1 -20.2 0
endloop
endfacet
facet normal 0.2 -0.4 0.9
outer loop
vertex 6.5 -18.5 0
vertex 2.5 -19 0.8
vertex 3.1 -20.2 0
endloop
endfacet
facet normal -0.1 0 1
outer loop
vertex -5.7 -16.8 0
vertex -2 -18.5 0.6
vertex -5.4 -14.5 0
endloop
endfacet
facet normal -0.1 0.1 1
outer loop
vertex -2 -18.5 0.6
vertex 1.5 -14.5 0.4
vertex -5.4 -14.5 0
endloop
endfacet
facet normal -0.3 0.4 0.9
outer loop
vertex -2 -18.5 0.6
vertex -4 -22 1.4
vertex -1 -20 1.7
endloop
endfacet
facet normal 0 0.2 1
outer loop
vertex -4 -22 1.4
vertex -2 -18.5 0.6
vertex -5.7 -16.8 0
endloop
endfacet
facet normal -0.2 0.3 0.9
outer loop
vertex -2 -18.5 0.6
vertex 1.5 -16.5 1
vertex 1.5 -14.5 0.4
endloop
endfacet
facet normal 0.2 0.3 0.9
outer loop
vertex 6.5 4.5 1.1
vertex 8 6.5 0.2
vertex 6.1 8.1 0
endloop
endfacet
facet normal -0.1 -0.1 1
outer loop
vertex 6 -6 0.1
vertex 8.1 -10.1 0
vertex 11.5 -9 0.4
endloop
endfacet
facet normal 0.5 -0.4 0.8
outer loop
vertex 5 -10.5 0.1
vertex 3.5 -10.5 1
vertex 3 -12 0.6
endloop
endfacet
facet normal 0 0 1
outer loop
vertex -0.3 0 0
vertex 0.2 -2.6 0
vertex 2 1 0.1
endloop
endfacet
facet normal -0.4 0.2 0.9
outer loop
vertex 0.2 -2.6 0
vertex 2.5 -3.5 1.1
vertex 2 1 0.1
endloop
endfacet
facet normal -0.5 0.3 0.8
outer loop
vertex 2 1 0.1
vertex 4.5 2 1.1
vertex 6.1 8.1 0
endloop
endfacet
facet normal -0.3 0.2 0.9
outer loop
vertex 4.5 2 1.1
vertex 6.5 4.5 1.1
vertex 6.1 8.1 0
endloop
endfacet
facet normal -0.2 0.2 1
outer loop
vertex 2.5 -3.5 1.1
vertex 5 -2 1.3
vertex 2 1 0.1
endloop
endfacet
facet normal 0.3 -0.1 0.9
outer loop
vertex 4 -6.5 0.7
vertex 5 -10.5 0.1
vertex 6 -6 0.1
endloop
endfacet
facet normal 0.5 0 0.9
outer loop
vertex 5 -10.5 0.1
vertex 4 -6.5 0.7
vertex 3.5 -10.5 1
endloop
endfacet
facet normal 0.1 -0.2 1
outer loop
vertex 1 -22.5 0.7
vertex -4 -26.5 0.5
vertex -2.2 -28.5 0
endloop
endfacet
facet normal 0.1 -0.2 1
outer loop
vertex -4 -26.5 0.5
vertex 1 -22.5 0.7
vertex -4 -22 1.4
endloop
endfacet
facet normal -0.3 0.1 0.9
outer loop
vertex -7.5 -20.5 0
vertex -4 -22 1.4
vertex -5.7 -16.8 0
endloop
endfacet
facet normal 0 0 1
outer loop
vertex -8.6 -19.2 0
vertex -7.5 -20.5 0
vertex -5.7 -16.8 0
endloop
endfacet
facet normal 0.4 -0.1 0.9
outer loop
vertex 44 36.5 0.1
vertex 41.5 36.5 1.3
vertex 43 33 0.3
endloop
endfacet
facet normal 0.4 0.1 0.9
outer loop
vertex 41.5 36.5 1.3
vertex 44 36.5 0.1
vertex 43.5 38 0.2
endloop
endfacet
facet normal -0.1 0.1 1
outer loop
vertex 47 34.5 0.5
vertex 44 36.5 0.1
vertex 43 33 0.3
endloop
endfacet
facet normal -0.2 -0.2 1
outer loop
vertex 44 36.5 0.1
vertex 47 34.5 0.5
vertex 47 37 0.9
endloop
endfacet
facet normal -0.2 0 1
outer loop
vertex 45.5 39.5 0.5
vertex 44 36.5 0.1
vertex 47 37 0.9
endloop
endfacet
facet normal -0.1 -0.1 1
outer loop
vertex 44 36.5 0.1
vertex 45.5 39.5 0.5
vertex 43.5 38 0.2
endloop
endfacet
facet normal 0.2 0.4 0.9
outer loop
vertex 41 38 0.6
vertex 41.5 36.5 1.3
vertex 43.5 38 0.2
endloop
endfacet
facet normal 0.2 -0.1 1
outer loop
vertex 41 38 0.6
vertex 43.5 38 0.2
vertex 41 41 1.1
endloop
endfacet
facet normal 0 -0.1 1
outer loop
vertex 40.5 40.5 1
vertex 41 38 0.6
vertex 41 41 1.1
endloop
endfacet
facet normal -0.1 -0.2 1
outer loop
vertex 41 38 0.6
vertex 40.5 40.5 1
vertex 38.5 36.5 0.2
endloop
endfacet
facet normal -0.3 0.3 0.9
outer loop
vertex 41.5 36.5 1.3
vertex 41 38 0.6
vertex 38.5 36.5 0.2
endloop
endfacet
facet normal -0.3 -0.3 0.9
outer loop
vertex 45.5 39.5 0.5
vertex 47 39 0.8
vertex 47 41 1.5
endloop
endfacet
facet normal -0.2 0 1
outer loop
vertex 47 39 0.8
vertex 45.5 39.5 0.5
vertex 47 37 0.9
endloop
endfacet
facet normal 0.1 -0.3 0.9
outer loop
vertex 47 39 0.8
vertex 49.5 40 0.9
vertex 47 41 1.5
endloop
endfacet
facet normal 0 0 1
outer loop
vertex 47 39 0.8
vertex 47 37 0.9
vertex 49.5 37.5 0.9
endloop
endfacet
facet normal 0 0 1
outer loop
vertex 49.5 40 0.9
vertex 47 39 0.8
vertex 49.5 37.5 0.9
endloop
endfacet
facet normal -0.2 0.2 1
outer loop
vertex 38 34 0.7
vertex 41 34 1.3
vertex 38.5 36.5 0.2
endloop
endfacet
facet normal 0.2 0.2 1
outer loop
vertex 35 35 1.3
vertex 38 34 0.7
vertex 38.5 36.5 0.2
endloop
endfacet
facet normal -0.2 -0.1 1
outer loop
vertex 41 34 1.3
vertex 38 34 0.7
vertex 39.5 30.5 0.7
endloop
endfacet
facet normal -0.2 -0.1 1
outer loop
vertex 38 34 0.7
vertex 37 31 0.2
vertex 39.5 30.5 0.7
endloop
endfacet
facet normal 0 -0.6 0.8
outer loop
vertex 34 33.5 0.1
vertex 38 34 0.7
vertex 35 35 1.3
endloop
endfacet
facet normal -0.1 -0.1 1
outer loop
vertex 38 34 0.7
vertex 34 33.5 0.1
vertex 37 31 0.2
endloop
endfacet
facet normal 0 0 1
outer loop
vertex 35.6 57.9 0
vertex 37 56.8 0
vertex 36.3 59.4 0
endloop
endfacet
facet normal -0.3 -0.3 0.9
outer loop
vertex 27.5 -8.5 1
vertex 25.5 -9.4 0
vertex 26.5 -10.4 0
endloop
endfacet
facet normal -0.3 -0.7 0.6
outer loop
vertex 25.5 -9.4 0
vertex 25 -7.5 1.9
vertex 24 -8.5 0.4
endloop
endfacet
facet normal 0.1 -0.3 1
outer loop
vertex 23.2 -9.8 0
vertex 25.5 -9.4 0
vertex 24 -8.5 0.4
endloop
endfacet
facet normal 0 0 1
outer loop
vertex 20.2 -14.1 0
vertex 14.2 -14.6 0
vertex 20.4 -15.4 0
endloop
endfacet
facet normal 0 -0.2 1
outer loop
vertex 20.2 -14.1 0
vertex 17 -11.5 0.5
vertex 14.2 -14.6 0
endloop
endfacet
facet normal 0 -0.2 1
outer loop
vertex 17 -11.5 0.5
vertex 20.2 -14.1 0
vertex 19.5 -10 1
endloop
endfacet
facet normal 0.3 -0.2 0.9
outer loop
vertex 20.2 -14.1 0
vertex 23.2 -9.8 0
vertex 19.5 -10 1
endloop
endfacet
facet normal 0 0 1
outer loop
vertex 12.1 -13.6 0
vertex 9.3 -15.8 0
vertex 14.2 -14.6 0
endloop
endfacet
facet normal 0 0 1
outer loop
vertex 32.1 -7.1 0
vertex 33.5 -8.9 0
vertex 34.3 -6.9 0
endloop
endfacet
facet normal 0 0 1
outer loop
vertex 33 -5.5 0
vertex 32.1 -7.1 0
vertex 34.3 -6.9 0
endloop
endfacet
facet normal 0 0 1
outer loop
vertex 32.1 -7.1 0
vertex 33 -5.5 0
vertex 30.5 -5.5 0.1
endloop
endfacet
facet normal 0 -0.1 1
outer loop
vertex 32.1 -7.1 0
vertex 30.5 -5.5 0.1
vertex 28.9 -7.7 0
endloop
endfacet
facet normal 0.2 0.5 0.8
outer loop
vertex 24.5 -4.5 1.5
vertex 25 -6.5 2.6
vertex 25.5 -5 1.5
endloop
endfacet
facet normal -0.6 0.3 0.8
outer loop
vertex 24.5 -4.5 1.5
vertex 24.5 -7 2.4
vertex 25 -6.5 2.6
endloop
endfacet
facet normal -0.2 -0.8 0.6
outer loop
vertex 25 -7.5 1.9
vertex 24.5 -7 2.4
vertex 24 -8.5 0.4
endloop
endfacet
facet normal 0.2 -0.5 0.8
outer loop
vertex 25 -6.5 2.6
vertex 24.5 -7 2.4
vertex 25 -7.5 1.9
endloop
endfacet
facet normal 0.7 0 0.7
outer loop
vertex 21.5 -6 1.3
vertex 20 -6.5 2.8
vertex 21 -8 1.7
endloop
endfacet
facet normal 0.7 -0.1 0.7
outer loop
vertex 20 -6.5 2.8
vertex 21.5 -6 1.3
vertex 20 -4 3.3
endloop
endfacet
facet normal 0.5 -0.3 0.8
outer loop
vertex 18.5 10 2.3
vertex 19 6.5 0.9
vertex 20.5 9 0.9
endloop
endfacet
facet normal -0.1 -0.4 0.9
outer loop
vertex 18.5 10 2.3
vertex 17 9 1.7
vertex 19 6.5 0.9
endloop
endfacet
facet normal 0.6 0.2 0.7
outer loop
vertex 18.5 10 2.3
vertex 20.5 9 0.9
vertex 19.9 13.4 0
endloop
endfacet
facet normal -0.3 0.6 0.7
outer loop
vertex 16 11 0.6
vertex 18.5 10 2.3
vertex 19.9 13.4 0
endloop
endfacet
facet normal 0.1 0.1 1
outer loop
vertex 19 6.5 0.9
vertex 17.5 4.5 1.1
vertex 20 4.5 1
endloop
endfacet
facet normal -0.8 0.2 0.6
outer loop
vertex 14 6.5 2.8
vertex 12.5 8.5 0.2
vertex 12.5 7 0.8
endloop
endfacet
facet normal -0.1 0 1
outer loop
vertex 20.5 7.5 0.8
vertex 21 8.5 0.9
vertex 20.5 9 0.9
endloop
endfacet
facet normal -0.7 0.3 0.7
outer loop
vertex 21 8.5 0.9
vertex 20.5 7.5 0.8
vertex 22.5 8 2.6
endloop
endfacet
facet normal -0.3 -0.3 0.9
outer loop
vertex 21 8.5 0.9
vertex 22.5 10 1.8
vertex 20.5 9 0.9
endloop
endfacet
facet normal -0.7 0.3 0.7
outer loop
vertex 22.5 10 1.8
vertex 21 8.5 0.9
vertex 22.5 8 2.6
endloop
endfacet
facet normal 0 0.1 1
outer loop
vertex 10.5 7 0.1
vertex 8.9 9.3 0
vertex 8 6.5 0.2
endloop
endfacet
facet normal -0.3 -0.3 0.9
outer loop
vertex 20 0.5 2
vertex 19 2.5 2.2
vertex 18.5 0.5 1.5
endloop
endfacet
facet normal 0.4 -0.6 0.7
outer loop
vertex 21.5 -2 1.2
vertex 22.5 0 2.2
vertex 21.5 0 2.8
endloop
endfacet
facet normal -0.5 0 0.9
outer loop
vertex 18 -2 1.4
vertex 20 -2 2.6
vertex 18.5 0.5 1.5
endloop
endfacet
facet normal 0 0 1
outer loop
vertex 30.5 3.5 0.1
vertex 27 4.5 0.2
vertex 29.5 2 0.1
endloop
endfacet
facet normal 0 -0.3 1
outer loop
vertex 30.5 3.5 0.1
vertex 31 6 0.8
vertex 27 4.5 0.2
endloop
endfacet
facet normal 0 0 1
outer loop
vertex 30.5 3.5 0.1
vertex 29.5 2 0.1
vertex 34 -3.2 0
endloop
endfacet
facet normal 0.3 -0.2 0.9
outer loop
vertex 31 6 0.8
vertex 33.5 7 0.3
vertex 32.5 8 0.8
endloop
endfacet
facet normal 0 -0.1 1
outer loop
vertex 36.5 11.5 0.5
vertex 33.5 7 0.3
vertex 40.9 4.1 0
endloop
endfacet
facet normal 0.3 -0.3 0.9
outer loop
vertex 30.5 3.5 0.1
vertex 33.5 7 0.3
vertex 31 6 0.8
endloop
endfacet
facet normal 0 0 1
outer loop
vertex 33.5 7 0.3
vertex 34 -3.2 0
vertex 40.9 4.1 0
endloop
endfacet
facet normal 0 0 1
outer loop
vertex 33.5 7 0.3
vertex 30.5 3.5 0.1
vertex 34 -3.2 0
endloop
endfacet
facet normal 0.1 -0.5 0.8
outer loop
vertex 31 6 0.8
vertex 30 8 2.1
vertex 27 4.5 0.2
endloop
endfacet
facet normal 0.4 -0.3 0.8
outer loop
vertex 30 8 2.1
vertex 31 6 0.8
vertex 32.5 8 0.8
endloop
endfacet
facet normal 0.5 0 0.9
outer loop
vertex 38 29.5 0.3
vertex 37 29 0.8
vertex 38 28.5 0.3
endloop
endfacet
facet normal -0.4 0 0.9
outer loop
vertex 40 28 1.3
vertex 38 29.5 0.3
vertex 38 28.5 0.3
endloop
endfacet
facet normal -0.4 0.1 0.9
outer loop
vertex 38 29.5 0.3
vertex 40 28 1.3
vertex 39.5 30.5 0.7
endloop
endfacet
facet normal -0.2 -0.1 1
outer loop
vertex 37 31 0.2
vertex 38 29.5 0.3
vertex 39.5 30.5 0.7
endloop
endfacet
facet normal 0.3 0.3 0.9
outer loop
vertex 37 29 0.8
vertex 38 29.5 0.3
vertex 37 31 0.2
endloop
endfacet
facet normal -0.1 0.6 0.8
outer loop
vertex 35 29 1.6
vertex 37 31 0.2
vertex 34 30.5 0.3
endloop
endfacet
facet normal 0.3 0.3 0.9
outer loop
vertex 35 29 1.6
vertex 37 29 0.8
vertex 37 31 0.2
endloop
endfacet
facet normal 0.3 -0.4 0.9
outer loop
vertex 37 29 0.8
vertex 35 29 1.6
vertex 35.5 27.5 0.7
endloop
endfacet
facet normal -0.3 0.5 0.8
outer loop
vertex 32 29 0.6
vertex 35 29 1.6
vertex 34 30.5 0.3
endloop
endfacet
facet normal 0.4 0.3 0.9
outer loop
vertex 35.5 27.5 0.7
vertex 34 26.5 1.6
vertex 37.5 26.5 0.2
endloop
endfacet
facet normal 0.4 -0.1 0.9
outer loop
vertex 34 26.5 1.6
vertex 36 22.5 0.4
vertex 37.5 26.5 0.2
endloop
endfacet
facet normal -0.4 0.1 0.9
outer loop
vertex 34 26.5 1.6
vertex 30.4 27.8 0
vertex 29.9 24.4 0
endloop
endfacet
facet normal -0.4 0.1 0.9
outer loop
vertex 34 26.5 1.6
vertex 32 29 0.6
vertex 30.4 27.8 0
endloop
endfacet
facet normal -0.3 0.2 0.9
outer loop
vertex 34 26.5 1.6
vertex 35 29 1.6
vertex 32 29 0.6
endloop
endfacet
facet normal 0.6 -0.2 0.8
outer loop
vertex 35 29 1.6
vertex 34 26.5 1.6
vertex 35.5 27.5 0.7
endloop
endfacet
facet normal 0.1 0 1
outer loop
vertex 43.4 25.3 0
vertex 40.5 22 0.3
vertex 43 20.5 0.3
endloop
endfacet
facet normal 0 0 1
outer loop
vertex 47.4 30.9 0
vertex 47.3 27.8 0
vertex 48.2 26.6 0
endloop
endfacet
facet normal 0.5 0.1 0.9
outer loop
vertex 42 27.5 0.2
vertex 41.5 30 0.2
vertex 40 28 1.3
endloop
endfacet
facet normal -0.1 0.3 1
outer loop
vertex 25.5 11 1.1
vertex 26 13 0.5
vertex 23.5 11.5 0.8
endloop
endfacet
facet normal 0.1 0.1 1
outer loop
vertex 30 15.5 0.9
vertex 32 18.5 0.5
vertex 28.5 17.5 1
endloop
endfacet
facet normal 0.2 0.1 1
outer loop
vertex 28.5 14.5 1.3
vertex 30 15.5 0.9
vertex 28.5 17.5 1
endloop
endfacet
facet normal -0.1 0.3 0.9
outer loop
vertex 29.5 12.5 2
vertex 28.5 14.5 1.3
vertex 28 12.5 1.9
endloop
endfacet
facet normal 0.2 0.3 0.9
outer loop
vertex 30 15.5 0.9
vertex 29.5 12.5 2
vertex 32.5 12 1.5
endloop
endfacet
facet normal 0 0.3 0.9
outer loop
vertex 29.5 12.5 2
vertex 30 15.5 0.9
vertex 28.5 14.5 1.3
endloop
endfacet
facet normal 0.1 0.4 0.9
outer loop
vertex 36 22.5 0.4
vertex 33 23 0.6
vertex 35 20.5 1.4
endloop
endfacet
facet normal 0.2 0.5 0.9
outer loop
vertex 33 23 0.6
vertex 32.5 21 1.8
vertex 35 20.5 1.4
endloop
endfacet
facet normal 0 -0.3 1
outer loop
vertex 34 26.5 1.6
vertex 33 23 0.6
vertex 36 22.5 0.4
endloop
endfacet
facet normal 0.1 0.5 0.9
outer loop
vertex 32.5 21 1.8
vertex 33 23 0.6
vertex 29.9 24.4 0
endloop
endfacet
facet normal -0.3 -0.2 0.9
outer loop
vertex 33 23 0.6
vertex 34 26.5 1.6
vertex 29.9 24.4 0
endloop
endfacet
facet normal 0.3 0.2 0.9
outer loop
vertex 35.5 12 0.7
vertex 33.5 11 1.5
vertex 36.5 11.5 0.5
endloop
endfacet
facet normal 0.4 0.1 0.9
outer loop
vertex 42 16 1
vertex 44.4 13.8 0
vertex 43 20.5 0.3
endloop
endfacet
facet normal 0.3 -0.1 0.9
outer loop
vertex 44.4 13.8 0
vertex 42 16 1
vertex 40.5 11 1
endloop
endfacet
facet normal 0 0 1
outer loop
vertex 42 16 1
vertex 36.5 15.5 1.1
vertex 40.5 11 1
endloop
endfacet
facet normal 0.4 -0.3 0.8
outer loop
vertex 26 -2.5 1.9
vertex 26.5 -4 1.1
vertex 29.5 -2 0.4
endloop
endfacet
facet normal 0.2 -0.2 1
outer loop
vertex -25.3 -17.1 0
vertex -25.5 -10 1.2
vertex -27.5 -16 0.6
endloop
endfacet
facet normal 0 -0.2 1
outer loop
vertex -25.3 -17.1 0
vertex -23.7 -17.2 0
vertex -25.5 -10 1.2
endloop
endfacet
facet normal 0.1 -0.3 0.9
outer loop
vertex -25.3 -17.1 0
vertex -27.5 -16 0.6
vertex -26.7 -17.5 0
endloop
endfacet
facet normal 0 0 1
outer loop
vertex -23.7 -17.2 0
vertex -25.3 -17.1 0
vertex -25 -18.3 0
endloop
endfacet
facet normal 0.2 0 1
outer loop
vertex 1 -20.5 1.4
vertex -0.5 -19.5 1.6
vertex -1 -20 1.7
endloop
endfacet
facet normal 0.2 0.1 1
outer loop
vertex 2.5 -19 0.8
vertex -0.5 -19.5 1.6
vertex 1 -20.5 1.4
endloop
endfacet
facet normal 0.3 0 1
outer loop
vertex 1.5 -16.5 1
vertex -0.5 -19.5 1.6
vertex 2.5 -19 0.8
endloop
endfacet
facet normal -0.3 0.4 0.9
outer loop
vertex -0.5 -19.5 1.6
vertex -2 -18.5 0.6
vertex -1 -20 1.7
endloop
endfacet
facet normal -0.3 0.4 0.9
outer loop
vertex -0.5 -19.5 1.6
vertex 1.5 -16.5 1
vertex -2 -18.5 0.6
endloop
endfacet
facet normal 0.2 0.1 1
outer loop
vertex 4.7 -14.7 0
vertex 2.5 -19 0.8
vertex 6.5 -18.5 0
endloop
endfacet
facet normal 0.3 0 1
outer loop
vertex 4.7 -14.7 0
vertex 1.5 -16.5 1
vertex 2.5 -19 0.8
endloop
endfacet
facet normal 0.1 0.3 1
outer loop
vertex 1.5 -16.5 1
vertex 4.7 -14.7 0
vertex 1.5 -14.5 0.4
endloop
endfacet
facet normal 0.1 -0.1 1
outer loop
vertex 1.5 -14.5 0.4
vertex 4.7 -14.7 0
vertex 3 -12 0.6
endloop
endfacet
facet normal 0.3 -0.1 1
outer loop
vertex 4.7 -14.7 0
vertex 5 -10.5 0.1
vertex 3 -12 0.6
endloop
endfacet
facet normal -0.1 0 1
outer loop
vertex 8.1 -10.1 0
vertex 8.9 -11.9 0
vertex 11.5 -9 0.4
endloop
endfacet
facet normal 0.3 -0.2 0.9
outer loop
vertex 3.5 -5.5 1.1
vertex 4 -6.5 0.7
vertex 6 -6 0.1
endloop
endfacet
facet normal 0.3 -0.2 0.9
outer loop
vertex 5 -2 1.3
vertex 3.5 -5.5 1.1
vertex 6 -6 0.1
endloop
endfacet
facet normal 0 -0.1 1
outer loop
vertex 3.5 -5.5 1.1
vertex 5 -2 1.3
vertex 2.5 -3.5 1.1
endloop
endfacet
facet normal 0.2 -0.3 0.9
outer loop
vertex 1 -9.5 0.2
vertex -1.5 -8.5 1
vertex -0.5 -10.5 0.2
endloop
endfacet
facet normal -0.1 0.1 1
outer loop
vertex 1 -9.5 0.2
vertex -0.5 -10.5 0.2
vertex 3 -12 0.6
endloop
endfacet
facet normal -0.4 -0.1 0.9
outer loop
vertex 3.5 -10.5 1
vertex 1 -9.5 0.2
vertex 3 -12 0.6
endloop
endfacet
facet normal -0.3 0.1 0.9
outer loop
vertex -7.5 -20.5 0
vertex -8.7 -23.5 0
vertex -4 -22 1.4
endloop
endfacet
facet normal 0.5 -0.6 0.7
outer loop
vertex 25.5 -9.4 0
vertex 26.5 -7.5 0.9
vertex 25 -7.5 1.9
endloop
endfacet
facet normal -0.3 -0.3 0.9
outer loop
vertex 26.5 -7.5 0.9
vertex 25.5 -9.4 0
vertex 27.5 -8.5 1
endloop
endfacet
facet normal 0.5 -0.5 0.7
outer loop
vertex 26.5 -7.5 0.9
vertex 25 -6.5 2.6
vertex 25 -7.5 1.9
endloop
endfacet
facet normal 0.7 -0.2 0.7
outer loop
vertex 25 -6.5 2.6
vertex 26.5 -7.5 0.9
vertex 26.5 -5.5 1.5
endloop
endfacet
facet normal 0.4 0.4 0.9
outer loop
vertex 26.5 -7.5 0.9
vertex 27.5 -8.5 1
vertex 28.9 -7.7 0
endloop
endfacet
facet normal 0.3 -0.4 0.9
outer loop
vertex 29 -5.5 1
vertex 26.5 -7.5 0.9
vertex 28.9 -7.7 0
endloop
endfacet
facet normal 0.2 -0.3 0.9
outer loop
vertex 26.5 -5.5 1.5
vertex 26.5 -7.5 0.9
vertex 29 -5.5 1
endloop
endfacet
facet normal -0.4 0.1 0.9
outer loop
vertex 13 -10 1.1
vertex 13 -8 0.9
vertex 11.5 -9 0.4
endloop
endfacet
facet normal -0.3 0.2 0.9
outer loop
vertex 8.9 -11.9 0
vertex 13 -10 1.1
vertex 11.5 -9 0.4
endloop
endfacet
facet normal -0.1 -0.3 1
outer loop
vertex 13 -10 1.1
vertex 8.9 -11.9 0
vertex 12.1 -13.6 0
endloop
endfacet
facet normal 0.1 -0.2 1
outer loop
vertex 17 -11.5 0.5
vertex 13 -10 1.1
vertex 14.2 -14.6 0
endloop
endfacet
facet normal -0.1 -0.3 1
outer loop
vertex 13 -10 1.1
vertex 12.1 -13.6 0
vertex 14.2 -14.6 0
endloop
endfacet
facet normal 0.4 -0.6 0.7
outer loop
vertex 17.5 -4.5 1.2
vertex 16 -4.5 2.1
vertex 16 -5.5 1.3
endloop
endfacet
facet normal 0.1 -0.5 0.9
outer loop
vertex 18 -9 1.8
vertex 17 -11.5 0.5
vertex 19.5 -10 1
endloop
endfacet
facet normal -0.6 -0.2 0.8
outer loop
vertex 18 -9 1.8
vertex 17 -8.5 1.2
vertex 17 -11.5 0.5
endloop
endfacet
facet normal 0 0 1
outer loop
vertex 8.5 -17.5 0
vertex 6.5 -18.5 0
vertex 8.2 -19.2 0
endloop
endfacet
facet normal 0 0 1
outer loop
vertex 8.5 -17.5 0
vertex 4.7 -14.7 0
vertex 6.5 -18.5 0
endloop
endfacet
facet normal -0.4 0.4 0.8
outer loop
vertex 24.5 -4.5 1.5
vertex 24.5 -3.5 1
vertex 23 -4 0.5
endloop
endfacet
facet normal 0.1 -0.1 1
outer loop
vertex 16.5 -7 1.1
vertex 17.5 -4.5 1.2
vertex 16 -5.5 1.3
endloop
endfacet
facet normal 0.4 0 0.9
outer loop
vertex 14.5 -6.5 2
vertex 16.5 -7 1.1
vertex 16 -5.5 1.3
endloop
endfacet
facet normal 0.2 0.2 1
outer loop
vertex 22.5 -4 0.6
vertex 21.5 -6 1.3
vertex 23 -4 0.5
endloop
endfacet
facet normal 0.7 -0.2 0.7
outer loop
vertex 21.5 -6 1.3
vertex 22.5 -4 0.6
vertex 20 -4 3.3
endloop
endfacet
facet normal 0.3 0.1 0.9
outer loop
vertex 22.5 -7 1
vertex 21.5 -6 1.3
vertex 21 -8 1.7
endloop
endfacet
facet normal 0.1 -0.3 0.9
outer loop
vertex 22.5 -7 1
vertex 23.2 -9.8 0
vertex 24 -8.5 0.4
endloop
endfacet
facet normal 0.5 -0.2 0.8
outer loop
vertex 22.5 -7 1
vertex 21 -8 1.7
vertex 23.2 -9.8 0
endloop
endfacet
facet normal -0.4 -0.7 0.6
outer loop
vertex 24.5 -7 2.4
vertex 22.5 -7 1
vertex 24 -8.5 0.4
endloop
endfacet
facet normal -0.5 0.3 0.8
outer loop
vertex 22.5 -7 1
vertex 24.5 -7 2.4
vertex 24.5 -4.5 1.5
endloop
endfacet
facet normal -0.5 0.2 0.8
outer loop
vertex 22.5 -7 1
vertex 24.5 -4.5 1.5
vertex 23 -4 0.5
endloop
endfacet
facet normal 0.3 0.1 0.9
outer loop
vertex 21.5 -6 1.3
vertex 22.5 -7 1
vertex 23 -4 0.5
endloop
endfacet
facet normal -0.4 0.4 0.8
outer loop
vertex 16.5 10 1.3
vertex 18.5 10 2.3
vertex 16 11 0.6
endloop
endfacet
facet normal -0.5 0.1 0.9
outer loop
vertex 18.5 10 2.3
vertex 16.5 10 1.3
vertex 17 9 1.7
endloop
endfacet
facet normal 0.3 0.7 0.7
outer loop
vertex 15.5 10 1.7
vertex 16.5 10 1.3
vertex 16 11 0.6
endloop
endfacet
facet normal 0.3 0.7 0.7
outer loop
vertex 16.5 10 1.3
vertex 15.5 10 1.7
vertex 15.5 9.5 2.2
endloop
endfacet
facet normal 0.1 0.5 0.9
outer loop
vertex 18.5 3.5 1.7
vertex 19 2.5 2.2
vertex 20 4.5 1
endloop
endfacet
facet normal 0 0.5 0.8
outer loop
vertex 17.5 4.5 1.1
vertex 18.5 3.5 1.7
vertex 20 4.5 1
endloop
endfacet
facet normal 0.3 -0.1 1
outer loop
vertex 17 9 1.7
vertex 16.5 5.5 1.4
vertex 19 6.5 0.9
endloop
endfacet
facet normal 0.3 -0.1 1
outer loop
vertex 16.5 5.5 1.4
vertex 17.5 4.5 1.1
vertex 19 6.5 0.9
endloop
endfacet
facet normal 0.3 0 1
outer loop
vertex 17.5 4.5 1.1
vertex 16.5 5.5 1.4
vertex 16.5 4 1.4
endloop
endfacet
facet normal -0.1 -0.3 1
outer loop
vertex 16 1 2.4
vertex 15.5 3.5 3.1
vertex 14 2.5 2.6
endloop
endfacet
facet normal 0.3 0.3 0.9
outer loop
vertex 14 1.5 2.9
vertex 16 1 2.4
vertex 14 2.5 2.6
endloop
endfacet
facet normal -0.1 0.1 1
outer loop
vertex 10 3 1.3
vertex 12 3.5 1.4
vertex 11 5 1.2
endloop
endfacet
facet normal -0.6 0.5 0.6
outer loop
vertex 12 5.5 1.6
vertex 14 6.5 2.8
vertex 12.5 7 0.8
endloop
endfacet
facet normal -0.3 0.5 0.8
outer loop
vertex 10.5 7 0.1
vertex 12 5.5 1.6
vertex 12.5 7 0.8
endloop
endfacet
facet normal -0.5 0.3 0.8
outer loop
vertex 12 5.5 1.6
vertex 10.5 7 0.1
vertex 11 5 1.2
endloop
endfacet
facet normal -0.3 -0.1 0.9
outer loop
vertex 12 3.5 1.4
vertex 12 5.5 1.6
vertex 11 5 1.2
endloop
endfacet
facet normal -0.6 0.4 0.7
outer loop
vertex 12.5 8.5 0.2
vertex 15.5 8.5 2.7
vertex 14 10 0.6
endloop
endfacet
facet normal -0.6 0.3 0.7
outer loop
vertex 14 10 0.6
vertex 15.5 8.5 2.7
vertex 15.5 9.5 2.2
endloop
endfacet
facet normal -0.6 0.5 0.7
outer loop
vertex 14 6.5 2.8
vertex 15.5 8.5 2.7
vertex 12.5 8.5 0.2
endloop
endfacet
facet normal 0.6 -0.1 0.8
outer loop
vertex 15.5 8.5 2.7
vertex 16.5 5.5 1.4
vertex 17 9 1.7
endloop
endfacet
facet normal 0 0.1 1
outer loop
vertex 10.5 7 0.1
vertex 11.6 8.5 0
vertex 8.9 9.3 0
endloop
endfacet
facet normal -0.2 0.1 1
outer loop
vertex 11.6 8.5 0
vertex 12.5 8.5 0.2
vertex 12.9 10.5 0
endloop
endfacet
facet normal -0.2 0.3 0.9
outer loop
vertex 12.5 8.5 0.2
vertex 11.6 8.5 0
vertex 12.5 7 0.8
endloop
endfacet
facet normal -0.3 0.3 0.9
outer loop
vertex 11.6 8.5 0
vertex 10.5 7 0.1
vertex 12.5 7 0.8
endloop
endfacet
facet normal 0.2 0.5 0.9
outer loop
vertex 20 -2 2.6
vertex 20.5 -1 1.9
vertex 18.5 0.5 1.5
endloop
endfacet
facet normal -0.3 -0.1 1
outer loop
vertex 20.5 -1 1.9
vertex 20 0.5 2
vertex 18.5 0.5 1.5
endloop
endfacet
facet normal -0.1 -0.6 0.8
outer loop
vertex 20.5 -1 1.9
vertex 21.5 -2 1.2
vertex 21.5 0 2.8
endloop
endfacet
facet normal 0.7 0.2 0.7
outer loop
vertex 21.5 -2 1.2
vertex 20.5 -1 1.9
vertex 20 -2 2.6
endloop
endfacet
facet normal 0.2 0.5 0.9
outer loop
vertex 19 2.5 2.2
vertex 21 0.5 2.8
vertex 22 3 1.3
endloop
endfacet
facet normal -0.6 -0.4 0.7
outer loop
vertex 20 0.5 2
vertex 21 0.5 2.8
vertex 19 2.5 2.2
endloop
endfacet
facet normal 0.5 0.4 0.8
outer loop
vertex 22.5 0 2.2
vertex 21 0.5 2.8
vertex 21.5 0 2.8
endloop
endfacet
facet normal 0.5 0.3 0.8
outer loop
vertex 21 0.5 2.8
vertex 22.5 0 2.2
vertex 22 3 1.3
endloop
endfacet
facet normal -0.3 -0.4 0.8
outer loop
vertex 21 0.5 2.8
vertex 20.5 -1 1.9
vertex 21.5 0 2.8
endloop
endfacet
facet normal -0.6 -0.3 0.7
outer loop
vertex 20.5 -1 1.9
vertex 21 0.5 2.8
vertex 20 0.5 2
endloop
endfacet
facet normal 0.6 0.6 0.6
outer loop
vertex 20.5 -3 3
vertex 21.5 -2 1.2
vertex 20 -2 2.6
endloop
endfacet
facet normal 0.7 -0.2 0.7
outer loop
vertex 22.5 -4 0.6
vertex 20.5 -3 3
vertex 20 -4 3.3
endloop
endfacet
facet normal 0.8 0.2 0.6
outer loop
vertex 20.5 -3 3
vertex 22.5 -4 0.6
vertex 21.5 -2 1.2
endloop
endfacet
facet normal -0.2 -0.4 0.9
outer loop
vertex 24.5 -3.5 1
vertex 23 -3 0.9
vertex 23 -4 0.5
endloop
endfacet
facet normal -0.2 -0.4 0.9
outer loop
vertex 23 -3 0.9
vertex 24.5 -3.5 1
vertex 24.5 -2.5 1.4
endloop
endfacet
facet normal 0.2 -0.4 0.9
outer loop
vertex 23 -3 0.9
vertex 22.5 -4 0.6
vertex 23 -4 0.5
endloop
endfacet
facet normal 0 -0.3 1
outer loop
vertex 22.5 -4 0.6
vertex 23 -3 0.9
vertex 21.5 -2 1.2
endloop
endfacet
facet normal -0.4 -0.1 0.9
outer loop
vertex 16.5 -1.5 2.4
vertex 16 1 2.4
vertex 15 -1.5 1.7
endloop
endfacet
facet normal 0.3 0.1 0.9
outer loop
vertex 16 1 2.4
vertex 16.5 -1.5 2.4
vertex 18.5 0.5 1.5
endloop
endfacet
facet normal 0.5 -0.2 0.8
outer loop
vertex 16.5 -1.5 2.4
vertex 18 -2 1.4
vertex 18.5 0.5 1.5
endloop
endfacet
facet normal 0.2 -0.4 0.9
outer loop
vertex 32.5 10 1.3
vertex 33.5 8.5 0.5
vertex 33.5 11 1.5
endloop
endfacet
facet normal 0.4 -0.2 0.9
outer loop
vertex 33.5 8.5 0.5
vertex 32.5 10 1.3
vertex 32.5 8 0.8
endloop
endfacet
facet normal 0.3 -0.1 0.9
outer loop
vertex 33.5 7 0.3
vertex 33.5 8.5 0.5
vertex 32.5 8 0.8
endloop
endfacet
facet normal 0.4 -0.3 0.9
outer loop
vertex 33.5 11 1.5
vertex 33.5 8.5 0.5
vertex 36.5 11.5 0.5
endloop
endfacet
facet normal 0.1 -0.1 1
outer loop
vertex 33.5 8.5 0.5
vertex 33.5 7 0.3
vertex 36.5 11.5 0.5
endloop
endfacet
facet normal -0.1 0.2 1
outer loop
vertex 30 10 2.7
vertex 29.5 12.5 2
vertex 28 12.5 1.9
endloop
endfacet
facet normal 0.5 -0.1 0.9
outer loop
vertex 30 10 2.7
vertex 32.5 10 1.3
vertex 32.5 12 1.5
endloop
endfacet
facet normal 0.2 0.3 0.9
outer loop
vertex 29.5 12.5 2
vertex 30 10 2.7
vertex 32.5 12 1.5
endloop
endfacet
facet normal 0.2 -0.4 0.9
outer loop
vertex 49.5 35.3 0
vertex 51 36 0
vertex 49.5 37.5 0.9
endloop
endfacet
facet normal 0.1 -0.4 0.9
outer loop
vertex 47 37 0.9
vertex 49.5 35.3 0
vertex 49.5 37.5 0.9
endloop
endfacet
facet normal 0.3 0.4 0.9
outer loop
vertex 40.5 22 0.3
vertex 41.5 20.5 0.7
vertex 43 20.5 0.3
endloop
endfacet
facet normal -0.1 0.5 0.9
outer loop
vertex 37.5 21.5 1.1
vertex 36 22.5 0.4
vertex 35 20.5 1.4
endloop
endfacet
facet normal 0.4 -0.2 0.9
outer loop
vertex 40.5 25 0.4
vertex 42 27.5 0.2
vertex 40 28 1.3
endloop
endfacet
facet normal 0.1 0 1
outer loop
vertex 40.5 25 0.4
vertex 40.5 22 0.3
vertex 43.4 25.3 0
endloop
endfacet
facet normal 0.1 0 1
outer loop
vertex 42 27.5 0.2
vertex 40.5 25 0.4
vertex 43.4 25.3 0
endloop
endfacet
facet normal 0.1 0 1
outer loop
vertex 42 27.5 0.2
vertex 44.7 27.6 0
vertex 41.5 30 0.2
endloop
endfacet
facet normal 0 0 1
outer loop
vertex 44.7 27.6 0
vertex 47.3 27.8 0
vertex 47.4 30.9 0
endloop
endfacet
facet normal 0.1 -0.1 1
outer loop
vertex 44.7 27.6 0
vertex 42 27.5 0.2
vertex 43.4 25.3 0
endloop
endfacet
facet normal 0 0 1
outer loop
vertex 44.7 27.6 0
vertex 47.4 30.9 0
vertex 43 33 0.3
endloop
endfacet
facet normal 0 0 1
outer loop
vertex 41.5 30 0.2
vertex 44.7 27.6 0
vertex 43 33 0.3
endloop
endfacet
facet normal 0 0.6 0.8
outer loop
vertex 25.5 11 1.1
vertex 24.5 9.5 2.1
vertex 26 10 1.8
endloop
endfacet
facet normal -0.1 0.3 0.9
outer loop
vertex 24.5 9.5 2.1
vertex 22.5 10 1.8
vertex 22.5 8 2.6
endloop
endfacet
facet normal 0 0.6 0.8
outer loop
vertex 22.5 10 1.8
vertex 24.5 9.5 2.1
vertex 23.5 11.5 0.8
endloop
endfacet
facet normal 0 0.6 0.8
outer loop
vertex 24.5 9.5 2.1
vertex 25.5 11 1.1
vertex 23.5 11.5 0.8
endloop
endfacet
facet normal 0.4 -0.3 0.9
outer loop
vertex 24.5 9.5 2.1
vertex 22.5 8 2.6
vertex 25 7 1
endloop
endfacet
facet normal -0.5 0.4 0.8
outer loop
vertex 26 13 0.5
vertex 26.5 11 1.8
vertex 28 12.5 1.9
endloop
endfacet
facet normal -0.5 0.4 0.8
outer loop
vertex 25.5 11 1.1
vertex 26.5 11 1.8
vertex 26 13 0.5
endloop
endfacet
facet normal -0.6 0.3 0.8
outer loop
vertex 26.5 11 1.8
vertex 25.5 11 1.1
vertex 26 10 1.8
endloop
endfacet
facet normal -0.2 0.1 1
outer loop
vertex 26.5 11 1.8
vertex 30 10 2.7
vertex 28 12.5 1.9
endloop
endfacet
facet normal -0.1 0.2 1
outer loop
vertex 30 15.5 0.9
vertex 35 13.5 1.8
vertex 32 18.5 0.5
endloop
endfacet
facet normal -0.2 0.1 1
outer loop
vertex 35 13.5 1.8
vertex 30 15.5 0.9
vertex 32.5 12 1.5
endloop
endfacet
facet normal -0.1 -0.1 1
outer loop
vertex 33.5 11 1.5
vertex 35 13.5 1.8
vertex 32.5 12 1.5
endloop
endfacet
facet normal 0.5 -0.4 0.8
outer loop
vertex 35.5 12 0.7
vertex 35 13.5 1.8
vertex 33.5 11 1.5
endloop
endfacet
facet normal 0.6 -0.1 0.8
outer loop
vertex 36.5 15.5 1.1
vertex 35 13.5 1.8
vertex 36.5 11.5 0.5
endloop
endfacet
facet normal -0.1 -0.6 0.8
outer loop
vertex 35 13.5 1.8
vertex 35.5 12 0.7
vertex 36.5 11.5 0.5
endloop
endfacet
facet normal 0 0.3 1
outer loop
vertex 42 16 1
vertex 39 18 0.4
vertex 36.5 15.5 1.1
endloop
endfacet
facet normal 0.3 0.2 0.9
outer loop
vertex 23 6.5 1.7
vertex 25.5 5.5 1.1
vertex 25 7 1
endloop
endfacet
facet normal 0.3 0.2 0.9
outer loop
vertex 23 6.5 1.7
vertex 23 5 2.1
vertex 25.5 5.5 1.1
endloop
endfacet
facet normal 0.4 -0.4 0.8
outer loop
vertex 22.5 8 2.6
vertex 23 6.5 1.7
vertex 25 7 1
endloop
endfacet
facet normal 0.2 0.2 0.9
outer loop
vertex 23 5 2.1
vertex 23 6.5 1.7
vertex 22 5 2.3
endloop
endfacet
facet normal 0.3 -0.4 0.9
outer loop
vertex 23 6.5 1.7
vertex 22.5 8 2.6
vertex 21 6 2.1
endloop
endfacet
facet normal 0.1 0.3 0.9
outer loop
vertex 22 5 2.3
vertex 23 6.5 1.7
vertex 21 6 2.1
endloop
endfacet
facet normal -0.2 0.3 0.9
outer loop
vertex 24 0 2.5
vertex 23.5 3.5 1.4
vertex 22 3 1.3
endloop
endfacet
facet normal 0.3 0.3 0.9
outer loop
vertex 23.5 3.5 1.4
vertex 24 0 2.5
vertex 26 2 1.1
endloop
endfacet
facet normal 0.4 -0.3 0.9
outer loop
vertex 23 5 2.1
vertex 23.5 3.5 1.4
vertex 25.5 5.5 1.1
endloop
endfacet
facet normal 0 0 1
outer loop
vertex -18.1 -15.3 0
vertex -17.3 -15.6 0
vertex -16.4 -14 0
endloop
endfacet
facet normal 0 0 1
outer loop
vertex -17.3 -15.6 0
vertex -15.7 -14.3 0
vertex -16.4 -14 0
endloop
endfacet
facet normal 0 0 1
outer loop
vertex -18.9 -17 0
vertex -18.9 -15.5 0
vertex -20.8 -16.1 0
endloop
endfacet
facet normal 0 0 1
outer loop
vertex -18.9 -17 0
vertex -17.9 -15.6 0
vertex -18.9 -15.5 0
endloop
endfacet
facet normal 0 0.1 1
outer loop
vertex 9.5 0 1.8
vertex 10 3 1.3
vertex 8.5 0.5 1.7
endloop
endfacet
facet normal -0.1 0 1
outer loop
vertex 6 -0.5 1.3
vertex 9.5 0 1.8
vertex 8.5 0.5 1.7
endloop
endfacet
facet normal -0.1 0.5 0.9
outer loop
vertex 6.5 4.5 1.1
vertex 9.5 4.5 1.6
vertex 8 6.5 0.2
endloop
endfacet
facet normal 0.3 -0.1 1
outer loop
vertex 9.5 4.5 1.6
vertex 10 3 1.3
vertex 11 5 1.2
endloop
endfacet
facet normal -0.1 0.5 0.8
outer loop
vertex 9.5 4.5 1.6
vertex 10.5 7 0.1
vertex 8 6.5 0.2
endloop
endfacet
facet normal 0.1 0.5 0.9
outer loop
vertex 10.5 7 0.1
vertex 9.5 4.5 1.6
vertex 11 5 1.2
endloop
endfacet
facet normal 0 0 1
outer loop
vertex 9.3 -13.5 0
vertex 8.9 -11.9 0
vertex 7.8 -14 0
endloop
endfacet
facet normal 0 0 1
outer loop
vertex 8.9 -11.9 0
vertex 9.3 -13.5 0
vertex 12.1 -13.6 0
endloop
endfacet
facet normal 0 0 1
outer loop
vertex 7.5 -10.2 0
vertex 8.9 -11.9 0
vertex 8.1 -10.1 0
endloop
endfacet
facet normal 0 0 1
outer loop
vertex 7.5 -10.2 0
vertex 8.1 -10.1 0
vertex 6 -6 0.1
endloop
endfacet
facet normal 0.1 0 1
outer loop
vertex 5 -10.5 0.1
vertex 7.5 -10.2 0
vertex 6 -6 0.1
endloop
endfacet
facet normal 0 0 1
outer loop
vertex 8.9 -11.9 0
vertex 7.5 -10.2 0
vertex 7.8 -14 0
endloop
endfacet
facet normal 0.1 -0.6 0.8
outer loop
vertex 7 1.5 2.5
vertex 6 -0.5 1.3
vertex 8.5 0.5 1.7
endloop
endfacet
facet normal -0.4 0.3 0.8
outer loop
vertex 4.5 2 1.1
vertex 7 1.5 2.5
vertex 6.5 4.5 1.1
endloop
endfacet
facet normal 0.4 -0.1 0.9
outer loop
vertex 10 3 1.3
vertex 7 1.5 2.5
vertex 8.5 0.5 1.7
endloop
endfacet
facet normal -0.2 0.4 0.9
outer loop
vertex 7 1.5 2.5
vertex 9.5 4.5 1.6
vertex 6.5 4.5 1.1
endloop
endfacet
facet normal 0.4 0 0.9
outer loop
vertex 9.5 4.5 1.6
vertex 7 1.5 2.5
vertex 10 3 1.3
endloop
endfacet
facet normal -0.2 -0.3 0.9
outer loop
vertex 4.5 0.5 0.5
vertex 4.5 2 1.1
vertex 2 1 0.1
endloop
endfacet
facet normal -0.1 0.3 1
outer loop
vertex 5 -2 1.3
vertex 4.5 0.5 0.5
vertex 2 1 0.1
endloop
endfacet
facet normal -0.3 0.2 0.9
outer loop
vertex 6 -0.5 1.3
vertex 4.5 0.5 0.5
vertex 5 -2 1.3
endloop
endfacet
facet normal -0.5 -0.3 0.8
outer loop
vertex 4.5 0.5 0.5
vertex 7 1.5 2.5
vertex 4.5 2 1.1
endloop
endfacet
facet normal -0.6 -0.2 0.8
outer loop
vertex 7 1.5 2.5
vertex 4.5 0.5 0.5
vertex 6 -0.5 1.3
endloop
endfacet
facet normal -0.4 -0.2 0.9
outer loop
vertex -5.6 -25.4 0
vertex -4 -26.5 0.5
vertex -4 -22 1.4
endloop
endfacet
facet normal -0.2 -0.3 0.9
outer loop
vertex -8.7 -23.5 0
vertex -5.6 -25.4 0
vertex -4 -22 1.4
endloop
endfacet
facet normal -0.2 0.1 1
outer loop
vertex 13 -10 1.1
vertex 15.5 -8.5 1.5
vertex 13 -8 0.9
endloop
endfacet
facet normal -0.3 -0.4 0.9
outer loop
vertex 15.5 -8.5 1.5
vertex 14.5 -6.5 2
vertex 13 -8 0.9
endloop
endfacet
facet normal 0.2 -0.2 1
outer loop
vertex 17 -8.5 1.2
vertex 15.5 -8.5 1.5
vertex 17 -11.5 0.5
endloop
endfacet
facet normal 0 -0.3 1
outer loop
vertex 15.5 -8.5 1.5
vertex 13 -10 1.1
vertex 17 -11.5 0.5
endloop
endfacet
facet normal 0.2 0.1 1
outer loop
vertex 16.5 -7 1.1
vertex 15.5 -8.5 1.5
vertex 17 -8.5 1.2
endloop
endfacet
facet normal 0.4 0 0.9
outer loop
vertex 15.5 -8.5 1.5
vertex 16.5 -7 1.1
vertex 14.5 -6.5 2
endloop
endfacet
facet normal -0.1 -0.1 1
outer loop
vertex 11 -2.5 1
vertex 6 -6 0.1
vertex 11.5 -9 0.4
endloop
endfacet
facet normal 0.1 -0.3 1
outer loop
vertex 9.5 0 1.8
vertex 11 -2.5 1
vertex 11.5 -0.5 1.5
endloop
endfacet
facet normal 0 -0.3 1
outer loop
vertex 11 -2.5 1
vertex 5 -2 1.3
vertex 6 -6 0.1
endloop
endfacet
facet normal 0.1 0 1
outer loop
vertex 11 -2.5 1
vertex 6 -0.5 1.3
vertex 5 -2 1.3
endloop
endfacet
facet normal -0.1 -0.3 0.9
outer loop
vertex 11 -2.5 1
vertex 9.5 0 1.8
vertex 6 -0.5 1.3
endloop
endfacet
facet normal -0.3 -0.1 0.9
outer loop
vertex 25.5 -3.5 1.7
vertex 26 -2.5 1.9
vertex 24.5 -2.5 1.4
endloop
endfacet
facet normal -0.5 -0.3 0.8
outer loop
vertex 24.5 -3.5 1
vertex 25.5 -3.5 1.7
vertex 24.5 -2.5 1.4
endloop
endfacet
facet normal 0.3 -0.4 0.9
outer loop
vertex 26 -2.5 1.9
vertex 25.5 -3.5 1.7
vertex 26.5 -4 1.1
endloop
endfacet
facet normal 0.5 -0.1 0.9
outer loop
vertex 26.5 -4 1.1
vertex 25.5 -3.5 1.7
vertex 25.5 -5 1.5
endloop
endfacet
facet normal -0.1 -0.1 1
outer loop
vertex 25.5 -3.5 1.7
vertex 24.5 -4.5 1.5
vertex 25.5 -5 1.5
endloop
endfacet
facet normal -0.5 0.4 0.8
outer loop
vertex 25.5 -3.5 1.7
vertex 24.5 -3.5 1
vertex 24.5 -4.5 1.5
endloop
endfacet
facet normal -0.7 0.2 0.7
outer loop
vertex 16.5 -7 1.1
vertex 19 -5.5 3
vertex 17.5 -4.5 1.2
endloop
endfacet
facet normal -0.1 -0.2 1
outer loop
vertex 19 -5.5 3
vertex 20 -6.5 2.8
vertex 20 -4 3.3
endloop
endfacet
facet normal -0.6 0.3 0.7
outer loop
vertex 17.5 -4.5 1.2
vertex 19 -5.5 3
vertex 20 -4 3.3
endloop
endfacet
facet normal -0.5 0 0.9
outer loop
vertex 18 -9 1.8
vertex 19 -8 2.3
vertex 17 -8.5 1.2
endloop
endfacet
facet normal -0.5 -0.1 0.9
outer loop
vertex 19 -8 2.3
vertex 16.5 -7 1.1
vertex 17 -8.5 1.2
endloop
endfacet
facet normal 0.3 -0.5 0.8
outer loop
vertex 20 -6.5 2.8
vertex 19 -8 2.3
vertex 21 -8 1.7
endloop
endfacet
facet normal -0.1 -0.2 1
outer loop
vertex 19 -5.5 3
vertex 19 -8 2.3
vertex 20 -6.5 2.8
endloop
endfacet
facet normal -0.5 -0.2 0.8
outer loop
vertex 19 -8 2.3
vertex 19 -5.5 3
vertex 16.5 -7 1.1
endloop
endfacet
facet normal 0.3 -0.5 0.8
outer loop
vertex 21 -8 1.7
vertex 19 -8 2.3
vertex 19.5 -10 1
endloop
endfacet
facet normal 0.1 -0.5 0.8
outer loop
vertex 19 -8 2.3
vertex 18 -9 1.8
vertex 19.5 -10 1
endloop
endfacet
facet normal 0.8 0.2 0.6
outer loop
vertex 15.5 3.5 3.1
vertex 17 3 1.1
vertex 16.5 4 1.4
endloop
endfacet
facet normal 0.8 0 0.6
outer loop
vertex 17 3 1.1
vertex 15.5 3.5 3.1
vertex 16 1 2.4
endloop
endfacet
facet normal 0.4 -0.1 0.9
outer loop
vertex 17 3 1.1
vertex 17.5 4.5 1.1
vertex 16.5 4 1.4
endloop
endfacet
facet normal -0.4 0.1 0.9
outer loop
vertex 17 3 1.1
vertex 18.5 3.5 1.7
vertex 17.5 4.5 1.1
endloop
endfacet
facet normal -0.4 0.2 0.9
outer loop
vertex 18.5 3.5 1.7
vertex 17 3 1.1
vertex 19 2.5 2.2
endloop
endfacet
facet normal -0.5 -0.2 0.8
outer loop
vertex 19 2.5 2.2
vertex 17 3 1.1
vertex 18.5 0.5 1.5
endloop
endfacet
facet normal 0.4 0.4 0.9
outer loop
vertex 17 3 1.1
vertex 16 1 2.4
vertex 18.5 0.5 1.5
endloop
endfacet
facet normal 0.8 0 0.6
outer loop
vertex 16.5 5.5 1.4
vertex 15 4.5 3.4
vertex 16.5 4 1.4
endloop
endfacet
facet normal 0.8 0.2 0.6
outer loop
vertex 15 4.5 3.4
vertex 15.5 3.5 3.1
vertex 16.5 4 1.4
endloop
endfacet
facet normal 0.1 -0.3 1
outer loop
vertex 16 1 2.4
vertex 13.5 0 2.3
vertex 15 -1.5 1.7
endloop
endfacet
facet normal 0.1 -0.4 0.9
outer loop
vertex 14 1.5 2.9
vertex 13.5 0 2.3
vertex 16 1 2.4
endloop
endfacet
facet normal -0.4 0.1 0.9
outer loop
vertex 13.5 0 2.3
vertex 12 1 1.5
vertex 11.5 -0.5 1.5
endloop
endfacet
facet normal -0.5 -0.2 0.8
outer loop
vertex 12 1 1.5
vertex 13.5 0 2.3
vertex 14 1.5 2.9
endloop
endfacet
facet normal -0.1 0 1
outer loop
vertex 12 1 1.5
vertex 12 3.5 1.4
vertex 10 3 1.3
endloop
endfacet
facet normal -0.6 0.3 0.8
outer loop
vertex 12 1 1.5
vertex 14 1.5 2.9
vertex 14 2.5 2.6
endloop
endfacet
facet normal -0.5 0 0.9
outer loop
vertex 12 3.5 1.4
vertex 12 1 1.5
vertex 14 2.5 2.6
endloop
endfacet
facet normal 0.1 0 1
outer loop
vertex 12 1 1.5
vertex 9.5 0 1.8
vertex 11.5 -0.5 1.5
endloop
endfacet
facet normal 0 0.1 1
outer loop
vertex 9.5 0 1.8
vertex 12 1 1.5
vertex 10 3 1.3
endloop
endfacet
facet normal -0.2 0.4 0.9
outer loop
vertex 15.5 8.5 2.7
vertex 16 9 2.6
vertex 15.5 9.5 2.2
endloop
endfacet
facet normal 0.6 -0.4 0.7
outer loop
vertex 16 9 2.6
vertex 15.5 8.5 2.7
vertex 17 9 1.7
endloop
endfacet
facet normal 0.3 0.7 0.7
outer loop
vertex 16 9 2.6
vertex 16.5 10 1.3
vertex 15.5 9.5 2.2
endloop
endfacet
facet normal 0.6 0.5 0.6
outer loop
vertex 16.5 10 1.3
vertex 16 9 2.6
vertex 17 9 1.7
endloop
endfacet
facet normal 0.5 0 0.9
outer loop
vertex 20.5 -3 3
vertex 20 -3.5 3.3
vertex 20 -4 3.3
endloop
endfacet
facet normal 0.1 0.5 0.9
outer loop
vertex 20 -3.5 3.3
vertex 20.5 -3 3
vertex 20 -2 2.6
endloop
endfacet
facet normal -0.5 0.4 0.8
outer loop
vertex 18 -2 1.4
vertex 20 -3.5 3.3
vertex 20 -2 2.6
endloop
endfacet
facet normal -0.6 0 0.8
outer loop
vertex 20 -3.5 3.3
vertex 17.5 -4.5 1.2
vertex 20 -4 3.3
endloop
endfacet
facet normal -0.7 0.1 0.7
outer loop
vertex 20 -3.5 3.3
vertex 18 -2 1.4
vertex 17.5 -4.5 1.2
endloop
endfacet
facet normal 0.2 -0.7 0.7
outer loop
vertex 23.5 -2 2.1
vertex 24.5 -2.5 1.4
vertex 24 -1 2.9
endloop
endfacet
facet normal 0 -0.8 0.6
outer loop
vertex 23.5 -2 2.1
vertex 23 -3 0.9
vertex 24.5 -2.5 1.4
endloop
endfacet
facet normal -0.3 -0.6 0.7
outer loop
vertex 23 -3 0.9
vertex 23.5 -2 2.1
vertex 21.5 -2 1.2
endloop
endfacet
facet normal -0.6 -0.3 0.8
outer loop
vertex 22.5 0 2.2
vertex 23.5 -2 2.1
vertex 24 -1 2.9
endloop
endfacet
facet normal -0.4 -0.2 0.9
outer loop
vertex 21.5 -2 1.2
vertex 23.5 -2 2.1
vertex 22.5 0 2.2
endloop
endfacet
facet normal -0.4 0.3 0.9
outer loop
vertex 16.5 -2.5 2.8
vertex 16.5 -1.5 2.4
vertex 15 -1.5 1.7
endloop
endfacet
facet normal 0.5 -0.4 0.8
outer loop
vertex 16.5 -2.5 2.8
vertex 16 -4.5 2.1
vertex 17.5 -4.5 1.2
endloop
endfacet
facet normal 0.7 -0.2 0.7
outer loop
vertex 18 -2 1.4
vertex 16.5 -2.5 2.8
vertex 17.5 -4.5 1.2
endloop
endfacet
facet normal 0.6 0.3 0.7
outer loop
vertex 16.5 -1.5 2.4
vertex 16.5 -2.5 2.8
vertex 18 -2 1.4
endloop
endfacet
facet normal -0.3 -0.3 0.9
outer loop
vertex 30 10 2.7
vertex 26.5 9 1.4
vertex 30 8 2.1
endloop
endfacet
facet normal 0.3 -0.2 0.9
outer loop
vertex 26.5 9 1.4
vertex 26.5 11 1.8
vertex 26 10 1.8
endloop
endfacet
facet normal -0.3 -0.2 0.9
outer loop
vertex 26.5 11 1.8
vertex 26.5 9 1.4
vertex 30 10 2.7
endloop
endfacet
facet normal 0.2 -0.4 0.9
outer loop
vertex 26.5 9 1.4
vertex 24.5 9.5 2.1
vertex 25 7 1
endloop
endfacet
facet normal 0.3 -0.2 0.9
outer loop
vertex 24.5 9.5 2.1
vertex 26.5 9 1.4
vertex 26 10 1.8
endloop
endfacet
facet normal -0.2 0 1
outer loop
vertex 25.5 5.5 1.1
vertex 26.5 9 1.4
vertex 25 7 1
endloop
endfacet
facet normal 0.4 -0.2 0.9
outer loop
vertex 26.5 9 1.4
vertex 25.5 5.5 1.1
vertex 27 4.5 0.2
endloop
endfacet
facet normal -0.3 -0.3 0.9
outer loop
vertex 30 8 2.1
vertex 26.5 9 1.4
vertex 27 4.5 0.2
endloop
endfacet
facet normal 0.4 -0.6 0.7
outer loop
vertex 31 9 2.3
vertex 30 8 2.1
vertex 32.5 8 0.8
endloop
endfacet
facet normal 0.6 -0.2 0.7
outer loop
vertex 32.5 10 1.3
vertex 31 9 2.3
vertex 32.5 8 0.8
endloop
endfacet
facet normal 0 -0.3 1
outer loop
vertex 31 9 2.3
vertex 30 10 2.7
vertex 30 8 2.1
endloop
endfacet
facet normal 0.5 0.2 0.9
outer loop
vertex 30 10 2.7
vertex 31 9 2.3
vertex 32.5 10 1.3
endloop
endfacet
facet normal 0.3 -0.2 1
outer loop
vertex 47 34.5 0.5
vertex 48.7 34.6 0
vertex 47 37 0.9
endloop
endfacet
facet normal 0.2 -0.2 1
outer loop
vertex 48.7 34.6 0
vertex 49.5 35.3 0
vertex 47 37 0.9
endloop
endfacet
facet normal 0.3 -0.3 0.9
outer loop
vertex 37.5 21.5 1.1
vertex 39 20.5 0.3
vertex 40.5 22 0.3
endloop
endfacet
facet normal -0.2 0.1 1
outer loop
vertex 39 20.5 0.3
vertex 41.5 20.5 0.7
vertex 40.5 22 0.3
endloop
endfacet
facet normal 0.6 0.1 0.8
outer loop
vertex 39 18 0.4
vertex 39 20.5 0.3
vertex 37.5 19 1.6
endloop
endfacet
facet normal -0.1 0.6 0.8
outer loop
vertex 37 20 2.1
vertex 37.5 21.5 1.1
vertex 35 20.5 1.4
endloop
endfacet
facet normal 0.7 0 0.7
outer loop
vertex 39 20.5 0.3
vertex 37 20 2.1
vertex 37.5 19 1.6
endloop
endfacet
facet normal 0.6 0.3 0.7
outer loop
vertex 37 20 2.1
vertex 39 20.5 0.3
vertex 37.5 21.5 1.1
endloop
endfacet
facet normal 0.3 -0.3 0.9
outer loop
vertex 39 24.5 1.6
vertex 37.5 21.5 1.1
vertex 40.5 22 0.3
endloop
endfacet
facet normal 0.6 0 0.8
outer loop
vertex 40.5 25 0.4
vertex 39 24.5 1.6
vertex 40.5 22 0.3
endloop
endfacet
facet normal -0.5 0.2 0.8
outer loop
vertex 36 22.5 0.4
vertex 39 24.5 1.6
vertex 37.5 26.5 0.2
endloop
endfacet
facet normal -0.4 0 0.9
outer loop
vertex 37.5 21.5 1.1
vertex 39 24.5 1.6
vertex 36 22.5 0.4
endloop
endfacet
facet normal 0.1 0.3 1
outer loop
vertex 35 13.5 1.8
vertex 34 18.5 0.3
vertex 32 18.5 0.5
endloop
endfacet
facet normal 0 -0.5 0.9
outer loop
vertex 32.5 21 1.8
vertex 34 18.5 0.3
vertex 35 20.5 1.4
endloop
endfacet
facet normal 0.1 -0.5 0.9
outer loop
vertex 34 18.5 0.3
vertex 32.5 21 1.8
vertex 32 18.5 0.5
endloop
endfacet
facet normal -0.4 -0.3 0.9
outer loop
vertex 34 18.5 0.3
vertex 37 20 2.1
vertex 35 20.5 1.4
endloop
endfacet
facet normal -0.2 0 1
outer loop
vertex 41.5 18.5 0.9
vertex 39 18 0.4
vertex 42 16 1
endloop
endfacet
facet normal 0.3 0.1 1
outer loop
vertex 41.5 18.5 0.9
vertex 42 16 1
vertex 43 20.5 0.3
endloop
endfacet
facet normal 0.3 0.1 0.9
outer loop
vertex 41.5 20.5 0.7
vertex 41.5 18.5 0.9
vertex 43 20.5 0.3
endloop
endfacet
facet normal -0.2 0.1 1
outer loop
vertex 39 20.5 0.3
vertex 41.5 18.5 0.9
vertex 41.5 20.5 0.7
endloop
endfacet
facet normal -0.2 0.1 1
outer loop
vertex 41.5 18.5 0.9
vertex 39 20.5 0.3
vertex 39 18 0.4
endloop
endfacet
facet normal 0.4 0.5 0.8
outer loop
vertex 25.5 3.5 0.4
vertex 23.5 3.5 1.4
vertex 26 2 1.1
endloop
endfacet
facet normal 0.4 -0.3 0.9
outer loop
vertex 23.5 3.5 1.4
vertex 25.5 3.5 0.4
vertex 25.5 5.5 1.1
endloop
endfacet
facet normal -0.1 0.4 0.9
outer loop
vertex 25.5 3.5 0.4
vertex 26 2 1.1
vertex 27 4.5 0.2
endloop
endfacet
facet normal 0.3 -0.3 0.9
outer loop
vertex 25.5 5.5 1.1
vertex 25.5 3.5 0.4
vertex 27 4.5 0.2
endloop
endfacet
facet normal 0 0 1
outer loop
vertex 8.9 -14.5 0
vertex 9.3 -13.5 0
vertex 7.8 -14 0
endloop
endfacet
facet normal -0.5 -0.2 0.9
outer loop
vertex 0.2 -2.6 0
vertex 0.6 -3.8 0
vertex 2.5 -3.5 1.1
endloop
endfacet
facet normal -0.1 0.4 0.9
outer loop
vertex -4.5 -7 0.7
vertex -1.5 -5.2 0
vertex -4.3 -5.6 0
endloop
endfacet
facet normal 0 0.3 1
outer loop
vertex -1.5 -8.5 1
vertex -1.5 -5.2 0
vertex -4.5 -7 0.7
endloop
endfacet
facet normal -0.1 -0.4 0.9
outer loop
vertex 3.5 -5.5 1.1
vertex 2 -7 0.2
vertex 4 -6.5 0.7
endloop
endfacet
facet normal -0.3 0.1 1
outer loop
vertex 4 -6.5 0.7
vertex 2 -7 0.2
vertex 3.5 -10.5 1
endloop
endfacet
facet normal -0.3 0.1 1
outer loop
vertex 2 -7 0.2
vertex 1 -9.5 0.2
vertex 3.5 -10.5 1
endloop
endfacet
facet normal -0.2 -0.4 0.9
outer loop
vertex -4 -26.5 0.5
vertex -5.1 -27.2 0
vertex -2.2 -28.5 0
endloop
endfacet
facet normal -0.4 -0.1 0.9
outer loop
vertex -5.6 -25.4 0
vertex -5.1 -27.2 0
vertex -4 -26.5 0.5
endloop
endfacet
facet normal -0.7 0.1 0.7
outer loop
vertex 14.5 -6.5 2
vertex 13.5 -5 0.8
vertex 13 -8 0.9
endloop
endfacet
facet normal -0.4 0.1 0.9
outer loop
vertex 13 -8 0.9
vertex 13.5 -5 0.8
vertex 11.5 -9 0.4
endloop
endfacet
facet normal 0 -0.1 1
outer loop
vertex 13.5 -5 0.8
vertex 11 -2.5 1
vertex 11.5 -9 0.4
endloop
endfacet
facet normal 0.7 0.2 0.6
outer loop
vertex 15 6 3
vertex 15 4.5 3.4
vertex 16.5 5.5 1.4
endloop
endfacet
facet normal -0.2 0.2 1
outer loop
vertex 15 6 3
vertex 15.5 8.5 2.7
vertex 14 6.5 2.8
endloop
endfacet
facet normal 0.7 -0.1 0.7
outer loop
vertex 15.5 8.5 2.7
vertex 15 6 3
vertex 16.5 5.5 1.4
endloop
endfacet
facet normal -0.6 0.2 0.8
outer loop
vertex 12 5.5 1.6
vertex 14.5 4.5 3.5
vertex 14 6.5 2.8
endloop
endfacet
facet normal -0.1 0.3 0.9
outer loop
vertex 14.5 4.5 3.5
vertex 15 6 3
vertex 14 6.5 2.8
endloop
endfacet
facet normal 0.2 0.2 0.9
outer loop
vertex 15 6 3
vertex 14.5 4.5 3.5
vertex 15 4.5 3.4
endloop
endfacet
facet normal -0.6 0 0.8
outer loop
vertex 14.5 4.5 3.5
vertex 12 5.5 1.6
vertex 12 3.5 1.4
endloop
endfacet
facet normal -0.6 -0.2 0.8
outer loop
vertex 14.5 4.5 3.5
vertex 12 3.5 1.4
vertex 14 2.5 2.6
endloop
endfacet
facet normal 0 -0.4 0.9
outer loop
vertex 15.5 3.5 3.1
vertex 14.5 4.5 3.5
vertex 14 2.5 2.6
endloop
endfacet
facet normal 0.2 -0.2 0.9
outer loop
vertex 15 4.5 3.4
vertex 14.5 4.5 3.5
vertex 15.5 3.5 3.1
endloop
endfacet
facet normal -0.4 0.5 0.7
outer loop
vertex 13 -1 2.7
vertex 13.5 0 2.3
vertex 11.5 -0.5 1.5
endloop
endfacet
facet normal 0.5 0.1 0.9
outer loop
vertex 13.5 0 2.3
vertex 13 -1 2.7
vertex 15 -1.5 1.7
endloop
endfacet
facet normal 0.3 -0.1 1
outer loop
vertex 48.4 33.5 0
vertex 48.7 34.6 0
vertex 47 34.5 0.5
endloop
endfacet
facet normal 0.3 -0.1 1
outer loop
vertex 48.4 33.5 0
vertex 47 34.5 0.5
vertex 47.4 30.9 0
endloop
endfacet
facet normal 0 0 1
outer loop
vertex 48.7 34.6 0
vertex 49.6 34.3 0
vertex 49.5 35.3 0
endloop
endfacet
facet normal -0.1 0.5 0.9
outer loop
vertex 39 24.5 1.6
vertex 39.5 25.5 1.1
vertex 37.5 26.5 0.2
endloop
endfacet
facet normal 0.6 0.1 0.8
outer loop
vertex 39.5 25.5 1.1
vertex 39 24.5 1.6
vertex 40.5 25 0.4
endloop
endfacet
facet normal -0.4 0 0.9
outer loop
vertex 39.5 25.5 1.1
vertex 40 28 1.3
vertex 37.5 26.5 0.2
endloop
endfacet
facet normal 0.5 -0.2 0.9
outer loop
vertex 39.5 25.5 1.1
vertex 40.5 25 0.4
vertex 40 28 1.3
endloop
endfacet
facet normal 0.2 0.2 1
outer loop
vertex 36 17 0.9
vertex 35 13.5 1.8
vertex 36.5 15.5 1.1
endloop
endfacet
facet normal -0.1 0.3 1
outer loop
vertex 36 17 0.9
vertex 34 18.5 0.3
vertex 35 13.5 1.8
endloop
endfacet
facet normal 0.3 -0.5 0.8
outer loop
vertex 36 17 0.9
vertex 39 18 0.4
vertex 37.5 19 1.6
endloop
endfacet
facet normal 0.1 0.2 1
outer loop
vertex 39 18 0.4
vertex 36 17 0.9
vertex 36.5 15.5 1.1
endloop
endfacet
facet normal 0.1 0.3 0.9
outer loop
vertex 2 -5.5 0.4
vertex 0.6 -3.8 0
vertex 0 -5.5 0.7
endloop
endfacet
facet normal -0.4 -0.1 0.9
outer loop
vertex 2 -5.5 0.4
vertex 2 -7 0.2
vertex 3.5 -5.5 1.1
endloop
endfacet
facet normal -0.4 -0.2 0.9
outer loop
vertex 2 -5.5 0.4
vertex 3.5 -5.5 1.1
vertex 2.5 -3.5 1.1
endloop
endfacet
facet normal -0.5 -0.2 0.9
outer loop
vertex 0.6 -3.8 0
vertex 2 -5.5 0.4
vertex 2.5 -3.5 1.1
endloop
endfacet
facet normal -0.2 0.4 0.9
outer loop
vertex 0.6 -3.8 0
vertex -0.2 -4.1 0
vertex 0 -5.5 0.7
endloop
endfacet
facet normal 0 0 1
outer loop
vertex -1.5 -5.2 0
vertex -0.2 -4.1 0
vertex -1.7 -4 0
endloop
endfacet
facet normal -0.3 0.4 0.9
outer loop
vertex -0.2 -4.1 0
vertex -1.5 -5.2 0
vertex 0 -5.5 0.7
endloop
endfacet
facet normal 0 0 1
outer loop
vertex -0.2 -4.1 0
vertex 0.6 -3.8 0
vertex 0.2 -2.6 0
endloop
endfacet
facet normal 0.1 0.3 0.9
outer loop
vertex 0 -7 0.3
vertex -1.5 -5.2 0
vertex -1.5 -8.5 1
endloop
endfacet
facet normal -0.4 -0.2 0.9
outer loop
vertex -1.5 -5.2 0
vertex 0 -7 0.3
vertex 0 -5.5 0.7
endloop
endfacet
facet normal 0.3 0.1 0.9
outer loop
vertex 1 -9.5 0.2
vertex 0 -7 0.3
vertex -1.5 -8.5 1
endloop
endfacet
facet normal 0.1 0 1
outer loop
vertex 2 -7 0.2
vertex 0 -7 0.3
vertex 1 -9.5 0.2
endloop
endfacet
facet normal 0 0 1
outer loop
vertex -6.2 -25.9 0
vertex -5.1 -27.2 0
vertex -5.6 -25.4 0
endloop
endfacet
facet normal 0.4 -0.6 0.7
outer loop
vertex 16 -4.5 2.1
vertex 15 -5.5 1.8
vertex 16 -5.5 1.3
endloop
endfacet
facet normal 0.4 0 0.9
outer loop
vertex 15 -5.5 1.8
vertex 14.5 -6.5 2
vertex 16 -5.5 1.3
endloop
endfacet
facet normal -0.4 0.4 0.8
outer loop
vertex 15 -5.5 1.8
vertex 13.5 -5 0.8
vertex 14.5 -6.5 2
endloop
endfacet
facet normal 0.4 -0.1 0.9
outer loop
vertex 13 -1 2.7
vertex 14 -3 2
vertex 15 -1.5 1.7
endloop
endfacet
facet normal -0.6 0 0.8
outer loop
vertex 15 -3 1.7
vertex 16.5 -2.5 2.8
vertex 15 -1.5 1.7
endloop
endfacet
facet normal 0.3 0 0.9
outer loop
vertex 14 -3 2
vertex 15 -3 1.7
vertex 15 -1.5 1.7
endloop
endfacet
facet normal -0.6 -0.1 0.8
outer loop
vertex 16.5 -2.5 2.8
vertex 15 -3 1.7
vertex 16 -4.5 2.1
endloop
endfacet
facet normal -0.3 0 0.9
outer loop
vertex 15 -3 1.7
vertex 15 -5.5 1.8
vertex 16 -4.5 2.1
endloop
endfacet
facet normal -0.5 0 0.8
outer loop
vertex 15 -5.5 1.8
vertex 15 -3 1.7
vertex 13.5 -5 0.8
endloop
endfacet
facet normal 0.3 -0.5 0.8
outer loop
vertex 15 -3 1.7
vertex 14 -3 2
vertex 13.5 -5 0.8
endloop
endfacet
facet normal -0.3 -0.5 0.8
outer loop
vertex 12 -2 1.8
vertex 14 -3 2
vertex 13 -1 2.7
endloop
endfacet
facet normal -0.6 0 0.8
outer loop
vertex 11 -2.5 1
vertex 12 -2 1.8
vertex 11.5 -0.5 1.5
endloop
endfacet
facet normal -0.6 -0.1 0.8
outer loop
vertex 12 -2 1.8
vertex 13 -1 2.7
vertex 11.5 -0.5 1.5
endloop
endfacet
facet normal -0.4 -0.5 0.8
outer loop
vertex 13.5 -5 0.8
vertex 12 -2 1.8
vertex 11 -2.5 1
endloop
endfacet
facet normal -0.3 -0.4 0.8
outer loop
vertex 14 -3 2
vertex 12 -2 1.8
vertex 13.5 -5 0.8
endloop
endfacet
facet normal -0.2 0.3 0.9
outer loop
vertex -16 -6.5 0.3
vertex -16 -7.5 0.6
vertex -14 -8 1.3
endloop
endfacet
facet normal -0.4 0.1 0.9
outer loop
vertex -14 -6 1
vertex -16 -6.5 0.3
vertex -14 -8 1.3
endloop
endfacet
facet normal 0.3 0.3 0.9
outer loop
vertex -16 -6.5 0.3
vertex -18 -6.5 0.9
vertex -18 -7.5 1.2
endloop
endfacet
facet normal 0.3 0.3 0.9
outer loop
vertex -16 -7.5 0.6
vertex -16 -6.5 0.3
vertex -18 -7.5 1.2
endloop
endfacet
facet normal -0.2 -0.7 0.7
outer loop
vertex 24.5 -2.5 1.4
vertex 26 -2.5 1.9
vertex 24 -1 2.9
endloop
endfacet
facet normal 0.3 -0.1 0.9
outer loop
vertex 26 -2.5 1.9
vertex 26.5 -1 2
vertex 24 -1 2.9
endloop
endfacet
facet normal 0.4 0 0.9
outer loop
vertex 28 -0.5 1.1
vertex 26 -2.5 1.9
vertex 29.5 -2 0.4
endloop
endfacet
facet normal 0.5 -0.2 0.8
outer loop
vertex 26.5 -1 2
vertex 26 -2.5 1.9
vertex 28 -0.5 1.1
endloop
endfacet
facet normal 0.2 -0.3 0.9
outer loop
vertex 23.5 3.5 1.4
vertex 23 5 2.1
vertex 22 5 2.3
endloop
endfacet
facet normal 0.1 -0.5 0.9
outer loop
vertex 23.5 3.5 1.4
vertex 22 5 2.3
vertex 22 3 1.3
endloop
endfacet
facet normal -0.4 -0.2 0.9
outer loop
vertex 34 18.5 0.3
vertex 36 17 0.9
vertex 37 20 2.1
endloop
endfacet
facet normal 0.1 -0.4 0.9
outer loop
vertex 37 20 2.1
vertex 36 17 0.9
vertex 37.5 19 1.6
endloop
endfacet
facet normal 0.1 -0.1 1
outer loop
vertex 2 -5.5 0.4
vertex 0 -7 0.3
vertex 2 -7 0.2
endloop
endfacet
facet normal 0.1 -0.2 1
outer loop
vertex 0 -7 0.3
vertex 2 -5.5 0.4
vertex 0 -5.5 0.7
endloop
endfacet
facet normal -0.4 -0.9 0
outer loop
vertex -20.8 -16.1 -1.2
vertex -18.9 -17 -1.2
vertex -18.9 -17 0
endloop
endfacet
facet normal -0.4 -0.9 0
outer loop
vertex -20.8 -16.1 -1.2
vertex -18.9 -17 0
vertex -20.8 -16.1 0
endloop
endfacet
facet normal 0.8 -0.6 0
outer loop
vertex -18.9 -17 -1.2
vertex -17.9 -15.6 -1.2
vertex -17.9 -15.6 0
endloop
endfacet
facet normal 0.8 -0.6 0
outer loop
vertex -18.9 -17 -1.2
vertex -17.9 -15.6 0
vertex -18.9 -17 0
endloop
endfacet
facet normal 0.1 1 0
outer loop
vertex -17.9 -15.6 -1.2
vertex -18.9 -15.5 -1.2
vertex -18.9 -15.5 0
endloop
endfacet
facet normal 0.1 1 0
outer loop
vertex -17.9 -15.6 -1.2
vertex -18.9 -15.5 0
vertex -17.9 -15.6 0
endloop
endfacet
facet normal 0.2 -1 0
outer loop
vertex -18.9 -15.5 -1.2
vertex -18.1 -15.3 -1.2
vertex -18.1 -15.3 0
endloop
endfacet
facet normal 0.2 -1 0
outer loop
vertex -18.9 -15.5 -1.2
vertex -18.1 -15.3 0
vertex -18.9 -15.5 0
endloop
endfacet
facet normal -0.4 -0.9 0
outer loop
vertex -18.1 -15.3 -1.2
vertex -17.3 -15.6 -1.2
vertex -17.3 -15.6 0
endloop
endfacet
facet normal -0.4 -0.9 0
outer loop
vertex -18.1 -15.3 -1.2
vertex -17.3 -15.6 0
vertex -18.1 -15.3 0
endloop
endfacet
facet normal 0.6 -0.8 0
outer loop
vertex -17.3 -15.6 -1.2
vertex -15.7 -14.3 -1.2
vertex -15.7 -14.3 0
endloop
endfacet
facet normal 0.6 -0.8 0
outer loop
vertex -17.3 -15.6 -1.2
vertex -15.7 -14.3 0
vertex -17.3 -15.6 0
endloop
endfacet
facet normal 0.4 0.9 0
outer loop
vertex -15.7 -14.3 -1.2
vertex -16.4 -14 -1.2
vertex -16.4 -14 0
endloop
endfacet
facet normal 0.4 0.9 0
outer loop
vertex -15.7 -14.3 -1.2
vertex -16.4 -14 0
vertex -15.7 -14.3 0
endloop
endfacet
facet normal 0.2 -1 0
outer loop
vertex -16.4 -14 -1.2
vertex -13.8 -13.4 -1.2
vertex -13.8 -13.4 0
endloop
endfacet
facet normal 0.2 -1 0
outer loop
vertex -16.4 -14 -1.2
vertex -13.8 -13.4 0
vertex -16.4 -14 0
endloop
endfacet
facet normal -0.3 -0.9 0
outer loop
vertex -13.8 -13.4 -1.2
vertex -8.7 -15.2 -1.2
vertex -8.7 -15.2 0
endloop
endfacet
facet normal -0.3 -0.9 0
outer loop
vertex -13.8 -13.4 -1.2
vertex -8.7 -15.2 0
vertex -13.8 -13.4 0
endloop
endfacet
facet normal 0.2 -1 0
outer loop
vertex -8.7 -15.2 -1.2
vertex -5.4 -14.5 -1.2
vertex -5.4 -14.5 0
endloop
endfacet
facet normal 0.2 -1 0
outer loop
vertex -8.7 -15.2 -1.2
vertex -5.4 -14.5 0
vertex -8.7 -15.2 0
endloop
endfacet
facet normal -1 0.1 0
outer loop
vertex -5.4 -14.5 -1.2
vertex -5.7 -16.8 -1.2
vertex -5.7 -16.8 0
endloop
endfacet
facet normal -1 0.1 0
outer loop
vertex -5.4 -14.5 -1.2
vertex -5.7 -16.8 0
vertex -5.4 -14.5 0
endloop
endfacet
facet normal -0.6 0.8 0
outer loop
vertex -5.7 -16.8 -1.2
vertex -8.6 -19.2 -1.2
vertex -8.6 -19.2 0
endloop
endfacet
facet normal -0.6 0.8 0
outer loop
vertex -5.7 -16.8 -1.2
vertex -8.6 -19.2 0
vertex -5.7 -16.8 0
endloop
endfacet
facet normal -0.8 -0.6 0
outer loop
vertex -8.6 -19.2 -1.2
vertex -7.5 -20.5 -1.2
vertex -7.5 -20.5 0
endloop
endfacet
facet normal -0.8 -0.6 0
outer loop
vertex -8.6 -19.2 -1.2
vertex -7.5 -20.5 0
vertex -8.6 -19.2 0
endloop
endfacet
facet normal -0.9 0.4 0
outer loop
vertex -7.5 -20.5 -1.2
vertex -8.7 -23.5 -1.2
vertex -8.7 -23.5 0
endloop
endfacet
facet normal -0.9 0.4 0
outer loop
vertex -7.5 -20.5 -1.2
vertex -8.7 -23.5 0
vertex -7.5 -20.5 0
endloop
endfacet
facet normal -0.5 -0.9 0
outer loop
vertex -8.7 -23.5 -1.2
vertex -5.6 -25.4 -1.2
vertex -5.6 -25.4 0
endloop
endfacet
facet normal -0.5 -0.9 0
outer loop
vertex -8.7 -23.5 -1.2
vertex -5.6 -25.4 0
vertex -8.7 -23.5 0
endloop
endfacet
facet normal -0.6 0.8 0
outer loop
vertex -5.6 -25.4 -1.2
vertex -6.2 -25.9 -1.2
vertex -6.2 -25.9 0
endloop
endfacet
facet normal -0.6 0.8 0
outer loop
vertex -5.6 -25.4 -1.2
vertex -6.2 -25.9 0
vertex -5.6 -25.4 0
endloop
endfacet
facet normal -0.8 -0.6 0
outer loop
vertex -6.2 -25.9 -1.2
vertex -5.1 -27.2 -1.2
vertex -5.1 -27.2 0
endloop
endfacet
facet normal -0.8 -0.6 0
outer loop
vertex -6.2 -25.9 -1.2
vertex -5.1 -27.2 0
vertex -6.2 -25.9 0
endloop
endfacet
facet normal -0.4 -0.9 0
outer loop
vertex -5.1 -27.2 -1.2
vertex -2.2 -28.5 -1.2
vertex -2.2 -28.5 0
endloop
endfacet
facet normal -0.4 -0.9 0
outer loop
vertex -5.1 -27.2 -1.2
vertex -2.2 -28.5 0
vertex -5.1 -27.2 0
endloop
endfacet
facet normal 0.8 -0.6 0
outer loop
vertex -2.2 -28.5 -1.2
vertex 2.5 -22.6 -1.2
vertex 2.5 -22.6 0
endloop
endfacet
facet normal 0.8 -0.6 0
outer loop
vertex -2.2 -28.5 -1.2
vertex 2.5 -22.6 0
vertex -2.2 -28.5 0
endloop
endfacet
facet normal 0.9 0.4 0
outer loop
vertex 2.5 -22.6 -1.2
vertex 2 -21.4 -1.2
vertex 2 -21.4 0
endloop
endfacet
facet normal 0.9 0.4 0
outer loop
vertex 2.5 -22.6 -1.2
vertex 2 -21.4 0
vertex 2.5 -22.6 0
endloop
endfacet
facet normal 0.7 -0.7 0
outer loop
vertex 2 -21.4 -1.2
vertex 3.1 -20.2 -1.2
vertex 3.1 -20.2 0
endloop
endfacet
facet normal 0.7 -0.7 0
outer loop
vertex 2 -21.4 -1.2
vertex 3.1 -20.2 0
vertex 2 -21.4 0
endloop
endfacet
facet normal 0.4 -0.9 0
outer loop
vertex 3.1 -20.2 -1.2
vertex 6.5 -18.5 -1.2
vertex 6.5 -18.5 0
endloop
endfacet
facet normal 0.4 -0.9 0
outer loop
vertex 3.1 -20.2 -1.2
vertex 6.5 -18.5 0
vertex 3.1 -20.2 0
endloop
endfacet
facet normal -0.4 -0.9 0
outer loop
vertex 6.5 -18.5 -1.2
vertex 8.2 -19.2 -1.2
vertex 8.2 -19.2 0
endloop
endfacet
facet normal -0.4 -0.9 0
outer loop
vertex 6.5 -18.5 -1.2
vertex 8.2 -19.2 0
vertex 6.5 -18.5 0
endloop
endfacet
facet normal 1 -0.2 0
outer loop
vertex 8.2 -19.2 -1.2
vertex 8.5 -17.5 -1.2
vertex 8.5 -17.5 0
endloop
endfacet
facet normal 1 -0.2 0
outer loop
vertex 8.2 -19.2 -1.2
vertex 8.5 -17.5 0
vertex 8.2 -19.2 0
endloop
endfacet
facet normal 0.6 0.8 0
outer loop
vertex 8.5 -17.5 -1.2
vertex 4.7 -14.7 -1.2
vertex 4.7 -14.7 0
endloop
endfacet
facet normal 0.6 0.8 0
outer loop
vertex 8.5 -17.5 -1.2
vertex 4.7 -14.7 0
vertex 8.5 -17.5 0
endloop
endfacet
facet normal 0.8 -0.5 0
outer loop
vertex 4.7 -14.7 -1.2
vertex 7.5 -10.2 -1.2
vertex 7.5 -10.2 0
endloop
endfacet
facet normal 0.8 -0.5 0
outer loop
vertex 4.7 -14.7 -1.2
vertex 7.5 -10.2 0
vertex 4.7 -14.7 0
endloop
endfacet
facet normal 0.2 -1 0
outer loop
vertex 7.5 -10.2 -1.2
vertex 8.1 -10.1 -1.2
vertex 8.1 -10.1 0
endloop
endfacet
facet normal 0.2 -1 0
outer loop
vertex 7.5 -10.2 -1.2
vertex 8.1 -10.1 0
vertex 7.5 -10.2 0
endloop
endfacet
facet normal -1 0.1 0
outer loop
vertex 8.1 -10.1 -1.2
vertex 7.8 -14 -1.2
vertex 7.8 -14 0
endloop
endfacet
facet normal -1 0.1 0
outer loop
vertex 8.1 -10.1 -1.2
vertex 7.8 -14 0
vertex 8.1 -10.1 0
endloop
endfacet
facet normal -0.4 -0.9 0
outer loop
vertex 7.8 -14 -1.2
vertex 8.9 -14.5 -1.2
vertex 8.9 -14.5 0
endloop
endfacet
facet normal -0.4 -0.9 0
outer loop
vertex 7.8 -14 -1.2
vertex 8.9 -14.5 0
vertex 7.8 -14 0
endloop
endfacet
facet normal 1 0 0
outer loop
vertex 8.9 -14.5 -1.2
vertex 8.9 -11.9 -1.2
vertex 8.9 -11.9 0
endloop
endfacet
facet normal 1 0 0
outer loop
vertex 8.9 -14.5 -1.2
vertex 8.9 -11.9 0
vertex 8.9 -14.5 0
endloop
endfacet
facet normal -1 -0.2 0
outer loop
vertex 8.9 -11.9 -1.2
vertex 9.3 -13.5 -1.2
vertex 9.3 -13.5 0
endloop
endfacet
facet normal -1 -0.2 0
outer loop
vertex 8.9 -11.9 -1.2
vertex 9.3 -13.5 0
vertex 8.9 -11.9 0
endloop
endfacet
facet normal 0 -1 0
outer loop
vertex 9.3 -13.5 -1.2
vertex 12.1 -13.6 -1.2
vertex 12.1 -13.6 0
endloop
endfacet
facet normal 0 -1 0
outer loop
vertex 9.3 -13.5 -1.2
vertex 12.1 -13.6 0
vertex 9.3 -13.5 0
endloop
endfacet
facet normal -0.6 0.8 0
outer loop
vertex 12.1 -13.6 -1.2
vertex 9.3 -15.8 -1.2
vertex 9.3 -15.8 0
endloop
endfacet
facet normal -0.6 0.8 0
outer loop
vertex 12.1 -13.6 -1.2
vertex 9.3 -15.8 0
vertex 12.1 -13.6 0
endloop
endfacet
facet normal 0.2 -1 0
outer loop
vertex 9.3 -15.8 -1.2
vertex 14.2 -14.6 -1.2
vertex 14.2 -14.6 0
endloop
endfacet
facet normal 0.2 -1 0
outer loop
vertex 9.3 -15.8 -1.2
vertex 14.2 -14.6 0
vertex 9.3 -15.8 0
endloop
endfacet
facet normal -0.1 -1 0
outer loop
vertex 14.2 -14.6 -1.2
vertex 20.4 -15.4 -1.2
vertex 20.4 -15.4 0
endloop
endfacet
facet normal -0.1 -1 0
outer loop
vertex 14.2 -14.6 -1.2
vertex 20.4 -15.4 0
vertex 14.2 -14.6 0
endloop
endfacet
facet normal 1 0.2 0
outer loop
vertex 20.4 -15.4 -1.2
vertex 20.2 -14.1 -1.2
vertex 20.2 -14.1 0
endloop
endfacet
facet normal 1 0.2 0
outer loop
vertex 20.4 -15.4 -1.2
vertex 20.2 -14.1 0
vertex 20.4 -15.4 0
endloop
endfacet
facet normal 0.8 -0.6 0
outer loop
vertex 20.2 -14.1 -1.2
vertex 23.2 -9.8 -1.2
vertex 23.2 -9.8 0
endloop
endfacet
facet normal 0.8 -0.6 0
outer loop
vertex 20.2 -14.1 -1.2
vertex 23.2 -9.8 0
vertex 20.2 -14.1 0
endloop
endfacet
facet normal 0.2 -1 0
outer loop
vertex 23.2 -9.8 -1.2
vertex 25.5 -9.4 -1.2
vertex 25.5 -9.4 0
endloop
endfacet
facet normal 0.2 -1 0
outer loop
vertex 23.2 -9.8 -1.2
vertex 25.5 -9.4 0
vertex 23.2 -9.8 0
endloop
endfacet
facet normal -0.7 -0.7 0
outer loop
vertex 25.5 -9.4 -1.2
vertex 26.5 -10.4 -1.2
vertex 26.5 -10.4 0
endloop
endfacet
facet normal -0.7 -0.7 0
outer loop
vertex 25.5 -9.4 -1.2
vertex 26.5 -10.4 0
vertex 25.5 -9.4 0
endloop
endfacet
facet normal -0.4 0.9 0
outer loop
vertex 26.5 -10.4 -1.2
vertex 25.2 -11 -1.2
vertex 25.2 -11 0
endloop
endfacet
facet normal -0.4 0.9 0
outer loop
vertex 26.5 -10.4 -1.2
vertex 25.2 -11 0
vertex 26.5 -10.4 0
endloop
endfacet
facet normal -1 -0.2 0
outer loop
vertex 25.2 -11 -1.2
vertex 25.9 -15.2 -1.2
vertex 25.9 -15.2 0
endloop
endfacet
facet normal -1 -0.2 0
outer loop
vertex 25.2 -11 -1.2
vertex 25.9 -15.2 0
vertex 25.2 -11 0
endloop
endfacet
facet normal 0.4 -0.9 0
outer loop
vertex 25.9 -15.2 -1.2
vertex 27.4 -14.6 -1.2
vertex 27.4 -14.6 0
endloop
endfacet
facet normal 0.4 -0.9 0
outer loop
vertex 25.9 -15.2 -1.2
vertex 27.4 -14.6 0
vertex 25.9 -15.2 0
endloop
endfacet
facet normal 0.9 -0.4 0
outer loop
vertex 27.4 -14.6 -1.2
vertex 28.6 -12.1 -1.2
vertex 28.6 -12.1 0
endloop
endfacet
facet normal 0.9 -0.4 0
outer loop
vertex 27.4 -14.6 -1.2
vertex 28.6 -12.1 0
vertex 27.4 -14.6 0
endloop
endfacet
facet normal 1 0.3 0
outer loop
vertex 28.6 -12.1 -1.2
vertex 28 -10.1 -1.2
vertex 28 -10.1 0
endloop
endfacet
facet normal 1 0.3 0
outer loop
vertex 28.6 -12.1 -1.2
vertex 28 -10.1 0
vertex 28.6 -12.1 0
endloop
endfacet
facet normal 0.9 -0.4 0
outer loop
vertex 28 -10.1 -1.2
vertex 28.9 -7.7 -1.2
vertex 28.9 -7.7 0
endloop
endfacet
facet normal 0.9 -0.4 0
outer loop
vertex 28 -10.1 -1.2
vertex 28.9 -7.7 0
vertex 28 -10.1 0
endloop
endfacet
facet normal 0.2 -1 0
outer loop
vertex 28.9 -7.7 -1.2
vertex 32.1 -7.1 -1.2
vertex 32.1 -7.1 0
endloop
endfacet
facet normal 0.2 -1 0
outer loop
vertex 28.9 -7.7 -1.2
vertex 32.1 -7.1 0
vertex 28.9 -7.7 0
endloop
endfacet
facet normal -0.8 -0.6 0
outer loop
vertex 32.1 -7.1 -1.2
vertex 33.5 -8.9 -1.2
vertex 33.5 -8.9 0
endloop
endfacet
facet normal -0.8 -0.6 0
outer loop
vertex 32.1 -7.1 -1.2
vertex 33.5 -8.9 0
vertex 32.1 -7.1 0
endloop
endfacet
facet normal 1 0.1 0
outer loop
vertex 33.5 -8.9 -1.2
vertex 33 -5.5 -1.2
vertex 33 -5.5 0
endloop
endfacet
facet normal 1 0.1 0
outer loop
vertex 33.5 -8.9 -1.2
vertex 33 -5.5 0
vertex 33.5 -8.9 0
endloop
endfacet
facet normal 0.5 -0.9 0
outer loop
vertex 33 -5.5 -1.2
vertex 34.3 -4.8 -1.2
vertex 34.3 -4.8 0
endloop
endfacet
facet normal 0.5 -0.9 0
outer loop
vertex 33 -5.5 -1.2
vertex 34.3 -4.8 0
vertex 33 -5.5 0
endloop
endfacet
facet normal 1 0.2 0
outer loop
vertex 34.3 -4.8 -1.2
vertex 34 -3.2 -1.2
vertex 34 -3.2 0
endloop
endfacet
facet normal 1 0.2 0
outer loop
vertex 34.3 -4.8 -1.2
vertex 34 -3.2 0
vertex 34.3 -4.8 0
endloop
endfacet
facet normal -0.2 -1 0
outer loop
vertex 34 -3.2 -1.2
vertex 37.1 -4 -1.2
vertex 37.1 -4 0
endloop
endfacet
facet normal -0.2 -1 0
outer loop
vertex 34 -3.2 -1.2
vertex 37.1 -4 0
vertex 34 -3.2 0
endloop
endfacet
facet normal -0.7 0.7 0
outer loop
vertex 37.1 -4 -1.2
vertex 34.3 -6.9 -1.2
vertex 34.3 -6.9 0
endloop
endfacet
facet normal -0.7 0.7 0
outer loop
vertex 37.1 -4 -1.2
vertex 34.3 -6.9 0
vertex 37.1 -4 0
endloop
endfacet
facet normal -1 -0.2 0
outer loop
vertex 34.3 -6.9 -1.2
vertex 35.2 -10.4 -1.2
vertex 35.2 -10.4 0
endloop
endfacet
facet normal -1 -0.2 0
outer loop
vertex 34.3 -6.9 -1.2
vertex 35.2 -10.4 0
vertex 34.3 -6.9 0
endloop
endfacet
facet normal -0.5 0.9 0
outer loop
vertex 35.2 -10.4 -1.2
vertex 34.2 -11 -1.2
vertex 34.2 -11 0
endloop
endfacet
facet normal -0.5 0.9 0
outer loop
vertex 35.2 -10.4 -1.2
vertex 34.2 -11 0
vertex 35.2 -10.4 0
endloop
endfacet
facet normal -0.2 -1 0
outer loop
vertex 34.2 -11 -1.2
vertex 35.8 -11.4 -1.2
vertex 35.8 -11.4 0
endloop
endfacet
facet normal -0.2 -1 0
outer loop
vertex 34.2 -11 -1.2
vertex 35.8 -11.4 0
vertex 34.2 -11 0
endloop
endfacet
facet normal 0.8 -0.6 0
outer loop
vertex 35.8 -11.4 -1.2
vertex 37.6 -9 -1.2
vertex 37.6 -9 0
endloop
endfacet
facet normal 0.8 -0.6 0
outer loop
vertex 35.8 -11.4 -1.2
vertex 37.6 -9 0
vertex 35.8 -11.4 0
endloop
endfacet
facet normal 0.3 -1 0
outer loop
vertex 37.6 -9 -1.2
vertex 39.8 -8.3 -1.2
vertex 39.8 -8.3 0
endloop
endfacet
facet normal 0.3 -1 0
outer loop
vertex 37.6 -9 -1.2
vertex 39.8 -8.3 0
vertex 37.6 -9 0
endloop
endfacet
facet normal 1 -0.2 0
outer loop
vertex 39.8 -8.3 -1.2
vertex 40.5 -3.9 -1.2
vertex 40.5 -3.9 0
endloop
endfacet
facet normal 1 -0.2 0
outer loop
vertex 39.8 -8.3 -1.2
vertex 40.5 -3.9 0
vertex 39.8 -8.3 0
endloop
endfacet
facet normal 0.5 -0.9 0
outer loop
vertex 40.5 -3.9 -1.2
vertex 44 -2 -1.2
vertex 44 -2 0
endloop
endfacet
facet normal 0.5 -0.9 0
outer loop
vertex 40.5 -3.9 -1.2
vertex 44 -2 0
vertex 40.5 -3.9 0
endloop
endfacet
facet normal 0.9 0.5 0
outer loop
vertex 44 -2 -1.2
vertex 40.9 4.1 -1.2
vertex 40.9 4.1 0
endloop
endfacet
facet normal 0.9 0.5 0
outer loop
vertex 44 -2 -1.2
vertex 40.9 4.1 0
vertex 44 -2 0
endloop
endfacet
facet normal 0.9 -0.3 0
outer loop
vertex 40.9 4.1 -1.2
vertex 44.4 13.8 -1.2
vertex 44.4 13.8 0
endloop
endfacet
facet normal 0.9 -0.3 0
outer loop
vertex 40.9 4.1 -1.2
vertex 44.4 13.8 0
vertex 40.9 4.1 0
endloop
endfacet
facet normal 1 0.1 0
outer loop
vertex 44.4 13.8 -1.2
vertex 43.4 25.3 -1.2
vertex 43.4 25.3 0
endloop
endfacet
facet normal 1 0.1 0
outer loop
vertex 44.4 13.8 -1.2
vertex 43.4 25.3 0
vertex 44.4 13.8 0
endloop
endfacet
facet normal 0.9 -0.5 0
outer loop
vertex 43.4 25.3 -1.2
vertex 44.7 27.6 -1.2
vertex 44.7 27.6 0
endloop
endfacet
facet normal 0.9 -0.5 0
outer loop
vertex 43.4 25.3 -1.2
vertex 44.7 27.6 0
vertex 43.4 25.3 0
endloop
endfacet
facet normal 0.1 -1 0
outer loop
vertex 44.7 27.6 -1.2
vertex 47.3 27.8 -1.2
vertex 47.3 27.8 0
endloop
endfacet
facet normal 0.1 -1 0
outer loop
vertex 44.7 27.6 -1.2
vertex 47.3 27.8 0
vertex 44.7 27.6 0
endloop
endfacet
facet normal -0.8 -0.6 0
outer loop
vertex 47.3 27.8 -1.2
vertex 48.2 26.6 -1.2
vertex 48.2 26.6 0
endloop
endfacet
facet normal -0.8 -0.6 0
outer loop
vertex 47.3 27.8 -1.2
vertex 48.2 26.6 0
vertex 47.3 27.8 0
endloop
endfacet
facet normal 1 0.2 0
outer loop
vertex 48.2 26.6 -1.2
vertex 47.4 30.9 -1.2
vertex 47.4 30.9 0
endloop
endfacet
facet normal 1 0.2 0
outer loop
vertex 48.2 26.6 -1.2
vertex 47.4 30.9 0
vertex 48.2 26.6 0
endloop
endfacet
facet normal 0.9 -0.4 0
outer loop
vertex 47.4 30.9 -1.2
vertex 48.4 33.5 -1.2
vertex 48.4 33.5 0
endloop
endfacet
facet normal 0.9 -0.4 0
outer loop
vertex 47.4 30.9 -1.2
vertex 48.4 33.5 0
vertex 47.4 30.9 0
endloop
endfacet
facet normal -0.4 -0.9 0
outer loop
vertex 48.4 33.5 -1.2
vertex 49.1 33.2 -1.2
vertex 49.1 33.2 0
endloop
endfacet
facet normal -0.4 -0.9 0
outer loop
vertex 48.4 33.5 -1.2
vertex 49.1 33.2 0
vertex 48.4 33.5 0
endloop
endfacet
facet normal 1 0.3 0
outer loop
vertex 49.1 33.2 -1.2
vertex 48.7 34.6 -1.2
vertex 48.7 34.6 0
endloop
endfacet
facet normal 1 0.3 0
outer loop
vertex 49.1 33.2 -1.2
vertex 48.7 34.6 0
vertex 49.1 33.2 0
endloop
endfacet
facet normal -0.3 -0.9 0
outer loop
vertex 48.7 34.6 -1.2
vertex 49.6 34.3 -1.2
vertex 49.6 34.3 0
endloop
endfacet
facet normal -0.3 -0.9 0
outer loop
vertex 48.7 34.6 -1.2
vertex 49.6 34.3 0
vertex 48.7 34.6 0
endloop
endfacet
facet normal 1 0.1 0
outer loop
vertex 49.6 34.3 -1.2
vertex 49.5 35.3 -1.2
vertex 49.5 35.3 0
endloop
endfacet
facet normal 1 0.1 0
outer loop
vertex 49.6 34.3 -1.2
vertex 49.5 35.3 0
vertex 49.6 34.3 0
endloop
endfacet
facet normal 0.4 -0.9 0
outer loop
vertex 49.5 35.3 -1.2
vertex 51 36 -1.2
vertex 51 36 0
endloop
endfacet
facet normal 0.4 -0.9 0
outer loop
vertex 49.5 35.3 -1.2
vertex 51 36 0
vertex 49.5 35.3 0
endloop
endfacet
facet normal 1 0.1 0
outer loop
vertex 51 36 -1.2
vertex 50.8 38.6 -1.2
vertex 50.8 38.6 0
endloop
endfacet
facet normal 1 0.1 0
outer loop
vertex 51 36 -1.2
vertex 50.8 38.6 0
vertex 51 36 0
endloop
endfacet
facet normal 0.8 -0.6 0
outer loop
vertex 50.8 38.6 -1.2
vertex 52 40.2 -1.2
vertex 52 40.2 0
endloop
endfacet
facet normal 0.8 -0.6 0
outer loop
vertex 50.8 38.6 -1.2
vertex 52 40.2 0
vertex 50.8 38.6 0
endloop
endfacet
facet normal -0.1 1 0
outer loop
vertex 52 40.2 -1.2
vertex 51.1 40.1 -1.2
vertex 51.1 40.1 0
endloop
endfacet
facet normal -0.1 1 0
outer loop
vertex 52 40.2 -1.2
vertex 51.1 40.1 0
vertex 52 40.2 0
endloop
endfacet
facet normal 0.7 -0.7 0
outer loop
vertex 51.1 40.1 -1.2
vertex 52 41.1 -1.2
vertex 52 41.1 0
endloop
endfacet
facet normal 0.7 -0.7 0
outer loop
vertex 51.1 40.1 -1.2
vertex 52 41.1 0
vertex 51.1 40.1 0
endloop
endfacet
facet normal 1 0.3 0
outer loop
vertex 52 41.1 -1.2
vertex 51.7 42.1 -1.2
vertex 51.7 42.1 0
endloop
endfacet
facet normal 1 0.3 0
outer loop
vertex 52 41.1 -1.2
vertex 51.7 42.1 0
vertex 52 41.1 0
endloop
endfacet
facet normal -0.6 0.8 0
outer loop
vertex 51.7 42.1 -1.2
vertex 51.1 41.6 -1.2
vertex 51.1 41.6 0
endloop
endfacet
facet normal -0.6 0.8 0
outer loop
vertex 51.7 42.1 -1.2
vertex 51.1 41.6 0
vertex 51.7 42.1 0
endloop
endfacet
facet normal 1 0.2 0
outer loop
vertex 51.1 41.6 -1.2
vertex 49.6 48.5 -1.2
vertex 49.6 48.5 0
endloop
endfacet
facet normal 1 0.2 0
outer loop
vertex 51.1 41.6 -1.2
vertex 49.6 48.5 0
vertex 51.1 41.6 0
endloop
endfacet
facet normal 0.8 0.6 0
outer loop
vertex 49.6 48.5 -1.2
vertex 45.9 53.3 -1.2
vertex 45.9 53.3 0
endloop
endfacet
facet normal 0.8 0.6 0
outer loop
vertex 49.6 48.5 -1.2
vertex 45.9 53.3 0
vertex 49.6 48.5 0
endloop
endfacet
facet normal 1 0 0
outer loop
vertex 45.9 53.3 -1.2
vertex 45.6 61.7 -1.2
vertex 45.6 61.7 0
endloop
endfacet
facet normal 1 0 0
outer loop
vertex 45.9 53.3 -1.2
vertex 45.6 61.7 0
vertex 45.9 53.3 0
endloop
endfacet
facet normal -0.5 0.9 0
outer loop
vertex 45.6 61.7 -1.2
vertex 44.1 60.8 -1.2
vertex 44.1 60.8 0
endloop
endfacet
facet normal -0.5 0.9 0
outer loop
vertex 45.6 61.7 -1.2
vertex 44.1 60.8 0
vertex 45.6 61.7 0
endloop
endfacet
facet normal 0.5 0.9 0
outer loop
vertex 44.1 60.8 -1.2
vertex 40.9 62.7 -1.2
vertex 40.9 62.7 0
endloop
endfacet
facet normal 0.5 0.9 0
outer loop
vertex 44.1 60.8 -1.2
vertex 40.9 62.7 0
vertex 44.1 60.8 0
endloop
endfacet
facet normal -1 0.2 0
outer loop
vertex 40.9 62.7 -1.2
vertex 40 58.2 -1.2
vertex 40 58.2 0
endloop
endfacet
facet normal -1 0.2 0
outer loop
vertex 40.9 62.7 -1.2
vertex 40 58.2 0
vertex 40.9 62.7 0
endloop
endfacet
facet normal 0.4 -0.9 0
outer loop
vertex 40 58.2 -1.2
vertex 43.6 59.7 -1.2
vertex 43.6 59.7 0
endloop
endfacet
facet normal 0.4 -0.9 0
outer loop
vertex 40 58.2 -1.2
vertex 43.6 59.7 0
vertex 40 58.2 0
endloop
endfacet
facet normal -0.9 -0.5 0
outer loop
vertex 43.6 59.7 -1.2
vertex 44.2 58.6 -1.2
vertex 44.2 58.6 0
endloop
endfacet
facet normal -0.9 -0.5 0
outer loop
vertex 43.6 59.7 -1.2
vertex 44.2 58.6 0
vertex 43.6 59.7 0
endloop
endfacet
facet normal -0.9 0.3 0
outer loop
vertex 44.2 58.6 -1.2
vertex 43.1 55.4 -1.2
vertex 43.1 55.4 0
endloop
endfacet
facet normal -0.9 0.3 0
outer loop
vertex 44.2 58.6 -1.2
vertex 43.1 55.4 0
vertex 44.2 58.6 0
endloop
endfacet
facet normal 0.6 0.8 0
outer loop
vertex 43.1 55.4 -1.2
vertex 41.1 56.8 -1.2
vertex 41.1 56.8 0
endloop
endfacet
facet normal 0.6 0.8 0
outer loop
vertex 43.1 55.4 -1.2
vertex 41.1 56.8 0
vertex 43.1 55.4 0
endloop
endfacet
facet normal -0.9 0.3 0
outer loop
vertex 41.1 56.8 -1.2
vertex 40.4 54.8 -1.2
vertex 40.4 54.8 0
endloop
endfacet
facet normal -0.9 0.3 0
outer loop
vertex 41.1 56.8 -1.2
vertex 40.4 54.8 0
vertex 41.1 56.8 0
endloop
endfacet
facet normal 0.2 1 0
outer loop
vertex 40.4 54.8 -1.2
vertex 39.6 55 -1.2
vertex 39.6 55 0
endloop
endfacet
facet normal 0.2 1 0
outer loop
vertex 40.4 54.8 -1.2
vertex 39.6 55 0
vertex 40.4 54.8 0
endloop
endfacet
facet normal 1 0.2 0
outer loop
vertex 39.6 55 -1.2
vertex 38.8 58.7 -1.2
vertex 38.8 58.7 0
endloop
endfacet
facet normal 1 0.2 0
outer loop
vertex 39.6 55 -1.2
vertex 38.8 58.7 0
vertex 39.6 55 0
endloop
endfacet
facet normal 0.3 1 0
outer loop
vertex 38.8 58.7 -1.2
vertex 36.3 59.4 -1.2
vertex 36.3 59.4 0
endloop
endfacet
facet normal 0.3 1 0
outer loop
vertex 38.8 58.7 -1.2
vertex 36.3 59.4 0
vertex 38.8 58.7 0
endloop
endfacet
facet normal -0.9 0.4 0
outer loop
vertex 36.3 59.4 -1.2
vertex 35.6 57.9 -1.2
vertex 35.6 57.9 0
endloop
endfacet
facet normal -0.9 0.4 0
outer loop
vertex 36.3 59.4 -1.2
vertex 35.6 57.9 0
vertex 36.3 59.4 0
endloop
endfacet
facet normal -0.6 -0.8 0
outer loop
vertex 35.6 57.9 -1.2
vertex 37 56.8 -1.2
vertex 37 56.8 0
endloop
endfacet
facet normal -0.6 -0.8 0
outer loop
vertex 35.6 57.9 -1.2
vertex 37 56.8 0
vertex 35.6 57.9 0
endloop
endfacet
facet normal -0.9 0.4 0
outer loop
vertex 37 56.8 -1.2
vertex 35.9 54.1 -1.2
vertex 35.9 54.1 0
endloop
endfacet
facet normal -0.9 0.4 0
outer loop
vertex 37 56.8 -1.2
vertex 35.9 54.1 0
vertex 37 56.8 0
endloop
endfacet
facet normal -0.2 1 0
outer loop
vertex 35.9 54.1 -1.2
vertex 34.1 53.8 -1.2
vertex 34.1 53.8 0
endloop
endfacet
facet normal -0.2 1 0
outer loop
vertex 35.9 54.1 -1.2
vertex 34.1 53.8 0
vertex 35.9 54.1 0
endloop
endfacet
facet normal -0.8 0.6 0
outer loop
vertex 34.1 53.8 -1.2
vertex 32.6 51.9 -1.2
vertex 32.6 51.9 0
endloop
endfacet
facet normal -0.8 0.6 0
outer loop
vertex 34.1 53.8 -1.2
vertex 32.6 51.9 0
vertex 34.1 53.8 0
endloop
endfacet
facet normal -0.9 -0.5 0
outer loop
vertex 32.6 51.9 -1.2
vertex 34.1 49.1 -1.2
vertex 34.1 49.1 0
endloop
endfacet
facet normal -0.9 -0.5 0
outer loop
vertex 32.6 51.9 -1.2
vertex 34.1 49.1 0
vertex 32.6 51.9 0
endloop
endfacet
facet normal -1 0.1 0
outer loop
vertex 34.1 49.1 -1.2
vertex 33.8 46.6 -1.2
vertex 33.8 46.6 0
endloop
endfacet
facet normal -1 0.1 0
outer loop
vertex 34.1 49.1 -1.2
vertex 33.8 46.6 0
vertex 34.1 49.1 0
endloop
endfacet
facet normal -0.8 0.5 0
outer loop
vertex 33.8 46.6 -1.2
vertex 32.6 44.7 -1.2
vertex 32.6 44.7 0
endloop
endfacet
facet normal -0.8 0.5 0
outer loop
vertex 33.8 46.6 -1.2
vertex 32.6 44.7 0
vertex 33.8 46.6 0
endloop
endfacet
facet normal 0.3 1 0
outer loop
vertex 32.6 44.7 -1.2
vertex 31.5 45 -1.2
vertex 31.5 45 0
endloop
endfacet
facet normal 0.3 1 0
outer loop
vertex 32.6 44.7 -1.2
vertex 31.5 45 0
vertex 32.6 44.7 0
endloop
endfacet
facet normal -0.9 -0.4 0
outer loop
vertex 31.5 45 -1.2
vertex 32.1 43.5 -1.2
vertex 32.1 43.5 0
endloop
endfacet
facet normal -0.9 -0.4 0
outer loop
vertex 31.5 45 -1.2
vertex 32.1 43.5 0
vertex 31.5 45 0
endloop
endfacet
facet normal 0.3 -0.9 0
outer loop
vertex 32.1 43.5 -1.2
vertex 33.5 44 -1.2
vertex 33.5 44 0
endloop
endfacet
facet normal 0.3 -0.9 0
outer loop
vertex 32.1 43.5 -1.2
vertex 33.5 44 0
vertex 32.1 43.5 0
endloop
endfacet
facet normal -0.8 -0.6 0
outer loop
vertex 33.5 44 -1.2
vertex 34.7 42.2 -1.2
vertex 34.7 42.2 0
endloop
endfacet
facet normal -0.8 -0.6 0
outer loop
vertex 33.5 44 -1.2
vertex 34.7 42.2 0
vertex 33.5 44 0
endloop
endfacet
facet normal -1 0.2 0
outer loop
vertex 34.7 42.2 -1.2
vertex 32.7 32 -1.2
vertex 32.7 32 0
endloop
endfacet
facet normal -1 0.2 0
outer loop
vertex 34.7 42.2 -1.2
vertex 32.7 32 0
vertex 34.7 42.2 0
endloop
endfacet
facet normal -0.9 0.5 0
outer loop
vertex 32.7 32 -1.2
vertex 30.4 27.8 -1.2
vertex 30.4 27.8 0
endloop
endfacet
facet normal -0.9 0.5 0
outer loop
vertex 32.7 32 -1.2
vertex 30.4 27.8 0
vertex 32.7 32 0
endloop
endfacet
facet normal -1 0.1 0
outer loop
vertex 30.4 27.8 -1.2
vertex 29.9 24.4 -1.2
vertex 29.9 24.4 0
endloop
endfacet
facet normal -1 0.1 0
outer loop
vertex 30.4 27.8 -1.2
vertex 29.9 24.4 0
vertex 30.4 27.8 0
endloop
endfacet
facet normal -0.6 0.8 0
outer loop
vertex 29.9 24.4 -1.2
vertex 25.1 20.7 -1.2
vertex 25.1 20.7 0
endloop
endfacet
facet normal -0.6 0.8 0
outer loop
vertex 29.9 24.4 -1.2
vertex 25.1 20.7 0
vertex 29.9 24.4 0
endloop
endfacet
facet normal -0.9 0.5 0
outer loop
vertex 25.1 20.7 -1.2
vertex 22.5 15.6 -1.2
vertex 22.5 15.6 0
endloop
endfacet
facet normal -0.9 0.5 0
outer loop
vertex 25.1 20.7 -1.2
vertex 22.5 15.6 0
vertex 25.1 20.7 0
endloop
endfacet
facet normal -0.6 0.8 0
outer loop
vertex 22.5 15.6 -1.2
vertex 19.9 13.4 -1.2
vertex 19.9 13.4 0
endloop
endfacet
facet normal -0.6 0.8 0
outer loop
vertex 22.5 15.6 -1.2
vertex 19.9 13.4 0
vertex 22.5 15.6 0
endloop
endfacet
facet normal -0.4 0.9 0
outer loop
vertex 19.9 13.4 -1.2
vertex 12.9 10.5 -1.2
vertex 12.9 10.5 0
endloop
endfacet
facet normal -0.4 0.9 0
outer loop
vertex 19.9 13.4 -1.2
vertex 12.9 10.5 0
vertex 19.9 13.4 0
endloop
endfacet
facet normal -0.8 0.5 0
outer loop
vertex 12.9 10.5 -1.2
vertex 11.6 8.5 -1.2
vertex 11.6 8.5 0
endloop
endfacet
facet normal -0.8 0.5 0
outer loop
vertex 12.9 10.5 -1.2
vertex 11.6 8.5 0
vertex 12.9 10.5 0
endloop
endfacet
facet normal 0.3 1 0
outer loop
vertex 11.6 8.5 -1.2
vertex 8.9 9.3 -1.2
vertex 8.9 9.3 0
endloop
endfacet
facet normal 0.3 1 0
outer loop
vertex 11.6 8.5 -1.2
vertex 8.9 9.3 0
vertex 11.6 8.5 0
endloop
endfacet
facet normal 1 -0.1 0
outer loop
vertex 8.9 9.3 -1.2
vertex 9.3 12.3 -1.2
vertex 9.3 12.3 0
endloop
endfacet
facet normal 1 -0.1 0
outer loop
vertex 8.9 9.3 -1.2
vertex 9.3 12.3 0
vertex 8.9 9.3 0
endloop
endfacet
facet normal -0.2 1 0
outer loop
vertex 9.3 12.3 -1.2
vertex 7.6 12 -1.2
vertex 7.6 12 0
endloop
endfacet
facet normal -0.2 1 0
outer loop
vertex 9.3 12.3 -1.2
vertex 7.6 12 0
vertex 9.3 12.3 0
endloop
endfacet
facet normal 0.9 -0.4 0
outer loop
vertex 7.6 12 -1.2
vertex 8.2 13.6 -1.2
vertex 8.2 13.6 0
endloop
endfacet
facet normal 0.9 -0.4 0
outer loop
vertex 7.6 12 -1.2
vertex 8.2 13.6 0
vertex 7.6 12 0
endloop
endfacet
facet normal 0.4 -0.9 0
outer loop
vertex 8.2 13.6 -1.2
vertex 11.1 14.7 -1.2
vertex 11.1 14.7 0
endloop
endfacet
facet normal 0.4 -0.9 0
outer loop
vertex 8.2 13.6 -1.2
vertex 11.1 14.7 0
vertex 8.2 13.6 0
endloop
endfacet
facet normal 1 -0.3 0
outer loop
vertex 11.1 14.7 -1.2
vertex 11.8 17 -1.2
vertex 11.8 17 0
endloop
endfacet
facet normal 1 -0.3 0
outer loop
vertex 11.1 14.7 -1.2
vertex 11.8 17 0
vertex 11.1 14.7 0
endloop
endfacet
facet normal -0.3 0.9 0
outer loop
vertex 11.8 17 -1.2
vertex 6.6 15.1 -1.2
vertex 6.6 15.1 0
endloop
endfacet
facet normal -0.3 0.9 0
outer loop
vertex 11.8 17 -1.2
vertex 6.6 15.1 0
vertex 11.8 17 0
endloop
endfacet
facet normal -1 0.1 0
outer loop
vertex 6.6 15.1 -1.2
vertex 6.1 8.1 -1.2
vertex 6.1 8.1 0
endloop
endfacet
facet normal -1 0.1 0
outer loop
vertex 6.6 15.1 -1.2
vertex 6.1 8.1 0
vertex 6.6 15.1 0
endloop
endfacet
facet normal -0.8 0.6 0
outer loop
vertex 6.1 8.1 -1.2
vertex -0.3 0 -1.2
vertex -0.3 0 0
endloop
endfacet
facet normal -0.8 0.6 0
outer loop
vertex 6.1 8.1 -1.2
vertex -0.3 0 0
vertex 6.1 8.1 0
endloop
endfacet
facet normal -1 -0.2 0
outer loop
vertex -0.3 0 -1.2
vertex 0.6 -3.8 -1.2
vertex 0.6 -3.8 0
endloop
endfacet
facet normal -1 -0.2 0
outer loop
vertex -0.3 0 -1.2
vertex 0.6 -3.8 0
vertex -0.3 0 0
endloop
endfacet
facet normal 0.9 0.3 0
outer loop
vertex 0.6 -3.8 -1.2
vertex 0.2 -2.6 -1.2
vertex 0.2 -2.6 0
endloop
endfacet
facet normal 0.9 0.3 0
outer loop
vertex 0.6 -3.8 -1.2
vertex 0.2 -2.6 0
vertex 0.6 -3.8 0
endloop
endfacet
facet normal -1 0.3 0
outer loop
vertex 0.2 -2.6 -1.2
vertex -0.2 -4.1 -1.2
vertex -0.2 -4.1 0
endloop
endfacet
facet normal -1 0.3 0
outer loop
vertex 0.2 -2.6 -1.2
vertex -0.2 -4.1 0
vertex 0.2 -2.6 0
endloop
endfacet
facet normal 0.1 1 0
outer loop
vertex -0.2 -4.1 -1.2
vertex -1.7 -4 -1.2
vertex -1.7 -4 0
endloop
endfacet
facet normal 0.1 1 0
outer loop
vertex -0.2 -4.1 -1.2
vertex -1.7 -4 0
vertex -0.2 -4.1 0
endloop
endfacet
facet normal -1 -0.2 0
outer loop
vertex -1.7 -4 -1.2
vertex -1.5 -5.2 -1.2
vertex -1.5 -5.2 0
endloop
endfacet
facet normal -1 -0.2 0
outer loop
vertex -1.7 -4 -1.2
vertex -1.5 -5.2 0
vertex -1.7 -4 0
endloop
endfacet
facet normal -0.1 1 0
outer loop
vertex -1.5 -5.2 -1.2
vertex -4.3 -5.6 -1.2
vertex -4.3 -5.6 0
endloop
endfacet
facet normal -0.1 1 0
outer loop
vertex -1.5 -5.2 -1.2
vertex -4.3 -5.6 0
vertex -1.5 -5.2 0
endloop
endfacet
facet normal 0.9 0.4 0
outer loop
vertex -4.3 -5.6 -1.2
vertex -4.8 -4.4 -1.2
vertex -4.8 -4.4 0
endloop
endfacet
facet normal 0.9 0.4 0
outer loop
vertex -4.3 -5.6 -1.2
vertex -4.8 -4.4 0
vertex -4.3 -5.6 0
endloop
endfacet
facet normal -0.8 0.6 0
outer loop
vertex -4.8 -4.4 -1.2
vertex -6.2 -6.1 -1.2
vertex -6.2 -6.1 0
endloop
endfacet
facet normal -0.8 0.6 0
outer loop
vertex -4.8 -4.4 -1.2
vertex -6.2 -6.1 0
vertex -4.8 -4.4 0
endloop
endfacet
facet normal 0.9 0.4 0
outer loop
vertex -6.2 -6.1 -1.2
vertex -6.8 -4.5 -1.2
vertex -6.8 -4.5 0
endloop
endfacet
facet normal 0.9 0.4 0
outer loop
vertex -6.2 -6.1 -1.2
vertex -6.8 -4.5 0
vertex -6.2 -6.1 0
endloop
endfacet
facet normal -0.6 0.8 0
outer loop
vertex -6.8 -4.5 -1.2
vertex -7.4 -5 -1.2
vertex -7.4 -5 0
endloop
endfacet
facet normal -0.6 0.8 0
outer loop
vertex -6.8 -4.5 -1.2
vertex -7.4 -5 0
vertex -6.8 -4.5 0
endloop
endfacet
facet normal 0.8 -0.6 0
outer loop
vertex -7.4 -5 -1.2
vertex -6.3 -3.6 -1.2
vertex -6.3 -3.6 0
endloop
endfacet
facet normal 0.8 -0.6 0
outer loop
vertex -7.4 -5 -1.2
vertex -6.3 -3.6 0
vertex -7.4 -5 0
endloop
endfacet
facet normal 0.8 0.5 0
outer loop
vertex -6.3 -3.6 -1.2
vertex -7 -2.5 -1.2
vertex -7 -2.5 0
endloop
endfacet
facet normal 0.8 0.5 0
outer loop
vertex -6.3 -3.6 -1.2
vertex -7 -2.5 0
vertex -6.3 -3.6 0
endloop
endfacet
facet normal -0.5 0.9 0
outer loop
vertex -7 -2.5 -1.2
vertex -9.7 -3.9 -1.2
vertex -9.7 -3.9 0
endloop
endfacet
facet normal -0.5 0.9 0
outer loop
vertex -7 -2.5 -1.2
vertex -9.7 -3.9 0
vertex -7 -2.5 0
endloop
endfacet
facet normal 0.1 1 0
outer loop
vertex -9.7 -3.9 -1.2
vertex -13.2 -3.6 -1.2
vertex -13.2 -3.6 0
endloop
endfacet
facet normal 0.1 1 0
outer loop
vertex -9.7 -3.9 -1.2
vertex -13.2 -3.6 0
vertex -9.7 -3.9 0
endloop
endfacet
facet normal -0.2 1 0
outer loop
vertex -13.2 -3.6 -1.2
vertex -23.5 -5.8 -1.2
vertex -23.5 -5.8 0
endloop
endfacet
facet normal -0.2 1 0
outer loop
vertex -13.2 -3.6 -1.2
vertex -23.5 -5.8 0
vertex -13.2 -3.6 0
endloop
endfacet
facet normal 0.4 0.9 0
outer loop
vertex -23.5 -5.8 -1.2
vertex -24.8 -5.3 -1.2
vertex -24.8 -5.3 0
endloop
endfacet
facet normal 0.4 0.9 0
outer loop
vertex -23.5 -5.8 -1.2
vertex -24.8 -5.3 0
vertex -23.5 -5.8 0
endloop
endfacet
facet normal 0.8 -0.6 0
outer loop
vertex -24.8 -5.3 -1.2
vertex -24.2 -4.5 -1.2
vertex -24.2 -4.5 0
endloop
endfacet
facet normal 0.8 -0.6 0
outer loop
vertex -24.8 -5.3 -1.2
vertex -24.2 -4.5 0
vertex -24.8 -5.3 0
endloop
endfacet
facet normal 0.2 1 0
outer loop
vertex -24.2 -4.5 -1.2
vertex -26.3 -4 -1.2
vertex -26.3 -4 0
endloop
endfacet
facet normal 0.2 1 0
outer loop
vertex -24.2 -4.5 -1.2
vertex -26.3 -4 0
vertex -24.2 -4.5 0
endloop
endfacet
facet normal -0.4 0.9 0
outer loop
vertex -26.3 -4 -1.2
vertex -30.5 -5.7 -1.2
vertex -30.5 -5.7 0
endloop
endfacet
facet normal -0.4 0.9 0
outer loop
vertex -26.3 -4 -1.2
vertex -30.5 -5.7 0
vertex -26.3 -4 0
endloop
endfacet
facet normal -1 0 0
outer loop
vertex -30.5 -5.7 -1.2
vertex -30.5 -7.3 -1.2
vertex -30.5 -7.3 0
endloop
endfacet
facet normal -1 0 0
outer loop
vertex -30.5 -5.7 -1.2
vertex -30.5 -7.3 0
vertex -30.5 -5.7 0
endloop
endfacet
facet normal -0.6 0.8 0
outer loop
vertex -30.5 -7.3 -1.2
vertex -37.9 -13.5 -1.2
vertex -37.9 -13.5 0
endloop
endfacet
facet normal -0.6 0.8 0
outer loop
vertex -30.5 -7.3 -1.2
vertex -37.9 -13.5 0
vertex -30.5 -7.3 0
endloop
endfacet
facet normal -0.2 1 0
outer loop
vertex -37.9 -13.5 -1.2
vertex -40.3 -14 -1.2
vertex -40.3 -14 0
endloop
endfacet
facet normal -0.2 1 0
outer loop
vertex -37.9 -13.5 -1.2
vertex -40.3 -14 0
vertex -37.9 -13.5 0
endloop
endfacet
facet normal -0.8 0.6 0
outer loop
vertex -40.3 -14 -1.2
vertex -42.1 -16.5 -1.2
vertex -42.1 -16.5 0
endloop
endfacet
facet normal -0.8 0.6 0
outer loop
vertex -40.3 -14 -1.2
vertex -42.1 -16.5 0
vertex -40.3 -14 0
endloop
endfacet
facet normal -0.3 1 0
outer loop
vertex -42.1 -16.5 -1.2
vertex -44.3 -17.1 -1.2
vertex -44.3 -17.1 0
endloop
endfacet
facet normal -0.3 1 0
outer loop
vertex -42.1 -16.5 -1.2
vertex -44.3 -17.1 0
vertex -42.1 -16.5 0
endloop
endfacet
facet normal 0.4 0.9 0
outer loop
vertex -44.3 -17.1 -1.2
vertex -46.1 -16.2 -1.2
vertex -46.1 -16.2 0
endloop
endfacet
facet normal 0.4 0.9 0
outer loop
vertex -44.3 -17.1 -1.2
vertex -46.1 -16.2 0
vertex -44.3 -17.1 0
endloop
endfacet
facet normal -1 0.2 0
outer loop
vertex -46.1 -16.2 -1.2
vertex -47.2 -21.7 -1.2
vertex -47.2 -21.7 0
endloop
endfacet
facet normal -1 0.2 0
outer loop
vertex -46.1 -16.2 -1.2
vertex -47.2 -21.7 0
vertex -46.1 -16.2 0
endloop
endfacet
facet normal 0.6 -0.8 0
outer loop
vertex -47.2 -21.7 -1.2
vertex -45.7 -20.6 -1.2
vertex -45.7 -20.6 0
endloop
endfacet
facet normal 0.6 -0.8 0
outer loop
vertex -47.2 -21.7 -1.2
vertex -45.7 -20.6 0
vertex -47.2 -21.7 0
endloop
endfacet
facet normal -0.6 -0.8 0
outer loop
vertex -45.7 -20.6 -1.2
vertex -43.7 -22 -1.2
vertex -43.7 -22 0
endloop
endfacet
facet normal -0.6 -0.8 0
outer loop
vertex -45.7 -20.6 -1.2
vertex -43.7 -22 0
vertex -45.7 -20.6 0
endloop
endfacet
facet normal 0.7 -0.7 0
outer loop
vertex -43.7 -22 -1.2
vertex -42.5 -20.8 -1.2
vertex -42.5 -20.8 0
endloop
endfacet
facet normal 0.7 -0.7 0
outer loop
vertex -43.7 -22 -1.2
vertex -42.5 -20.8 0
vertex -43.7 -22 0
endloop
endfacet
facet normal 0 -1 0
outer loop
vertex -42.5 -20.8 -1.2
vertex -39.2 -20.8 -1.2
vertex -39.2 -20.8 0
endloop
endfacet
facet normal 0 -1 0
outer loop
vertex -42.5 -20.8 -1.2
vertex -39.2 -20.8 0
vertex -42.5 -20.8 0
endloop
endfacet
facet normal -0.6 -0.8 0
outer loop
vertex -39.2 -20.8 -1.2
vertex -35.9 -23.1 -1.2
vertex -35.9 -23.1 0
endloop
endfacet
facet normal -0.6 -0.8 0
outer loop
vertex -39.2 -20.8 -1.2
vertex -35.9 -23.1 0
vertex -39.2 -20.8 0
endloop
endfacet
facet normal -0.8 0.6 0
outer loop
vertex -35.9 -23.1 -1.2
vertex -36.5 -24 -1.2
vertex -36.5 -24 0
endloop
endfacet
facet normal -0.8 0.6 0
outer loop
vertex -35.9 -23.1 -1.2
vertex -36.5 -24 0
vertex -35.9 -23.1 0
endloop
endfacet
facet normal 0.5 -0.8 0
outer loop
vertex -36.5 -24 -1.2
vertex -35.4 -23.3 -1.2
vertex -35.4 -23.3 0
endloop
endfacet
facet normal 0.5 -0.8 0
outer loop
vertex -36.5 -24 -1.2
vertex -35.4 -23.3 0
vertex -36.5 -24 0
endloop
endfacet
facet normal 1 -0.2 0
outer loop
vertex -35.4 -23.3 -1.2
vertex -34.7 -18.9 -1.2
vertex -34.7 -18.9 0
endloop
endfacet
facet normal 1 -0.2 0
outer loop
vertex -35.4 -23.3 -1.2
vertex -34.7 -18.9 0
vertex -35.4 -23.3 0
endloop
endfacet
facet normal 0.7 -0.7 0
outer loop
vertex -34.7 -18.9 -1.2
vertex -33.5 -17.7 -1.2
vertex -33.5 -17.7 0
endloop
endfacet
facet normal 0.7 -0.7 0
outer loop
vertex -34.7 -18.9 -1.2
vertex -33.5 -17.7 0
vertex -34.7 -18.9 0
endloop
endfacet
facet normal -0.1 -1 0
outer loop
vertex -33.5 -17.7 -1.2
vertex -32 -17.8 -1.2
vertex -32 -17.8 0
endloop
endfacet
facet normal -0.1 -1 0
outer loop
vertex -33.5 -17.7 -1.2
vertex -32 -17.8 0
vertex -33.5 -17.7 0
endloop
endfacet
facet normal -1 -0.2 0
outer loop
vertex -32 -17.8 -1.2
vertex -31.6 -19.5 -1.2
vertex -31.6 -19.5 0
endloop
endfacet
facet normal -1 -0.2 0
outer loop
vertex -32 -17.8 -1.2
vertex -31.6 -19.5 0
vertex -32 -17.8 0
endloop
endfacet
facet normal 0.4 -0.9 0
outer loop
vertex -31.6 -19.5 -1.2
vertex -26.7 -17.5 -1.2
vertex -26.7 -17.5 0
endloop
endfacet
facet normal 0.4 -0.9 0
outer loop
vertex -31.6 -19.5 -1.2
vertex -26.7 -17.5 0
vertex -31.6 -19.5 0
endloop
endfacet
facet normal -1 0 0
outer loop
vertex -26.7 -17.5 -1.2
vertex -26.7 -19 -1.2
vertex -26.7 -19 0
endloop
endfacet
facet normal -1 0 0
outer loop
vertex -26.7 -17.5 -1.2
vertex -26.7 -19 0
vertex -26.7 -17.5 0
endloop
endfacet
facet normal 0.8 -0.6 0
outer loop
vertex -26.7 -19 -1.2
vertex -25.3 -17.1 -1.2
vertex -25.3 -17.1 0
endloop
endfacet
facet normal 0.8 -0.6 0
outer loop
vertex -26.7 -19 -1.2
vertex -25.3 -17.1 0
vertex -26.7 -19 0
endloop
endfacet
facet normal -1 -0.2 0
outer loop
vertex -25.3 -17.1 -1.2
vertex -25 -18.3 -1.2
vertex -25 -18.3 0
endloop
endfacet
facet normal -1 -0.2 0
outer loop
vertex -25.3 -17.1 -1.2
vertex -25 -18.3 0
vertex -25.3 -17.1 0
endloop
endfacet
facet normal 0.6 -0.8 0
outer loop
vertex -25 -18.3 -1.2
vertex -23.7 -17.2 -1.2
vertex -23.7 -17.2 0
endloop
endfacet
facet normal 0.6 -0.8 0
outer loop
vertex -25 -18.3 -1.2
vertex -23.7 -17.2 0
vertex -25 -18.3 0
endloop
endfacet
facet normal 0.4 -0.9 0
outer loop
vertex -23.7 -17.2 -1.2
vertex -20.8 -16.1 -1.2
vertex -20.8 -16.1 0
endloop
endfacet
facet normal 0.4 -0.9 0
outer loop
vertex -23.7 -17.2 -1.2
vertex -20.8 -16.1 0
vertex -23.7 -17.2 0
endloop
endfacet
facet normal -0.7 0.1 0.7
outer loop
vertex 32.5 74 1
vertex 31.8 74.8 0
vertex 31 70.8 0
endloop
endfacet
facet normal -0.3 0.4 0.9
outer loop
vertex 35.4 82.3 0
vertex 36.5 81.5 0.7
vertex 36.3 82.9 0
endloop
endfacet
facet normal 0 0 1
outer loop
vertex 71.2 80.4 0
vertex 71.6 81.8 0
vertex 67.8 80.9 0
endloop
endfacet
facet normal -0.1 -0.3 0.9
outer loop
vertex 34.5 63 0.7
vertex 33.7 61.3 0
vertex 35.1 60.8 0
endloop
endfacet
facet normal -0.4 -0.2 0.9
outer loop
vertex 34.5 63 0.7
vertex 33.1 62.8 0
vertex 33.7 61.3 0
endloop
endfacet
facet normal 0.2 -0.3 0.9
outer loop
vertex 36.9 62.4 0
vertex 34.5 63 0.7
vertex 35.1 60.8 0
endloop
endfacet
facet normal -0.5 0.1 0.9
outer loop
vertex 34.5 63 0.7
vertex 34.3 67.3 0
vertex 33.1 62.8 0
endloop
endfacet
facet normal 0 0.2 1
outer loop
vertex 34.3 67.3 0
vertex 34.5 63 0.7
vertex 36 65.5 0.4
endloop
endfacet
facet normal 0 0 1
outer loop
vertex 44.2 106.3 0
vertex 43.8 103.7 0
vertex 46.5 107.4 0
endloop
endfacet
facet normal -0.7 -0.3 0.7
outer loop
vertex 36.9 78.7 0
vertex 36.5 81.5 0.7
vertex 35.4 82.3 0
endloop
endfacet
facet normal 0.3 0.5 0.8
outer loop
vertex 36.5 81.5 0.7
vertex 39 81 0
vertex 36.3 82.9 0
endloop
endfacet
facet normal 0.3 -0.2 0.9
outer loop
vertex 44.5 74.3 0
vertex 43 77.5 1.1
vertex 41.5 74 0.9
endloop
endfacet
facet normal 0.3 -0.2 0.9
outer loop
vertex 43 77.5 1.1
vertex 44.5 74.3 0
vertex 45 76.5 0.2
endloop
endfacet
facet normal 0 -0.1 1
outer loop
vertex 71.6 81.8 0
vertex 66 83.5 0.4
vertex 67.8 80.9 0
endloop
endfacet
facet normal 0 0 1
outer loop
vertex 43.8 103.7 0
vertex 49.5 103 0.1
vertex 46.5 107.4 0
endloop
endfacet
facet normal 0 0 1
outer loop
vertex 46 97.1 0
vertex 49.5 103 0.1
vertex 43.8 103.7 0
endloop
endfacet
facet normal 0.3 -0.3 0.9
outer loop
vertex 41 71.1 0
vertex 44.5 74.3 0
vertex 41.5 74 0.9
endloop
endfacet
facet normal -0.2 -0.3 0.9
outer loop
vertex 54.5 73.5 0.7
vertex 53.5 75 0.9
vertex 53 73 0.2
endloop
endfacet
facet normal 0 -0.1 1
outer loop
vertex 44.5 74.3 0
vertex 47.7 74.9 0
vertex 45 76.5 0.2
endloop
endfacet
facet normal -0.4 0.1 0.9
outer loop
vertex 53 79 0.9
vertex 54.5 79.5 1.5
vertex 54 82 0.9
endloop
endfacet
facet normal -0.2 -0.3 0.9
outer loop
vertex 55.5 71.5 0.1
vertex 54.5 73.5 0.7
vertex 53 73 0.2
endloop
endfacet
facet normal 0.2 0.1 1
outer loop
vertex 37.5 77.5 0.7
vertex 39 76.5 0.6
vertex 39 78 0.5
endloop
endfacet
facet normal 0 0.5 0.9
outer loop
vertex 36.9 78.7 0
vertex 37.5 77.5 0.7
vertex 39 78 0.5
endloop
endfacet
facet normal -0.1 -0.3 1
outer loop
vertex 36.9 78.7 0
vertex 38 80 0.5
vertex 36.5 81.5 0.7
endloop
endfacet
facet normal 0.3 0.2 0.9
outer loop
vertex 38 80 0.5
vertex 39 81 0
vertex 36.5 81.5 0.7
endloop
endfacet
facet normal 0.4 0.1 0.9
outer loop
vertex 44.5 79.5 0.1
vertex 43 77.5 1.1
vertex 45 76.5 0.2
endloop
endfacet
facet normal -0.2 -0.1 1
outer loop
vertex 41.5 77.5 1.2
vertex 39 76.5 0.6
vertex 41.5 74 0.9
endloop
endfacet
facet normal 0.1 -0.1 1
outer loop
vertex 43 77.5 1.1
vertex 41.5 77.5 1.2
vertex 41.5 74 0.9
endloop
endfacet
facet normal -0.3 0.1 1
outer loop
vertex 39 76.5 0.6
vertex 41.5 77.5 1.2
vertex 39 78 0.5
endloop
endfacet
facet normal -0.1 -0.1 1
outer loop
vertex 46 84.5 0.6
vertex 44 85.5 0.4
vertex 43.8 82.2 0
endloop
endfacet
facet normal -0.3 0 1
outer loop
vertex 48.5 95 0.8
vertex 46 97.1 0
vertex 45.3 89.7 0
endloop
endfacet
facet normal 0.1 0 1
outer loop
vertex 56.5 93 0.4
vertex 61.8 92.8 0
vertex 62.1 93.7 0
endloop
endfacet
facet normal 0.1 0.1 1
outer loop
vertex 55.4 97.6 0
vertex 56.5 93 0.4
vertex 62.1 93.7 0
endloop
endfacet
facet normal 0.1 0.1 1
outer loop
vertex 61.8 92.8 0
vertex 56.5 93 0.4
vertex 60.5 89 0.6
endloop
endfacet
facet normal 0.4 -0.1 0.9
outer loop
vertex 72 87.5 0.1
vertex 72.9 90.1 0
vertex 70.5 89 0.9
endloop
endfacet
facet normal 0.1 0 1
outer loop
vertex 72.9 90.1 0
vertex 72 87.5 0.1
vertex 75 85.1 0
endloop
endfacet
facet normal 0.3 0 1
outer loop
vertex 34.5 63 0.7
vertex 37 64.1 0
vertex 36 65.5 0.4
endloop
endfacet
facet normal 0.3 0 1
outer loop
vertex 36.9 62.4 0
vertex 37 64.1 0
vertex 34.5 63 0.7
endloop
endfacet
facet normal 0.1 -0.3 0.9
outer loop
vertex 33 72 0.2
vertex 32.5 74 1
vertex 31 70.8 0
endloop
endfacet
facet normal -0.5 -0.4 0.8
outer loop
vertex 34.3 67.3 0
vertex 33.5 69.5 0.7
vertex 31 70.8 0
endloop
endfacet
facet normal -0.2 0.2 1
outer loop
vertex 33.5 69.5 0.7
vertex 33 72 0.2
vertex 31 70.8 0
endloop
endfacet
facet normal 0.2 0.3 0.9
outer loop
vertex 33 72 0.2
vertex 33.5 69.5 0.7
vertex 35.4 70.4 0
endloop
endfacet
facet normal 0.2 -0.2 1
outer loop
vertex 37 64.1 0
vertex 38.7 65.8 0
vertex 36 65.5 0.4
endloop
endfacet
facet normal -0.1 -0.1 1
outer loop
vertex 52 75 0.3
vertex 47.7 74.9 0
vertex 53 73 0.2
endloop
endfacet
facet normal -0.1 0 1
outer loop
vertex 47.7 74.9 0
vertex 52 75 0.3
vertex 52 76 0.4
endloop
endfacet
facet normal -0.3 -0.2 0.9
outer loop
vertex 53.5 75 0.9
vertex 52 75 0.3
vertex 53 73 0.2
endloop
endfacet
facet normal -0.3 0 0.9
outer loop
vertex 52 75 0.3
vertex 53.5 75 0.9
vertex 52 76 0.4
endloop
endfacet
facet normal -0.1 0.1 1
outer loop
vertex 47.5 86.5 0.1
vertex 49 84 0.7
vertex 51 86 0.7
endloop
endfacet
facet normal 0.7 -0.1 0.7
outer loop
vertex 60.5 72.7 0
vertex 59.5 71 0.7
vertex 59.9 68.3 0
endloop
endfacet
facet normal -0.2 -0.3 0.9
outer loop
vertex 59.5 71 0.7
vertex 55.5 71.5 0.1
vertex 59.9 68.3 0
endloop
endfacet
facet normal 0.4 0.2 0.9
outer loop
vertex 57.5 77 0.4
vertex 56 75 1.6
vertex 60.5 72.7 0
endloop
endfacet
facet normal -0.2 -0.3 0.9
outer loop
vertex 55.5 71.5 0.1
vertex 56 75 1.6
vertex 54.5 73.5 0.7
endloop
endfacet
facet normal -0.3 -0.3 0.9
outer loop
vertex 56 75 1.6
vertex 53.5 75 0.9
vertex 54.5 73.5 0.7
endloop
endfacet
facet normal 0.4 0.2 0.9
outer loop
vertex 56 75 1.6
vertex 59.5 71 0.7
vertex 60.5 72.7 0
endloop
endfacet
facet normal -0.2 -0.3 0.9
outer loop
vertex 59.5 71 0.7
vertex 56 75 1.6
vertex 55.5 71.5 0.1
endloop
endfacet
facet normal 0 0 1
outer loop
vertex 64.4 78.9 0
vertex 60.5 79.5 0.1
vertex 60.5 72.7 0
endloop
endfacet
facet normal 0.1 0 1
outer loop
vertex 60.5 79.5 0.1
vertex 57.5 77 0.4
vertex 60.5 72.7 0
endloop
endfacet
facet normal -0.4 0.5 0.7
outer loop
vertex 34.3 76.6 0
vertex 31.8 74.8 0
vertex 32.5 74 1
endloop
endfacet
facet normal 0.2 0.3 0.9
outer loop
vertex 38 80 0.5
vertex 39 79.5 0.5
vertex 39 81 0
endloop
endfacet
facet normal -0.1 0.3 1
outer loop
vertex 39 79.5 0.5
vertex 40.7 81.5 0
vertex 39 81 0
endloop
endfacet
facet normal -0.2 0 1
outer loop
vertex 39 79.5 0.5
vertex 36.9 78.7 0
vertex 39 78 0.5
endloop
endfacet
facet normal -0.1 -0.3 0.9
outer loop
vertex 39 79.5 0.5
vertex 38 80 0.5
vertex 36.9 78.7 0
endloop
endfacet
facet normal 0.3 0.3 0.9
outer loop
vertex 44.5 79.5 0.1
vertex 42.5 79.5 0.7
vertex 43 77.5 1.1
endloop
endfacet
facet normal 0.1 0.2 1
outer loop
vertex 42.5 79.5 0.7
vertex 41.5 77.5 1.2
vertex 43 77.5 1.1
endloop
endfacet
facet normal 0.4 -0.3 0.8
outer loop
vertex 55.5 84.5 1.2
vertex 54 84 1.7
vertex 54 82 0.9
endloop
endfacet
facet normal -0.1 0.2 1
outer loop
vertex 52 89 0.3
vertex 47.5 86.5 0.1
vertex 51 86 0.7
endloop
endfacet
facet normal -0.2 0.5 0.9
outer loop
vertex 55 89 1
vertex 52 89 0.3
vertex 54.5 88 1.4
endloop
endfacet
facet normal -0.3 -0.1 0.9
outer loop
vertex 51 91.5 0.3
vertex 52 89 0.3
vertex 55 90.5 1.4
endloop
endfacet
facet normal -0.2 -0.3 0.9
outer loop
vertex 52 89 0.3
vertex 55 89 1
vertex 55 90.5 1.4
endloop
endfacet
facet normal -0.6 0.5 0.6
outer loop
vertex 43 87 0
vertex 44 87 1.1
vertex 45.3 89.7 0
endloop
endfacet
facet normal -0.1 0.2 1
outer loop
vertex 62 90.5 0.5
vertex 61.8 92.8 0
vertex 60.5 89 0.6
endloop
endfacet
facet normal 0.2 0 1
outer loop
vertex 63 89 0.2
vertex 62 90.5 0.5
vertex 60.5 89 0.6
endloop
endfacet
facet normal -0.1 0.4 0.9
outer loop
vertex 46 97.1 0
vertex 48.5 96.5 0.7
vertex 50 97.5 0.4
endloop
endfacet
facet normal -0.2 0.1 1
outer loop
vertex 48.5 95 0.8
vertex 48.5 96.5 0.7
vertex 46 97.1 0
endloop
endfacet
facet normal -0.1 -0.1 1
outer loop
vertex 49 92 0.6
vertex 48.5 95 0.8
vertex 45.3 89.7 0
endloop
endfacet
facet normal -0.1 -0.1 1
outer loop
vertex 47.5 86.5 0.1
vertex 49 92 0.6
vertex 45.3 89.7 0
endloop
endfacet
facet normal 0.2 0 1
outer loop
vertex 51.5 94 0.2
vertex 49 92 0.6
vertex 51 91.5 0.3
endloop
endfacet
facet normal 0.2 0 1
outer loop
vertex 49 92 0.6
vertex 51.5 94 0.2
vertex 48.5 95 0.8
endloop
endfacet
facet normal 0.2 0.1 1
outer loop
vertex 49 92 0.6
vertex 52 89 0.3
vertex 51 91.5 0.3
endloop
endfacet
facet normal 0 -0.1 1
outer loop
vertex 52 89 0.3
vertex 49 92 0.6
vertex 47.5 86.5 0.1
endloop
endfacet
facet normal 0.5 0.5 0.7
outer loop
vertex 50.5 101.5 0.5
vertex 55.4 97.6 0
vertex 49.5 103 0.1
endloop
endfacet
facet normal 0 -0.1 1
outer loop
vertex 50.5 101.5 0.5
vertex 51 99.5 0.3
vertex 55.4 97.6 0
endloop
endfacet
facet normal -0.2 0.1 1
outer loop
vertex 50.5 101.5 0.5
vertex 49.5 103 0.1
vertex 46 97.1 0
endloop
endfacet
facet normal -0.1 0 1
outer loop
vertex 50.5 101.5 0.5
vertex 46 97.1 0
vertex 50 97.5 0.4
endloop
endfacet
facet normal 0.2 0 1
outer loop
vertex 51 99.5 0.3
vertex 50.5 101.5 0.5
vertex 50 97.5 0.4
endloop
endfacet
facet normal 0.2 0.3 0.9
outer loop
vertex 51 99.5 0.3
vertex 51.5 97.5 0.9
vertex 55.4 97.6 0
endloop
endfacet
facet normal 0.4 0.2 0.9
outer loop
vertex 54.5 95.5 0.7
vertex 56.5 93 0.4
vertex 55.4 97.6 0
endloop
endfacet
facet normal 0.2 0.2 0.9
outer loop
vertex 51.5 97.5 0.9
vertex 54.5 95.5 0.7
vertex 55.4 97.6 0
endloop
endfacet
facet normal -0.5 0.4 0.8
outer loop
vertex 71.5 91 0.8
vertex 72.5 92.5 0.8
vertex 70.5 91.5 0
endloop
endfacet
facet normal 0.4 -0.2 0.9
outer loop
vertex 71.5 91 0.8
vertex 72.9 90.1 0
vertex 72.5 92.5 0.8
endloop
endfacet
facet normal -0.5 0.3 0.8
outer loop
vertex 71.5 91 0.8
vertex 70.5 91.5 0
vertex 70.5 89 0.9
endloop
endfacet
facet normal 0.4 -0.2 0.9
outer loop
vertex 72.9 90.1 0
vertex 71.5 91 0.8
vertex 70.5 89 0.9
endloop
endfacet
facet normal 0 0 1
outer loop
vertex 76.1 85.1 0
vertex 72.9 90.1 0
vertex 75 85.1 0
endloop
endfacet
facet normal 0 0 1
outer loop
vertex 74.2 83 0
vertex 72 87.5 0.1
vertex 71.6 81.8 0
endloop
endfacet
facet normal 0 0 1
outer loop
vertex 72 87.5 0.1
vertex 74.2 83 0
vertex 75 85.1 0
endloop
endfacet
facet normal 0 0 1
outer loop
vertex 74.2 83 0
vertex 76.1 85.1 0
vertex 75 85.1 0
endloop
endfacet
facet normal 0 0 1
outer loop
vertex 76.1 85.1 0
vertex 74.2 83 0
vertex 77.3 83.7 0
endloop
endfacet
facet normal -0.3 -0.4 0.9
outer loop
vertex 35 68.5 0.7
vertex 33.5 69.5 0.7
vertex 34.3 67.3 0
endloop
endfacet
facet normal 0.2 0.3 0.9
outer loop
vertex 33.5 69.5 0.7
vertex 35 68.5 0.7
vertex 35.4 70.4 0
endloop
endfacet
facet normal 0.2 0.3 0.9
outer loop
vertex 35 68.5 0.7
vertex 37.6 68.8 0
vertex 35.4 70.4 0
endloop
endfacet
facet normal -0.1 -0.3 0.9
outer loop
vertex 34 73.5 0.8
vertex 33 72 0.2
vertex 35.4 70.4 0
endloop
endfacet
facet normal 0.3 -0.1 1
outer loop
vertex 36.9 74.1 0
vertex 34 73.5 0.8
vertex 35.4 70.4 0
endloop
endfacet
facet normal 0 -0.4 0.9
outer loop
vertex 33 72 0.2
vertex 34 73.5 0.8
vertex 32.5 74 1
endloop
endfacet
facet normal -0.1 0.3 1
outer loop
vertex 37.6 68.8 0
vertex 40 67 0.8
vertex 38.9 69.2 0
endloop
endfacet
facet normal 0.2 -0.2 1
outer loop
vertex 40 67 0.8
vertex 41.6 64.6 0
vertex 43.1 65.7 0
endloop
endfacet
facet normal -0.2 -0.4 0.9
outer loop
vertex 40 67 0.8
vertex 38.7 65.8 0
vertex 41.6 64.6 0
endloop
endfacet
facet normal 0.2 -0.3 1
outer loop
vertex 38.7 65.8 0
vertex 37 67.5 0.7
vertex 36 65.5 0.4
endloop
endfacet
facet normal 0.2 0.4 0.9
outer loop
vertex 35 68.5 0.7
vertex 37 67.5 0.7
vertex 37.6 68.8 0
endloop
endfacet
facet normal 0.1 0.5 0.9
outer loop
vertex 37 67.5 0.7
vertex 40 67 0.8
vertex 37.6 68.8 0
endloop
endfacet
facet normal -0.1 -0.5 0.9
outer loop
vertex 40 67 0.8
vertex 37 67.5 0.7
vertex 38.7 65.8 0
endloop
endfacet
facet normal -0.3 0 1
outer loop
vertex 37 67.5 0.7
vertex 34.3 67.3 0
vertex 36 65.5 0.4
endloop
endfacet
facet normal -0.2 -0.4 0.9
outer loop
vertex 37 67.5 0.7
vertex 35 68.5 0.7
vertex 34.3 67.3 0
endloop
endfacet
facet normal -0.1 0 1
outer loop
vertex 47 80.5 0.1
vertex 47.7 74.9 0
vertex 52 76 0.4
endloop
endfacet
facet normal -0.2 -0.1 1
outer loop
vertex 53 79 0.9
vertex 47 80.5 0.1
vertex 52 76 0.4
endloop
endfacet
facet normal 0.1 0 1
outer loop
vertex 47.7 74.9 0
vertex 47 80.5 0.1
vertex 45 76.5 0.2
endloop
endfacet
facet normal 0 0 1
outer loop
vertex 47 80.5 0.1
vertex 44.5 79.5 0.1
vertex 45 76.5 0.2
endloop
endfacet
facet normal 0 0 1
outer loop
vertex 44.5 79.5 0.1
vertex 47 80.5 0.1
vertex 43.8 82.2 0
endloop
endfacet
facet normal -0.6 0.2 0.8
outer loop
vertex 54 86 1.2
vertex 52.5 84 0.5
vertex 54 84 1.7
endloop
endfacet
facet normal -0.6 -0.3 0.7
outer loop
vertex 54 84 1.7
vertex 52.5 84 0.5
vertex 54 82 0.9
endloop
endfacet
facet normal -0.2 -0.4 0.9
outer loop
vertex 56 75 1.6
vertex 55 76.5 1.9
vertex 53.5 75 0.9
endloop
endfacet
facet normal 0.5 0.1 0.9
outer loop
vertex 55 76.5 1.9
vertex 56 75 1.6
vertex 57.5 77 0.4
endloop
endfacet
facet normal -0.4 -0.2 0.9
outer loop
vertex 53.5 75 0.9
vertex 55 76.5 1.9
vertex 52 76 0.4
endloop
endfacet
facet normal -0.5 0 0.9
outer loop
vertex 55 76.5 1.9
vertex 53 79 0.9
vertex 52 76 0.4
endloop
endfacet
facet normal 0 -0.2 1
outer loop
vertex 63 81.5 0.6
vertex 60.5 79.5 0.1
vertex 64.4 78.9 0
endloop
endfacet
facet normal 0.1 -0.1 1
outer loop
vertex 66 83.5 0.4
vertex 63 81.5 0.6
vertex 67.8 80.9 0
endloop
endfacet
facet normal 0.1 -0.2 1
outer loop
vertex 63 81.5 0.6
vertex 64.4 78.9 0
vertex 67.8 80.9 0
endloop
endfacet
facet normal 0.1 0 1
outer loop
vertex 60.5 79.5 0.1
vertex 56 81 0.4
vertex 57.5 77 0.4
endloop
endfacet
facet normal 0.4 0.3 0.9
outer loop
vertex 54.5 79.5 1.5
vertex 56 81 0.4
vertex 54 82 0.9
endloop
endfacet
facet normal 0.2 -0.2 1
outer loop
vertex 56 81 0.4
vertex 55.5 84.5 1.2
vertex 54 82 0.9
endloop
endfacet
facet normal 0 0 1
outer loop
vertex 42 80.6 0
vertex 44.5 79.5 0.1
vertex 43.8 82.2 0
endloop
endfacet
facet normal 0.2 0.6 0.8
outer loop
vertex 42 80.6 0
vertex 42.5 79.5 0.7
vertex 44.5 79.5 0.1
endloop
endfacet
facet normal 0.2 -0.1 1
outer loop
vertex 57.5 83.5 1.5
vertex 60.5 85 1.1
vertex 56 86 2.1
endloop
endfacet
facet normal -0.3 -0.4 0.9
outer loop
vertex 55.5 84.5 1.2
vertex 57.5 83.5 1.5
vertex 56 86 2.1
endloop
endfacet
facet normal -0.2 -0.3 0.9
outer loop
vertex 56 81 0.4
vertex 57.5 83.5 1.5
vertex 55.5 84.5 1.2
endloop
endfacet
facet normal -0.7 0.1 0.7
outer loop
vertex 54 86 1.2
vertex 55.5 87 2.4
vertex 54.5 88 1.4
endloop
endfacet
facet normal -0.4 0 0.9
outer loop
vertex 52 89 0.3
vertex 53 86.5 0.6
vertex 54.5 88 1.4
endloop
endfacet
facet normal -0.5 0 0.9
outer loop
vertex 53 86.5 0.6
vertex 54 86 1.2
vertex 54.5 88 1.4
endloop
endfacet
facet normal 0 0.1 1
outer loop
vertex 53 86.5 0.6
vertex 52 89 0.3
vertex 51 86 0.7
endloop
endfacet
facet normal 0.1 0 1
outer loop
vertex 52.5 84 0.5
vertex 53 86.5 0.6
vertex 51 86 0.7
endloop
endfacet
facet normal -0.5 0.1 0.9
outer loop
vertex 53 86.5 0.6
vertex 52.5 84 0.5
vertex 54 86 1.2
endloop
endfacet
facet normal 0 -0.5 0.9
outer loop
vertex 54.5 85.5 1.7
vertex 55.5 84.5 1.2
vertex 56 86 2.1
endloop
endfacet
facet normal -0.1 -0.3 0.9
outer loop
vertex 55.5 87 2.4
vertex 54.5 85.5 1.7
vertex 56 86 2.1
endloop
endfacet
facet normal -0.7 0.1 0.7
outer loop
vertex 54.5 85.5 1.7
vertex 55.5 87 2.4
vertex 54 86 1.2
endloop
endfacet
facet normal 0.4 -0.1 0.9
outer loop
vertex 55.5 84.5 1.2
vertex 54.5 85.5 1.7
vertex 54 84 1.7
endloop
endfacet
facet normal -0.6 0.2 0.7
outer loop
vertex 54.5 85.5 1.7
vertex 54 86 1.2
vertex 54 84 1.7
endloop
endfacet
facet normal -0.7 -0.3 0.6
outer loop
vertex 44 85.5 0.4
vertex 44 86.5 0.9
vertex 43 87 0
endloop
endfacet
facet normal -0.7 -0.3 0.6
outer loop
vertex 44 86.5 0.9
vertex 44 87 1.1
vertex 43 87 0
endloop
endfacet
facet normal 0.2 0 1
outer loop
vertex 65.3 92.1 0
vertex 62 90.5 0.5
vertex 63 89 0.2
endloop
endfacet
facet normal 0 0.2 1
outer loop
vertex 62 90.5 0.5
vertex 65.3 92.1 0
vertex 61.8 92.8 0
endloop
endfacet
facet normal 0.1 -0.4 0.9
outer loop
vertex 68 87 0.4
vertex 72 87.5 0.1
vertex 70.5 89 0.9
endloop
endfacet
facet normal 0.3 -0.2 0.9
outer loop
vertex 68 87 0.4
vertex 66 86.5 0.9
vertex 66 83.5 0.4
endloop
endfacet
facet normal 0.1 0 1
outer loop
vertex 68 87 0.4
vertex 66 83.5 0.4
vertex 71.6 81.8 0
endloop
endfacet
facet normal 0.1 0 1
outer loop
vertex 72 87.5 0.1
vertex 68 87 0.4
vertex 71.6 81.8 0
endloop
endfacet
facet normal -0.2 0 1
outer loop
vertex 64 87 0.5
vertex 66 86.5 0.9
vertex 63 89 0.2
endloop
endfacet
facet normal -0.3 -0.2 0.9
outer loop
vertex 50.5 96 0.3
vertex 51.5 97.5 0.9
vertex 50 97.5 0.4
endloop
endfacet
facet normal 0.2 0.1 1
outer loop
vertex 51.5 94 0.2
vertex 50.5 96 0.3
vertex 48.5 95 0.8
endloop
endfacet
facet normal 0.2 0 1
outer loop
vertex 48.5 96.5 0.7
vertex 50.5 96 0.3
vertex 50 97.5 0.4
endloop
endfacet
facet normal 0.2 0.1 1
outer loop
vertex 50.5 96 0.3
vertex 48.5 96.5 0.7
vertex 48.5 95 0.8
endloop
endfacet
facet normal -0.5 0.3 0.8
outer loop
vertex 51 98 0.9
vertex 51 99.5 0.3
vertex 50 97.5 0.4
endloop
endfacet
facet normal -0.3 -0.3 0.9
outer loop
vertex 51.5 97.5 0.9
vertex 51 98 0.9
vertex 50 97.5 0.4
endloop
endfacet
facet normal 0.3 0.3 0.9
outer loop
vertex 51 98 0.9
vertex 51.5 97.5 0.9
vertex 51 99.5 0.3
endloop
endfacet
facet normal -0.2 0.1 1
outer loop
vertex 54.5 93.5 0.9
vertex 54.5 95.5 0.7
vertex 51.5 94 0.2
endloop
endfacet
facet normal 0.2 0.1 1
outer loop
vertex 54.5 95.5 0.7
vertex 54.5 93.5 0.9
vertex 56.5 93 0.4
endloop
endfacet
facet normal 0.3 0.2 0.9
outer loop
vertex 56.5 93 0.4
vertex 54.5 93.5 0.9
vertex 55 90.5 1.4
endloop
endfacet
facet normal -0.2 0.1 1
outer loop
vertex 54.5 93.5 0.9
vertex 51 91.5 0.3
vertex 55 90.5 1.4
endloop
endfacet
facet normal -0.2 0.1 1
outer loop
vertex 54.5 93.5 0.9
vertex 51.5 94 0.2
vertex 51 91.5 0.3
endloop
endfacet
facet normal 0 0 1
outer loop
vertex 77.2 84.4 0
vertex 77.3 83.7 0
vertex 79.1 86.4 0
endloop
endfacet
facet normal 0 0 1
outer loop
vertex 77.2 84.4 0
vertex 76.1 85.1 0
vertex 77.3 83.7 0
endloop
endfacet
facet normal 0 0 1
outer loop
vertex 73.4 81.3 0
vertex 74.2 83 0
vertex 71.6 81.8 0
endloop
endfacet
facet normal -0.1 -0.3 0.9
outer loop
vertex 37.5 77.5 0.7
vertex 37.5 76.5 0.4
vertex 39 76.5 0.6
endloop
endfacet
facet normal -0.1 0.2 1
outer loop
vertex 37.5 76.5 0.4
vertex 37.5 75.5 0.6
vertex 39 76.5 0.6
endloop
endfacet
facet normal 0 -0.4 0.9
outer loop
vertex 38.8 74 0
vertex 37.5 75.5 0.6
vertex 36.9 74.1 0
endloop
endfacet
facet normal -0.3 -0.2 0.9
outer loop
vertex 38.8 74 0
vertex 41 71.1 0
vertex 41.5 74 0.9
endloop
endfacet
facet normal -0.3 -0.2 0.9
outer loop
vertex 39 76.5 0.6
vertex 38.8 74 0
vertex 41.5 74 0.9
endloop
endfacet
facet normal 0.2 -0.2 1
outer loop
vertex 37.5 75.5 0.6
vertex 38.8 74 0
vertex 39 76.5 0.6
endloop
endfacet
facet normal 0.2 0.2 1
outer loop
vertex 35 75.9 0
vertex 34.3 76.6 0
vertex 32.5 74 1
endloop
endfacet
facet normal 0.2 0.2 1
outer loop
vertex 34 73.5 0.8
vertex 35 75.9 0
vertex 32.5 74 1
endloop
endfacet
facet normal -0.1 -0.3 0.9
outer loop
vertex 35 75.9 0
vertex 37.5 76.5 0.4
vertex 37.5 77.5 0.7
endloop
endfacet
facet normal -0.4 0.3 0.8
outer loop
vertex 35 75.9 0
vertex 37.5 77.5 0.7
vertex 36.9 78.7 0
endloop
endfacet
facet normal -0.2 -0.3 0.9
outer loop
vertex 50.5 82 1.3
vertex 47 80.5 0.1
vertex 53 79 0.9
endloop
endfacet
facet normal 0.1 0 1
outer loop
vertex 50.5 82 1.3
vertex 53 79 0.9
vertex 54 82 0.9
endloop
endfacet
facet normal 0.1 0.3 1
outer loop
vertex 52.5 84 0.5
vertex 50.5 82 1.3
vertex 54 82 0.9
endloop
endfacet
facet normal 0.3 0 1
outer loop
vertex 47.5 83.5 0.1
vertex 47.5 86.5 0.1
vertex 46 84.5 0.6
endloop
endfacet
facet normal -0.3 0 0.9
outer loop
vertex 47.5 83.5 0.1
vertex 49 84 0.7
vertex 47.5 86.5 0.1
endloop
endfacet
facet normal 0.1 -0.3 0.9
outer loop
vertex 47.5 83.5 0.1
vertex 46 84.5 0.6
vertex 43.8 82.2 0
endloop
endfacet
facet normal 0 0 1
outer loop
vertex 47 80.5 0.1
vertex 47.5 83.5 0.1
vertex 43.8 82.2 0
endloop
endfacet
facet normal -0.4 0 0.9
outer loop
vertex 47.5 83.5 0.1
vertex 50.5 82 1.3
vertex 49 84 0.7
endloop
endfacet
facet normal -0.3 0 0.9
outer loop
vertex 50.5 82 1.3
vertex 47.5 83.5 0.1
vertex 47 80.5 0.1
endloop
endfacet
facet normal 0.2 -0.2 1
outer loop
vertex 49 84 0.7
vertex 50.5 84.5 0.5
vertex 51 86 0.7
endloop
endfacet
facet normal 0 -0.1 1
outer loop
vertex 50.5 84.5 0.5
vertex 52.5 84 0.5
vertex 51 86 0.7
endloop
endfacet
facet normal 0 0.3 1
outer loop
vertex 50.5 82 1.3
vertex 50.5 84.5 0.5
vertex 49 84 0.7
endloop
endfacet
facet normal 0.1 0.3 1
outer loop
vertex 50.5 84.5 0.5
vertex 50.5 82 1.3
vertex 52.5 84 0.5
endloop
endfacet
facet normal 0.5 0.1 0.9
outer loop
vertex 55 79 1.6
vertex 55 76.5 1.9
vertex 57.5 77 0.4
endloop
endfacet
facet normal 0.2 0.5 0.9
outer loop
vertex 55 79 1.6
vertex 56 81 0.4
vertex 54.5 79.5 1.5
endloop
endfacet
facet normal 0.6 0.2 0.8
outer loop
vertex 56 81 0.4
vertex 55 79 1.6
vertex 57.5 77 0.4
endloop
endfacet
facet normal -0.3 0 0.9
outer loop
vertex 53 79 0.9
vertex 55 79 1.6
vertex 54.5 79.5 1.5
endloop
endfacet
facet normal -0.3 0.1 0.9
outer loop
vertex 55 76.5 1.9
vertex 55 79 1.6
vertex 53 79 0.9
endloop
endfacet
facet normal -0.2 0 1
outer loop
vertex 63 81.5 0.6
vertex 61 82.5 0.3
vertex 60.5 79.5 0.1
endloop
endfacet
facet normal 0.3 0.1 0.9
outer loop
vertex 42.5 79.5 0.7
vertex 41 79 1.3
vertex 41.5 77.5 1.2
endloop
endfacet
facet normal -0.3 -0.1 0.9
outer loop
vertex 41.5 77.5 1.2
vertex 41 79 1.3
vertex 39 78 0.5
endloop
endfacet
facet normal -0.4 0 0.9
outer loop
vertex 41 79 1.3
vertex 39 79.5 0.5
vertex 39 78 0.5
endloop
endfacet
facet normal -0.4 -0.2 0.9
outer loop
vertex 55 89 1
vertex 57.5 88 1.8
vertex 55 90.5 1.4
endloop
endfacet
facet normal 0.1 0.3 0.9
outer loop
vertex 57.5 88 1.8
vertex 56.5 93 0.4
vertex 55 90.5 1.4
endloop
endfacet
facet normal 0.2 0.3 0.9
outer loop
vertex 56.5 93 0.4
vertex 57.5 88 1.8
vertex 60.5 89 0.6
endloop
endfacet
facet normal 0.3 0.1 0.9
outer loop
vertex 57.5 88 1.8
vertex 60.5 85 1.1
vertex 60.5 89 0.6
endloop
endfacet
facet normal 0.2 0 1
outer loop
vertex 60.5 85 1.1
vertex 57.5 88 1.8
vertex 56 86 2.1
endloop
endfacet
facet normal -0.2 -0.4 0.9
outer loop
vertex 44 86.5 0.9
vertex 44.5 87 1.2
vertex 44 87 1.1
endloop
endfacet
facet normal 0.4 0.3 0.9
outer loop
vertex 44.5 87 1.2
vertex 47.5 86.5 0.1
vertex 45.3 89.7 0
endloop
endfacet
facet normal -0.2 0.4 0.9
outer loop
vertex 44 87 1.1
vertex 44.5 87 1.2
vertex 45.3 89.7 0
endloop
endfacet
facet normal 0.3 0 0.9
outer loop
vertex 47.5 86.5 0.1
vertex 44.5 87 1.2
vertex 46 84.5 0.6
endloop
endfacet
facet normal -0.3 -0.4 0.9
outer loop
vertex 44.5 87 1.2
vertex 44 85.5 0.4
vertex 46 84.5 0.6
endloop
endfacet
facet normal -0.1 -0.4 0.9
outer loop
vertex 44.5 87 1.2
vertex 44 86.5 0.9
vertex 44 85.5 0.4
endloop
endfacet
facet normal 0 0 1
outer loop
vertex 65.3 92.1 0
vertex 64.9 93.3 0
vertex 61.8 92.8 0
endloop
endfacet
facet normal -0.1 0.2 1
outer loop
vertex 66 86.5 0.9
vertex 67.2 91.5 0
vertex 63 89 0.2
endloop
endfacet
facet normal 0 0.1 1
outer loop
vertex 67.2 91.5 0
vertex 65.3 92.1 0
vertex 63 89 0.2
endloop
endfacet
facet normal 0.2 0 1
outer loop
vertex 62 85.5 0.5
vertex 63 89 0.2
vertex 60.5 89 0.6
endloop
endfacet
facet normal -0.1 0.1 1
outer loop
vertex 62 85.5 0.5
vertex 64 87 0.5
vertex 63 89 0.2
endloop
endfacet
facet normal 0.3 0.1 0.9
outer loop
vertex 60.5 85 1.1
vertex 62 85.5 0.5
vertex 60.5 89 0.6
endloop
endfacet
facet normal 0.4 -0.2 0.9
outer loop
vertex 61 82.5 0.3
vertex 62 85.5 0.5
vertex 60.5 85 1.1
endloop
endfacet
facet normal -0.2 0 1
outer loop
vertex 62 85.5 0.5
vertex 61 82.5 0.3
vertex 63 81.5 0.6
endloop
endfacet
facet normal 0.4 -0.2 0.9
outer loop
vertex 66 86.5 0.9
vertex 65 85 1
vertex 66 83.5 0.4
endloop
endfacet
facet normal -0.2 0.2 1
outer loop
vertex 64 87 0.5
vertex 65 85 1
vertex 66 86.5 0.9
endloop
endfacet
facet normal -0.1 0.2 1
outer loop
vertex 62 85.5 0.5
vertex 65 85 1
vertex 64 87 0.5
endloop
endfacet
facet normal 0.2 -0.3 0.9
outer loop
vertex 65 85 1
vertex 63 81.5 0.6
vertex 66 83.5 0.4
endloop
endfacet
facet normal -0.2 0 1
outer loop
vertex 65 85 1
vertex 62 85.5 0.5
vertex 63 81.5 0.6
endloop
endfacet
facet normal -0.2 0.2 1
outer loop
vertex 37.5 76.5 0.4
vertex 36 75 0.3
vertex 37.5 75.5 0.6
endloop
endfacet
facet normal -0.2 0.1 1
outer loop
vertex 35 75.9 0
vertex 36 75 0.3
vertex 37.5 76.5 0.4
endloop
endfacet
facet normal -0.1 -0.4 0.9
outer loop
vertex 37.5 75.5 0.6
vertex 36 75 0.3
vertex 36.9 74.1 0
endloop
endfacet
facet normal 0.3 -0.1 1
outer loop
vertex 36 75 0.3
vertex 34 73.5 0.8
vertex 36.9 74.1 0
endloop
endfacet
facet normal 0 0.3 0.9
outer loop
vertex 36 75 0.3
vertex 35 75.9 0
vertex 34 73.5 0.8
endloop
endfacet
facet normal 0.1 -0.1 1
outer loop
vertex 61 82.5 0.3
vertex 59.5 83 0.5
vertex 60.5 79.5 0.1
endloop
endfacet
facet normal 0 -0.1 1
outer loop
vertex 59.5 83 0.5
vertex 56 81 0.4
vertex 60.5 79.5 0.1
endloop
endfacet
facet normal 0.3 -0.5 0.8
outer loop
vertex 59.5 83 0.5
vertex 57.5 83.5 1.5
vertex 56 81 0.4
endloop
endfacet
facet normal 0.3 -0.4 0.9
outer loop
vertex 57.5 83.5 1.5
vertex 59.5 83 0.5
vertex 60.5 85 1.1
endloop
endfacet
facet normal 0.1 -0.3 1
outer loop
vertex 59.5 83 0.5
vertex 61 82.5 0.3
vertex 60.5 85 1.1
endloop
endfacet
facet normal 0.5 0.6 0.6
outer loop
vertex 42 80.6 0
vertex 41.5 80 0.9
vertex 42.5 79.5 0.7
endloop
endfacet
facet normal 0.3 0.2 0.9
outer loop
vertex 41.5 80 0.9
vertex 41 79 1.3
vertex 42.5 79.5 0.7
endloop
endfacet
facet normal 0.4 0.6 0.6
outer loop
vertex 41.5 80 0.9
vertex 42 80.6 0
vertex 40.7 81.5 0
endloop
endfacet
facet normal -0.2 0.4 0.9
outer loop
vertex 39 79.5 0.5
vertex 41.5 80 0.9
vertex 40.7 81.5 0
endloop
endfacet
facet normal -0.2 0.4 0.9
outer loop
vertex 41 79 1.3
vertex 41.5 80 0.9
vertex 39 79.5 0.5
endloop
endfacet
facet normal -0.2 0.3 0.9
outer loop
vertex 56.5 87.5 1.8
vertex 57.5 88 1.8
vertex 55 89 1
endloop
endfacet
facet normal 0.5 0 0.9
outer loop
vertex 56.5 87.5 1.8
vertex 55.5 87 2.4
vertex 56 86 2.1
endloop
endfacet
facet normal -0.1 0.2 1
outer loop
vertex 57.5 88 1.8
vertex 56.5 87.5 1.8
vertex 56 86 2.1
endloop
endfacet
facet normal 0 0 1
outer loop
vertex 67.2 91.5 0
vertex 65.9 93.3 0
vertex 65.3 92.1 0
endloop
endfacet
facet normal 0.3 0 1
outer loop
vertex 68 87 0.4
vertex 68.5 90.5 0.1
vertex 66 86.5 0.9
endloop
endfacet
facet normal 0.1 0.2 1
outer loop
vertex 68.5 90.5 0.1
vertex 67.2 91.5 0
vertex 66 86.5 0.9
endloop
endfacet
facet normal -0.3 0.1 0.9
outer loop
vertex 68.5 90.5 0.1
vertex 68 87 0.4
vertex 70.5 89 0.9
endloop
endfacet
facet normal -0.1 0.3 0.9
outer loop
vertex 70.5 91.5 0
vertex 68.5 90.5 0.1
vertex 70.5 89 0.9
endloop
endfacet
facet normal 0 0.1 1
outer loop
vertex 67.2 91.5 0
vertex 68.5 90.5 0.1
vertex 70.5 91.5 0
endloop
endfacet
facet normal -0.1 -0.3 0.9
outer loop
vertex 50.5 96 0.3
vertex 54.5 95.5 0.7
vertex 51.5 97.5 0.9
endloop
endfacet
facet normal -0.1 -0.1 1
outer loop
vertex 54.5 95.5 0.7
vertex 50.5 96 0.3
vertex 51.5 94 0.2
endloop
endfacet
facet normal 0.1 0.7 0.7
outer loop
vertex 55.5 87 2.4
vertex 56.5 87.5 1.8
vertex 54.5 88 1.4
endloop
endfacet
facet normal -0.1 0.4 0.9
outer loop
vertex 56.5 87.5 1.8
vertex 55 89 1
vertex 54.5 88 1.4
endloop
endfacet
facet normal 0.3 1 0
outer loop
vertex 77.2 84.4 -1.2
vertex 75 85.1 -1.2
vertex 75 85.1 0
endloop
endfacet
facet normal 0.3 1 0
outer loop
vertex 77.2 84.4 -1.2
vertex 75 85.1 0
vertex 77.2 84.4 0
endloop
endfacet
facet normal 0 -1 0
outer loop
vertex 75 85.1 -1.2
vertex 76.1 85.1 -1.2
vertex 76.1 85.1 0
endloop
endfacet
facet normal 0 -1 0
outer loop
vertex 75 85.1 -1.2
vertex 76.1 85.1 0
vertex 75 85.1 0
endloop
endfacet
facet normal 0.8 0.5 0
outer loop
vertex 76.1 85.1 -1.2
vertex 72.9 90.1 -1.2
vertex 72.9 90.1 0
endloop
endfacet
facet normal 0.8 0.5 0
outer loop
vertex 76.1 85.1 -1.2
vertex 72.9 90.1 0
vertex 76.1 85.1 0
endloop
endfacet
facet normal 1 -0.2 0
outer loop
vertex 72.9 90.1 -1.2
vertex 74.4 96.6 -1.2
vertex 74.4 96.6 0
endloop
endfacet
facet normal 1 -0.2 0
outer loop
vertex 72.9 90.1 -1.2
vertex 74.4 96.6 0
vertex 72.9 90.1 0
endloop
endfacet
facet normal -0.8 0.6 0
outer loop
vertex 74.4 96.6 -1.2
vertex 70.5 91.5 -1.2
vertex 70.5 91.5 0
endloop
endfacet
facet normal -0.8 0.6 0
outer loop
vertex 74.4 96.6 -1.2
vertex 70.5 91.5 0
vertex 74.4 96.6 0
endloop
endfacet
facet normal 0 1 0
outer loop
vertex 70.5 91.5 -1.2
vertex 67.2 91.5 -1.2
vertex 67.2 91.5 0
endloop
endfacet
facet normal 0 1 0
outer loop
vertex 70.5 91.5 -1.2
vertex 67.2 91.5 0
vertex 70.5 91.5 0
endloop
endfacet
facet normal 0.8 0.6 0
outer loop
vertex 67.2 91.5 -1.2
vertex 65.9 93.3 -1.2
vertex 65.9 93.3 0
endloop
endfacet
facet normal 0.8 0.6 0
outer loop
vertex 67.2 91.5 -1.2
vertex 65.9 93.3 0
vertex 67.2 91.5 0
endloop
endfacet
facet normal -0.9 0.4 0
outer loop
vertex 65.9 93.3 -1.2
vertex 65.3 92.1 -1.2
vertex 65.3 92.1 0
endloop
endfacet
facet normal -0.9 0.4 0
outer loop
vertex 65.9 93.3 -1.2
vertex 65.3 92.1 0
vertex 65.9 93.3 0
endloop
endfacet
facet normal 0.9 0.3 0
outer loop
vertex 65.3 92.1 -1.2
vertex 64.9 93.3 -1.2
vertex 64.9 93.3 0
endloop
endfacet
facet normal 0.9 0.3 0
outer loop
vertex 65.3 92.1 -1.2
vertex 64.9 93.3 0
vertex 65.3 92.1 0
endloop
endfacet
facet normal -0.2 1 0
outer loop
vertex 64.9 93.3 -1.2
vertex 61.8 92.8 -1.2
vertex 61.8 92.8 0
endloop
endfacet
facet normal -0.2 1 0
outer loop
vertex 64.9 93.3 -1.2
vertex 61.8 92.8 0
vertex 64.9 93.3 0
endloop
endfacet
facet normal 0.9 -0.3 0
outer loop
vertex 61.8 92.8 -1.2
vertex 62.1 93.7 -1.2
vertex 62.1 93.7 0
endloop
endfacet
facet normal 0.9 -0.3 0
outer loop
vertex 61.8 92.8 -1.2
vertex 62.1 93.7 0
vertex 61.8 92.8 0
endloop
endfacet
facet normal 0.5 0.9 0
outer loop
vertex 62.1 93.7 -1.2
vertex 55.4 97.6 -1.2
vertex 55.4 97.6 0
endloop
endfacet
facet normal 0.5 0.9 0
outer loop
vertex 62.1 93.7 -1.2
vertex 55.4 97.6 0
vertex 62.1 93.7 0
endloop
endfacet
facet normal 0.7 0.7 0
outer loop
vertex 55.4 97.6 -1.2
vertex 46.5 107.4 -1.2
vertex 46.5 107.4 0
endloop
endfacet
facet normal 0.7 0.7 0
outer loop
vertex 55.4 97.6 -1.2
vertex 46.5 107.4 0
vertex 55.4 97.6 0
endloop
endfacet
facet normal -0.4 0.9 0
outer loop
vertex 46.5 107.4 -1.2
vertex 44.2 106.3 -1.2
vertex 44.2 106.3 0
endloop
endfacet
facet normal -0.4 0.9 0
outer loop
vertex 46.5 107.4 -1.2
vertex 44.2 106.3 0
vertex 46.5 107.4 0
endloop
endfacet
facet normal -1 0.2 0
outer loop
vertex 44.2 106.3 -1.2
vertex 43.8 103.7 -1.2
vertex 43.8 103.7 0
endloop
endfacet
facet normal -1 0.2 0
outer loop
vertex 44.2 106.3 -1.2
vertex 43.8 103.7 0
vertex 44.2 106.3 0
endloop
endfacet
facet normal -0.9 -0.3 0
outer loop
vertex 43.8 103.7 -1.2
vertex 46 97.1 -1.2
vertex 46 97.1 0
endloop
endfacet
facet normal -0.9 -0.3 0
outer loop
vertex 43.8 103.7 -1.2
vertex 46 97.1 0
vertex 43.8 103.7 0
endloop
endfacet
facet normal -1 0.1 0
outer loop
vertex 46 97.1 -1.2
vertex 45.3 89.7 -1.2
vertex 45.3 89.7 0
endloop
endfacet
facet normal -1 0.1 0
outer loop
vertex 46 97.1 -1.2
vertex 45.3 89.7 0
vertex 46 97.1 0
endloop
endfacet
facet normal -0.8 0.6 0
outer loop
vertex 45.3 89.7 -1.2
vertex 43 87 -1.2
vertex 43 87 0
endloop
endfacet
facet normal -0.8 0.6 0
outer loop
vertex 45.3 89.7 -1.2
vertex 43 87 0
vertex 45.3 89.7 0
endloop
endfacet
facet normal -1 -0.2 0
outer loop
vertex 43 87 -1.2
vertex 43.8 82.2 -1.2
vertex 43.8 82.2 0
endloop
endfacet
facet normal -1 -0.2 0
outer loop
vertex 43 87 -1.2
vertex 43.8 82.2 0
vertex 43 87 0
endloop
endfacet
facet normal -0.7 0.7 0
outer loop
vertex 43.8 82.2 -1.2
vertex 42 80.6 -1.2
vertex 42 80.6 0
endloop
endfacet
facet normal -0.7 0.7 0
outer loop
vertex 43.8 82.2 -1.2
vertex 42 80.6 0
vertex 43.8 82.2 0
endloop
endfacet
facet normal 0.6 0.8 0
outer loop
vertex 42 80.6 -1.2
vertex 40.7 81.5 -1.2
vertex 40.7 81.5 0
endloop
endfacet
facet normal 0.6 0.8 0
outer loop
vertex 42 80.6 -1.2
vertex 40.7 81.5 0
vertex 42 80.6 0
endloop
endfacet
facet normal -0.3 1 0
outer loop
vertex 40.7 81.5 -1.2
vertex 39 81 -1.2
vertex 39 81 0
endloop
endfacet
facet normal -0.3 1 0
outer loop
vertex 40.7 81.5 -1.2
vertex 39 81 0
vertex 40.7 81.5 0
endloop
endfacet
facet normal 0.6 0.8 0
outer loop
vertex 39 81 -1.2
vertex 36.3 82.9 -1.2
vertex 36.3 82.9 0
endloop
endfacet
facet normal 0.6 0.8 0
outer loop
vertex 39 81 -1.2
vertex 36.3 82.9 0
vertex 39 81 0
endloop
endfacet
facet normal -0.6 0.8 0
outer loop
vertex 36.3 82.9 -1.2
vertex 35.4 82.3 -1.2
vertex 35.4 82.3 0
endloop
endfacet
facet normal -0.6 0.8 0
outer loop
vertex 36.3 82.9 -1.2
vertex 35.4 82.3 0
vertex 36.3 82.9 0
endloop
endfacet
facet normal -0.9 -0.4 0
outer loop
vertex 35.4 82.3 -1.2
vertex 36.9 78.7 -1.2
vertex 36.9 78.7 0
endloop
endfacet
facet normal -0.9 -0.4 0
outer loop
vertex 35.4 82.3 -1.2
vertex 36.9 78.7 0
vertex 35.4 82.3 0
endloop
endfacet
facet normal -0.8 0.6 0
outer loop
vertex 36.9 78.7 -1.2
vertex 35 75.9 -1.2
vertex 35 75.9 0
endloop
endfacet
facet normal -0.8 0.6 0
outer loop
vertex 36.9 78.7 -1.2
vertex 35 75.9 0
vertex 36.9 78.7 0
endloop
endfacet
facet normal 0.7 0.7 0
outer loop
vertex 35 75.9 -1.2
vertex 34.3 76.6 -1.2
vertex 34.3 76.6 0
endloop
endfacet
facet normal 0.7 0.7 0
outer loop
vertex 35 75.9 -1.2
vertex 34.3 76.6 0
vertex 35 75.9 0
endloop
endfacet
facet normal -0.6 0.8 0
outer loop
vertex 34.3 76.6 -1.2
vertex 31.8 74.8 -1.2
vertex 31.8 74.8 0
endloop
endfacet
facet normal -0.6 0.8 0
outer loop
vertex 34.3 76.6 -1.2
vertex 31.8 74.8 0
vertex 34.3 76.6 0
endloop
endfacet
facet normal -1 0.2 0
outer loop
vertex 31.8 74.8 -1.2
vertex 31 70.8 -1.2
vertex 31 70.8 0
endloop
endfacet
facet normal -1 0.2 0
outer loop
vertex 31.8 74.8 -1.2
vertex 31 70.8 0
vertex 31.8 74.8 0
endloop
endfacet
facet normal -0.7 -0.7 0
outer loop
vertex 31 70.8 -1.2
vertex 34.3 67.3 -1.2
vertex 34.3 67.3 0
endloop
endfacet
facet normal -0.7 -0.7 0
outer loop
vertex 31 70.8 -1.2
vertex 34.3 67.3 0
vertex 31 70.8 0
endloop
endfacet
facet normal -1 0.3 0
outer loop
vertex 34.3 67.3 -1.2
vertex 33.1 62.8 -1.2
vertex 33.1 62.8 0
endloop
endfacet
facet normal -1 0.3 0
outer loop
vertex 34.3 67.3 -1.2
vertex 33.1 62.8 0
vertex 34.3 67.3 0
endloop
endfacet
facet normal -0.9 -0.4 0
outer loop
vertex 33.1 62.8 -1.2
vertex 33.7 61.3 -1.2
vertex 33.7 61.3 0
endloop
endfacet
facet normal -0.9 -0.4 0
outer loop
vertex 33.1 62.8 -1.2
vertex 33.7 61.3 0
vertex 33.1 62.8 0
endloop
endfacet
facet normal -0.3 -0.9 0
outer loop
vertex 33.7 61.3 -1.2
vertex 35.1 60.8 -1.2
vertex 35.1 60.8 0
endloop
endfacet
facet normal -0.3 -0.9 0
outer loop
vertex 33.7 61.3 -1.2
vertex 35.1 60.8 0
vertex 33.7 61.3 0
endloop
endfacet
facet normal 0.7 -0.7 0
outer loop
vertex 35.1 60.8 -1.2
vertex 36.9 62.4 -1.2
vertex 36.9 62.4 0
endloop
endfacet
facet normal 0.7 -0.7 0
outer loop
vertex 35.1 60.8 -1.2
vertex 36.9 62.4 0
vertex 35.1 60.8 0
endloop
endfacet
facet normal 1 -0.1 0
outer loop
vertex 36.9 62.4 -1.2
vertex 37 64.1 -1.2
vertex 37 64.1 0
endloop
endfacet
facet normal 1 -0.1 0
outer loop
vertex 36.9 62.4 -1.2
vertex 37 64.1 0
vertex 36.9 62.4 0
endloop
endfacet
facet normal 0.7 -0.7 0
outer loop
vertex 37 64.1 -1.2
vertex 38.7 65.8 -1.2
vertex 38.7 65.8 0
endloop
endfacet
facet normal 0.7 -0.7 0
outer loop
vertex 37 64.1 -1.2
vertex 38.7 65.8 0
vertex 37 64.1 0
endloop
endfacet
facet normal -0.4 -0.9 0
outer loop
vertex 38.7 65.8 -1.2
vertex 41.6 64.6 -1.2
vertex 41.6 64.6 0
endloop
endfacet
facet normal -0.4 -0.9 0
outer loop
vertex 38.7 65.8 -1.2
vertex 41.6 64.6 0
vertex 38.7 65.8 0
endloop
endfacet
facet normal 0.6 -0.8 0
outer loop
vertex 41.6 64.6 -1.2
vertex 43.1 65.7 -1.2
vertex 43.1 65.7 0
endloop
endfacet
facet normal 0.6 -0.8 0
outer loop
vertex 41.6 64.6 -1.2
vertex 43.1 65.7 0
vertex 41.6 64.6 0
endloop
endfacet
facet normal 0.6 0.8 0
outer loop
vertex 43.1 65.7 -1.2
vertex 38.9 69.2 -1.2
vertex 38.9 69.2 0
endloop
endfacet
facet normal 0.6 0.8 0
outer loop
vertex 43.1 65.7 -1.2
vertex 38.9 69.2 0
vertex 43.1 65.7 0
endloop
endfacet
facet normal -0.3 1 0
outer loop
vertex 38.9 69.2 -1.2
vertex 37.6 68.8 -1.2
vertex 37.6 68.8 0
endloop
endfacet
facet normal -0.3 1 0
outer loop
vertex 38.9 69.2 -1.2
vertex 37.6 68.8 0
vertex 38.9 69.2 0
endloop
endfacet
facet normal 0.6 0.8 0
outer loop
vertex 37.6 68.8 -1.2
vertex 35.4 70.4 -1.2
vertex 35.4 70.4 0
endloop
endfacet
facet normal 0.6 0.8 0
outer loop
vertex 37.6 68.8 -1.2
vertex 35.4 70.4 0
vertex 37.6 68.8 0
endloop
endfacet
facet normal 0.9 -0.4 0
outer loop
vertex 35.4 70.4 -1.2
vertex 36.9 74.1 -1.2
vertex 36.9 74.1 0
endloop
endfacet
facet normal 0.9 -0.4 0
outer loop
vertex 35.4 70.4 -1.2
vertex 36.9 74.1 0
vertex 35.4 70.4 0
endloop
endfacet
facet normal -0.1 -1 0
outer loop
vertex 36.9 74.1 -1.2
vertex 38.8 74 -1.2
vertex 38.8 74 0
endloop
endfacet
facet normal -0.1 -1 0
outer loop
vertex 36.9 74.1 -1.2
vertex 38.8 74 0
vertex 36.9 74.1 0
endloop
endfacet
facet normal -0.8 -0.6 0
outer loop
vertex 38.8 74 -1.2
vertex 41 71.1 -1.2
vertex 41 71.1 0
endloop
endfacet
facet normal -0.8 -0.6 0
outer loop
vertex 38.8 74 -1.2
vertex 41 71.1 0
vertex 38.8 74 0
endloop
endfacet
facet normal 0.7 -0.7 0
outer loop
vertex 41 71.1 -1.2
vertex 44.5 74.3 -1.2
vertex 44.5 74.3 0
endloop
endfacet
facet normal 0.7 -0.7 0
outer loop
vertex 41 71.1 -1.2
vertex 44.5 74.3 0
vertex 41 71.1 0
endloop
endfacet
facet normal 0.2 -1 0
outer loop
vertex 44.5 74.3 -1.2
vertex 47.7 74.9 -1.2
vertex 47.7 74.9 0
endloop
endfacet
facet normal 0.2 -1 0
outer loop
vertex 44.5 74.3 -1.2
vertex 47.7 74.9 0
vertex 44.5 74.3 0
endloop
endfacet
facet normal -0.5 -0.9 0
outer loop
vertex 47.7 74.9 -1.2
vertex 59.9 68.3 -1.2
vertex 59.9 68.3 0
endloop
endfacet
facet normal -0.5 -0.9 0
outer loop
vertex 47.7 74.9 -1.2
vertex 59.9 68.3 0
vertex 47.7 74.9 0
endloop
endfacet
facet normal 1 -0.1 0
outer loop
vertex 59.9 68.3 -1.2
vertex 60.5 72.7 -1.2
vertex 60.5 72.7 0
endloop
endfacet
facet normal 1 -0.1 0
outer loop
vertex 59.9 68.3 -1.2
vertex 60.5 72.7 0
vertex 59.9 68.3 0
endloop
endfacet
facet normal 0.8 -0.5 0
outer loop
vertex 60.5 72.7 -1.2
vertex 64.4 78.9 -1.2
vertex 64.4 78.9 0
endloop
endfacet
facet normal 0.8 -0.5 0
outer loop
vertex 60.5 72.7 -1.2
vertex 64.4 78.9 0
vertex 60.5 72.7 0
endloop
endfacet
facet normal 0.5 -0.9 0
outer loop
vertex 64.4 78.9 -1.2
vertex 67.8 80.9 -1.2
vertex 67.8 80.9 0
endloop
endfacet
facet normal 0.5 -0.9 0
outer loop
vertex 64.4 78.9 -1.2
vertex 67.8 80.9 0
vertex 64.4 78.9 0
endloop
endfacet
facet normal -0.1 -1 0
outer loop
vertex 67.8 80.9 -1.2
vertex 71.2 80.4 -1.2
vertex 71.2 80.4 0
endloop
endfacet
facet normal -0.1 -1 0
outer loop
vertex 67.8 80.9 -1.2
vertex 71.2 80.4 0
vertex 67.8 80.9 0
endloop
endfacet
facet normal 1 -0.3 0
outer loop
vertex 71.2 80.4 -1.2
vertex 71.6 81.8 -1.2
vertex 71.6 81.8 0
endloop
endfacet
facet normal 1 -0.3 0
outer loop
vertex 71.2 80.4 -1.2
vertex 71.6 81.8 0
vertex 71.2 80.4 0
endloop
endfacet
facet normal -0.3 -1 0
outer loop
vertex 71.6 81.8 -1.2
vertex 73.4 81.3 -1.2
vertex 73.4 81.3 0
endloop
endfacet
facet normal -0.3 -1 0
outer loop
vertex 71.6 81.8 -1.2
vertex 73.4 81.3 0
vertex 71.6 81.8 0
endloop
endfacet
facet normal 0.9 -0.4 0
outer loop
vertex 73.4 81.3 -1.2
vertex 74.2 83 -1.2
vertex 74.2 83 0
endloop
endfacet
facet normal 0.9 -0.4 0
outer loop
vertex 73.4 81.3 -1.2
vertex 74.2 83 0
vertex 73.4 81.3 0
endloop
endfacet
facet normal 0.2 -1 0
outer loop
vertex 74.2 83 -1.2
vertex 77.3 83.7 -1.2
vertex 77.3 83.7 0
endloop
endfacet
facet normal 0.2 -1 0
outer loop
vertex 74.2 83 -1.2
vertex 77.3 83.7 0
vertex 74.2 83 0
endloop
endfacet
facet normal 0.8 -0.6 0
outer loop
vertex 77.3 83.7 -1.2
vertex 79.1 86.4 -1.2
vertex 79.1 86.4 0
endloop
endfacet
facet normal 0.8 -0.6 0
outer loop
vertex 77.3 83.7 -1.2
vertex 79.1 86.4 0
vertex 77.3 83.7 0
endloop
endfacet
facet normal -0.7 0.7 0
outer loop
vertex 79.1 86.4 -1.2
vertex 77.2 84.4 -1.2
vertex 77.2 84.4 0
endloop
endfacet
facet normal -0.7 0.7 0
outer loop
vertex 79.1 86.4 -1.2
vertex 77.2 84.4 0
vertex 79.1 86.4 0
endloop
endfacet
facet normal 0 0 1
outer loop
vertex -53.1 -62.8 0
vertex -52.8 -60.1 0
vertex -54 -60.8 0
endloop
endfacet
facet normal 0 0 1
outer loop
vertex -52.8 -60.1 0
vertex -53.1 -62.8 0
vertex -51.2 -61.6 0
endloop
endfacet
facet normal -0.5 0.9 0
outer loop
vertex -52.8 -60.1 -1.2
vertex -54 -60.8 -1.2
vertex -54 -60.8 0
endloop
endfacet
facet normal -0.5 0.9 0
outer loop
vertex -52.8 -60.1 -1.2
vertex -54 -60.8 0
vertex -52.8 -60.1 0
endloop
endfacet
facet normal -0.9 -0.4 0
outer loop
vertex -54 -60.8 -1.2
vertex -53.1 -62.8 -1.2
vertex -53.1 -62.8 0
endloop
endfacet
facet normal -0.9 -0.4 0
outer loop
vertex -54 -60.8 -1.2
vertex -53.1 -62.8 0
vertex -54 -60.8 0
endloop
endfacet
facet normal 0.5 -0.8 0
outer loop
vertex -53.1 -62.8 -1.2
vertex -51.2 -61.6 -1.2
vertex -51.2 -61.6 0
endloop
endfacet
facet normal 0.5 -0.8 0
outer loop
vertex -53.1 -62.8 -1.2
vertex -51.2 -61.6 0
vertex -53.1 -62.8 0
endloop
endfacet
facet normal 0.7 0.7 0
outer loop
vertex -51.2 -61.6 -1.2
vertex -52.8 -60.1 -1.2
vertex -52.8 -60.1 0
endloop
endfacet
facet normal 0.7 0.7 0
outer loop
vertex -51.2 -61.6 -1.2
vertex -52.8 -60.1 0
vertex -51.2 -61.6 0
endloop
endfacet
facet normal 0 0 1
outer loop
vertex -48.2 -61.1 0
vertex -47.2 -56.2 0
vertex -49.4 -60.2 0
endloop
endfacet
facet normal 0 0 1
outer loop
vertex -49.3 -61.6 0
vertex -48.2 -61.1 0
vertex -49.4 -60.2 0
endloop
endfacet
facet normal -1 -0.1 0
outer loop
vertex -49.4 -60.2 -1.2
vertex -49.3 -61.6 -1.2
vertex -49.3 -61.6 0
endloop
endfacet
facet normal -1 -0.1 0
outer loop
vertex -49.4 -60.2 -1.2
vertex -49.3 -61.6 0
vertex -49.4 -60.2 0
endloop
endfacet
facet normal 0.4 -0.9 0
outer loop
vertex -49.3 -61.6 -1.2
vertex -48.2 -61.1 -1.2
vertex -48.2 -61.1 0
endloop
endfacet
facet normal 0.4 -0.9 0
outer loop
vertex -49.3 -61.6 -1.2
vertex -48.2 -61.1 0
vertex -49.3 -61.6 0
endloop
endfacet
facet normal 1 -0.2 0
outer loop
vertex -48.2 -61.1 -1.2
vertex -47.2 -56.2 -1.2
vertex -47.2 -56.2 0
endloop
endfacet
facet normal 1 -0.2 0
outer loop
vertex -48.2 -61.1 -1.2
vertex -47.2 -56.2 0
vertex -48.2 -61.1 0
endloop
endfacet
facet normal -0.9 0.5 0
outer loop
vertex -47.2 -56.2 -1.2
vertex -49.4 -60.2 -1.2
vertex -49.4 -60.2 0
endloop
endfacet
facet normal -0.9 0.5 0
outer loop
vertex -47.2 -56.2 -1.2
vertex -49.4 -60.2 0
vertex -47.2 -56.2 0
endloop
endfacet
facet normal 0 0 1
outer loop
vertex -54.5 -39.1 0
vertex -56.2 -36.9 0
vertex -56.5 -40.7 0
endloop
endfacet
facet normal 0 0 1
outer loop
vertex -54.5 -37.1 0
vertex -56.2 -36.9 0
vertex -54.5 -39.1 0
endloop
endfacet
facet normal -1 0.1 0
outer loop
vertex -56.2 -36.9 -1.2
vertex -56.5 -40.7 -1.2
vertex -56.5 -40.7 0
endloop
endfacet
facet normal -1 0.1 0
outer loop
vertex -56.2 -36.9 -1.2
vertex -56.5 -40.7 0
vertex -56.2 -36.9 0
endloop
endfacet
facet normal 0.6 -0.8 0
outer loop
vertex -56.5 -40.7 -1.2
vertex -54.5 -39.1 -1.2
vertex -54.5 -39.1 0
endloop
endfacet
facet normal 0.6 -0.8 0
outer loop
vertex -56.5 -40.7 -1.2
vertex -54.5 -39.1 0
vertex -56.5 -40.7 0
endloop
endfacet
facet normal 1 0 0
outer loop
vertex -54.5 -39.1 -1.2
vertex -54.5 -37.1 -1.2
vertex -54.5 -37.1 0
endloop
endfacet
facet normal 1 0 0
outer loop
vertex -54.5 -39.1 -1.2
vertex -54.5 -37.1 0
vertex -54.5 -39.1 0
endloop
endfacet
facet normal 0.1 1 0
outer loop
vertex -54.5 -37.1 -1.2
vertex -56.2 -36.9 -1.2
vertex -56.2 -36.9 0
endloop
endfacet
facet normal 0.1 1 0
outer loop
vertex -54.5 -37.1 -1.2
vertex -56.2 -36.9 0
vertex -54.5 -37.1 0
endloop
endfacet
facet normal 0 0 1
outer loop
vertex -11.7 -20 0
vertex -9.6 -19.2 0
vertex -12.1 -18.5 0
endloop
endfacet
facet normal 0 0 1
outer loop
vertex -10.1 -17.5 0
vertex -8.9 -15.6 0
vertex -12.1 -18.5 0
endloop
endfacet
facet normal 0 0 1
outer loop
vertex -9.6 -19.2 0
vertex -10.1 -17.5 0
vertex -12.1 -18.5 0
endloop
endfacet
facet normal -1 -0.3 0
outer loop
vertex -12.1 -18.5 -1.2
vertex -11.7 -20 -1.2
vertex -11.7 -20 0
endloop
endfacet
facet normal -1 -0.3 0
outer loop
vertex -12.1 -18.5 -1.2
vertex -11.7 -20 0
vertex -12.1 -18.5 0
endloop
endfacet
facet normal 0.4 -0.9 0
outer loop
vertex -11.7 -20 -1.2
vertex -9.6 -19.2 -1.2
vertex -9.6 -19.2 0
endloop
endfacet
facet normal 0.4 -0.9 0
outer loop
vertex -11.7 -20 -1.2
vertex -9.6 -19.2 0
vertex -11.7 -20 0
endloop
endfacet
facet normal 1 0.3 0
outer loop
vertex -9.6 -19.2 -1.2
vertex -10.1 -17.5 -1.2
vertex -10.1 -17.5 0
endloop
endfacet
facet normal 1 0.3 0
outer loop
vertex -9.6 -19.2 -1.2
vertex -10.1 -17.5 0
vertex -9.6 -19.2 0
endloop
endfacet
facet normal 0.8 -0.5 0
outer loop
vertex -10.1 -17.5 -1.2
vertex -8.9 -15.6 -1.2
vertex -8.9 -15.6 0
endloop
endfacet
facet normal 0.8 -0.5 0
outer loop
vertex -10.1 -17.5 -1.2
vertex -8.9 -15.6 0
vertex -10.1 -17.5 0
endloop
endfacet
facet normal -0.7 0.7 0
outer loop
vertex -8.9 -15.6 -1.2
vertex -12.1 -18.5 -1.2
vertex -12.1 -18.5 0
endloop
endfacet
facet normal -0.7 0.7 0
outer loop
vertex -8.9 -15.6 -1.2
vertex -12.1 -18.5 0
vertex -8.9 -15.6 0
endloop
endfacet
facet normal 0.3 0.1 0.9
outer loop
vertex 21.6 26.1 0
vertex 21 24 0.5
vertex 22.5 23.4 0
endloop
endfacet
facet normal -0.4 0.3 0.9
outer loop
vertex 19.7 23.5 0
vertex 21 24 0.5
vertex 21.6 26.1 0
endloop
endfacet
facet normal 0 0 1
outer loop
vertex 21.8 23.3 0
vertex 21.8 21.3 0
vertex 22.5 23.4 0
endloop
endfacet
facet normal 0.1 -0.5 0.9
outer loop
vertex 21 24 0.5
vertex 21.8 23.3 0
vertex 22.5 23.4 0
endloop
endfacet
facet normal -0.3 -0.2 0.9
outer loop
vertex 20.5 22.1 0
vertex 21 24 0.5
vertex 19.7 23.5 0
endloop
endfacet
facet normal 0.3 -0.3 0.9
outer loop
vertex 20.5 22.1 0
vertex 21.8 23.3 0
vertex 21 24 0.5
endloop
endfacet
facet normal 0 0 1
outer loop
vertex 21.8 23.3 0
vertex 20.5 22.1 0
vertex 21.8 21.3 0
endloop
endfacet
facet normal 0 0 1
outer loop
vertex 21.8 21.3 0
vertex 20.5 22.1 0
vertex 19.5 20.3 0
endloop
endfacet
facet normal -0.8 0.6 0
outer loop
vertex 21.6 26.1 -1.2
vertex 19.7 23.5 -1.2
vertex 19.7 23.5 0
endloop
endfacet
facet normal -0.8 0.6 0
outer loop
vertex 21.6 26.1 -1.2
vertex 19.7 23.5 0
vertex 21.6 26.1 0
endloop
endfacet
facet normal -0.9 -0.5 0
outer loop
vertex 19.7 23.5 -1.2
vertex 20.5 22.1 -1.2
vertex 20.5 22.1 0
endloop
endfacet
facet normal -0.9 -0.5 0
outer loop
vertex 19.7 23.5 -1.2
vertex 20.5 22.1 0
vertex 19.7 23.5 0
endloop
endfacet
facet normal -0.9 0.5 0
outer loop
vertex 20.5 22.1 -1.2
vertex 19.5 20.3 -1.2
vertex 19.5 20.3 0
endloop
endfacet
facet normal -0.9 0.5 0
outer loop
vertex 20.5 22.1 -1.2
vertex 19.5 20.3 0
vertex 20.5 22.1 0
endloop
endfacet
facet normal 0.4 -0.9 0
outer loop
vertex 19.5 20.3 -1.2
vertex 21.8 21.3 -1.2
vertex 21.8 21.3 0
endloop
endfacet
facet normal 0.4 -0.9 0
outer loop
vertex 19.5 20.3 -1.2
vertex 21.8 21.3 0
vertex 19.5 20.3 0
endloop
endfacet
facet normal 0.9 -0.3 0
outer loop
vertex 21.8 21.3 -1.2
vertex 22.5 23.4 -1.2
vertex 22.5 23.4 0
endloop
endfacet
facet normal 0.9 -0.3 0
outer loop
vertex 21.8 21.3 -1.2
vertex 22.5 23.4 0
vertex 21.8 21.3 0
endloop
endfacet
facet normal -0.1 1 0
outer loop
vertex 22.5 23.4 -1.2
vertex 21.8 23.3 -1.2
vertex 21.8 23.3 0
endloop
endfacet
facet normal -0.1 1 0
outer loop
vertex 22.5 23.4 -1.2
vertex 21.8 23.3 0
vertex 22.5 23.4 0
endloop
endfacet
facet normal 1 0.1 0
outer loop
vertex 21.8 23.3 -1.2
vertex 21.6 26.1 -1.2
vertex 21.6 26.1 0
endloop
endfacet
facet normal 1 0.1 0
outer loop
vertex 21.8 23.3 -1.2
vertex 21.6 26.1 0
vertex 21.8 23.3 0
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 38.7 1.4 -5.9
vertex 38.7 -1.2 -8.5
vertex 36.1 1.4 -8.5
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 38.7 1.4 -5.9
vertex 36.1 1.4 -8.5
vertex 36.1 -1.2 -5.9
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 38.7 1.4 -5.9
vertex 36.1 -1.2 -5.9
vertex 38.7 -1.2 -8.5
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 38.7 -1.2 -8.5
vertex 36.1 -1.2 -5.9
vertex 36.1 1.4 -8.5
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 68.4 65.4 -6.1
vertex 68.4 62.4 -9.1
vertex 65.4 65.4 -9.1
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 68.4 65.4 -6.1
vertex 65.4 65.4 -9.1
vertex 65.4 62.4 -6.1
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 68.4 65.4 -6.1
vertex 65.4 62.4 -6.1
vertex 68.4 62.4 -9.1
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 68.4 62.4 -9.1
vertex 65.4 62.4 -6.1
vertex 65.4 65.4 -9.1
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 28.4 51.2 0.9
vertex 28.4 46.6 -3.7
vertex 23.8 51.2 -3.7
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 28.4 51.2 0.9
vertex 23.8 51.2 -3.7
vertex 23.8 46.6 0.9
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 28.4 51.2 0.9
vertex 23.8 46.6 0.9
vertex 28.4 46.6 -3.7
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 28.4 46.6 -3.7
vertex 23.8 46.6 0.9
vertex 23.8 51.2 -3.7
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 27 60.8 1.3
vertex 27 57 -2.5
vertex 23.2 60.8 -2.5
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 27 60.8 1.3
vertex 23.2 60.8 -2.5
vertex 23.2 57 1.3
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 27 60.8 1.3
vertex 23.2 57 1.3
vertex 27 57 -2.5
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 27 57 -2.5
vertex 23.2 57 1.3
vertex 23.2 60.8 -2.5
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 28.6 -3.6 -0.9
vertex 28.6 -6.2 -3.5
vertex 26 -3.6 -3.5
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 28.6 -3.6 -0.9
vertex 26 -3.6 -3.5
vertex 26 -6.2 -0.9
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 28.6 -3.6 -0.9
vertex 26 -6.2 -0.9
vertex 28.6 -6.2 -3.5
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 28.6 -6.2 -3.5
vertex 26 -6.2 -0.9
vertex 26 -3.6 -3.5
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex -39.1 -24.7 -10
vertex -39.1 -27.9 -13.2
vertex -42.3 -24.7 -13.2
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex -39.1 -24.7 -10
vertex -42.3 -24.7 -13.2
vertex -42.3 -27.9 -10
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex -39.1 -24.7 -10
vertex -42.3 -27.9 -10
vertex -39.1 -27.9 -13.2
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex -39.1 -27.9 -13.2
vertex -42.3 -27.9 -10
vertex -42.3 -24.7 -13.2
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex -17.4 -4.9 -0.1
vertex -17.4 -7.7 -2.9
vertex -20.2 -4.9 -2.9
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex -17.4 -4.9 -0.1
vertex -20.2 -4.9 -2.9
vertex -20.2 -7.7 -0.1
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex -17.4 -4.9 -0.1
vertex -20.2 -7.7 -0.1
vertex -17.4 -7.7 -2.9
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex -17.4 -7.7 -2.9
vertex -20.2 -7.7 -0.1
vertex -20.2 -4.9 -2.9
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 9.6 -24.6 -37
vertex 9.6 -28.2 -40.6
vertex 6 -24.6 -40.6
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 9.6 -24.6 -37
vertex 6 -24.6 -40.6
vertex 6 -28.2 -37
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 9.6 -24.6 -37
vertex 6 -28.2 -37
vertex 9.6 -28.2 -40.6
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 9.6 -28.2 -40.6
vertex 6 -28.2 -37
vertex 6 -24.6 -40.6
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 28.5 -55.3 -39.3
vertex 28.5 -58.1 -42.1
vertex 25.7 -55.3 -42.1
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 28.5 -55.3 -39.3
vertex 25.7 -55.3 -42.1
vertex 25.7 -58.1 -39.3
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 28.5 -55.3 -39.3
vertex 25.7 -58.1 -39.3
vertex 28.5 -58.1 -42.1
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 28.5 -58.1 -42.1
vertex 25.7 -58.1 -39.3
vertex 25.7 -55.3 -42.1
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex -34.2 -37.6 -1.4
vertex -34.2 -41.4 -5.2
vertex -38 -37.6 -5.2
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex -34.2 -37.6 -1.4
vertex -38 -37.6 -5.2
vertex -38 -41.4 -1.4
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex -34.2 -37.6 -1.4
vertex -38 -41.4 -1.4
vertex -34.2 -41.4 -5.2
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex -34.2 -41.4 -5.2
vertex -38 -41.4 -1.4
vertex -38 -37.6 -5.2
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 15.7 -0.1 1.5
vertex 15.7 -3.5 -1.9
vertex 12.3 -0.1 -1.9
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 15.7 -0.1 1.5
vertex 12.3 -0.1 -1.9
vertex 12.3 -3.5 1.5
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 15.7 -0.1 1.5
vertex 12.3 -3.5 1.5
vertex 15.7 -3.5 -1.9
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 15.7 -3.5 -1.9
vertex 12.3 -3.5 1.5
vertex 12.3 -0.1 -1.9
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 52.7 -18.6 0.3
vertex 52.7 -21.8 -2.9
vertex 49.5 -18.6 -2.9
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 52.7 -18.6 0.3
vertex 49.5 -18.6 -2.9
vertex 49.5 -21.8 0.3
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 52.7 -18.6 0.3
vertex 49.5 -21.8 0.3
vertex 52.7 -21.8 -2.9
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 52.7 -21.8 -2.9
vertex 49.5 -21.8 0.3
vertex 49.5 -18.6 -2.9
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 87.1 95.1 -0.2
vertex 87.1 92.3 -3
vertex 84.3 95.1 -3
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 87.1 95.1 -0.2
vertex 84.3 95.1 -3
vertex 84.3 92.3 -0.2
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 87.1 95.1 -0.2
vertex 84.3 92.3 -0.2
vertex 87.1 92.3 -3
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 87.1 92.3 -3
vertex 84.3 92.3 -0.2
vertex 84.3 95.1 -3
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 40.4 50.2 -0.1
vertex 40.4 47.2 -3.1
vertex 37.4 50.2 -3.1
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 40.4 50.2 -0.1
vertex 37.4 50.2 -3.1
vertex 37.4 47.2 -0.1
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 40.4 50.2 -0.1
vertex 37.4 47.2 -0.1
vertex 40.4 47.2 -3.1
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 40.4 47.2 -3.1
vertex 37.4 47.2 -0.1
vertex 37.4 50.2 -3.1
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex -30.6 -31.5 0.9
vertex -30.6 -34.1 -1.7
vertex -33.2 -31.5 -1.7
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex -30.6 -31.5 0.9
vertex -33.2 -31.5 -1.7
vertex -33.2 -34.1 0.9
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex -30.6 -31.5 0.9
vertex -33.2 -34.1 0.9
vertex -30.6 -34.1 -1.7
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex -30.6 -34.1 -1.7
vertex -33.2 -34.1 0.9
vertex -33.2 -31.5 -1.7
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 53.3 22 1
vertex 53.3 19 -2
vertex 50.3 22 -2
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 53.3 22 1
vertex 50.3 22 -2
vertex 50.3 19 1
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 53.3 22 1
vertex 50.3 19 1
vertex 53.3 19 -2
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 53.3 19 -2
vertex 50.3 19 1
vertex 50.3 22 -2
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 38.7 0.7 0.5
vertex 38.7 -1.9 -2.1
vertex 36.1 0.7 -2.1
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 38.7 0.7 0.5
vertex 36.1 0.7 -2.1
vertex 36.1 -1.9 0.5
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 38.7 0.7 0.5
vertex 36.1 -1.9 0.5
vertex 38.7 -1.9 -2.1
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 38.7 -1.9 -2.1
vertex 36.1 -1.9 0.5
vertex 36.1 0.7 -2.1
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 46.7 7.2 0.9
vertex 46.7 4.6 -1.7
vertex 44.1 7.2 -1.7
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 46.7 7.2 0.9
vertex 44.1 7.2 -1.7
vertex 44.1 4.6 0.9
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 46.7 7.2 0.9
vertex 44.1 4.6 0.9
vertex 46.7 4.6 -1.7
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 46.7 4.6 -1.7
vertex 44.1 4.6 0.9
vertex 44.1 7.2 -1.7
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 56.2 30.6 1
vertex 56.2 28 -1.6
vertex 53.6 30.6 -1.6
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 56.2 30.6 1
vertex 53.6 30.6 -1.6
vertex 53.6 28 1
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 56.2 30.6 1
vertex 53.6 28 1
vertex 56.2 28 -1.6
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 56.2 28 -1.6
vertex 53.6 28 1
vertex 53.6 30.6 -1.6
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 94.1 91.7 1.4
vertex 94.1 88.9 -1.4
vertex 91.3 91.7 -1.4
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 94.1 91.7 1.4
vertex 91.3 91.7 -1.4
vertex 91.3 88.9 1.4
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 94.1 91.7 1.4
vertex 91.3 88.9 1.4
vertex 94.1 88.9 -1.4
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 94.1 88.9 -1.4
vertex 91.3 88.9 1.4
vertex 91.3 91.7 -1.4
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 44.5 -10.5 0.8
vertex 44.5 -13.5 -2.2
vertex 41.5 -10.5 -2.2
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 44.5 -10.5 0.8
vertex 41.5 -10.5 -2.2
vertex 41.5 -13.5 0.8
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 44.5 -10.5 0.8
vertex 41.5 -13.5 0.8
vertex 44.5 -13.5 -2.2
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 44.5 -13.5 -2.2
vertex 41.5 -13.5 0.8
vertex 41.5 -10.5 -2.2
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 33.5 -14.2 1.1
vertex 33.5 -16.8 -1.5
vertex 30.9 -14.2 -1.5
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 33.5 -14.2 1.1
vertex 30.9 -14.2 -1.5
vertex 30.9 -16.8 1.1
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 33.5 -14.2 1.1
vertex 30.9 -16.8 1.1
vertex 33.5 -16.8 -1.5
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 33.5 -16.8 -1.5
vertex 30.9 -16.8 1.1
vertex 30.9 -14.2 -1.5
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 50.9 45.8 0.9
vertex 50.9 42.6 -2.3
vertex 47.7 45.8 -2.3
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 50.9 45.8 0.9
vertex 47.7 45.8 -2.3
vertex 47.7 42.6 0.9
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 50.9 45.8 0.9
vertex 47.7 42.6 0.9
vertex 50.9 42.6 -2.3
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 50.9 42.6 -2.3
vertex 47.7 42.6 0.9
vertex 47.7 45.8 -2.3
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 58.4 76.4 0.4
vertex 58.4 73.2 -2.8
vertex 55.2 76.4 -2.8
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 58.4 76.4 0.4
vertex 55.2 76.4 -2.8
vertex 55.2 73.2 0.4
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 58.4 76.4 0.4
vertex 55.2 73.2 0.4
vertex 58.4 73.2 -2.8
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 58.4 73.2 -2.8
vertex 55.2 73.2 0.4
vertex 55.2 76.4 -2.8
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 54.2 13.6 1.2
vertex 54.2 10.6 -1.8
vertex 51.2 13.6 -1.8
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 54.2 13.6 1.2
vertex 51.2 13.6 -1.8
vertex 51.2 10.6 1.2
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 54.2 13.6 1.2
vertex 51.2 10.6 1.2
vertex 54.2 10.6 -1.8
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 54.2 10.6 -1.8
vertex 51.2 10.6 1.2
vertex 51.2 13.6 -1.8
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 53.9 13.9 -1.9
vertex 53.9 10.7 -5.1
vertex 50.7 13.9 -5.1
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 53.9 13.9 -1.9
vertex 50.7 13.9 -5.1
vertex 50.7 10.7 -1.9
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 53.9 13.9 -1.9
vertex 50.7 10.7 -1.9
vertex 53.9 10.7 -5.1
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 53.9 10.7 -5.1
vertex 50.7 10.7 -1.9
vertex 50.7 13.9 -5.1
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex -35.6 -42.4 1.1
vertex -35.6 -45.6 -2.1
vertex -38.8 -42.4 -2.1
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex -35.6 -42.4 1.1
vertex -38.8 -42.4 -2.1
vertex -38.8 -45.6 1.1
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex -35.6 -42.4 1.1
vertex -38.8 -45.6 1.1
vertex -35.6 -45.6 -2.1
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex -35.6 -45.6 -2.1
vertex -38.8 -45.6 1.1
vertex -38.8 -42.4 -2.1
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 46.6 -67.8 -0.5
vertex 46.6 -70.8 -3.5
vertex 43.6 -67.8 -3.5
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 46.6 -67.8 -0.5
vertex 43.6 -67.8 -3.5
vertex 43.6 -70.8 -0.5
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 46.6 -67.8 -0.5
vertex 43.6 -70.8 -0.5
vertex 46.6 -70.8 -3.5
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 46.6 -70.8 -3.5
vertex 43.6 -70.8 -0.5
vertex 43.6 -67.8 -3.5
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 42.3 -4.4 1
vertex 42.3 -7.6 -2.2
vertex 39.1 -4.4 -2.2
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 42.3 -4.4 1
vertex 39.1 -4.4 -2.2
vertex 39.1 -7.6 1
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 42.3 -4.4 1
vertex 39.1 -7.6 1
vertex 42.3 -7.6 -2.2
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 42.3 -7.6 -2.2
vertex 39.1 -7.6 1
vertex 39.1 -4.4 -2.2
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 54 83.6 -0.4
vertex 54 81 -3
vertex 51.4 83.6 -3
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 54 83.6 -0.4
vertex 51.4 83.6 -3
vertex 51.4 81 -0.4
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 54 83.6 -0.4
vertex 51.4 81 -0.4
vertex 54 81 -3
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 54 81 -3
vertex 51.4 81 -0.4
vertex 51.4 83.6 -3
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 65.8 76.2 0.4
vertex 65.8 73.6 -2.2
vertex 63.2 76.2 -2.2
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 65.8 76.2 0.4
vertex 63.2 76.2 -2.2
vertex 63.2 73.6 0.4
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 65.8 76.2 0.4
vertex 63.2 73.6 0.4
vertex 65.8 73.6 -2.2
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 65.8 73.6 -2.2
vertex 63.2 73.6 0.4
vertex 63.2 76.2 -2.2
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 71.6 68.4 0.8
vertex 71.6 65.6 -2
vertex 68.8 68.4 -2
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 71.6 68.4 0.8
vertex 68.8 68.4 -2
vertex 68.8 65.6 0.8
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 71.6 68.4 0.8
vertex 68.8 65.6 0.8
vertex 71.6 65.6 -2
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 71.6 65.6 -2
vertex 68.8 65.6 0.8
vertex 68.8 68.4 -2
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 18.6 -62 -3.6
vertex 18.6 -65 -6.6
vertex 15.6 -62 -6.6
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 18.6 -62 -3.6
vertex 15.6 -62 -6.6
vertex 15.6 -65 -3.6
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 18.6 -62 -3.6
vertex 15.6 -65 -3.6
vertex 18.6 -65 -6.6
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 18.6 -65 -6.6
vertex 15.6 -65 -3.6
vertex 15.6 -62 -6.6
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 51 -57 -7.1
vertex 51 -60 -10.1
vertex 48 -57 -10.1
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 51 -57 -7.1
vertex 48 -57 -10.1
vertex 48 -60 -7.1
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 51 -57 -7.1
vertex 48 -60 -7.1
vertex 51 -60 -10.1
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 51 -60 -10.1
vertex 48 -60 -7.1
vertex 48 -57 -10.1
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 23.7 -43.8 -2.3
vertex 23.7 -47 -5.5
vertex 20.5 -43.8 -5.5
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 23.7 -43.8 -2.3
vertex 20.5 -43.8 -5.5
vertex 20.5 -47 -2.3
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 23.7 -43.8 -2.3
vertex 20.5 -47 -2.3
vertex 23.7 -47 -5.5
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 23.7 -47 -5.5
vertex 20.5 -47 -2.3
vertex 20.5 -43.8 -5.5
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 68.3 46.1 0.5
vertex 68.3 43.3 -2.3
vertex 65.5 46.1 -2.3
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 68.3 46.1 0.5
vertex 65.5 46.1 -2.3
vertex 65.5 43.3 0.5
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 68.3 46.1 0.5
vertex 65.5 43.3 0.5
vertex 68.3 43.3 -2.3
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 68.3 43.3 -2.3
vertex 65.5 43.3 0.5
vertex 65.5 46.1 -2.3
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 67.9 43.4 1.5
vertex 67.9 40.4 -1.5
vertex 64.9 43.4 -1.5
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 67.9 43.4 1.5
vertex 64.9 43.4 -1.5
vertex 64.9 40.4 1.5
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 67.9 43.4 1.5
vertex 64.9 40.4 1.5
vertex 67.9 40.4 -1.5
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 67.9 40.4 -1.5
vertex 64.9 40.4 1.5
vertex 64.9 43.4 -1.5
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 62.1 47.1 1.9
vertex 62.1 43.3 -1.9
vertex 58.3 47.1 -1.9
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 62.1 47.1 1.9
vertex 58.3 47.1 -1.9
vertex 58.3 43.3 1.9
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 62.1 47.1 1.9
vertex 58.3 43.3 1.9
vertex 62.1 43.3 -1.9
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 62.1 43.3 -1.9
vertex 58.3 43.3 1.9
vertex 58.3 47.1 -1.9
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 31 -11.8 1.4
vertex 31 -14.8 -1.6
vertex 28 -11.8 -1.6
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 31 -11.8 1.4
vertex 28 -11.8 -1.6
vertex 28 -14.8 1.4
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 31 -11.8 1.4
vertex 28 -14.8 1.4
vertex 31 -14.8 -1.6
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 31 -14.8 -1.6
vertex 28 -14.8 1.4
vertex 28 -11.8 -1.6
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 92 81.9 -0.6
vertex 92 79.3 -3.2
vertex 89.4 81.9 -3.2
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 92 81.9 -0.6
vertex 89.4 81.9 -3.2
vertex 89.4 79.3 -0.6
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 92 81.9 -0.6
vertex 89.4 79.3 -0.6
vertex 92 79.3 -3.2
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 92 79.3 -3.2
vertex 89.4 79.3 -0.6
vertex 89.4 81.9 -3.2
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex -2 -4 -2.4
vertex -2 -6.6 -5
vertex -4.6 -4 -5
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex -2 -4 -2.4
vertex -4.6 -4 -5
vertex -4.6 -6.6 -2.4
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex -2 -4 -2.4
vertex -4.6 -6.6 -2.4
vertex -2 -6.6 -5
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex -2 -6.6 -5
vertex -4.6 -6.6 -2.4
vertex -4.6 -4 -5
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex -39.7 69.1 -58.2
vertex -39.7 66.3 -61
vertex -42.5 69.1 -61
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex -39.7 69.1 -58.2
vertex -42.5 69.1 -61
vertex -42.5 66.3 -58.2
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex -39.7 69.1 -58.2
vertex -42.5 66.3 -58.2
vertex -39.7 66.3 -61
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex -39.7 66.3 -61
vertex -42.5 66.3 -58.2
vertex -42.5 69.1 -61
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 26.1 -30.2 -4.4
vertex 26.1 -33.4 -7.6
vertex 22.9 -30.2 -7.6
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 26.1 -30.2 -4.4
vertex 22.9 -30.2 -7.6
vertex 22.9 -33.4 -4.4
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 26.1 -30.2 -4.4
vertex 22.9 -33.4 -4.4
vertex 26.1 -33.4 -7.6
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 26.1 -33.4 -7.6
vertex 22.9 -33.4 -4.4
vertex 22.9 -30.2 -7.6
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 78.3 42.5 1.1
vertex 78.3 39.9 -1.5
vertex 75.7 42.5 -1.5
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 78.3 42.5 1.1
vertex 75.7 42.5 -1.5
vertex 75.7 39.9 1.1
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 78.3 42.5 1.1
vertex 75.7 39.9 1.1
vertex 78.3 39.9 -1.5
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 78.3 39.9 -1.5
vertex 75.7 39.9 1.1
vertex 75.7 42.5 -1.5
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 27.6 -24 1.1
vertex 27.6 -26.8 -1.7
vertex 24.8 -24 -1.7
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 27.6 -24 1.1
vertex 24.8 -24 -1.7
vertex 24.8 -26.8 1.1
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 27.6 -24 1.1
vertex 24.8 -26.8 1.1
vertex 27.6 -26.8 -1.7
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 27.6 -26.8 -1.7
vertex 24.8 -26.8 1.1
vertex 24.8 -24 -1.7
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex -43.3 -20.7 1.1
vertex -43.3 -23.3 -1.5
vertex -45.9 -20.7 -1.5
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex -43.3 -20.7 1.1
vertex -45.9 -20.7 -1.5
vertex -45.9 -23.3 1.1
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex -43.3 -20.7 1.1
vertex -45.9 -23.3 1.1
vertex -43.3 -23.3 -1.5
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex -43.3 -23.3 -1.5
vertex -45.9 -23.3 1.1
vertex -45.9 -20.7 -1.5
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 56.5 70.1 0.8
vertex 56.5 67.3 -2
vertex 53.7 70.1 -2
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 56.5 70.1 0.8
vertex 53.7 70.1 -2
vertex 53.7 67.3 0.8
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 56.5 70.1 0.8
vertex 53.7 67.3 0.8
vertex 56.5 67.3 -2
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 56.5 67.3 -2
vertex 53.7 67.3 0.8
vertex 53.7 70.1 -2
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 51.7 63.8 -5
vertex 51.7 61 -7.8
vertex 48.9 63.8 -7.8
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 51.7 63.8 -5
vertex 48.9 63.8 -7.8
vertex 48.9 61 -5
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 51.7 63.8 -5
vertex 48.9 61 -5
vertex 51.7 61 -7.8
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 51.7 61 -7.8
vertex 48.9 61 -5
vertex 48.9 63.8 -7.8
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 66.3 41.2 1.3
vertex 66.3 38.6 -1.3
vertex 63.7 41.2 -1.3
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 66.3 41.2 1.3
vertex 63.7 41.2 -1.3
vertex 63.7 38.6 1.3
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 66.3 41.2 1.3
vertex 63.7 38.6 1.3
vertex 66.3 38.6 -1.3
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 66.3 38.6 -1.3
vertex 63.7 38.6 1.3
vertex 63.7 41.2 -1.3
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 67.7 42 1.8
vertex 67.7 38.4 -1.8
vertex 64.1 42 -1.8
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 67.7 42 1.8
vertex 64.1 42 -1.8
vertex 64.1 38.4 1.8
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 67.7 42 1.8
vertex 64.1 38.4 1.8
vertex 67.7 38.4 -1.8
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 67.7 38.4 -1.8
vertex 64.1 38.4 1.8
vertex 64.1 42 -1.8
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 65.3 33.3 1.3
vertex 65.3 30.7 -1.3
vertex 62.7 33.3 -1.3
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 65.3 33.3 1.3
vertex 62.7 33.3 -1.3
vertex 62.7 30.7 1.3
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 65.3 33.3 1.3
vertex 62.7 30.7 1.3
vertex 65.3 30.7 -1.3
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 65.3 30.7 -1.3
vertex 62.7 30.7 1.3
vertex 62.7 33.3 -1.3
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 58.7 -34.9 -3.7
vertex 58.7 -37.5 -6.3
vertex 56.1 -34.9 -6.3
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 58.7 -34.9 -3.7
vertex 56.1 -34.9 -6.3
vertex 56.1 -37.5 -3.7
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 58.7 -34.9 -3.7
vertex 56.1 -37.5 -3.7
vertex 58.7 -37.5 -6.3
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 58.7 -37.5 -6.3
vertex 56.1 -37.5 -3.7
vertex 56.1 -34.9 -6.3
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 40.9 68.4 0.1
vertex 40.9 65.8 -2.5
vertex 38.3 68.4 -2.5
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 40.9 68.4 0.1
vertex 38.3 68.4 -2.5
vertex 38.3 65.8 0.1
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 40.9 68.4 0.1
vertex 38.3 65.8 0.1
vertex 40.9 65.8 -2.5
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 40.9 65.8 -2.5
vertex 38.3 65.8 0.1
vertex 38.3 68.4 -2.5
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 35 -64.8 -2.5
vertex 35 -68 -5.7
vertex 31.8 -64.8 -5.7
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 35 -64.8 -2.5
vertex 31.8 -64.8 -5.7
vertex 31.8 -68 -2.5
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 35 -64.8 -2.5
vertex 31.8 -68 -2.5
vertex 35 -68 -5.7
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 35 -68 -5.7
vertex 31.8 -68 -2.5
vertex 31.8 -64.8 -5.7
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 91 91.5 -2.1
vertex 91 88.9 -4.7
vertex 88.4 91.5 -4.7
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 91 91.5 -2.1
vertex 88.4 91.5 -4.7
vertex 88.4 88.9 -2.1
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 91 91.5 -2.1
vertex 88.4 88.9 -2.1
vertex 91 88.9 -4.7
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 91 88.9 -4.7
vertex 88.4 88.9 -2.1
vertex 88.4 91.5 -4.7
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 70.3 82.2 1.2
vertex 70.3 77.8 -3.2
vertex 65.9 82.2 -3.2
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 70.3 82.2 1.2
vertex 65.9 82.2 -3.2
vertex 65.9 77.8 1.2
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 70.3 82.2 1.2
vertex 65.9 77.8 1.2
vertex 70.3 77.8 -3.2
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 70.3 77.8 -3.2
vertex 65.9 77.8 1.2
vertex 65.9 82.2 -3.2
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex -17 31 -3.3
vertex -17 27.8 -6.5
vertex -20.2 31 -6.5
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex -17 31 -3.3
vertex -20.2 31 -6.5
vertex -20.2 27.8 -3.3
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex -17 31 -3.3
vertex -20.2 27.8 -3.3
vertex -17 27.8 -6.5
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex -17 27.8 -6.5
vertex -20.2 27.8 -3.3
vertex -20.2 31 -6.5
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 13 20.1 1.4
vertex 13 16.9 -1.8
vertex 9.8 20.1 -1.8
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 13 20.1 1.4
vertex 9.8 20.1 -1.8
vertex 9.8 16.9 1.4
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 13 20.1 1.4
vertex 9.8 16.9 1.4
vertex 13 16.9 -1.8
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 13 16.9 -1.8
vertex 9.8 16.9 1.4
vertex 9.8 20.1 -1.8
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 28.4 78.3 2
vertex 28.4 73.5 -2.8
vertex 23.6 78.3 -2.8
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 28.4 78.3 2
vertex 23.6 78.3 -2.8
vertex 23.6 73.5 2
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 28.4 78.3 2
vertex 23.6 73.5 2
vertex 28.4 73.5 -2.8
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 28.4 73.5 -2.8
vertex 23.6 73.5 2
vertex 23.6 78.3 -2.8
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 33.5 68.3 1.2
vertex 33.5 65.5 -1.6
vertex 30.7 68.3 -1.6
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 33.5 68.3 1.2
vertex 30.7 68.3 -1.6
vertex 30.7 65.5 1.2
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 33.5 68.3 1.2
vertex 30.7 65.5 1.2
vertex 33.5 65.5 -1.6
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 33.5 65.5 -1.6
vertex 30.7 65.5 1.2
vertex 30.7 68.3 -1.6
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 22.9 -42.1 -2.1
vertex 22.9 -45.7 -5.7
vertex 19.3 -42.1 -5.7
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 22.9 -42.1 -2.1
vertex 19.3 -42.1 -5.7
vertex 19.3 -45.7 -2.1
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 22.9 -42.1 -2.1
vertex 19.3 -45.7 -2.1
vertex 22.9 -45.7 -5.7
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 22.9 -45.7 -5.7
vertex 19.3 -45.7 -2.1
vertex 19.3 -42.1 -5.7
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 68.7 55.2 1.5
vertex 68.7 52.2 -1.5
vertex 65.7 55.2 -1.5
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 68.7 55.2 1.5
vertex 65.7 55.2 -1.5
vertex 65.7 52.2 1.5
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 68.7 55.2 1.5
vertex 65.7 52.2 1.5
vertex 68.7 52.2 -1.5
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 68.7 52.2 -1.5
vertex 65.7 52.2 1.5
vertex 65.7 55.2 -1.5
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex -40.8 -50.2 -3.5
vertex -40.8 -52.8 -6.1
vertex -43.4 -50.2 -6.1
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex -40.8 -50.2 -3.5
vertex -43.4 -50.2 -6.1
vertex -43.4 -52.8 -3.5
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex -40.8 -50.2 -3.5
vertex -43.4 -52.8 -3.5
vertex -40.8 -52.8 -6.1
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex -40.8 -52.8 -6.1
vertex -43.4 -52.8 -3.5
vertex -43.4 -50.2 -6.1
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex -18.2 72.1 -3.5
vertex -18.2 68.1 -7.5
vertex -22.2 72.1 -7.5
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex -18.2 72.1 -3.5
vertex -22.2 72.1 -7.5
vertex -22.2 68.1 -3.5
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex -18.2 72.1 -3.5
vertex -22.2 68.1 -3.5
vertex -18.2 68.1 -7.5
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex -18.2 68.1 -7.5
vertex -22.2 68.1 -3.5
vertex -22.2 72.1 -7.5
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex -25.2 60.7 -4.2
vertex -25.2 57.9 -7
vertex -28 60.7 -7
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex -25.2 60.7 -4.2
vertex -28 60.7 -7
vertex -28 57.9 -4.2
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex -25.2 60.7 -4.2
vertex -28 57.9 -4.2
vertex -25.2 57.9 -7
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex -25.2 57.9 -7
vertex -28 57.9 -4.2
vertex -28 60.7 -7
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 56.7 33 0.9
vertex 56.7 30.4 -1.7
vertex 54.1 33 -1.7
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 56.7 33 0.9
vertex 54.1 33 -1.7
vertex 54.1 30.4 0.9
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 56.7 33 0.9
vertex 54.1 30.4 0.9
vertex 56.7 30.4 -1.7
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 56.7 30.4 -1.7
vertex 54.1 30.4 0.9
vertex 54.1 33 -1.7
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 59.2 23.7 -0.9
vertex 59.2 21.1 -3.5
vertex 56.6 23.7 -3.5
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 59.2 23.7 -0.9
vertex 56.6 23.7 -3.5
vertex 56.6 21.1 -0.9
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 59.2 23.7 -0.9
vertex 56.6 21.1 -0.9
vertex 59.2 21.1 -3.5
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 59.2 21.1 -3.5
vertex 56.6 21.1 -0.9
vertex 56.6 23.7 -3.5
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 82.6 89.2 0.6
vertex 82.6 86.4 -2.2
vertex 79.8 89.2 -2.2
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 82.6 89.2 0.6
vertex 79.8 89.2 -2.2
vertex 79.8 86.4 0.6
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 82.6 89.2 0.6
vertex 79.8 86.4 0.6
vertex 82.6 86.4 -2.2
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 82.6 86.4 -2.2
vertex 79.8 86.4 0.6
vertex 79.8 89.2 -2.2
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 97 90.7 -0.1
vertex 97 85.3 -5.5
vertex 91.6 90.7 -5.5
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 97 90.7 -0.1
vertex 91.6 90.7 -5.5
vertex 91.6 85.3 -0.1
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 97 90.7 -0.1
vertex 91.6 85.3 -0.1
vertex 97 85.3 -5.5
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 97 85.3 -5.5
vertex 91.6 85.3 -0.1
vertex 91.6 90.7 -5.5
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 67.7 54.2 2.2
vertex 67.7 49.8 -2.2
vertex 63.3 54.2 -2.2
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 67.7 54.2 2.2
vertex 63.3 54.2 -2.2
vertex 63.3 49.8 2.2
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 67.7 54.2 2.2
vertex 63.3 49.8 2.2
vertex 67.7 49.8 -2.2
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 67.7 49.8 -2.2
vertex 63.3 49.8 2.2
vertex 63.3 54.2 -2.2
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 55.4 50.7 -2.9
vertex 55.4 46.9 -6.7
vertex 51.6 50.7 -6.7
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 55.4 50.7 -2.9
vertex 51.6 50.7 -6.7
vertex 51.6 46.9 -2.9
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 55.4 50.7 -2.9
vertex 51.6 46.9 -2.9
vertex 55.4 46.9 -6.7
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 55.4 46.9 -6.7
vertex 51.6 46.9 -2.9
vertex 51.6 50.7 -6.7
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 50.2 2.1 -2.9
vertex 50.2 -0.7 -5.7
vertex 47.4 2.1 -5.7
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 50.2 2.1 -2.9
vertex 47.4 2.1 -5.7
vertex 47.4 -0.7 -2.9
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 50.2 2.1 -2.9
vertex 47.4 -0.7 -2.9
vertex 50.2 -0.7 -5.7
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 50.2 -0.7 -5.7
vertex 47.4 -0.7 -2.9
vertex 47.4 2.1 -5.7
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex -6.8 -13.5 0.4
vertex -6.8 -17.5 -3.6
vertex -10.8 -13.5 -3.6
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex -6.8 -13.5 0.4
vertex -10.8 -13.5 -3.6
vertex -10.8 -17.5 0.4
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex -6.8 -13.5 0.4
vertex -10.8 -17.5 0.4
vertex -6.8 -17.5 -3.6
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex -6.8 -17.5 -3.6
vertex -10.8 -17.5 0.4
vertex -10.8 -13.5 -3.6
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex -3.9 24.9 -37.6
vertex -3.9 22.1 -40.4
vertex -6.7 24.9 -40.4
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex -3.9 24.9 -37.6
vertex -6.7 24.9 -40.4
vertex -6.7 22.1 -37.6
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex -3.9 24.9 -37.6
vertex -6.7 22.1 -37.6
vertex -3.9 22.1 -40.4
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex -3.9 22.1 -40.4
vertex -6.7 22.1 -37.6
vertex -6.7 24.9 -40.4
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 79.4 96.1 -13.4
vertex 79.4 93.5 -16
vertex 76.8 96.1 -16
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 79.4 96.1 -13.4
vertex 76.8 96.1 -16
vertex 76.8 93.5 -13.4
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 79.4 96.1 -13.4
vertex 76.8 93.5 -13.4
vertex 79.4 93.5 -16
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 79.4 93.5 -16
vertex 76.8 93.5 -13.4
vertex 76.8 96.1 -16
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 84.4 98.9 -18.4
vertex 84.4 96.1 -21.2
vertex 81.6 98.9 -21.2
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 84.4 98.9 -18.4
vertex 81.6 98.9 -21.2
vertex 81.6 96.1 -18.4
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 84.4 98.9 -18.4
vertex 81.6 96.1 -18.4
vertex 84.4 96.1 -21.2
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 84.4 96.1 -21.2
vertex 81.6 96.1 -18.4
vertex 81.6 98.9 -21.2
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 59.6 18.2 -4.1
vertex 59.6 14.8 -7.5
vertex 56.2 18.2 -7.5
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 59.6 18.2 -4.1
vertex 56.2 18.2 -7.5
vertex 56.2 14.8 -4.1
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 59.6 18.2 -4.1
vertex 56.2 14.8 -4.1
vertex 59.6 14.8 -7.5
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 59.6 14.8 -7.5
vertex 56.2 14.8 -4.1
vertex 56.2 18.2 -7.5
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 41.4 34.6 0.4
vertex 41.4 32 -2.2
vertex 38.8 34.6 -2.2
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 41.4 34.6 0.4
vertex 38.8 34.6 -2.2
vertex 38.8 32 0.4
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 41.4 34.6 0.4
vertex 38.8 32 0.4
vertex 41.4 32 -2.2
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 41.4 32 -2.2
vertex 38.8 32 0.4
vertex 38.8 34.6 -2.2
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 38.8 -48.8 0.1
vertex 38.8 -51.6 -2.7
vertex 36 -48.8 -2.7
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 38.8 -48.8 0.1
vertex 36 -48.8 -2.7
vertex 36 -51.6 0.1
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 38.8 -48.8 0.1
vertex 36 -51.6 0.1
vertex 38.8 -51.6 -2.7
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 38.8 -51.6 -2.7
vertex 36 -51.6 0.1
vertex 36 -48.8 -2.7
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 48.6 -1.3 -3.7
vertex 48.6 -4.3 -6.7
vertex 45.6 -1.3 -6.7
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 48.6 -1.3 -3.7
vertex 45.6 -1.3 -6.7
vertex 45.6 -4.3 -3.7
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 48.6 -1.3 -3.7
vertex 45.6 -4.3 -3.7
vertex 48.6 -4.3 -6.7
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 48.6 -4.3 -6.7
vertex 45.6 -4.3 -3.7
vertex 45.6 -1.3 -6.7
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex -44.5 -57.7 -2.3
vertex -44.5 -60.7 -5.3
vertex -47.5 -57.7 -5.3
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex -44.5 -57.7 -2.3
vertex -47.5 -57.7 -5.3
vertex -47.5 -60.7 -2.3
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex -44.5 -57.7 -2.3
vertex -47.5 -60.7 -2.3
vertex -44.5 -60.7 -5.3
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex -44.5 -60.7 -5.3
vertex -47.5 -60.7 -2.3
vertex -47.5 -57.7 -5.3
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex -35.9 -44.2 -1.6
vertex -35.9 -47.8 -5.2
vertex -39.5 -44.2 -5.2
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex -35.9 -44.2 -1.6
vertex -39.5 -44.2 -5.2
vertex -39.5 -47.8 -1.6
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex -35.9 -44.2 -1.6
vertex -39.5 -47.8 -1.6
vertex -35.9 -47.8 -5.2
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex -35.9 -47.8 -5.2
vertex -39.5 -47.8 -1.6
vertex -39.5 -44.2 -5.2
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 50.1 -15.5 -4.3
vertex 50.1 -18.3 -7.1
vertex 47.3 -15.5 -7.1
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 50.1 -15.5 -4.3
vertex 47.3 -15.5 -7.1
vertex 47.3 -18.3 -4.3
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 50.1 -15.5 -4.3
vertex 47.3 -18.3 -4.3
vertex 50.1 -18.3 -7.1
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 50.1 -18.3 -7.1
vertex 47.3 -18.3 -4.3
vertex 47.3 -15.5 -7.1
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 26.8 81 -23.9
vertex 26.8 78 -26.9
vertex 23.8 81 -26.9
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 26.8 81 -23.9
vertex 23.8 81 -26.9
vertex 23.8 78 -23.9
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 26.8 81 -23.9
vertex 23.8 78 -23.9
vertex 26.8 78 -26.9
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 26.8 78 -26.9
vertex 23.8 78 -23.9
vertex 23.8 81 -26.9
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex -51.6 -41.7 0.4
vertex -51.6 -44.9 -2.8
vertex -54.8 -41.7 -2.8
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex -51.6 -41.7 0.4
vertex -54.8 -41.7 -2.8
vertex -54.8 -44.9 0.4
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex -51.6 -41.7 0.4
vertex -54.8 -44.9 0.4
vertex -51.6 -44.9 -2.8
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex -51.6 -44.9 -2.8
vertex -54.8 -44.9 0.4
vertex -54.8 -41.7 -2.8
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 15 -15.3 -1
vertex 15 -17.9 -3.6
vertex 12.4 -15.3 -3.6
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 15 -15.3 -1
vertex 12.4 -15.3 -3.6
vertex 12.4 -17.9 -1
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 15 -15.3 -1
vertex 12.4 -17.9 -1
vertex 15 -17.9 -3.6
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 15 -17.9 -3.6
vertex 12.4 -17.9 -1
vertex 12.4 -15.3 -3.6
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex -38.1 -14.9 0.8
vertex -38.1 -18.1 -2.4
vertex -41.3 -14.9 -2.4
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex -38.1 -14.9 0.8
vertex -41.3 -14.9 -2.4
vertex -41.3 -18.1 0.8
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex -38.1 -14.9 0.8
vertex -41.3 -18.1 0.8
vertex -38.1 -18.1 -2.4
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex -38.1 -18.1 -2.4
vertex -41.3 -18.1 0.8
vertex -41.3 -14.9 -2.4
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 84.8 85.1 -2.4
vertex 84.8 82.5 -5
vertex 82.2 85.1 -5
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 84.8 85.1 -2.4
vertex 82.2 85.1 -5
vertex 82.2 82.5 -2.4
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 84.8 85.1 -2.4
vertex 82.2 82.5 -2.4
vertex 84.8 82.5 -5
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 84.8 82.5 -5
vertex 82.2 82.5 -2.4
vertex 82.2 85.1 -5
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 62.2 -41.3 -3.8
vertex 62.2 -44.1 -6.6
vertex 59.4 -41.3 -6.6
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 62.2 -41.3 -3.8
vertex 59.4 -41.3 -6.6
vertex 59.4 -44.1 -3.8
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 62.2 -41.3 -3.8
vertex 59.4 -44.1 -3.8
vertex 62.2 -44.1 -6.6
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 62.2 -44.1 -6.6
vertex 59.4 -44.1 -3.8
vertex 59.4 -41.3 -6.6
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 49.5 -49.8 -3.7
vertex 49.5 -52.4 -6.3
vertex 46.9 -49.8 -6.3
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 49.5 -49.8 -3.7
vertex 46.9 -49.8 -6.3
vertex 46.9 -52.4 -3.7
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 49.5 -49.8 -3.7
vertex 46.9 -52.4 -3.7
vertex 49.5 -52.4 -6.3
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 49.5 -52.4 -6.3
vertex 46.9 -52.4 -3.7
vertex 46.9 -49.8 -6.3
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 74.7 90.2 -14.2
vertex 74.7 87.6 -16.8
vertex 72.1 90.2 -16.8
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 74.7 90.2 -14.2
vertex 72.1 90.2 -16.8
vertex 72.1 87.6 -14.2
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 74.7 90.2 -14.2
vertex 72.1 87.6 -14.2
vertex 74.7 87.6 -16.8
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 74.7 87.6 -16.8
vertex 72.1 87.6 -14.2
vertex 72.1 90.2 -16.8
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 60.8 -54.4 -2
vertex 60.8 -57 -4.6
vertex 58.2 -54.4 -4.6
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 60.8 -54.4 -2
vertex 58.2 -54.4 -4.6
vertex 58.2 -57 -2
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 60.8 -54.4 -2
vertex 58.2 -57 -2
vertex 60.8 -57 -4.6
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 60.8 -57 -4.6
vertex 58.2 -57 -2
vertex 58.2 -54.4 -4.6
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 69.2 38 0.4
vertex 69.2 35 -2.6
vertex 66.2 38 -2.6
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 69.2 38 0.4
vertex 66.2 38 -2.6
vertex 66.2 35 0.4
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 69.2 38 0.4
vertex 66.2 35 0.4
vertex 69.2 35 -2.6
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 69.2 35 -2.6
vertex 66.2 35 0.4
vertex 66.2 38 -2.6
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 43.3 44.8 0.6
vertex 43.3 42 -2.2
vertex 40.5 44.8 -2.2
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 43.3 44.8 0.6
vertex 40.5 44.8 -2.2
vertex 40.5 42 0.6
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 43.3 44.8 0.6
vertex 40.5 42 0.6
vertex 43.3 42 -2.2
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 43.3 42 -2.2
vertex 40.5 42 0.6
vertex 40.5 44.8 -2.2
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 57 -25.3 -6.6
vertex 57 -27.9 -9.2
vertex 54.4 -25.3 -9.2
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 57 -25.3 -6.6
vertex 54.4 -25.3 -9.2
vertex 54.4 -27.9 -6.6
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 57 -25.3 -6.6
vertex 54.4 -27.9 -6.6
vertex 57 -27.9 -9.2
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 57 -27.9 -9.2
vertex 54.4 -27.9 -6.6
vertex 54.4 -25.3 -9.2
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex -43.5 -57.8 -2.4
vertex -43.5 -61 -5.6
vertex -46.7 -57.8 -5.6
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex -43.5 -57.8 -2.4
vertex -46.7 -57.8 -5.6
vertex -46.7 -61 -2.4
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex -43.5 -57.8 -2.4
vertex -46.7 -61 -2.4
vertex -43.5 -61 -5.6
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex -43.5 -61 -5.6
vertex -46.7 -61 -2.4
vertex -46.7 -57.8 -5.6
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 56.7 -0.4 -3.9
vertex 56.7 -3.2 -6.7
vertex 53.9 -0.4 -6.7
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 56.7 -0.4 -3.9
vertex 53.9 -0.4 -6.7
vertex 53.9 -3.2 -3.9
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 56.7 -0.4 -3.9
vertex 53.9 -3.2 -3.9
vertex 56.7 -3.2 -6.7
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 56.7 -3.2 -6.7
vertex 53.9 -3.2 -3.9
vertex 53.9 -0.4 -6.7
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex -38.6 87 -61.4
vertex -38.6 83.2 -65.2
vertex -42.4 87 -65.2
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex -38.6 87 -61.4
vertex -42.4 87 -65.2
vertex -42.4 83.2 -61.4
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex -38.6 87 -61.4
vertex -42.4 83.2 -61.4
vertex -38.6 83.2 -65.2
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex -38.6 83.2 -65.2
vertex -42.4 83.2 -61.4
vertex -42.4 87 -65.2
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 65.5 81.6 -9.2
vertex 65.5 78.8 -12
vertex 62.7 81.6 -12
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 65.5 81.6 -9.2
vertex 62.7 81.6 -12
vertex 62.7 78.8 -9.2
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 65.5 81.6 -9.2
vertex 62.7 78.8 -9.2
vertex 65.5 78.8 -12
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 65.5 78.8 -12
vertex 62.7 78.8 -9.2
vertex 62.7 81.6 -12
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 89.2 84.8 -4.1
vertex 89.2 81.2 -7.7
vertex 85.6 84.8 -7.7
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 89.2 84.8 -4.1
vertex 85.6 84.8 -7.7
vertex 85.6 81.2 -4.1
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 89.2 84.8 -4.1
vertex 85.6 81.2 -4.1
vertex 89.2 81.2 -7.7
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 89.2 81.2 -7.7
vertex 85.6 81.2 -4.1
vertex 85.6 84.8 -7.7
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 44.1 -1.1 -3.5
vertex 44.1 -3.7 -6.1
vertex 41.5 -1.1 -6.1
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 44.1 -1.1 -3.5
vertex 41.5 -1.1 -6.1
vertex 41.5 -3.7 -3.5
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 44.1 -1.1 -3.5
vertex 41.5 -3.7 -3.5
vertex 44.1 -3.7 -6.1
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 44.1 -3.7 -6.1
vertex 41.5 -3.7 -3.5
vertex 41.5 -1.1 -6.1
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex -2.5 10.6 -0.7
vertex -2.5 7.8 -3.5
vertex -5.3 10.6 -3.5
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex -2.5 10.6 -0.7
vertex -5.3 10.6 -3.5
vertex -5.3 7.8 -0.7
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex -2.5 10.6 -0.7
vertex -5.3 7.8 -0.7
vertex -2.5 7.8 -3.5
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex -2.5 7.8 -3.5
vertex -5.3 7.8 -0.7
vertex -5.3 10.6 -3.5
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 22.6 -60.4 -51.3
vertex 22.6 -63.2 -54.1
vertex 19.8 -60.4 -54.1
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 22.6 -60.4 -51.3
vertex 19.8 -60.4 -54.1
vertex 19.8 -63.2 -51.3
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 22.6 -60.4 -51.3
vertex 19.8 -63.2 -51.3
vertex 22.6 -63.2 -54.1
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 22.6 -63.2 -54.1
vertex 19.8 -63.2 -51.3
vertex 19.8 -60.4 -54.1
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 30.9 -18.2 -0.1
vertex 30.9 -21.2 -3.1
vertex 27.9 -18.2 -3.1
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 30.9 -18.2 -0.1
vertex 27.9 -18.2 -3.1
vertex 27.9 -21.2 -0.1
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 30.9 -18.2 -0.1
vertex 27.9 -21.2 -0.1
vertex 30.9 -21.2 -3.1
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 30.9 -21.2 -3.1
vertex 27.9 -21.2 -0.1
vertex 27.9 -18.2 -3.1
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 47.2 8.6 -3.4
vertex 47.2 5.6 -6.4
vertex 44.2 8.6 -6.4
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 47.2 8.6 -3.4
vertex 44.2 8.6 -6.4
vertex 44.2 5.6 -3.4
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 47.2 8.6 -3.4
vertex 44.2 5.6 -3.4
vertex 47.2 5.6 -6.4
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 47.2 5.6 -6.4
vertex 44.2 5.6 -3.4
vertex 44.2 8.6 -6.4
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 63.9 50.1 0.3
vertex 63.9 47.5 -2.3
vertex 61.3 50.1 -2.3
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 63.9 50.1 0.3
vertex 61.3 50.1 -2.3
vertex 61.3 47.5 0.3
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 63.9 50.1 0.3
vertex 61.3 47.5 0.3
vertex 63.9 47.5 -2.3
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 63.9 47.5 -2.3
vertex 61.3 47.5 0.3
vertex 61.3 50.1 -2.3
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex -22.1 -5.7 1.1
vertex -22.1 -9.7 -2.9
vertex -26.1 -5.7 -2.9
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex -22.1 -5.7 1.1
vertex -26.1 -5.7 -2.9
vertex -26.1 -9.7 1.1
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex -22.1 -5.7 1.1
vertex -26.1 -9.7 1.1
vertex -22.1 -9.7 -2.9
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex -22.1 -9.7 -2.9
vertex -26.1 -9.7 1.1
vertex -26.1 -5.7 -2.9
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 74.7 76.4 -2.8
vertex 74.7 73.8 -5.4
vertex 72.1 76.4 -5.4
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 74.7 76.4 -2.8
vertex 72.1 76.4 -5.4
vertex 72.1 73.8 -2.8
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 74.7 76.4 -2.8
vertex 72.1 73.8 -2.8
vertex 74.7 73.8 -5.4
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 74.7 73.8 -5.4
vertex 72.1 73.8 -2.8
vertex 72.1 76.4 -5.4
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 91.9 101.1 -12.8
vertex 91.9 98.5 -15.4
vertex 89.3 101.1 -15.4
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 91.9 101.1 -12.8
vertex 89.3 101.1 -15.4
vertex 89.3 98.5 -12.8
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 91.9 101.1 -12.8
vertex 89.3 98.5 -12.8
vertex 91.9 98.5 -15.4
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 91.9 98.5 -15.4
vertex 89.3 98.5 -12.8
vertex 89.3 101.1 -15.4
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex -28.8 -18.7 -3
vertex -28.8 -21.9 -6.2
vertex -32 -18.7 -6.2
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex -28.8 -18.7 -3
vertex -32 -18.7 -6.2
vertex -32 -21.9 -3
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex -28.8 -18.7 -3
vertex -32 -21.9 -3
vertex -28.8 -21.9 -6.2
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex -28.8 -21.9 -6.2
vertex -32 -21.9 -3
vertex -32 -18.7 -6.2
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 64.1 -60.4 1.6
vertex 64.1 -63.6 -1.6
vertex 60.9 -60.4 -1.6
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 64.1 -60.4 1.6
vertex 60.9 -60.4 -1.6
vertex 60.9 -63.6 1.6
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 64.1 -60.4 1.6
vertex 60.9 -63.6 1.6
vertex 64.1 -63.6 -1.6
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 64.1 -63.6 -1.6
vertex 60.9 -63.6 1.6
vertex 60.9 -60.4 -1.6
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 55.5 58.9 -2.3
vertex 55.5 55.9 -5.3
vertex 52.5 58.9 -5.3
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 55.5 58.9 -2.3
vertex 52.5 58.9 -5.3
vertex 52.5 55.9 -2.3
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 55.5 58.9 -2.3
vertex 52.5 55.9 -2.3
vertex 55.5 55.9 -5.3
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 55.5 55.9 -5.3
vertex 52.5 55.9 -2.3
vertex 52.5 58.9 -5.3
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 46.7 40.5 -10.7
vertex 46.7 37.5 -13.7
vertex 43.7 40.5 -13.7
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 46.7 40.5 -10.7
vertex 43.7 40.5 -13.7
vertex 43.7 37.5 -10.7
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 46.7 40.5 -10.7
vertex 43.7 37.5 -10.7
vertex 46.7 37.5 -13.7
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 46.7 37.5 -13.7
vertex 43.7 37.5 -10.7
vertex 43.7 40.5 -13.7
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex -35.5 86.2 -57.1
vertex -35.5 82.6 -60.7
vertex -39.1 86.2 -60.7
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex -35.5 86.2 -57.1
vertex -39.1 86.2 -60.7
vertex -39.1 82.6 -57.1
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex -35.5 86.2 -57.1
vertex -39.1 82.6 -57.1
vertex -35.5 82.6 -60.7
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex -35.5 82.6 -60.7
vertex -39.1 82.6 -57.1
vertex -39.1 86.2 -60.7
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 59.7 -52.4 -1.3
vertex 59.7 -55.4 -4.3
vertex 56.7 -52.4 -4.3
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 59.7 -52.4 -1.3
vertex 56.7 -52.4 -4.3
vertex 56.7 -55.4 -1.3
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 59.7 -52.4 -1.3
vertex 56.7 -55.4 -1.3
vertex 59.7 -55.4 -4.3
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 59.7 -55.4 -4.3
vertex 56.7 -55.4 -1.3
vertex 56.7 -52.4 -4.3
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 83.5 84.7 -3.1
vertex 83.5 82.1 -5.7
vertex 80.9 84.7 -5.7
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 83.5 84.7 -3.1
vertex 80.9 84.7 -5.7
vertex 80.9 82.1 -3.1
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 83.5 84.7 -3.1
vertex 80.9 82.1 -3.1
vertex 83.5 82.1 -5.7
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 83.5 82.1 -5.7
vertex 80.9 82.1 -3.1
vertex 80.9 84.7 -5.7
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex -41.4 100.6 -63
vertex -41.4 97.8 -65.8
vertex -44.2 100.6 -65.8
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex -41.4 100.6 -63
vertex -44.2 100.6 -65.8
vertex -44.2 97.8 -63
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex -41.4 100.6 -63
vertex -44.2 97.8 -63
vertex -41.4 97.8 -65.8
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex -41.4 97.8 -65.8
vertex -44.2 97.8 -63
vertex -44.2 100.6 -65.8
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 54.5 35.3 -3.2
vertex 54.5 32.5 -6
vertex 51.7 35.3 -6
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 54.5 35.3 -3.2
vertex 51.7 35.3 -6
vertex 51.7 32.5 -3.2
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 54.5 35.3 -3.2
vertex 51.7 32.5 -3.2
vertex 54.5 32.5 -6
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 54.5 32.5 -6
vertex 51.7 32.5 -3.2
vertex 51.7 35.3 -6
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 56 -16.8 -2.2
vertex 56 -19.4 -4.8
vertex 53.4 -16.8 -4.8
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 56 -16.8 -2.2
vertex 53.4 -16.8 -4.8
vertex 53.4 -19.4 -2.2
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 56 -16.8 -2.2
vertex 53.4 -19.4 -2.2
vertex 56 -19.4 -4.8
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 56 -19.4 -4.8
vertex 53.4 -19.4 -2.2
vertex 53.4 -16.8 -4.8
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 54.6 7.1 -1.1
vertex 54.6 4.5 -3.7
vertex 52 7.1 -3.7
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 54.6 7.1 -1.1
vertex 52 7.1 -3.7
vertex 52 4.5 -1.1
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 54.6 7.1 -1.1
vertex 52 4.5 -1.1
vertex 54.6 4.5 -3.7
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 54.6 4.5 -3.7
vertex 52 4.5 -1.1
vertex 52 7.1 -3.7
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 95.5 91 -0.5
vertex 95.5 88.4 -3.1
vertex 92.9 91 -3.1
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 95.5 91 -0.5
vertex 92.9 91 -3.1
vertex 92.9 88.4 -0.5
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 95.5 91 -0.5
vertex 92.9 88.4 -0.5
vertex 95.5 88.4 -3.1
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 95.5 88.4 -3.1
vertex 92.9 88.4 -0.5
vertex 92.9 91 -3.1
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 50.8 34.7 -5.3
vertex 50.8 30.9 -9.1
vertex 47 34.7 -9.1
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 50.8 34.7 -5.3
vertex 47 34.7 -9.1
vertex 47 30.9 -5.3
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 50.8 34.7 -5.3
vertex 47 30.9 -5.3
vertex 50.8 30.9 -9.1
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 50.8 30.9 -9.1
vertex 47 30.9 -5.3
vertex 47 34.7 -9.1
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex -23.3 83 -52.5
vertex -23.3 80.2 -55.3
vertex -26.1 83 -55.3
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex -23.3 83 -52.5
vertex -26.1 83 -55.3
vertex -26.1 80.2 -52.5
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex -23.3 83 -52.5
vertex -26.1 80.2 -52.5
vertex -23.3 80.2 -55.3
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex -23.3 80.2 -55.3
vertex -26.1 80.2 -52.5
vertex -26.1 83 -55.3
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 69.5 69.7 -2
vertex 69.5 64.7 -7
vertex 64.5 69.7 -7
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 69.5 69.7 -2
vertex 64.5 69.7 -7
vertex 64.5 64.7 -2
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 69.5 69.7 -2
vertex 64.5 64.7 -2
vertex 69.5 64.7 -7
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 69.5 64.7 -7
vertex 64.5 64.7 -2
vertex 64.5 69.7 -7
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 60.5 24.1 -1.6
vertex 60.5 20.7 -5
vertex 57.1 24.1 -5
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 60.5 24.1 -1.6
vertex 57.1 24.1 -5
vertex 57.1 20.7 -1.6
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 60.5 24.1 -1.6
vertex 57.1 20.7 -1.6
vertex 60.5 20.7 -5
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 60.5 20.7 -5
vertex 57.1 20.7 -1.6
vertex 57.1 24.1 -5
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 11.1 -30 -38
vertex 11.1 -33 -41
vertex 8.1 -30 -41
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 11.1 -30 -38
vertex 8.1 -30 -41
vertex 8.1 -33 -38
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 11.1 -30 -38
vertex 8.1 -33 -38
vertex 11.1 -33 -41
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 11.1 -33 -41
vertex 8.1 -33 -38
vertex 8.1 -30 -41
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 55.5 -17.8 -0.7
vertex 55.5 -21 -3.9
vertex 52.3 -17.8 -3.9
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 55.5 -17.8 -0.7
vertex 52.3 -17.8 -3.9
vertex 52.3 -21 -0.7
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 55.5 -17.8 -0.7
vertex 52.3 -21 -0.7
vertex 55.5 -21 -3.9
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 55.5 -21 -3.9
vertex 52.3 -21 -0.7
vertex 52.3 -17.8 -3.9
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 9.3 -31.1 -1.9
vertex 9.3 -34.9 -5.7
vertex 5.5 -31.1 -5.7
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 9.3 -31.1 -1.9
vertex 5.5 -31.1 -5.7
vertex 5.5 -34.9 -1.9
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 9.3 -31.1 -1.9
vertex 5.5 -34.9 -1.9
vertex 9.3 -34.9 -5.7
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 9.3 -34.9 -5.7
vertex 5.5 -34.9 -1.9
vertex 5.5 -31.1 -5.7
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 12.7 -29.7 -2.3
vertex 12.7 -33.9 -6.5
vertex 8.5 -29.7 -6.5
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 12.7 -29.7 -2.3
vertex 8.5 -29.7 -6.5
vertex 8.5 -33.9 -2.3
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 12.7 -29.7 -2.3
vertex 8.5 -33.9 -2.3
vertex 12.7 -33.9 -6.5
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 12.7 -33.9 -6.5
vertex 8.5 -33.9 -2.3
vertex 8.5 -29.7 -6.5
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 27.1 16.4 0.4
vertex 27.1 13 -3
vertex 23.7 16.4 -3
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 27.1 16.4 0.4
vertex 23.7 16.4 -3
vertex 23.7 13 0.4
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 27.1 16.4 0.4
vertex 23.7 13 0.4
vertex 27.1 13 -3
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 27.1 13 -3
vertex 23.7 13 0.4
vertex 23.7 16.4 -3
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 77.4 82.9 -2.9
vertex 77.4 79.1 -6.7
vertex 73.6 82.9 -6.7
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 77.4 82.9 -2.9
vertex 73.6 82.9 -6.7
vertex 73.6 79.1 -2.9
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 77.4 82.9 -2.9
vertex 73.6 79.1 -2.9
vertex 77.4 79.1 -6.7
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 77.4 79.1 -6.7
vertex 73.6 79.1 -2.9
vertex 73.6 82.9 -6.7
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 46.9 92.5 0.4
vertex 46.9 89.9 -2.2
vertex 44.3 92.5 -2.2
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 46.9 92.5 0.4
vertex 44.3 92.5 -2.2
vertex 44.3 89.9 0.4
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 46.9 92.5 0.4
vertex 44.3 89.9 0.4
vertex 46.9 89.9 -2.2
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 46.9 89.9 -2.2
vertex 44.3 89.9 0.4
vertex 44.3 92.5 -2.2
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 57.2 -19.6 -1.4
vertex 57.2 -23 -4.8
vertex 53.8 -19.6 -4.8
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 57.2 -19.6 -1.4
vertex 53.8 -19.6 -4.8
vertex 53.8 -23 -1.4
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 57.2 -19.6 -1.4
vertex 53.8 -23 -1.4
vertex 57.2 -23 -4.8
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 57.2 -23 -4.8
vertex 53.8 -23 -1.4
vertex 53.8 -19.6 -4.8
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex -52 -21.8 0.9
vertex -52 -25.4 -2.7
vertex -55.6 -21.8 -2.7
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex -52 -21.8 0.9
vertex -55.6 -21.8 -2.7
vertex -55.6 -25.4 0.9
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex -52 -21.8 0.9
vertex -55.6 -25.4 0.9
vertex -52 -25.4 -2.7
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex -52 -25.4 -2.7
vertex -55.6 -25.4 0.9
vertex -55.6 -21.8 -2.7
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 43 -0.8 -3.9
vertex 43 -3.4 -6.5
vertex 40.4 -0.8 -6.5
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 43 -0.8 -3.9
vertex 40.4 -0.8 -6.5
vertex 40.4 -3.4 -3.9
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 43 -0.8 -3.9
vertex 40.4 -3.4 -3.9
vertex 43 -3.4 -6.5
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 43 -3.4 -6.5
vertex 40.4 -3.4 -3.9
vertex 40.4 -0.8 -6.5
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 36.7 -67.8 -42.8
vertex 36.7 -70.4 -45.4
vertex 34.1 -67.8 -45.4
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 36.7 -67.8 -42.8
vertex 34.1 -67.8 -45.4
vertex 34.1 -70.4 -42.8
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 36.7 -67.8 -42.8
vertex 34.1 -70.4 -42.8
vertex 36.7 -70.4 -45.4
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 36.7 -70.4 -45.4
vertex 34.1 -70.4 -42.8
vertex 34.1 -67.8 -45.4
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 56.8 27.6 -2.3
vertex 56.8 23.8 -6.1
vertex 53 27.6 -6.1
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 56.8 27.6 -2.3
vertex 53 27.6 -6.1
vertex 53 23.8 -2.3
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 56.8 27.6 -2.3
vertex 53 23.8 -2.3
vertex 56.8 23.8 -6.1
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 56.8 23.8 -6.1
vertex 53 23.8 -2.3
vertex 53 27.6 -6.1
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 63.1 30.9 0
vertex 63.1 28.1 -2.8
vertex 60.3 30.9 -2.8
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 63.1 30.9 0
vertex 60.3 30.9 -2.8
vertex 60.3 28.1 0
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 63.1 30.9 0
vertex 60.3 28.1 0
vertex 63.1 28.1 -2.8
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 63.1 28.1 -2.8
vertex 60.3 28.1 0
vertex 60.3 30.9 -2.8
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 84.9 91.8 -9
vertex 84.9 89.2 -11.6
vertex 82.3 91.8 -11.6
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 84.9 91.8 -9
vertex 82.3 91.8 -11.6
vertex 82.3 89.2 -9
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 84.9 91.8 -9
vertex 82.3 89.2 -9
vertex 84.9 89.2 -11.6
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 84.9 89.2 -11.6
vertex 82.3 89.2 -9
vertex 82.3 91.8 -11.6
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 46.5 6.8 -3.4
vertex 46.5 4 -6.2
vertex 43.7 6.8 -6.2
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 46.5 6.8 -3.4
vertex 43.7 6.8 -6.2
vertex 43.7 4 -3.4
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 46.5 6.8 -3.4
vertex 43.7 4 -3.4
vertex 46.5 4 -6.2
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 46.5 4 -6.2
vertex 43.7 4 -3.4
vertex 43.7 6.8 -6.2
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex -9.7 16.4 -39.8
vertex -9.7 13.8 -42.4
vertex -12.3 16.4 -42.4
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex -9.7 16.4 -39.8
vertex -12.3 16.4 -42.4
vertex -12.3 13.8 -39.8
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex -9.7 16.4 -39.8
vertex -12.3 13.8 -39.8
vertex -9.7 13.8 -42.4
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex -9.7 13.8 -42.4
vertex -12.3 13.8 -39.8
vertex -12.3 16.4 -42.4
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 80.1 28.1 -2.6
vertex 80.1 24.3 -6.4
vertex 76.3 28.1 -6.4
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 80.1 28.1 -2.6
vertex 76.3 28.1 -6.4
vertex 76.3 24.3 -2.6
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 80.1 28.1 -2.6
vertex 76.3 24.3 -2.6
vertex 80.1 24.3 -6.4
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 80.1 24.3 -6.4
vertex 76.3 24.3 -2.6
vertex 76.3 28.1 -6.4
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex -52.7 -53.4 -13.3
vertex -52.7 -56 -15.9
vertex -55.3 -53.4 -15.9
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex -52.7 -53.4 -13.3
vertex -55.3 -53.4 -15.9
vertex -55.3 -56 -13.3
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex -52.7 -53.4 -13.3
vertex -55.3 -56 -13.3
vertex -52.7 -56 -15.9
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex -52.7 -56 -15.9
vertex -55.3 -56 -13.3
vertex -55.3 -53.4 -15.9
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 21.6 -44.8 -42.6
vertex 21.6 -47.4 -45.2
vertex 19 -44.8 -45.2
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 21.6 -44.8 -42.6
vertex 19 -44.8 -45.2
vertex 19 -47.4 -42.6
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 21.6 -44.8 -42.6
vertex 19 -47.4 -42.6
vertex 21.6 -47.4 -45.2
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 21.6 -47.4 -45.2
vertex 19 -47.4 -42.6
vertex 19 -44.8 -45.2
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex -41.1 -29.5 -13.1
vertex -41.1 -32.3 -15.9
vertex -43.9 -29.5 -15.9
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex -41.1 -29.5 -13.1
vertex -43.9 -29.5 -15.9
vertex -43.9 -32.3 -13.1
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex -41.1 -29.5 -13.1
vertex -43.9 -32.3 -13.1
vertex -41.1 -32.3 -15.9
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex -41.1 -32.3 -15.9
vertex -43.9 -32.3 -13.1
vertex -43.9 -29.5 -15.9
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 63.5 16.9 -3.7
vertex 63.5 14.3 -6.3
vertex 60.9 16.9 -6.3
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 63.5 16.9 -3.7
vertex 60.9 16.9 -6.3
vertex 60.9 14.3 -3.7
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 63.5 16.9 -3.7
vertex 60.9 14.3 -3.7
vertex 63.5 14.3 -6.3
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 63.5 14.3 -6.3
vertex 60.9 14.3 -3.7
vertex 60.9 16.9 -6.3
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 65.5 67.8 -2.6
vertex 65.5 65 -5.4
vertex 62.7 67.8 -5.4
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 65.5 67.8 -2.6
vertex 62.7 67.8 -5.4
vertex 62.7 65 -2.6
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 65.5 67.8 -2.6
vertex 62.7 65 -2.6
vertex 65.5 65 -5.4
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 65.5 65 -5.4
vertex 62.7 65 -2.6
vertex 62.7 67.8 -5.4
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 48.6 -65.7 -13.9
vertex 48.6 -68.3 -16.5
vertex 46 -65.7 -16.5
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 48.6 -65.7 -13.9
vertex 46 -65.7 -16.5
vertex 46 -68.3 -13.9
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 48.6 -65.7 -13.9
vertex 46 -68.3 -13.9
vertex 48.6 -68.3 -16.5
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 48.6 -68.3 -16.5
vertex 46 -68.3 -13.9
vertex 46 -65.7 -16.5
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex -12.5 79.5 -48.7
vertex -12.5 76.7 -51.5
vertex -15.3 79.5 -51.5
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex -12.5 79.5 -48.7
vertex -15.3 79.5 -51.5
vertex -15.3 76.7 -48.7
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex -12.5 79.5 -48.7
vertex -15.3 76.7 -48.7
vertex -12.5 76.7 -51.5
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex -12.5 76.7 -51.5
vertex -15.3 76.7 -48.7
vertex -15.3 79.5 -51.5
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 7.9 15.4 0.7
vertex 7.9 11.8 -2.9
vertex 4.3 15.4 -2.9
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 7.9 15.4 0.7
vertex 4.3 15.4 -2.9
vertex 4.3 11.8 0.7
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 7.9 15.4 0.7
vertex 4.3 11.8 0.7
vertex 7.9 11.8 -2.9
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 7.9 11.8 -2.9
vertex 4.3 11.8 0.7
vertex 4.3 15.4 -2.9
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 24.7 19.3 0
vertex 24.7 15.9 -3.4
vertex 21.3 19.3 -3.4
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 24.7 19.3 0
vertex 21.3 19.3 -3.4
vertex 21.3 15.9 0
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 24.7 19.3 0
vertex 21.3 15.9 0
vertex 24.7 15.9 -3.4
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 24.7 15.9 -3.4
vertex 21.3 15.9 0
vertex 21.3 19.3 -3.4
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex -6.4 11.3 -35.8
vertex -6.4 8.1 -39
vertex -9.6 11.3 -39
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex -6.4 11.3 -35.8
vertex -9.6 11.3 -39
vertex -9.6 8.1 -35.8
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex -6.4 11.3 -35.8
vertex -9.6 8.1 -35.8
vertex -6.4 8.1 -39
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex -6.4 8.1 -39
vertex -9.6 8.1 -35.8
vertex -9.6 11.3 -39
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 52.2 17.3 -3.1
vertex 52.2 14.7 -5.7
vertex 49.6 17.3 -5.7
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 52.2 17.3 -3.1
vertex 49.6 17.3 -5.7
vertex 49.6 14.7 -3.1
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 52.2 17.3 -3.1
vertex 49.6 14.7 -3.1
vertex 52.2 14.7 -5.7
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 52.2 14.7 -5.7
vertex 49.6 14.7 -3.1
vertex 49.6 17.3 -5.7
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 55.5 -63.3 -6.2
vertex 55.5 -65.9 -8.8
vertex 52.9 -63.3 -8.8
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 55.5 -63.3 -6.2
vertex 52.9 -63.3 -8.8
vertex 52.9 -65.9 -6.2
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 55.5 -63.3 -6.2
vertex 52.9 -65.9 -6.2
vertex 55.5 -65.9 -8.8
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 55.5 -65.9 -8.8
vertex 52.9 -65.9 -6.2
vertex 52.9 -63.3 -8.8
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 54.8 5.7 -4.5
vertex 54.8 2.7 -7.5
vertex 51.8 5.7 -7.5
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 54.8 5.7 -4.5
vertex 51.8 5.7 -7.5
vertex 51.8 2.7 -4.5
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 54.8 5.7 -4.5
vertex 51.8 2.7 -4.5
vertex 54.8 2.7 -7.5
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 54.8 2.7 -7.5
vertex 51.8 2.7 -4.5
vertex 51.8 5.7 -7.5
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 52.1 5.8 -3.3
vertex 52.1 2.2 -6.9
vertex 48.5 5.8 -6.9
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 52.1 5.8 -3.3
vertex 48.5 5.8 -6.9
vertex 48.5 2.2 -3.3
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 52.1 5.8 -3.3
vertex 48.5 2.2 -3.3
vertex 52.1 2.2 -6.9
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 52.1 2.2 -6.9
vertex 48.5 2.2 -3.3
vertex 48.5 5.8 -6.9
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 44.1 36.7 1.1
vertex 44.1 32.9 -2.7
vertex 40.3 36.7 -2.7
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 44.1 36.7 1.1
vertex 40.3 36.7 -2.7
vertex 40.3 32.9 1.1
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 44.1 36.7 1.1
vertex 40.3 32.9 1.1
vertex 44.1 32.9 -2.7
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 44.1 32.9 -2.7
vertex 40.3 32.9 1.1
vertex 40.3 36.7 -2.7
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 57 20.5 -1.4
vertex 57 16.9 -5
vertex 53.4 20.5 -5
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 57 20.5 -1.4
vertex 53.4 20.5 -5
vertex 53.4 16.9 -1.4
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 57 20.5 -1.4
vertex 53.4 16.9 -1.4
vertex 57 16.9 -5
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 57 16.9 -5
vertex 53.4 16.9 -1.4
vertex 53.4 20.5 -5
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 49.9 44.6 -9.1
vertex 49.9 41.2 -12.5
vertex 46.5 44.6 -12.5
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 49.9 44.6 -9.1
vertex 46.5 44.6 -12.5
vertex 46.5 41.2 -9.1
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 49.9 44.6 -9.1
vertex 46.5 41.2 -9.1
vertex 49.9 41.2 -12.5
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 49.9 41.2 -12.5
vertex 46.5 41.2 -9.1
vertex 46.5 44.6 -12.5
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 69.5 69.1 -1.2
vertex 69.5 65.3 -5
vertex 65.7 69.1 -5
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 69.5 69.1 -1.2
vertex 65.7 69.1 -5
vertex 65.7 65.3 -1.2
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 69.5 69.1 -1.2
vertex 65.7 65.3 -1.2
vertex 69.5 65.3 -5
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 69.5 65.3 -5
vertex 65.7 65.3 -1.2
vertex 65.7 69.1 -5
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 64 31.8 -1.1
vertex 64 29.2 -3.7
vertex 61.4 31.8 -3.7
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 64 31.8 -1.1
vertex 61.4 31.8 -3.7
vertex 61.4 29.2 -1.1
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 64 31.8 -1.1
vertex 61.4 29.2 -1.1
vertex 64 29.2 -3.7
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 64 29.2 -3.7
vertex 61.4 29.2 -1.1
vertex 61.4 31.8 -3.7
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 61.4 9.6 1.6
vertex 61.4 6.4 -1.6
vertex 58.2 9.6 -1.6
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 61.4 9.6 1.6
vertex 58.2 9.6 -1.6
vertex 58.2 6.4 1.6
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 61.4 9.6 1.6
vertex 58.2 6.4 1.6
vertex 61.4 6.4 -1.6
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 61.4 6.4 -1.6
vertex 58.2 6.4 1.6
vertex 58.2 9.6 -1.6
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 24.1 -30 -31.6
vertex 24.1 -33.4 -35
vertex 20.7 -30 -35
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 24.1 -30 -31.6
vertex 20.7 -30 -35
vertex 20.7 -33.4 -31.6
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 24.1 -30 -31.6
vertex 20.7 -33.4 -31.6
vertex 24.1 -33.4 -35
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 24.1 -33.4 -35
vertex 20.7 -33.4 -31.6
vertex 20.7 -30 -35
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 24.3 -11.7 -0.8
vertex 24.3 -14.7 -3.8
vertex 21.3 -11.7 -3.8
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 24.3 -11.7 -0.8
vertex 21.3 -11.7 -3.8
vertex 21.3 -14.7 -0.8
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 24.3 -11.7 -0.8
vertex 21.3 -14.7 -0.8
vertex 24.3 -14.7 -3.8
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 24.3 -14.7 -3.8
vertex 21.3 -14.7 -0.8
vertex 21.3 -11.7 -3.8
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 46.7 -32.1 -4.1
vertex 46.7 -35.3 -7.3
vertex 43.5 -32.1 -7.3
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 46.7 -32.1 -4.1
vertex 43.5 -32.1 -7.3
vertex 43.5 -35.3 -4.1
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 46.7 -32.1 -4.1
vertex 43.5 -35.3 -4.1
vertex 46.7 -35.3 -7.3
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 46.7 -35.3 -7.3
vertex 43.5 -35.3 -4.1
vertex 43.5 -32.1 -7.3
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex -53 -51.4 -15.4
vertex -53 -54 -18
vertex -55.6 -51.4 -18
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex -53 -51.4 -15.4
vertex -55.6 -51.4 -18
vertex -55.6 -54 -15.4
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex -53 -51.4 -15.4
vertex -55.6 -54 -15.4
vertex -53 -54 -18
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex -53 -54 -18
vertex -55.6 -54 -15.4
vertex -55.6 -51.4 -18
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex -6.6 69.4 -37.4
vertex -6.6 66.8 -40
vertex -9.2 69.4 -40
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex -6.6 69.4 -37.4
vertex -9.2 69.4 -40
vertex -9.2 66.8 -37.4
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex -6.6 69.4 -37.4
vertex -9.2 66.8 -37.4
vertex -6.6 66.8 -40
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex -6.6 66.8 -40
vertex -9.2 66.8 -37.4
vertex -9.2 69.4 -40
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex -38.8 76.4 -60.2
vertex -38.8 73 -63.6
vertex -42.2 76.4 -63.6
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex -38.8 76.4 -60.2
vertex -42.2 76.4 -63.6
vertex -42.2 73 -60.2
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex -38.8 76.4 -60.2
vertex -42.2 73 -60.2
vertex -38.8 73 -63.6
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex -38.8 73 -63.6
vertex -42.2 73 -60.2
vertex -42.2 76.4 -63.6
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 54.4 -67 -5.2
vertex 54.4 -69.6 -7.8
vertex 51.8 -67 -7.8
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 54.4 -67 -5.2
vertex 51.8 -67 -7.8
vertex 51.8 -69.6 -5.2
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 54.4 -67 -5.2
vertex 51.8 -69.6 -5.2
vertex 54.4 -69.6 -7.8
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 54.4 -69.6 -7.8
vertex 51.8 -69.6 -5.2
vertex 51.8 -67 -7.8
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 58.4 44.2 -1.9
vertex 58.4 41.2 -4.9
vertex 55.4 44.2 -4.9
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 58.4 44.2 -1.9
vertex 55.4 44.2 -4.9
vertex 55.4 41.2 -1.9
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 58.4 44.2 -1.9
vertex 55.4 41.2 -1.9
vertex 58.4 41.2 -4.9
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 58.4 41.2 -4.9
vertex 55.4 41.2 -1.9
vertex 55.4 44.2 -4.9
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 65.8 41.2 -1.6
vertex 65.8 38.4 -4.4
vertex 63 41.2 -4.4
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 65.8 41.2 -1.6
vertex 63 41.2 -4.4
vertex 63 38.4 -1.6
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 65.8 41.2 -1.6
vertex 63 38.4 -1.6
vertex 65.8 38.4 -4.4
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 65.8 38.4 -4.4
vertex 63 38.4 -1.6
vertex 63 41.2 -4.4
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 65.5 30.3 1.2
vertex 65.5 26.3 -2.8
vertex 61.5 30.3 -2.8
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 65.5 30.3 1.2
vertex 61.5 30.3 -2.8
vertex 61.5 26.3 1.2
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 65.5 30.3 1.2
vertex 61.5 26.3 1.2
vertex 65.5 26.3 -2.8
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 65.5 26.3 -2.8
vertex 61.5 26.3 1.2
vertex 61.5 30.3 -2.8
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 63.6 29.1 1.2
vertex 63.6 21.9 -6
vertex 56.4 29.1 -6
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 63.6 29.1 1.2
vertex 56.4 29.1 -6
vertex 56.4 21.9 1.2
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 63.6 29.1 1.2
vertex 56.4 21.9 1.2
vertex 63.6 21.9 -6
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 63.6 21.9 -6
vertex 56.4 21.9 1.2
vertex 56.4 29.1 -6
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 52.9 8.3 -4.2
vertex 52.9 5.7 -6.8
vertex 50.3 8.3 -6.8
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 52.9 8.3 -4.2
vertex 50.3 8.3 -6.8
vertex 50.3 5.7 -4.2
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 52.9 8.3 -4.2
vertex 50.3 5.7 -4.2
vertex 52.9 5.7 -6.8
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 52.9 5.7 -6.8
vertex 50.3 5.7 -4.2
vertex 50.3 8.3 -6.8
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 59.9 46.7 -1.1
vertex 59.9 42.5 -5.3
vertex 55.7 46.7 -5.3
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 59.9 46.7 -1.1
vertex 55.7 46.7 -5.3
vertex 55.7 42.5 -1.1
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 59.9 46.7 -1.1
vertex 55.7 42.5 -1.1
vertex 59.9 42.5 -5.3
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 59.9 42.5 -5.3
vertex 55.7 42.5 -1.1
vertex 55.7 46.7 -5.3
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 49.4 4.8 -2.1
vertex 49.4 0.4 -6.5
vertex 45 4.8 -6.5
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 49.4 4.8 -2.1
vertex 45 4.8 -6.5
vertex 45 0.4 -2.1
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 49.4 4.8 -2.1
vertex 45 0.4 -2.1
vertex 49.4 0.4 -6.5
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 49.4 0.4 -6.5
vertex 45 0.4 -2.1
vertex 45 4.8 -6.5
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 78.9 27 1.1
vertex 78.9 22.6 -3.3
vertex 74.5 27 -3.3
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 78.9 27 1.1
vertex 74.5 27 -3.3
vertex 74.5 22.6 1.1
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 78.9 27 1.1
vertex 74.5 22.6 1.1
vertex 78.9 22.6 -3.3
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 78.9 22.6 -3.3
vertex 74.5 22.6 1.1
vertex 74.5 27 -3.3
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 55.6 9.6 -0.8
vertex 55.6 6.2 -4.2
vertex 52.2 9.6 -4.2
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 55.6 9.6 -0.8
vertex 52.2 9.6 -4.2
vertex 52.2 6.2 -0.8
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 55.6 9.6 -0.8
vertex 52.2 6.2 -0.8
vertex 55.6 6.2 -4.2
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 55.6 6.2 -4.2
vertex 52.2 6.2 -0.8
vertex 52.2 9.6 -4.2
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 55.9 -3.7 -0.9
vertex 55.9 -6.3 -3.5
vertex 53.3 -3.7 -3.5
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 55.9 -3.7 -0.9
vertex 53.3 -3.7 -3.5
vertex 53.3 -6.3 -0.9
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 55.9 -3.7 -0.9
vertex 53.3 -6.3 -0.9
vertex 55.9 -6.3 -3.5
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 55.9 -6.3 -3.5
vertex 53.3 -6.3 -0.9
vertex 53.3 -3.7 -3.5
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 24.7 12.9 0.8
vertex 24.7 9.7 -2.4
vertex 21.5 12.9 -2.4
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 24.7 12.9 0.8
vertex 21.5 12.9 -2.4
vertex 21.5 9.7 0.8
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 24.7 12.9 0.8
vertex 21.5 9.7 0.8
vertex 24.7 9.7 -2.4
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 24.7 9.7 -2.4
vertex 21.5 9.7 0.8
vertex 21.5 12.9 -2.4
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 27.7 50.8 1.1
vertex 27.7 47.8 -1.9
vertex 24.7 50.8 -1.9
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 27.7 50.8 1.1
vertex 24.7 50.8 -1.9
vertex 24.7 47.8 1.1
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 27.7 50.8 1.1
vertex 24.7 47.8 1.1
vertex 27.7 47.8 -1.9
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 27.7 47.8 -1.9
vertex 24.7 47.8 1.1
vertex 24.7 50.8 -1.9
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 26.1 -5.8 0.1
vertex 26.1 -8.8 -2.9
vertex 23.1 -5.8 -2.9
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 26.1 -5.8 0.1
vertex 23.1 -5.8 -2.9
vertex 23.1 -8.8 0.1
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 26.1 -5.8 0.1
vertex 23.1 -8.8 0.1
vertex 26.1 -8.8 -2.9
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 26.1 -8.8 -2.9
vertex 23.1 -8.8 0.1
vertex 23.1 -5.8 -2.9
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 64.7 52.5 -0.4
vertex 64.7 49.7 -3.2
vertex 61.9 52.5 -3.2
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 64.7 52.5 -0.4
vertex 61.9 52.5 -3.2
vertex 61.9 49.7 -0.4
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 64.7 52.5 -0.4
vertex 61.9 49.7 -0.4
vertex 64.7 49.7 -3.2
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 64.7 49.7 -3.2
vertex 61.9 49.7 -0.4
vertex 61.9 52.5 -3.2
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 42 11 0.8
vertex 42 8.4 -1.8
vertex 39.4 11 -1.8
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 42 11 0.8
vertex 39.4 11 -1.8
vertex 39.4 8.4 0.8
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 42 11 0.8
vertex 39.4 8.4 0.8
vertex 42 8.4 -1.8
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 42 8.4 -1.8
vertex 39.4 8.4 0.8
vertex 39.4 11 -1.8
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 43.3 13.3 1.2
vertex 43.3 9.7 -2.4
vertex 39.7 13.3 -2.4
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 43.3 13.3 1.2
vertex 39.7 13.3 -2.4
vertex 39.7 9.7 1.2
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 43.3 13.3 1.2
vertex 39.7 9.7 1.2
vertex 43.3 9.7 -2.4
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 43.3 9.7 -2.4
vertex 39.7 9.7 1.2
vertex 39.7 13.3 -2.4
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 54.9 90 -18.2
vertex 54.9 87.2 -21
vertex 52.1 90 -21
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 54.9 90 -18.2
vertex 52.1 90 -21
vertex 52.1 87.2 -18.2
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 54.9 90 -18.2
vertex 52.1 87.2 -18.2
vertex 54.9 87.2 -21
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 54.9 87.2 -21
vertex 52.1 87.2 -18.2
vertex 52.1 90 -21
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 58.6 67.5 -2.9
vertex 58.6 64.7 -5.7
vertex 55.8 67.5 -5.7
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 58.6 67.5 -2.9
vertex 55.8 67.5 -5.7
vertex 55.8 64.7 -2.9
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 58.6 67.5 -2.9
vertex 55.8 64.7 -2.9
vertex 58.6 64.7 -5.7
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 58.6 64.7 -5.7
vertex 55.8 64.7 -2.9
vertex 55.8 67.5 -5.7
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 26.2 -48.7 -37.9
vertex 26.2 -52.3 -41.5
vertex 22.6 -48.7 -41.5
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 26.2 -48.7 -37.9
vertex 22.6 -48.7 -41.5
vertex 22.6 -52.3 -37.9
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 26.2 -48.7 -37.9
vertex 22.6 -52.3 -37.9
vertex 26.2 -52.3 -41.5
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 26.2 -52.3 -41.5
vertex 22.6 -52.3 -37.9
vertex 22.6 -48.7 -41.5
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 79.5 58.7 -4.6
vertex 79.5 55.1 -8.2
vertex 75.9 58.7 -8.2
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 79.5 58.7 -4.6
vertex 75.9 58.7 -8.2
vertex 75.9 55.1 -4.6
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 79.5 58.7 -4.6
vertex 75.9 55.1 -4.6
vertex 79.5 55.1 -8.2
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 79.5 55.1 -8.2
vertex 75.9 55.1 -4.6
vertex 75.9 58.7 -8.2
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 52.5 62.4 -4.7
vertex 52.5 59.8 -7.3
vertex 49.9 62.4 -7.3
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 52.5 62.4 -4.7
vertex 49.9 62.4 -7.3
vertex 49.9 59.8 -4.7
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 52.5 62.4 -4.7
vertex 49.9 59.8 -4.7
vertex 52.5 59.8 -7.3
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 52.5 59.8 -7.3
vertex 49.9 59.8 -4.7
vertex 49.9 62.4 -7.3
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 50.3 -8.5 -2.3
vertex 50.3 -11.3 -5.1
vertex 47.5 -8.5 -5.1
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 50.3 -8.5 -2.3
vertex 47.5 -8.5 -5.1
vertex 47.5 -11.3 -2.3
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 50.3 -8.5 -2.3
vertex 47.5 -11.3 -2.3
vertex 50.3 -11.3 -5.1
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 50.3 -11.3 -5.1
vertex 47.5 -11.3 -2.3
vertex 47.5 -8.5 -5.1
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 59.8 73.9 -3.6
vertex 59.8 71.3 -6.2
vertex 57.2 73.9 -6.2
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 59.8 73.9 -3.6
vertex 57.2 73.9 -6.2
vertex 57.2 71.3 -3.6
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 59.8 73.9 -3.6
vertex 57.2 71.3 -3.6
vertex 59.8 71.3 -6.2
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 59.8 71.3 -6.2
vertex 57.2 71.3 -3.6
vertex 57.2 73.9 -6.2
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 60.6 78.3 -8.7
vertex 60.6 75.3 -11.7
vertex 57.6 78.3 -11.7
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 60.6 78.3 -8.7
vertex 57.6 78.3 -11.7
vertex 57.6 75.3 -8.7
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 60.6 78.3 -8.7
vertex 57.6 75.3 -8.7
vertex 60.6 75.3 -11.7
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 60.6 75.3 -11.7
vertex 57.6 75.3 -8.7
vertex 57.6 78.3 -11.7
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 31.8 11.6 1.1
vertex 31.8 8.8 -1.7
vertex 29 11.6 -1.7
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 31.8 11.6 1.1
vertex 29 11.6 -1.7
vertex 29 8.8 1.1
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 31.8 11.6 1.1
vertex 29 8.8 1.1
vertex 31.8 8.8 -1.7
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 31.8 8.8 -1.7
vertex 29 8.8 1.1
vertex 29 11.6 -1.7
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex -33.7 75.2 -57.9
vertex -33.7 72.4 -60.7
vertex -36.5 75.2 -60.7
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex -33.7 75.2 -57.9
vertex -36.5 75.2 -60.7
vertex -36.5 72.4 -57.9
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex -33.7 75.2 -57.9
vertex -36.5 72.4 -57.9
vertex -33.7 72.4 -60.7
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex -33.7 72.4 -60.7
vertex -36.5 72.4 -57.9
vertex -36.5 75.2 -60.7
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex -9.3 -16.1 -0.1
vertex -9.3 -18.9 -2.9
vertex -12.1 -16.1 -2.9
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex -9.3 -16.1 -0.1
vertex -12.1 -16.1 -2.9
vertex -12.1 -18.9 -0.1
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex -9.3 -16.1 -0.1
vertex -12.1 -18.9 -0.1
vertex -9.3 -18.9 -2.9
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex -9.3 -18.9 -2.9
vertex -12.1 -18.9 -0.1
vertex -12.1 -16.1 -2.9
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 32.3 -19.8 0.5
vertex 32.3 -22.6 -2.3
vertex 29.5 -19.8 -2.3
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 32.3 -19.8 0.5
vertex 29.5 -19.8 -2.3
vertex 29.5 -22.6 0.5
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 32.3 -19.8 0.5
vertex 29.5 -22.6 0.5
vertex 32.3 -22.6 -2.3
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 32.3 -22.6 -2.3
vertex 29.5 -22.6 0.5
vertex 29.5 -19.8 -2.3
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 34.4 -65.8 -43.2
vertex 34.4 -68.8 -46.2
vertex 31.4 -65.8 -46.2
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 34.4 -65.8 -43.2
vertex 31.4 -65.8 -46.2
vertex 31.4 -68.8 -43.2
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 34.4 -65.8 -43.2
vertex 31.4 -68.8 -43.2
vertex 34.4 -68.8 -46.2
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 34.4 -68.8 -46.2
vertex 31.4 -68.8 -43.2
vertex 31.4 -65.8 -46.2
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 34.7 -65.2 -42.8
vertex 34.7 -68.6 -46.2
vertex 31.3 -65.2 -46.2
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 34.7 -65.2 -42.8
vertex 31.3 -65.2 -46.2
vertex 31.3 -68.6 -42.8
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 34.7 -65.2 -42.8
vertex 31.3 -68.6 -42.8
vertex 34.7 -68.6 -46.2
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 34.7 -68.6 -46.2
vertex 31.3 -68.6 -42.8
vertex 31.3 -65.2 -46.2
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 77.7 18.6 -3.7
vertex 77.7 14.8 -7.5
vertex 73.9 18.6 -7.5
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 77.7 18.6 -3.7
vertex 73.9 18.6 -7.5
vertex 73.9 14.8 -3.7
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 77.7 18.6 -3.7
vertex 73.9 14.8 -3.7
vertex 77.7 14.8 -7.5
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 77.7 14.8 -7.5
vertex 73.9 14.8 -3.7
vertex 73.9 18.6 -7.5
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex -36.6 -23.5 -6.4
vertex -36.6 -26.3 -9.2
vertex -39.4 -23.5 -9.2
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex -36.6 -23.5 -6.4
vertex -39.4 -23.5 -9.2
vertex -39.4 -26.3 -6.4
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex -36.6 -23.5 -6.4
vertex -39.4 -26.3 -6.4
vertex -36.6 -26.3 -9.2
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex -36.6 -26.3 -9.2
vertex -39.4 -26.3 -6.4
vertex -39.4 -23.5 -9.2
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 33 -9.8 -14.3
vertex 33 -12.4 -16.9
vertex 30.4 -9.8 -16.9
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 33 -9.8 -14.3
vertex 30.4 -9.8 -16.9
vertex 30.4 -12.4 -14.3
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 33 -9.8 -14.3
vertex 30.4 -12.4 -14.3
vertex 33 -12.4 -16.9
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 33 -12.4 -16.9
vertex 30.4 -12.4 -14.3
vertex 30.4 -9.8 -16.9
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 57.9 15.3 -1.5
vertex 57.9 11.7 -5.1
vertex 54.3 15.3 -5.1
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 57.9 15.3 -1.5
vertex 54.3 15.3 -5.1
vertex 54.3 11.7 -1.5
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 57.9 15.3 -1.5
vertex 54.3 11.7 -1.5
vertex 57.9 11.7 -5.1
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 57.9 11.7 -5.1
vertex 54.3 11.7 -1.5
vertex 54.3 15.3 -5.1
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 53.9 60.2 -3.8
vertex 53.9 57.6 -6.4
vertex 51.3 60.2 -6.4
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 53.9 60.2 -3.8
vertex 51.3 60.2 -6.4
vertex 51.3 57.6 -3.8
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 53.9 60.2 -3.8
vertex 51.3 57.6 -3.8
vertex 53.9 57.6 -6.4
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 53.9 57.6 -6.4
vertex 51.3 57.6 -3.8
vertex 51.3 60.2 -6.4
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex -35 -40.9 -0.5
vertex -35 -43.5 -3.1
vertex -37.6 -40.9 -3.1
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex -35 -40.9 -0.5
vertex -37.6 -40.9 -3.1
vertex -37.6 -43.5 -0.5
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex -35 -40.9 -0.5
vertex -37.6 -43.5 -0.5
vertex -35 -43.5 -3.1
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex -35 -43.5 -3.1
vertex -37.6 -43.5 -0.5
vertex -37.6 -40.9 -3.1
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 62.2 58.7 -2.3
vertex 62.2 56.1 -4.9
vertex 59.6 58.7 -4.9
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 62.2 58.7 -2.3
vertex 59.6 58.7 -4.9
vertex 59.6 56.1 -2.3
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 62.2 58.7 -2.3
vertex 59.6 56.1 -2.3
vertex 62.2 56.1 -4.9
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 62.2 56.1 -4.9
vertex 59.6 56.1 -2.3
vertex 59.6 58.7 -4.9
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 18.5 9.5 1.1
vertex 18.5 6.3 -2.1
vertex 15.3 9.5 -2.1
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 18.5 9.5 1.1
vertex 15.3 9.5 -2.1
vertex 15.3 6.3 1.1
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 18.5 9.5 1.1
vertex 15.3 6.3 1.1
vertex 18.5 6.3 -2.1
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 18.5 6.3 -2.1
vertex 15.3 6.3 1.1
vertex 15.3 9.5 -2.1
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 50.8 18.6 -3.1
vertex 50.8 16 -5.7
vertex 48.2 18.6 -5.7
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 50.8 18.6 -3.1
vertex 48.2 18.6 -5.7
vertex 48.2 16 -3.1
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 50.8 18.6 -3.1
vertex 48.2 16 -3.1
vertex 50.8 16 -5.7
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 50.8 16 -5.7
vertex 48.2 16 -3.1
vertex 48.2 18.6 -5.7
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 63.2 47.2 0.5
vertex 63.2 43.6 -3.1
vertex 59.6 47.2 -3.1
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 63.2 47.2 0.5
vertex 59.6 47.2 -3.1
vertex 59.6 43.6 0.5
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 63.2 47.2 0.5
vertex 59.6 43.6 0.5
vertex 63.2 43.6 -3.1
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 63.2 43.6 -3.1
vertex 59.6 43.6 0.5
vertex 59.6 47.2 -3.1
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 59.8 -51.5 -3.1
vertex 59.8 -54.1 -5.7
vertex 57.2 -51.5 -5.7
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 59.8 -51.5 -3.1
vertex 57.2 -51.5 -5.7
vertex 57.2 -54.1 -3.1
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 59.8 -51.5 -3.1
vertex 57.2 -54.1 -3.1
vertex 59.8 -54.1 -5.7
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 59.8 -54.1 -5.7
vertex 57.2 -54.1 -3.1
vertex 57.2 -51.5 -5.7
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 59.9 -49.8 0.4
vertex 59.9 -52.6 -2.4
vertex 57.1 -49.8 -2.4
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 59.9 -49.8 0.4
vertex 57.1 -49.8 -2.4
vertex 57.1 -52.6 0.4
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 59.9 -49.8 0.4
vertex 57.1 -52.6 0.4
vertex 59.9 -52.6 -2.4
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 59.9 -52.6 -2.4
vertex 57.1 -52.6 0.4
vertex 57.1 -49.8 -2.4
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 54.9 35.3 -2.9
vertex 54.9 31.9 -6.3
vertex 51.5 35.3 -6.3
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 54.9 35.3 -2.9
vertex 51.5 35.3 -6.3
vertex 51.5 31.9 -2.9
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 54.9 35.3 -2.9
vertex 51.5 31.9 -2.9
vertex 54.9 31.9 -6.3
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 54.9 31.9 -6.3
vertex 51.5 31.9 -2.9
vertex 51.5 35.3 -6.3
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 69.7 -54.1 -2.9
vertex 69.7 -57.3 -6.1
vertex 66.5 -54.1 -6.1
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 69.7 -54.1 -2.9
vertex 66.5 -54.1 -6.1
vertex 66.5 -57.3 -2.9
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 69.7 -54.1 -2.9
vertex 66.5 -57.3 -2.9
vertex 69.7 -57.3 -6.1
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 69.7 -57.3 -6.1
vertex 66.5 -57.3 -2.9
vertex 66.5 -54.1 -6.1
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 42.9 96.3 -25.1
vertex 42.9 93.5 -27.9
vertex 40.1 96.3 -27.9
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 42.9 96.3 -25.1
vertex 40.1 96.3 -27.9
vertex 40.1 93.5 -25.1
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 42.9 96.3 -25.1
vertex 40.1 93.5 -25.1
vertex 42.9 93.5 -27.9
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 42.9 93.5 -27.9
vertex 40.1 93.5 -25.1
vertex 40.1 96.3 -27.9
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 57.9 70 -3.6
vertex 57.9 66.8 -6.8
vertex 54.7 70 -6.8
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 57.9 70 -3.6
vertex 54.7 70 -6.8
vertex 54.7 66.8 -3.6
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 57.9 70 -3.6
vertex 54.7 66.8 -3.6
vertex 57.9 66.8 -6.8
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 57.9 66.8 -6.8
vertex 54.7 66.8 -3.6
vertex 54.7 70 -6.8
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 5.1 -28.3 -1.4
vertex 5.1 -31.3 -4.4
vertex 2.1 -28.3 -4.4
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 5.1 -28.3 -1.4
vertex 2.1 -28.3 -4.4
vertex 2.1 -31.3 -1.4
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 5.1 -28.3 -1.4
vertex 2.1 -31.3 -1.4
vertex 5.1 -31.3 -4.4
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 5.1 -31.3 -4.4
vertex 2.1 -31.3 -1.4
vertex 2.1 -28.3 -4.4
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex -47.1 -33.5 0.4
vertex -47.1 -36.5 -2.6
vertex -50.1 -33.5 -2.6
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex -47.1 -33.5 0.4
vertex -50.1 -33.5 -2.6
vertex -50.1 -36.5 0.4
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex -47.1 -33.5 0.4
vertex -50.1 -36.5 0.4
vertex -47.1 -36.5 -2.6
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex -47.1 -36.5 -2.6
vertex -50.1 -36.5 0.4
vertex -50.1 -33.5 -2.6
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex -47 -32.8 0.8
vertex -47 -36.8 -3.2
vertex -51 -32.8 -3.2
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex -47 -32.8 0.8
vertex -51 -32.8 -3.2
vertex -51 -36.8 0.8
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex -47 -32.8 0.8
vertex -51 -36.8 0.8
vertex -47 -36.8 -3.2
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex -47 -36.8 -3.2
vertex -51 -36.8 0.8
vertex -51 -32.8 -3.2
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 22.6 -58.7 -48.5
vertex 22.6 -61.3 -51.1
vertex 20 -58.7 -51.1
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 22.6 -58.7 -48.5
vertex 20 -58.7 -51.1
vertex 20 -61.3 -48.5
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 22.6 -58.7 -48.5
vertex 20 -61.3 -48.5
vertex 22.6 -61.3 -51.1
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 22.6 -61.3 -51.1
vertex 20 -61.3 -48.5
vertex 20 -58.7 -51.1
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 62.1 -57.2 -3.5
vertex 62.1 -60.2 -6.5
vertex 59.1 -57.2 -6.5
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 62.1 -57.2 -3.5
vertex 59.1 -57.2 -6.5
vertex 59.1 -60.2 -3.5
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 62.1 -57.2 -3.5
vertex 59.1 -60.2 -3.5
vertex 62.1 -60.2 -6.5
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 62.1 -60.2 -6.5
vertex 59.1 -60.2 -3.5
vertex 59.1 -57.2 -6.5
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 55.2 -14.6 -1.6
vertex 55.2 -17.8 -4.8
vertex 52 -14.6 -4.8
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 55.2 -14.6 -1.6
vertex 52 -14.6 -4.8
vertex 52 -17.8 -1.6
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 55.2 -14.6 -1.6
vertex 52 -17.8 -1.6
vertex 55.2 -17.8 -4.8
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 55.2 -17.8 -4.8
vertex 52 -17.8 -1.6
vertex 52 -14.6 -4.8
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex -17.8 -5.1 0.5
vertex -17.8 -8.3 -2.7
vertex -21 -5.1 -2.7
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex -17.8 -5.1 0.5
vertex -21 -5.1 -2.7
vertex -21 -8.3 0.5
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex -17.8 -5.1 0.5
vertex -21 -8.3 0.5
vertex -17.8 -8.3 -2.7
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex -17.8 -8.3 -2.7
vertex -21 -8.3 0.5
vertex -21 -5.1 -2.7
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 51.6 18.6 -0.3
vertex 51.6 14.4 -4.5
vertex 47.4 18.6 -4.5
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 51.6 18.6 -0.3
vertex 47.4 18.6 -4.5
vertex 47.4 14.4 -0.3
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 51.6 18.6 -0.3
vertex 47.4 14.4 -0.3
vertex 51.6 14.4 -4.5
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 51.6 14.4 -4.5
vertex 47.4 14.4 -0.3
vertex 47.4 18.6 -4.5
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 42.2 10.4 0.3
vertex 42.2 7.6 -2.5
vertex 39.4 10.4 -2.5
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 42.2 10.4 0.3
vertex 39.4 10.4 -2.5
vertex 39.4 7.6 0.3
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 42.2 10.4 0.3
vertex 39.4 7.6 0.3
vertex 42.2 7.6 -2.5
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 42.2 7.6 -2.5
vertex 39.4 7.6 0.3
vertex 39.4 10.4 -2.5
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex -32.9 56.2 -58.9
vertex -32.9 53.4 -61.7
vertex -35.7 56.2 -61.7
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex -32.9 56.2 -58.9
vertex -35.7 56.2 -61.7
vertex -35.7 53.4 -58.9
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex -32.9 56.2 -58.9
vertex -35.7 53.4 -58.9
vertex -32.9 53.4 -61.7
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex -32.9 53.4 -61.7
vertex -35.7 53.4 -58.9
vertex -35.7 56.2 -61.7
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 75.7 27.3 -3.9
vertex 75.7 24.5 -6.7
vertex 72.9 27.3 -6.7
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 75.7 27.3 -3.9
vertex 72.9 27.3 -6.7
vertex 72.9 24.5 -3.9
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 75.7 27.3 -3.9
vertex 72.9 24.5 -3.9
vertex 75.7 24.5 -6.7
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 75.7 24.5 -6.7
vertex 72.9 24.5 -3.9
vertex 72.9 27.3 -6.7
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 56.1 50.6 -2.2
vertex 56.1 48 -4.8
vertex 53.5 50.6 -4.8
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 56.1 50.6 -2.2
vertex 53.5 50.6 -4.8
vertex 53.5 48 -2.2
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 56.1 50.6 -2.2
vertex 53.5 48 -2.2
vertex 56.1 48 -4.8
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 56.1 48 -4.8
vertex 53.5 48 -2.2
vertex 53.5 50.6 -4.8
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 71.5 20.3 -4.3
vertex 71.5 17.5 -7.1
vertex 68.7 20.3 -7.1
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 71.5 20.3 -4.3
vertex 68.7 20.3 -7.1
vertex 68.7 17.5 -4.3
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 71.5 20.3 -4.3
vertex 68.7 17.5 -4.3
vertex 71.5 17.5 -7.1
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 71.5 17.5 -7.1
vertex 68.7 17.5 -4.3
vertex 68.7 20.3 -7.1
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 45.9 -38.2 -3.3
vertex 45.9 -40.8 -5.9
vertex 43.3 -38.2 -5.9
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 45.9 -38.2 -3.3
vertex 43.3 -38.2 -5.9
vertex 43.3 -40.8 -3.3
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 45.9 -38.2 -3.3
vertex 43.3 -40.8 -3.3
vertex 45.9 -40.8 -5.9
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 45.9 -40.8 -5.9
vertex 43.3 -40.8 -3.3
vertex 43.3 -38.2 -5.9
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 55.5 59 -2
vertex 55.5 56.2 -4.8
vertex 52.7 59 -4.8
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 55.5 59 -2
vertex 52.7 59 -4.8
vertex 52.7 56.2 -2
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 55.5 59 -2
vertex 52.7 56.2 -2
vertex 55.5 56.2 -4.8
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 55.5 56.2 -4.8
vertex 52.7 56.2 -2
vertex 52.7 59 -4.8
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex -29.7 -7.2 0.1
vertex -29.7 -9.8 -2.5
vertex -32.3 -7.2 -2.5
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex -29.7 -7.2 0.1
vertex -32.3 -7.2 -2.5
vertex -32.3 -9.8 0.1
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex -29.7 -7.2 0.1
vertex -32.3 -9.8 0.1
vertex -29.7 -9.8 -2.5
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex -29.7 -9.8 -2.5
vertex -32.3 -9.8 0.1
vertex -32.3 -7.2 -2.5
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex -2.2 -11.5 0
vertex -2.2 -14.1 -2.6
vertex -4.8 -11.5 -2.6
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex -2.2 -11.5 0
vertex -4.8 -11.5 -2.6
vertex -4.8 -14.1 0
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex -2.2 -11.5 0
vertex -4.8 -14.1 0
vertex -2.2 -14.1 -2.6
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex -2.2 -14.1 -2.6
vertex -4.8 -14.1 0
vertex -4.8 -11.5 -2.6
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 43 -7 -4.4
vertex 43 -9.6 -7
vertex 40.4 -7 -7
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 43 -7 -4.4
vertex 40.4 -7 -7
vertex 40.4 -9.6 -4.4
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 43 -7 -4.4
vertex 40.4 -9.6 -4.4
vertex 43 -9.6 -7
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 43 -9.6 -7
vertex 40.4 -9.6 -4.4
vertex 40.4 -7 -7
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 50.8 77.6 -2.1
vertex 50.8 74.4 -5.3
vertex 47.6 77.6 -5.3
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 50.8 77.6 -2.1
vertex 47.6 77.6 -5.3
vertex 47.6 74.4 -2.1
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 50.8 77.6 -2.1
vertex 47.6 74.4 -2.1
vertex 50.8 74.4 -5.3
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 50.8 74.4 -5.3
vertex 47.6 74.4 -2.1
vertex 47.6 77.6 -5.3
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 79.2 101.3 -0.6
vertex 79.2 98.5 -3.4
vertex 76.4 101.3 -3.4
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 79.2 101.3 -0.6
vertex 76.4 101.3 -3.4
vertex 76.4 98.5 -0.6
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 79.2 101.3 -0.6
vertex 76.4 98.5 -0.6
vertex 79.2 98.5 -3.4
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 79.2 98.5 -3.4
vertex 76.4 98.5 -0.6
vertex 76.4 101.3 -3.4
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex -45 -58 -1.7
vertex -45 -60.6 -4.3
vertex -47.6 -58 -4.3
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex -45 -58 -1.7
vertex -47.6 -58 -4.3
vertex -47.6 -60.6 -1.7
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex -45 -58 -1.7
vertex -47.6 -60.6 -1.7
vertex -45 -60.6 -4.3
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex -45 -60.6 -4.3
vertex -47.6 -60.6 -1.7
vertex -47.6 -58 -4.3
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 91.1 73.5 -3.7
vertex 91.1 70.7 -6.5
vertex 88.3 73.5 -6.5
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 91.1 73.5 -3.7
vertex 88.3 73.5 -6.5
vertex 88.3 70.7 -3.7
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 91.1 73.5 -3.7
vertex 88.3 70.7 -3.7
vertex 91.1 70.7 -6.5
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 91.1 70.7 -6.5
vertex 88.3 70.7 -3.7
vertex 88.3 73.5 -6.5
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 58.3 11.7 -0.5
vertex 58.3 9.1 -3.1
vertex 55.7 11.7 -3.1
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 58.3 11.7 -0.5
vertex 55.7 11.7 -3.1
vertex 55.7 9.1 -0.5
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 58.3 11.7 -0.5
vertex 55.7 9.1 -0.5
vertex 58.3 9.1 -3.1
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 58.3 9.1 -3.1
vertex 55.7 9.1 -0.5
vertex 55.7 11.7 -3.1
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 64.1 52.4 0.9
vertex 64.1 49.6 -1.9
vertex 61.3 52.4 -1.9
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 64.1 52.4 0.9
vertex 61.3 52.4 -1.9
vertex 61.3 49.6 0.9
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 64.1 52.4 0.9
vertex 61.3 49.6 0.9
vertex 64.1 49.6 -1.9
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 64.1 49.6 -1.9
vertex 61.3 49.6 0.9
vertex 61.3 52.4 -1.9
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex -36.7 -44.5 -1.1
vertex -36.7 -47.3 -3.9
vertex -39.5 -44.5 -3.9
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex -36.7 -44.5 -1.1
vertex -39.5 -44.5 -3.9
vertex -39.5 -47.3 -1.1
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex -36.7 -44.5 -1.1
vertex -39.5 -47.3 -1.1
vertex -36.7 -47.3 -3.9
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex -36.7 -47.3 -3.9
vertex -39.5 -47.3 -1.1
vertex -39.5 -44.5 -3.9
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 31.8 31.2 0.2
vertex 31.8 28 -3
vertex 28.6 31.2 -3
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 31.8 31.2 0.2
vertex 28.6 31.2 -3
vertex 28.6 28 0.2
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 31.8 31.2 0.2
vertex 28.6 28 0.2
vertex 31.8 28 -3
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 31.8 28 -3
vertex 28.6 28 0.2
vertex 28.6 31.2 -3
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 14.6 -29.9 -37.7
vertex 14.6 -33.1 -40.9
vertex 11.4 -29.9 -40.9
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 14.6 -29.9 -37.7
vertex 11.4 -29.9 -40.9
vertex 11.4 -33.1 -37.7
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 14.6 -29.9 -37.7
vertex 11.4 -33.1 -37.7
vertex 14.6 -33.1 -40.9
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 14.6 -33.1 -40.9
vertex 11.4 -33.1 -37.7
vertex 11.4 -29.9 -40.9
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 51 21.9 -3
vertex 51 18.9 -6
vertex 48 21.9 -6
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 51 21.9 -3
vertex 48 21.9 -6
vertex 48 18.9 -3
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 51 21.9 -3
vertex 48 18.9 -3
vertex 51 18.9 -6
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 51 18.9 -6
vertex 48 18.9 -3
vertex 48 21.9 -6
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 58.4 -55.1 -2.9
vertex 58.4 -57.7 -5.5
vertex 55.8 -55.1 -5.5
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 58.4 -55.1 -2.9
vertex 55.8 -55.1 -5.5
vertex 55.8 -57.7 -2.9
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 58.4 -55.1 -2.9
vertex 55.8 -57.7 -2.9
vertex 58.4 -57.7 -5.5
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 58.4 -57.7 -5.5
vertex 55.8 -57.7 -2.9
vertex 55.8 -55.1 -5.5
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 54.2 35.2 -3.2
vertex 54.2 32.4 -6
vertex 51.4 35.2 -6
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 54.2 35.2 -3.2
vertex 51.4 35.2 -6
vertex 51.4 32.4 -3.2
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 54.2 35.2 -3.2
vertex 51.4 32.4 -3.2
vertex 54.2 32.4 -6
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 54.2 32.4 -6
vertex 51.4 32.4 -3.2
vertex 51.4 35.2 -6
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex -67.8 -48.3 0.5
vertex -67.8 -51.1 -2.3
vertex -70.6 -48.3 -2.3
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex -67.8 -48.3 0.5
vertex -70.6 -48.3 -2.3
vertex -70.6 -51.1 0.5
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex -67.8 -48.3 0.5
vertex -70.6 -51.1 0.5
vertex -67.8 -51.1 -2.3
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex -67.8 -51.1 -2.3
vertex -70.6 -51.1 0.5
vertex -70.6 -48.3 -2.3
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 47.5 -2.5 -2.3
vertex 47.5 -5.1 -4.9
vertex 44.9 -2.5 -4.9
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 47.5 -2.5 -2.3
vertex 44.9 -2.5 -4.9
vertex 44.9 -5.1 -2.3
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 47.5 -2.5 -2.3
vertex 44.9 -5.1 -2.3
vertex 47.5 -5.1 -4.9
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 47.5 -5.1 -4.9
vertex 44.9 -5.1 -2.3
vertex 44.9 -2.5 -4.9
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 57.9 56.7 -2.8
vertex 57.9 53.7 -5.8
vertex 54.9 56.7 -5.8
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 57.9 56.7 -2.8
vertex 54.9 56.7 -5.8
vertex 54.9 53.7 -2.8
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 57.9 56.7 -2.8
vertex 54.9 53.7 -2.8
vertex 57.9 53.7 -5.8
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 57.9 53.7 -5.8
vertex 54.9 53.7 -2.8
vertex 54.9 56.7 -5.8
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 33.5 86.9 -22.2
vertex 33.5 84.3 -24.8
vertex 30.9 86.9 -24.8
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 33.5 86.9 -22.2
vertex 30.9 86.9 -24.8
vertex 30.9 84.3 -22.2
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 33.5 86.9 -22.2
vertex 30.9 84.3 -22.2
vertex 33.5 84.3 -24.8
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 33.5 84.3 -24.8
vertex 30.9 84.3 -22.2
vertex 30.9 86.9 -24.8
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 52.1 22.7 -3.5
vertex 52.1 18.7 -7.5
vertex 48.1 22.7 -7.5
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 52.1 22.7 -3.5
vertex 48.1 22.7 -7.5
vertex 48.1 18.7 -3.5
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 52.1 22.7 -3.5
vertex 48.1 18.7 -3.5
vertex 52.1 18.7 -7.5
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 52.1 18.7 -7.5
vertex 48.1 18.7 -3.5
vertex 48.1 22.7 -7.5
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 50.8 30.7 -4.1
vertex 50.8 27.1 -7.7
vertex 47.2 30.7 -7.7
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 50.8 30.7 -4.1
vertex 47.2 30.7 -7.7
vertex 47.2 27.1 -4.1
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 50.8 30.7 -4.1
vertex 47.2 27.1 -4.1
vertex 50.8 27.1 -7.7
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 50.8 27.1 -7.7
vertex 47.2 27.1 -4.1
vertex 47.2 30.7 -7.7
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 71.2 72.2 0.8
vertex 71.2 69.6 -1.8
vertex 68.6 72.2 -1.8
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 71.2 72.2 0.8
vertex 68.6 72.2 -1.8
vertex 68.6 69.6 0.8
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 71.2 72.2 0.8
vertex 68.6 69.6 0.8
vertex 71.2 69.6 -1.8
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 71.2 69.6 -1.8
vertex 68.6 69.6 0.8
vertex 68.6 72.2 -1.8
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 53.4 5.1 -0.5
vertex 53.4 2.5 -3.1
vertex 50.8 5.1 -3.1
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 53.4 5.1 -0.5
vertex 50.8 5.1 -3.1
vertex 50.8 2.5 -0.5
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 53.4 5.1 -0.5
vertex 50.8 2.5 -0.5
vertex 53.4 2.5 -3.1
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 53.4 2.5 -3.1
vertex 50.8 2.5 -0.5
vertex 50.8 5.1 -3.1
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 20 -37.9 -37.2
vertex 20 -40.5 -39.8
vertex 17.4 -37.9 -39.8
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 20 -37.9 -37.2
vertex 17.4 -37.9 -39.8
vertex 17.4 -40.5 -37.2
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 20 -37.9 -37.2
vertex 17.4 -40.5 -37.2
vertex 20 -40.5 -39.8
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 20 -40.5 -39.8
vertex 17.4 -40.5 -37.2
vertex 17.4 -37.9 -39.8
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex -1.7 32.4 -38.1
vertex -1.7 29.8 -40.7
vertex -4.3 32.4 -40.7
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex -1.7 32.4 -38.1
vertex -4.3 32.4 -40.7
vertex -4.3 29.8 -38.1
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex -1.7 32.4 -38.1
vertex -4.3 29.8 -38.1
vertex -1.7 29.8 -40.7
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex -1.7 29.8 -40.7
vertex -4.3 29.8 -38.1
vertex -4.3 32.4 -40.7
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 62.1 -48.9 -7.5
vertex 62.1 -51.9 -10.5
vertex 59.1 -48.9 -10.5
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 62.1 -48.9 -7.5
vertex 59.1 -48.9 -10.5
vertex 59.1 -51.9 -7.5
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 62.1 -48.9 -7.5
vertex 59.1 -51.9 -7.5
vertex 62.1 -51.9 -10.5
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 62.1 -51.9 -10.5
vertex 59.1 -51.9 -7.5
vertex 59.1 -48.9 -10.5
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex -35.2 -34.2 -2.9
vertex -35.2 -37.4 -6.1
vertex -38.4 -34.2 -6.1
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex -35.2 -34.2 -2.9
vertex -38.4 -34.2 -6.1
vertex -38.4 -37.4 -2.9
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex -35.2 -34.2 -2.9
vertex -38.4 -37.4 -2.9
vertex -35.2 -37.4 -6.1
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex -35.2 -37.4 -6.1
vertex -38.4 -37.4 -2.9
vertex -38.4 -34.2 -6.1
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 51.6 22.4 -3.6
vertex 51.6 18.2 -7.8
vertex 47.4 22.4 -7.8
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 51.6 22.4 -3.6
vertex 47.4 22.4 -7.8
vertex 47.4 18.2 -3.6
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 51.6 22.4 -3.6
vertex 47.4 18.2 -3.6
vertex 51.6 18.2 -7.8
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 51.6 18.2 -7.8
vertex 47.4 18.2 -3.6
vertex 47.4 22.4 -7.8
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 49.4 11.3 0.8
vertex 49.4 8.7 -1.8
vertex 46.8 11.3 -1.8
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 49.4 11.3 0.8
vertex 46.8 11.3 -1.8
vertex 46.8 8.7 0.8
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 49.4 11.3 0.8
vertex 46.8 8.7 0.8
vertex 49.4 8.7 -1.8
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 49.4 8.7 -1.8
vertex 46.8 8.7 0.8
vertex 46.8 11.3 -1.8
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 51.8 -28.6 -2.4
vertex 51.8 -31.2 -5
vertex 49.2 -28.6 -5
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 51.8 -28.6 -2.4
vertex 49.2 -28.6 -5
vertex 49.2 -31.2 -2.4
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 51.8 -28.6 -2.4
vertex 49.2 -31.2 -2.4
vertex 51.8 -31.2 -5
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 51.8 -31.2 -5
vertex 49.2 -31.2 -2.4
vertex 49.2 -28.6 -5
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 95.6 93.3 1.3
vertex 95.6 90.7 -1.3
vertex 93 93.3 -1.3
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 95.6 93.3 1.3
vertex 93 93.3 -1.3
vertex 93 90.7 1.3
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 95.6 93.3 1.3
vertex 93 90.7 1.3
vertex 95.6 90.7 -1.3
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 95.6 90.7 -1.3
vertex 93 90.7 1.3
vertex 93 93.3 -1.3
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 14.7 -22.4 -34.7
vertex 14.7 -25.4 -37.7
vertex 11.7 -22.4 -37.7
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 14.7 -22.4 -34.7
vertex 11.7 -22.4 -37.7
vertex 11.7 -25.4 -34.7
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 14.7 -22.4 -34.7
vertex 11.7 -25.4 -34.7
vertex 14.7 -25.4 -37.7
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 14.7 -25.4 -37.7
vertex 11.7 -25.4 -34.7
vertex 11.7 -22.4 -37.7
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 75.4 80.1 -5
vertex 75.4 77.5 -7.6
vertex 72.8 80.1 -7.6
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 75.4 80.1 -5
vertex 72.8 80.1 -7.6
vertex 72.8 77.5 -5
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 75.4 80.1 -5
vertex 72.8 77.5 -5
vertex 75.4 77.5 -7.6
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 75.4 77.5 -7.6
vertex 72.8 77.5 -5
vertex 72.8 80.1 -7.6
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 13 18.7 0.3
vertex 13 15.7 -2.7
vertex 10 18.7 -2.7
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 13 18.7 0.3
vertex 10 18.7 -2.7
vertex 10 15.7 0.3
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 13 18.7 0.3
vertex 10 15.7 0.3
vertex 13 15.7 -2.7
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 13 15.7 -2.7
vertex 10 15.7 0.3
vertex 10 18.7 -2.7
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 43.6 -1.6 -3.6
vertex 43.6 -4.4 -6.4
vertex 40.8 -1.6 -6.4
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 43.6 -1.6 -3.6
vertex 40.8 -1.6 -6.4
vertex 40.8 -4.4 -3.6
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 43.6 -1.6 -3.6
vertex 40.8 -4.4 -3.6
vertex 43.6 -4.4 -6.4
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 43.6 -4.4 -6.4
vertex 40.8 -4.4 -3.6
vertex 40.8 -1.6 -6.4
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 49.9 75.9 -12.2
vertex 49.9 73.1 -15
vertex 47.1 75.9 -15
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 49.9 75.9 -12.2
vertex 47.1 75.9 -15
vertex 47.1 73.1 -12.2
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 49.9 75.9 -12.2
vertex 47.1 73.1 -12.2
vertex 49.9 73.1 -15
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 49.9 73.1 -15
vertex 47.1 73.1 -12.2
vertex 47.1 75.9 -15
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex -11.3 70 -50.4
vertex -11.3 67.2 -53.2
vertex -14.1 70 -53.2
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex -11.3 70 -50.4
vertex -14.1 70 -53.2
vertex -14.1 67.2 -50.4
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex -11.3 70 -50.4
vertex -14.1 67.2 -50.4
vertex -11.3 67.2 -53.2
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex -11.3 67.2 -53.2
vertex -14.1 67.2 -50.4
vertex -14.1 70 -53.2
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 64.2 42.5 -0.2
vertex 64.2 39.9 -2.8
vertex 61.6 42.5 -2.8
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 64.2 42.5 -0.2
vertex 61.6 42.5 -2.8
vertex 61.6 39.9 -0.2
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 64.2 42.5 -0.2
vertex 61.6 39.9 -0.2
vertex 64.2 39.9 -2.8
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 64.2 39.9 -2.8
vertex 61.6 39.9 -0.2
vertex 61.6 42.5 -2.8
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 38.4 -67.3 -0.7
vertex 38.4 -70.3 -3.7
vertex 35.4 -67.3 -3.7
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 38.4 -67.3 -0.7
vertex 35.4 -67.3 -3.7
vertex 35.4 -70.3 -0.7
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 38.4 -67.3 -0.7
vertex 35.4 -70.3 -0.7
vertex 38.4 -70.3 -3.7
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 38.4 -70.3 -3.7
vertex 35.4 -70.3 -0.7
vertex 35.4 -67.3 -3.7
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 38 -67.7 -0.2
vertex 38 -70.7 -3.2
vertex 35 -67.7 -3.2
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 38 -67.7 -0.2
vertex 35 -67.7 -3.2
vertex 35 -70.7 -0.2
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 38 -67.7 -0.2
vertex 35 -70.7 -0.2
vertex 38 -70.7 -3.2
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 38 -70.7 -3.2
vertex 35 -70.7 -0.2
vertex 35 -67.7 -3.2
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 13.4 18.9 0.6
vertex 13.4 14.5 -3.8
vertex 9 18.9 -3.8
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 13.4 18.9 0.6
vertex 9 18.9 -3.8
vertex 9 14.5 0.6
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 13.4 18.9 0.6
vertex 9 14.5 0.6
vertex 13.4 14.5 -3.8
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 13.4 14.5 -3.8
vertex 9 14.5 0.6
vertex 9 18.9 -3.8
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 49.9 48.7 -5.8
vertex 49.9 46.1 -8.4
vertex 47.3 48.7 -8.4
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 49.9 48.7 -5.8
vertex 47.3 48.7 -8.4
vertex 47.3 46.1 -5.8
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 49.9 48.7 -5.8
vertex 47.3 46.1 -5.8
vertex 49.9 46.1 -8.4
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 49.9 46.1 -8.4
vertex 47.3 46.1 -5.8
vertex 47.3 48.7 -8.4
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex -38.6 -44.6 -1.2
vertex -38.6 -48.4 -5
vertex -42.4 -44.6 -5
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex -38.6 -44.6 -1.2
vertex -42.4 -44.6 -5
vertex -42.4 -48.4 -1.2
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex -38.6 -44.6 -1.2
vertex -42.4 -48.4 -1.2
vertex -38.6 -48.4 -5
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex -38.6 -48.4 -5
vertex -42.4 -48.4 -1.2
vertex -42.4 -44.6 -5
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 5.1 12.8 0.9
vertex 5.1 9.6 -2.3
vertex 1.9 12.8 -2.3
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 5.1 12.8 0.9
vertex 1.9 12.8 -2.3
vertex 1.9 9.6 0.9
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 5.1 12.8 0.9
vertex 1.9 9.6 0.9
vertex 5.1 9.6 -2.3
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 5.1 9.6 -2.3
vertex 1.9 9.6 0.9
vertex 1.9 12.8 -2.3
endloop
endfacet
facet normal 0.6 0.6 -0.6
outer loop
vertex 62.2 -56.9 -5.3
vertex 62.2 -59.7 -8.1
vertex 59.4 -56.9 -8.1
endloop
endfacet
facet normal -0.6 0.6 0.6
outer loop
vertex 62.2 -56.9 -5.3
vertex 59.4 -56.9 -8.1
vertex 59.4 -59.7 -5.3
endloop
endfacet
facet normal 0.6 -0.6 0.6
outer loop
vertex 62.2 -56.9 -5.3
vertex 59.4 -59.7 -5.3
vertex 62.2 -59.7 -8.1
endloop
endfacet
facet normal -0.6 -0.6 -0.6
outer loop
vertex 62.2 -59.7 -8.1
vertex 59.4 -59.7 -5.3
vertex 59.4 -56.9 -8.1
endloop
endfacet
endsolid japan
```

<!-- STL_END -->

The model above holds the main islands and, hanging below them at their true depth, the 275 first M6+ mainshocks of
1983-2024 around them (land heights drawn 16x). GitHub shows it in one colour; the page linked above has colours, all
M4+ earthquakes and cross-sections. It is written by [scripts/make_readme_stl.py](scripts/make_readme_stl.py).

上の模型は、日本列島と、その地下にある「一発目」の M6 以上の地震 275 回です（1983〜2024 年、深さは実際の縮尺、陸の高さは 16 倍）。真横から見ると、深い地震ほど下にぶら下がって見えます。

**The coloured version / 色つきの 3D 地図:** Every dot is one of the 43,880 M4+ earthquakes of 1983-2024, at its true depth (no vertical exaggeration): pale = shallow,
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
