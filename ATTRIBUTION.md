# Attribution

## Code

MIT (`LICENSE`). The aircraft privacy rules and type tables in
`src/airque_stream/rules/privacy.py`, and the token rules of the privacy scan, come from an
earlier project by the same author.

## Data

Aircraft data: **adsb.lol contributors**, [Open Database License (ODbL) 1.0](https://opendatacommons.org/licenses/odbl/1-0/)
(full text in `LICENSE-DATA`).
Source: historical releases, <https://github.com/adsblol/globe_history_2025>.
The measurements in the README use release `v2025.11.15-planes-readsb-prod-0`.

Slices cut from those releases and everything derived from them (Kafka messages, Parquet files)
remain under ODbL 1.0: keep this attribution and share derived databases under the same licence.
The MIT licence covers the code only and does not relicense any data.

This repository contains no adsb.lol data files. The synthetic sample is invented.

Live data: the one-call functions and `live` read the adsb.lol API (default) or adsb.fi from your own
machine; nothing passes through this project. adsb.lol data is ODbL 1.0, and commercial use of their
API needs their sponsorship (<https://www.adsb.lol/sponsor>). adsb.fi data is for personal,
non-commercial use only. When you publish a picture or a result made from adsb.lol data, say:

> Contains information from adsb.lol (https://adsb.lol), which is made available under the Open
> Database License (ODbL): https://opendatacommons.org/licenses/odbl/1-0/

`docs/eddf-hour-light.png` and `docs/eddf-hour-dark.png` are drawn from adsb.lol data: release
`v2025.11.15-planes-readsb-prod-0`, adsb.lol contributors,
<https://github.com/adsblol/globe_history_2025>, ODbL 1.0.

## Maps

`src/airque_stream/basemaps/*.json` are simplified from data **© OpenStreetMap contributors**,
<https://www.openstreetmap.org/copyright>, under the Open Database License (ODbL) 1.0 (full text in
`LICENSE-DATA`). They are made with `scripts/make_basemap.py`; the MIT licence does not cover them.

## Software used at run time (not redistributed here)

Apache Kafka, Apache Flink and the Flink Kafka connector (Apache License 2.0).
