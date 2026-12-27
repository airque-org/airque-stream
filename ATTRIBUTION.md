# Attribution

## Code

MIT (`LICENSE`). The aircraft privacy rules and type tables in
`src/airque_stream/rules/privacy.py`, and the token rules of the privacy scan, come from the
Airport Operations Twin by the same author (`tools/adsblol_adapter.py` at commit
`6582f8434622482d7e0091b372576293e2c66773`, `checks/check_replay_privacy.py`).

## Data

Aircraft data: **adsb.lol contributors**, [Open Database License (ODbL) 1.0](https://opendatacommons.org/licenses/odbl/1-0/)
(full text in `LICENSE-DATA`).
Source: historical releases, <https://github.com/adsblol/globe_history_2025>.
The measurements in the README use release `v2025.11.15-planes-readsb-prod-0`.

Slices cut from those releases and everything derived from them (Kafka messages, Parquet files)
remain under ODbL 1.0: keep this attribution and share derived databases under the same licence.
The MIT licence covers the code only and does not relicense any data.

This repository contains no adsb.lol data. The synthetic sample is invented.

## Software used at run time (not redistributed here)

Apache Kafka, Apache Flink and the Flink Kafka connector (Apache License 2.0).
