# Vaccination fixture notice

`vaccinations.csv` is a modified extract of the Our World in Data COVID-19
vaccination dataset at commit
`88ab53d1081ef7651b16212658ea43bd175d572a`. The extract is licensed under
[Creative Commons Attribution 4.0](https://creativecommons.org/licenses/by/4.0/).

PgViewKit selected five locations, omitted `England,2023-04-03` to preserve the
official DBSP tutorial's row count and 500-row batch boundaries, projected the
three columns consumed by the tutorial, and retained the original row order and
null values. `SOURCE.json` records the exact source and output hashes.

Please cite:

> Mathieu, E., Ritchie, H., Ortiz-Ospina, E. et al. A global database of
> COVID-19 vaccinations. *Nature Human Behaviour* (2021).
> https://doi.org/10.1038/s41562-021-01122-8

The extract contains UK Government data made available under the
[Open Government Licence v3.0](https://www.nationalarchives.gov.uk/doc/open-government-licence/version/3/)
and United States CDC data that the CDC identifies as a U.S. Government
public-domain work. The PgViewKit Apache-2.0 software license does not replace
these dataset terms.
