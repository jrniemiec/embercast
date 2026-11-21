Dashboard JSON files, loaded into the "embercast" folder in Grafana by
deploy/grafana/provisioning/dashboards/embercast.yml (written by
make grafana-config). Grafana rereads this folder every 30 s.

These files are the source: a change made in the Grafana UI lasts only
until the file changes, so export it (Share → Export → Save to file) and
save it here.
