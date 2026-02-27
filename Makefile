.PHONY: ingest normalize match views api eval

ingest:
	python -m etl.ingest_ban

normalize:
	python -m etl.normalize_ban_sql

match:
	@echo "TODO: Matching SIRENE <-> RNA -> table de liens"

views:
	@echo "TODO: Génération Golden/Search/Stats"

api:
	uvicorn api.app:app --reload --host 0.0.0.0 --port 8000

eval:
	@echo "TODO: Tests conformité JSON"

ingest_sirene:
	python -m etl.ingest_sirene

normalize_sirene:
	python -m etl.normalize_sirene_sql

sirene_key:
	python -m etl.sirene_key_sql

join_sirene_ban:
	python -m etl.join_sirene_ban_sql

match_rna:
	python -m etl.match_sirene_rna

golden:
	.venv/bin/python -m etl.build_golden_record

golden_light:
	.venv/bin/python -m etl.build_golden_record_light

ingest_rna:
	.venv/bin/python -m etl.ingest_rna
