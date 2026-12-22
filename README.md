# Insurance Lakehouse

Projet d'entraînement Databricks (prep Data Engineer Professional) : un lakehouse assurance construit sur la Free Edition.

## Session 1

1. Pousse ces fichiers dans ton repo `insurance-lakehouse`, puis dans la Free Edition : **Workspace → Create → Git folder** avec l'URL du repo.
2. Lance `notebooks/00_setup` : crée les schémas `bronze`, `silver`, `gold` et les volumes `bronze.landing` et `bronze.checkpoints`.
3. Lance `notebooks/01_data_generator` : écrit le lot 1 dans `/Volumes/<catalog>/bronze/landing/`. Relance-le pour chaque nouveau lot (`reset = true` pour repartir de zéro).
4. Complète les `TODO` de `notebooks/02_bronze_autoloader`.

## Structure

```
notebooks/
  00_setup.py              schémas et volumes
  01_data_generator.py     faux systèmes sources (CSV + JSON, CDC, doublons, retards, schema evolution)
  02_bronze_autoloader.py  exercice : ingestion Auto Loader pilotée par la config
```

## Decisions

À remplir au fil du projet : pourquoi managed tables, pourquoi Auto Loader, pourquoi singleplex ou multiplex, etc.
