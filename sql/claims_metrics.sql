-- Metric view : les définitions officielles des KPI sinistres, écrites une seule fois.
-- À lancer dans le SQL Editor, après le pipeline.
CREATE OR REPLACE VIEW workspace.gold.claims_metrics
WITH METRICS LANGUAGE YAML AS
$$
version: 1.1
source: |
  SELECT s.claim_id, s.amount, s.channel, p.product
  FROM workspace.ldp.claims_valid s
  JOIN (SELECT DISTINCT contract_id, product
        FROM workspace.ldp.contracts_scd2) p
    ON s.contract_id = p.contract_id
dimensions:
  - name: product
    expr: product
  - name: channel
    expr: channel
measures:
  - name: nb_claims
    expr: COUNT(claim_id)
  - name: total_amount
    expr: SUM(amount)
  - name: avg_cost
    expr: SUM(amount) / COUNT(claim_id)
$$;
