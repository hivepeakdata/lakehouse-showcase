"""Slice 4's evaluation (docs/phase4-design.md, D6-D7; ADR 0046): questions generated from truth,
an answer key computed only under lhs-reconcile, the agent scored by rule in three ablation arms.

    templates.py  the question templates: wording, the spec columns each reads, truth and gold SQL
    spec.py       residual columns and accepted values, read from platforms.yml (never copied)
    key.py        draws parameters and computes the key as lhs-reconcile (truth == gold or dropped)
    score.py      rule-based scoring of the agent's ANSWER line
    grade.py      Claude grades the behaviour questions against a published rubric
    harness.py    model.ask per question per arm, with a spending cap and a ledger
    report.py     accuracy per arm and band, failures, cost per question
"""
