"""A plain LP/MILP interface over HiGHS (ADR-C01). The only module that imports highspy.

Why it exists: the simulator states its problem as plain arrays (objective, constraint triplets,
bounds, integrality) so the solver can be swapped without touching the model, and so the problem
handed to the solver is identical, element for element, for identical inputs.
Who calls it: sim/optimise.py.
Invariant (reproducibility): fixed options, one thread, fixed random seed, column-wise matrix
built in a deterministic order; the solver version is reported with every solution so a version
change is visible (ADR-C01: an upgrade is a methodology change).
"""

from __future__ import annotations

from dataclasses import dataclass

import highspy
import numpy as np

OPTIONS = {"output_flag": False, "threads": 1, "random_seed": 0, "mip_rel_gap": 0.0, "presolve": "on"}


@dataclass(frozen=True)
class Problem:
    """maximise cost·x subject to row_lower ≤ A·x ≤ row_upper, col_lower ≤ x ≤ col_upper."""
    cost: np.ndarray
    col_lower: np.ndarray
    col_upper: np.ndarray
    rows: list[tuple[list[int], list[float]]]   # one (columns, coefficients) per row, in order
    row_lower: np.ndarray
    row_upper: np.ndarray
    integer: np.ndarray                          # bool per column


@dataclass(frozen=True)
class Solution:
    status: str         # "optimal" or the solver's status text
    x: np.ndarray
    objective: float
    solver_version: str


def version() -> str:
    h = highspy.Highs()
    return f"HiGHS {h.version()}"


def solve(p: Problem) -> Solution:
    n = len(p.cost)
    # Column-wise (CSC) matrix from the rows, columns in index order, rows in the given order.
    per_col: list[list[tuple[int, float]]] = [[] for _ in range(n)]
    for r, (cols, vals) in enumerate(p.rows):
        for c, v in zip(cols, vals):
            per_col[c].append((r, float(v)))
    start, index, value = [0], [], []
    for entries in per_col:
        for r, v in sorted(entries):
            index.append(r)
            value.append(v)
        start.append(len(index))

    lp = highspy.HighsLp()
    lp.num_col_, lp.num_row_ = n, len(p.rows)
    lp.sense_ = highspy.ObjSense.kMaximize
    lp.col_cost_ = np.asarray(p.cost, dtype=float)
    lp.col_lower_, lp.col_upper_ = np.asarray(p.col_lower, float), np.asarray(p.col_upper, float)
    lp.row_lower_, lp.row_upper_ = np.asarray(p.row_lower, float), np.asarray(p.row_upper, float)
    lp.a_matrix_.format_ = highspy.MatrixFormat.kColwise
    lp.a_matrix_.start_ = np.asarray(start, dtype=np.int32)
    lp.a_matrix_.index_ = np.asarray(index, dtype=np.int32)
    lp.a_matrix_.value_ = np.asarray(value, dtype=float)
    if p.integer.any():
        lp.integrality_ = [highspy.HighsVarType.kInteger if i else highspy.HighsVarType.kContinuous for i in p.integer]

    h = highspy.Highs()
    for k, v in OPTIONS.items():
        h.setOptionValue(k, v)
    h.passModel(lp)
    h.run()
    status = h.getModelStatus()
    ok = status == highspy.HighsModelStatus.kOptimal
    x = np.asarray(h.getSolution().col_value, dtype=float) if ok else np.full(n, np.nan)
    return Solution("optimal" if ok else h.modelStatusToString(status), x,
                    float(h.getInfo().objective_function_value) if ok else float("nan"), f"HiGHS {h.version()}")
