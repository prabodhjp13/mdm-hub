"""Native Fellegi–Sunter probabilistic matcher, m/u estimated with EM.

Each comparison is binarised (agree if similarity >= agree_at). NULL comparisons carry no
evidence (weight 0). `splink` as engine is not wired in this local build; the native engine
produces the same outputs (match weight + match probability).
"""
from __future__ import annotations

import math

import numpy as np


class FellegiSunter:
    def __init__(self, comparisons: list[dict], agree_at: float = 0.9, prior: float = 0.05):
        self.cmps = comparisons
        self.agree_at = agree_at
        self.m = np.full(len(comparisons), 0.9)
        self.u = np.full(len(comparisons), 0.1)
        self.prior = prior
        self.fitted = False

    def _levels(self, sims: list[float | None]) -> np.ndarray:
        return np.array([-1 if s is None else int(s >= self.agree_at) for s in sims])

    def fit(self, sim_rows: list[list[float | None]], iters: int = 25) -> None:
        if len(sim_rows) < 20:
            return
        L = np.array([self._levels(r) for r in sim_rows])  # n x k, -1 = missing
        k = L.shape[1]
        m, u, lam = self.m.copy(), self.u.copy(), self.prior
        for _ in range(iters):
            pm = np.ones(len(L))
            pu = np.ones(len(L))
            for j in range(k):
                col = L[:, j]
                known = col >= 0
                pm = np.where(known, pm * np.where(col == 1, m[j], 1 - m[j]), pm)
                pu = np.where(known, pu * np.where(col == 1, u[j], 1 - u[j]), pu)
            g = lam * pm / (lam * pm + (1 - lam) * pu + 1e-300)  # P(match | pattern)
            lam = float(np.clip(g.mean(), 1e-4, 0.9))
            for j in range(k):
                known = L[:, j] >= 0
                agree = (L[:, j] == 1) & known
                if known.sum() == 0:
                    continue
                m[j] = np.clip((g[agree]).sum() / max(g[known].sum(), 1e-9), 0.01, 0.999)
                u[j] = np.clip(((1 - g)[agree]).sum() / max((1 - g)[known].sum(), 1e-9), 0.001, 0.99)
        # keep orientation sane: agreement must be more likely among matches
        swap = m < u
        m[swap], u[swap] = u[swap], m[swap]
        self.m, self.u, self.prior, self.fitted = m, u, lam, True

    def score(self, sims: list[float | None]) -> tuple[float, float, list[dict]]:
        w, parts = 0.0, []
        for j, lv in enumerate(self._levels(sims)):
            if lv < 0:
                parts.append({"attr": self.cmps[j]["attr"], "level": "null", "weight": 0.0})
                continue
            bf = self.m[j] / self.u[j] if lv == 1 else (1 - self.m[j]) / (1 - self.u[j])
            wj = math.log2(bf)
            w += wj
            parts.append({"attr": self.cmps[j]["attr"], "level": "agree" if lv else "disagree",
                          "weight": round(wj, 3)})
        odds = (self.prior / (1 - self.prior)) * 2 ** max(min(w, 60), -60)
        return w, odds / (1 + odds), parts

    def params(self) -> list[dict]:
        return [{"attr": c["attr"], "cmp": c["cmp"], "m": round(float(self.m[i]), 4), "u": round(float(self.u[i]), 4)}
                for i, c in enumerate(self.cmps)]
